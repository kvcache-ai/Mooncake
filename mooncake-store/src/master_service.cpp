#include "common/prefix_matcher.h"
#include "master_service.h"
#include "config/replica_selection_config.h"

#include <algorithm>
#include <array>
#include <cassert>
#include <cctype>
#include <cmath>
#include <cstdlib>
#include <cstdint>
#include <cstring>
#include <future>
#include <iterator>
#include <limits>
#include <map>
#include <set>
#include <shared_mutex>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <thread>
#include <tuple>
#include <regex>
#include <unordered_set>
#include <unistd.h>
#include <sys/wait.h>
#include <fcntl.h>
#include <ylt/util/tl/expected.hpp>
#include <ylt/standalone/cinatra/url_encode_decode.hpp>
#include <boost/algorithm/string.hpp>

#include "http_metadata_server.h"
#include "master_metric_manager.h"
#include "piece_put_validation.h"
#include "common.h"
#include "common/network.h"
#include "config/dfs_enablement_config.h"
#include "config/master_metadata_config.h"
#include "environ.h"
#include "placement/replica_allocator.h"
#include "segment/region_driver.h"
// nof_runtime.h is compiled unconditionally (returns a null initiator in
// non-USE_NOF builds); MasterService::DefaultProbeNofSegment relies on that.
#include "nof/nof_runtime.h"
#include "ha/ha_types.h"
#include "ha/oplog/oplog_types.h"
#include "types.h"
#include "common/zstd_util.h"
#include "common/file_util.h"
#include "config/distributed_storage_config.h"
#include "storage/distributed/kvcs/kvcs_capacity_provider.h"
#include "random.h"
#include "kv_event/kv_event_config.h"
#include "ha_metric_manager.h"
#include "metadata_store.h"
#include "eviction/evictor.h"
#include "eviction/local_disk_unit_policy.h"
#include "eviction/offloading_reclaimer.h"
#include "eviction/report_observers.h"

namespace mooncake {

namespace {
std::span<const Replica> PieceWriteReplicas(const ObjectMetadata& metadata) {
    if (const auto* part = metadata.GetPart(0); part != nullptr) {
        return part->replicas();
    }
    return {};
}
}  // namespace

namespace {

tl::expected<OpLogEntry, ErrorCode> BuildSegmentMountOpLogEntry(
    const Segment& segment, const std::string& key) {
    SegmentMountOp op;
    op.segment_name = segment.name;
    op.transport_endpoint = segment.te_endpoint;
    op.capacity = segment.size;
    op.is_memory_segment = true;
    auto bytes = struct_pack::serialize(op);
    OpLogEntry entry;
    entry.op_type = OpType::SEGMENT_MOUNT;
    entry.tenant_id = TenantId::Default().value();
    entry.object_key = key;
    entry.payload = std::string(bytes.begin(), bytes.end());
    if (!ValidateOpLogBatchEntry(entry)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return entry;
}

uint64_t SaturatingMultiply(uint64_t lhs, uint64_t rhs) {
    if (lhs != 0 && rhs > std::numeric_limits<uint64_t>::max() / lhs) {
        return std::numeric_limits<uint64_t>::max();
    }
    return lhs * rhs;
}

// How long a per-item list of a batch call is, for a list the call may leave
// out: a batch that names no part or no replica ids has no length to answer
// for.
template <typename List>
std::optional<size_t> OptionalLength(const std::optional<List>& list) {
    return list.has_value() ? std::optional<size_t>(list->size())
                            : std::nullopt;
}

bool IsForegroundWrite(ReplicaType type) {
    return type == ReplicaType::MEMORY || type == ReplicaType::NOF_SSD ||
           type == ReplicaType::DFS || type == ReplicaType::SHARED_NVME_KV ||
           type == ReplicaType::ALL;
}

bool IsDefaultStaleReplica(const Replica& replica) noexcept {
    return (replica.has_unmounted_local_disk_mount() &&
            (replica.is_completed() || replica.is_processing())) ||
           ((replica.has_invalid_mem_handle() ||
             replica.has_invalid_nof_handle() ||
             replica.has_stale_local_disk_client()) &&
            replica.is_completed());
}

bool IsDirectSsdPutEligible(const ReplicateConfig& config,
                            const std::string& group_id,
                            const std::string& residency_affinity_id) noexcept {
    return config.replica_num == 1 && config.nof_replica_num == 0 &&
           config.dfs_replica_num == 0 &&
           config.shared_nvme_kv_replica_num == 0 &&
           (config.data_type == ObjectDataType::KVCACHE ||
            config.data_type == ObjectDataType::UNKNOWN) &&
           group_id.empty() && residency_affinity_id.empty() &&
           !config.with_hard_pin &&
           config.soft_pin_action != SoftPinAction::ENABLE &&
           !config.soft_pin_ttl_ms.has_value();
}

// Decides whether PutStart may proceed with the replicas that were
// actually allocated. Three deliberately different policies apply:
//
//  - Memory-only (nof_replica_num == 0): best-effort. Fewer than
//    config.replica_num replicas (but at least one) still succeed, even
//    though DetermineReplicaWriteMode() classifies such configs as
//    RELIABLE_MULTI_REPLICA. The shortfall is surfaced via a WARNING log
//    (action=put_start_partial_allocation) and the
//    master_put_start_partial_allocations_total metric.
//  - FLEXIBLE_DUAL_REPLICA (1 memory + 1 NoF): allocating either side
//    alone is sufficient.
//  - Any other config with nof_replica_num > 0: strict. Both replica
//    types must match the requested counts exactly, otherwise PutStart
//    fails with NO_AVAILABLE_HANDLE.
//
// The "reliable" guarantee of RELIABLE_MULTI_REPLICA is enforced at the
// transfer stage (all allocated replicas must complete or the put is
// revoked), not at the allocation stage for memory-only configs.
bool HasExpectedReplicaAllocation(const ReplicateConfig& config,
                                  size_t allocated_memory_replicas,
                                  size_t allocated_nof_replicas) {
    if (config.nof_replica_num == 0 && config.dfs_replica_num == 0 &&
        config.shared_nvme_kv_replica_num == 0) {
        return allocated_memory_replicas > 0;
    }
    if (DetermineReplicaWriteMode(config) ==
        ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA) {
        return allocated_memory_replicas + allocated_nof_replicas > 0 ||
               config.shared_nvme_kv_replica_num > 0;
    }
    return allocated_memory_replicas == config.replica_num &&
           allocated_nof_replicas == config.nof_replica_num;
}

tl::expected<std::string, ErrorCode> GetGroupIdForKey(
    const ReplicateConfig& config, size_t key_count, size_t key_index) {
    if (!config.group_ids.has_value()) {
        return "";
    }
    if (config.group_ids->size() != key_count || key_index >= key_count) {
        LOG(ERROR) << "group_ids.size()=" << config.group_ids->size()
                   << ", key_count=" << key_count
                   << ", error=invalid_group_ids";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return config.group_ids->at(key_index);
}

// The session a write records: the one the caller named, or the one the object
// already carries.
std::string SessionIdForWrite(const ReplicateConfig& config,
                              const ObjectMetadata& metadata) {
    const std::string named = config.SessionId();
    return named.empty() ? metadata.WriteSessionId() : named;
}

// Refuses an allocation that cannot back a part of an object of several parts:
// only a memory replica can, since eviction, offload, copy and move act on a
// whole object at one length. The answer comes from the allocation, because a
// non-empty root_fs_dir_ appends a DISK replica the request never named.
tl::expected<void, ErrorCode> RejectNonMemoryReplicasOfAPartedObject(
    const std::string& key, size_t part_count, size_t part_index,
    std::span<const Replica> replicas) {
    if (part_count <= 1) {
        return {};
    }
    // Name the media that showed up, so an operator can see which one the
    // allocator added rather than guess at it from the request.
    std::ostringstream media;
    for (const auto& replica : replicas) {
        if (replica.is_memory_replica()) {
            continue;
        }
        if (media.tellp() > 0) {
            media << ",";
        }
        media << replica.type();
    }
    if (media.tellp() <= 0) {
        return {};
    }
    LOG(ERROR) << "key=" << key << ", part_index=" << part_index
               << ", part_count=" << part_count << ", media=" << media.str()
               << ", error=an_object_of_parts_holds_memory_replicas_only";
    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
}

tl::expected<std::string, ErrorCode> GetResidencyAffinityIdForKey(
    const ReplicateConfig& config, size_t key_count, size_t key_index) {
    if (!config.residency_affinity_ids.has_value()) {
        return "";
    }
    if (config.residency_affinity_ids->size() != key_count ||
        key_index >= key_count) {
        LOG(ERROR) << "residency_affinity_ids.size()="
                   << config.residency_affinity_ids->size()
                   << ", key_count=" << key_count
                   << ", error=invalid_residency_affinity_ids";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return config.residency_affinity_ids->at(key_index);
}

// A completed memory replica whose allocator is gone has no transport endpoint,
// so it stays out of a PUT_END payload until the stale-handle sweep removes it
// (the rule PersistStaleHandleCleanupForHA applies).
bool IsDeadAllocatorReplica(const Replica& replica) {
    return replica.is_memory_replica() && replica.has_invalid_mem_handle();
}

bool IsDeadLocalDiskReplica(const Replica& replica) noexcept {
    return replica.is_local_disk_replica() &&
           (replica.is_completed() || replica.is_processing()) &&
           replica.has_invalid_local_disk_handle();
}

struct LocalDiskReplicaSummary {
    bool has_dead_disk{false};
    bool has_remaining_replica{false};
    bool has_live_processing{false};
    bool has_same_owner_processing{false};
    bool has_same_owner_complete{false};
    bool has_other_live_complete{false};
};

LocalDiskReplicaSummary ClassifyLocalDiskReplicas(
    const ObjectMetadata& metadata, const UUID& client_id) {
    LocalDiskReplicaSummary summary;
    metadata.VisitReplicas([&](const Replica& replica) {
        if (IsDeadLocalDiskReplica(replica)) {
            summary.has_dead_disk = true;
            return;
        }
        summary.has_remaining_replica = true;
        if (!replica.is_local_disk_replica()) {
            return;
        }
        if (replica.is_processing()) {
            summary.has_live_processing = true;
            if (replica.get_local_disk_client_id() == client_id) {
                summary.has_same_owner_processing = true;
            }
        } else if (replica.is_completed()) {
            if (replica.get_local_disk_client_id() == client_id) {
                summary.has_same_owner_complete = true;
            } else {
                summary.has_other_live_complete = true;
            }
        }
    });
    return summary;
}

std::string SerializeFreshLocalDiskOpLog(const UUID& client_id,
                                         uint64_t object_size,
                                         const Replica::Descriptor& desc) {
    MetadataPayload payload;
    payload.client_id = client_id;
    payload.size = object_size;
    payload.replicas.push_back(desc);
    payload.group_id = std::string{};
    payload.session_id = std::string{};
    payload.data_type = ObjectDataType::UNKNOWN;
    payload.hard_pinned = false;
    payload.residency_affinity_id = std::string{};
    payload.kv_cache_kind = KVCacheKind::UNSPECIFIED;
    auto serialized = struct_pack::serialize(payload);
    return std::string(serialized.begin(), serialized.end());
}

std::vector<Replica::Descriptor> BuildLocalDiskOpLogDescriptors(
    const ObjectMetadata& metadata, const UUID& client_id,
    const Replica& replica, const LocalDiskDescriptor& new_desc,
    bool has_same_owner_complete, bool replacing_existing) {
    std::vector<Replica::Descriptor> post;
    metadata.VisitReplicas([&](const Replica& existing) {
        if (existing.status() != ReplicaStatus::COMPLETE) {
            return;
        }
        if (IsDeadAllocatorReplica(existing) ||
            IsDeadLocalDiskReplica(existing)) {
            return;
        }
        if (has_same_owner_complete && existing.is_local_disk_replica() &&
            existing.get_local_disk_client_id() == client_id) {
            Replica::Descriptor updated = existing.get_descriptor();
            updated.get_local_disk_descriptor().transport_endpoint =
                new_desc.transport_endpoint;
            updated.get_local_disk_descriptor().object_size =
                new_desc.object_size;
            post.push_back(std::move(updated));
        } else {
            post.push_back(existing.get_descriptor());
        }
    });
    if (!replacing_existing) {
        post.push_back(replica.get_descriptor());
    }
    return post;
}

// Microseconds of the system clock since `since`.
int64_t MicrosSince(std::chrono::system_clock::time_point since) {
    return std::chrono::duration_cast<std::chrono::microseconds>(
               std::chrono::system_clock::now() - since)
        .count();
}

}  // namespace

// Defined unconditionally (CreateNofRuntime() exists in every build and
// returns a null initiator without USE_NOF); the constructor wires it up only
// under USE_NOF. See the declaration in master_service.h for the rationale.
bool MasterService::DefaultProbeNofSegment(const std::string& te_endpoint,
                                           uint32_t timeout_ms,
                                           std::string* error_reason) {
    static const std::shared_ptr<NVMeoFInitiator> initiator =
        CreateNofRuntime().initiator;
    if (!initiator) {
        if (error_reason) {
            *error_reason = "nof_unavailable";
        }
        return false;
    }
    return initiator->ProbeSegment(te_endpoint, timeout_ms, error_reason);
}

// Memory eviction's ties to this service: memory replicas are what it takes,
// and the reclaimer that takes them follows the HA and offload settings.
struct MasterService::MemoryEviction {
    enum class ReplicaKind { kMemory, kKvcsDfs };

    // A completed memory replica nobody holds may go, except a managed
    // weight's. A soft-pinned object gives its memory only to make up a
    // round's minimum, and only when soft pins may be evicted at all.
    class Policy final : public eviction::EvictionPolicy {
       public:
        Policy(const MasterService& service, bool allow_soft_pinned,
               ReplicaKind kind = ReplicaKind::kMemory)
            : service_(service),
              allow_soft_pinned_(allow_soft_pinned),
              kind_(kind) {}

        bool SupportsParallel() const override { return true; }

        tl::expected<eviction::Plan, eviction::SkipReason> Decide(
            const eviction::Candidate& candidate) const override {
            // An object that still misses a part is no eviction candidate: the
            // parts it holds are what the write going to join them attaches
            // to, so taking one leaves the object unreadable once that write
            // finishes. The incompleteness timeout reclaims it whole instead.
            const ObjectMetadata& metadata = candidate.metadata();
            if (!metadata.HasEveryPart()) {
                return tl::make_unexpected(eviction::SkipReason::kIncomplete);
            }
            // A managed weight leaves memory only through its manager.
            if (metadata.IsGrouped() &&
                service_.weight_manager_.IsManagedGroup(metadata.group_id)) {
                return tl::make_unexpected(
                    eviction::SkipReason::kExternalEvict);
            }
            const auto kind_control = service_.KindEvictControl(metadata);
            if (kind_control == KVCacheEvictControl::PROTECT) {
                return tl::make_unexpected(
                    eviction::SkipReason::kKindProtected);
            }
            if (kind_control == KVCacheEvictControl::DEFER &&
                !candidate.fallback) {
                return tl::make_unexpected(eviction::SkipReason::kDeferred);
            }
            if (service_.IsSoftPinActive(candidate.object, candidate.now)) {
                if (!allow_soft_pinned_) {
                    return tl::make_unexpected(
                        eviction::SkipReason::kSoftPinned);
                }
                if (!candidate.fallback) {
                    return tl::make_unexpected(eviction::SkipReason::kDeferred);
                }
            }
            eviction::Plan plan;
            metadata.VisitReplicas([&](const Replica& replica) {
                const bool evictable =
                    kind_ == ReplicaKind::kMemory
                        ? service_.IsEvictableMemoryReplica(replica)
                        : replica.is_dfs_replica() && replica.is_completed();
                if (evictable) {
                    plan.release.push_back(replica.id());
                }
            });
            if (plan.release.empty()) {
                return tl::make_unexpected(
                    eviction::SkipReason::kNothingToRelease);
            }
            return plan;
        }

       private:
        const MasterService& service_;
        const bool allow_soft_pinned_;
        const ReplicaKind kind_;
    };

    // Takes the replicas off the object on the spot, with the cache and
    // dynamic-replication bookkeeping that goes with them.
    class ImmediateReclaimer final : public eviction::Reclaimer {
       public:
        explicit ImmediateReclaimer(MasterService& service)
            : service_(service) {}
        bool SupportsParallel() const override { return true; }

        tl::expected<eviction::Effect, ErrorCode> Apply(
            metadata::Namespace&, const route::WriteGuard& hold,
            const eviction::Plan& plan, const eviction::Report&) override {
            ObjectMetadata& metadata = hold.metadata();
            const auto in_plan = [&plan](const Replica& replica) {
                return InPlan(plan, replica);
            };
            // Sum per part before the replicas go: a part leaves the object
            // with the last of its replicas, so its length is gone with them.
            const uint64_t released_bytes = metadata.SumReplicaBytes(in_plan);
            eviction::Effect effect;
            effect.detached =
                service_.PopReplicasWithCacheTotalAccounting(metadata, in_plan);
            std::vector<ReplicaID> released_ids;
            released_ids.reserve(effect.detached.size());
            for (const auto& replica : effect.detached) {
                released_ids.push_back(replica.id());
            }
            service_.dynamic_replication_.RecordReplicaRemoval(metadata,
                                                               released_ids);
            effect.released_bytes = released_bytes;
            effect.needs_teardown = !metadata.IsValid();
            effect.outcome = effect.needs_teardown
                                 ? eviction::Outcome::kDropped
                                 : eviction::Outcome::kDemoted;
            return effect;
        }

        void TearDown(metadata::Namespace& ns,
                      const route::WriteGuard& hold) override {
            service_.EraseMetadata(ns, hold, EraseMode::kFull);
        }

       private:
        MasterService& service_;
    };

    // HA strong consistency: records the object as it will be once the
    // replicas are gone and marks them removed; they are freed once the
    // record is durable, which also tears down an object left with nothing.
    class OpLogReclaimer final : public eviction::Reclaimer {
       public:
        explicit OpLogReclaimer(MasterService& service) : service_(service) {}

        tl::expected<eviction::Effect, ErrorCode> Apply(
            metadata::Namespace& ns, const route::WriteGuard& hold,
            const eviction::Plan& plan, const eviction::Report&) override {
            ObjectMetadata& metadata = hold.metadata();
            const std::string& key = hold.key();
            const auto in_plan = [&plan](const Replica& replica) {
                return InPlan(plan, replica);
            };
            auto remaining =
                service_.BuildRemainingReplicaDescriptors(metadata, in_plan);

            // Keep the removed IDs local until submission succeeds so a
            // consumed reservation cannot strand REMOVED replicas.
            auto reservation = service_.ReserveBatchOpLogSlot();
            if (!reservation) {
                LOG(WARNING)
                    << "Eviction: OpLog reservation failed for key=" << key
                    << ", err=" << static_cast<int>(reservation.error())
                    << ", stopping eviction scan";
                return tl::make_unexpected(reservation.error());
            }
            const uint64_t released_bytes = metadata.SumReplicaBytes(in_plan);
            std::vector<ReplicaID> removed_ids;
            metadata.VisitReplicas(in_plan, [&removed_ids](Replica& replica) {
                removed_ids.push_back(replica.id());
                replica.mark_removed();
            });
            auto persisted = service_.AppendReservedOpLogWithDurableFinalize(
                std::move(reservation.value()),
                remaining.empty() ? OpType::REMOVE : OpType::PUT_END,
                ns.id().value(), key,
                remaining.empty()
                    ? std::string{}
                    : service_.SerializeMetadataForOpLogFromReplicaDescriptors(
                          metadata, remaining),
                [this, removed_ids](const OpLogEntry& durable_entry) {
                    service_.FinalizeRemovedReplicasAfterDurable(durable_entry,
                                                                 removed_ids);
                });
            if (!persisted) {
                for (const auto& id : removed_ids) {
                    if (auto* replica = metadata.GetReplicaByID(id);
                        replica != nullptr) {
                        replica->cancel_remove();
                    }
                }
                LOG(WARNING) << "Eviction: OpLog persist failed for key=" << key
                             << ", err=" << static_cast<int>(persisted.error())
                             << ", stopping eviction scan";
                return tl::make_unexpected(persisted.error());
            }
            eviction::Effect effect;
            effect.released_bytes = released_bytes;
            effect.outcome = remaining.empty() ? eviction::Outcome::kDropped
                                               : eviction::Outcome::kDemoted;
            return effect;
        }

        // The durable finalize tears the object down, so Apply never asks.
        void TearDown(metadata::Namespace& ns,
                      const route::WriteGuard& hold) override {
            service_.EraseMetadata(ns, hold, EraseMode::kFull);
        }

       private:
        MasterService& service_;
    };

    class OffloadQueue final : public eviction::OffloadQueue {
       public:
        OffloadQueue(MasterService& service, const MemoryEviction& eviction)
            : service_(service), eviction_(eviction) {}

        // Async, each copy is tracked in flight and refused (kOwnerFull) by
        // an owner without room.
        Pushed Push(const TenantId& tenant_id, const std::string& key,
                    Replica& source,
                    std::vector<UUID>* mirror_clients) override {
            Pushed pushed;
            std::optional<OffloadEnqueueOptions> tracked;
            if (eviction_.async.enabled) {
                tracked = eviction_.CopyOptions();
            }
            const auto queued = service_.PushOffloadingQueue(
                ObjectIdentity{tenant_id, key}, source, mirror_clients,
                tracked ? &*tracked : nullptr);
            if (queued) {
                pushed.result = Pushed::Result::kQueued;
                pushed.token = *queued;
            } else if (queued.error() == ErrorCode::KEYS_ULTRA_LIMIT) {
                pushed.result = Pushed::Result::kOwnerFull;
            }
            return pushed;
        }

        bool AllFull() const override {
            return eviction_.async.enabled &&
                   !eviction_.Survey().any_owner_has_room;
        }

       private:
        MasterService& service_;
        const MemoryEviction& eviction_;
    };

    // Async offload-on-evict (--offload_on_evict_async).
    struct AsyncOffload {
        bool enabled = false;
        // Copies in flight one owner may have: offloading_queue_limit x
        // offload_cap_ratio.
        size_t owner_room = 0;
        // An owner with copies in flight that has reported none of them for
        // this long is stalled: it gets no more, and its copies no longer
        // count as memory about to be freed.
        std::chrono::milliseconds stall_window{30'000};
        // How recently an owner must have reported a copy for a failed
        // allocation to wait on its copies in flight: max(5 x backoff, 1 s),
        // never longer than the stall window.
        std::chrono::milliseconds max_landing_wait{1'000};
        // How long a round that made no progress holds the next one back,
        // unless a copy ends sooner.
        std::chrono::milliseconds backoff{200};
        // Drop what cannot be queued, and only under pressure: after a
        // failed allocation, or with usage above
        // (1 + eviction_high_watermark_ratio) / 2.
        bool force_evict = false;
    };

    struct Settings {
        uint32_t worker_threads = 0;
        bool through_oplog = false;
        bool allow_evict_soft_pinned = false;
        bool offload_on_evict = false;
        eviction::OffloadingReclaimer::Options offload;
        AsyncOffload async;
    };

    MemoryEviction(MasterService& service, const Settings& settings)
        : service(service),
          async(settings.async),
          policy(service, settings.allow_evict_soft_pinned),
          dfs_policy(service, settings.allow_evict_soft_pinned,
                     ReplicaKind::kKvcsDfs),
          immediate(service),
          oplog(service),
          offload_queue(service, *this),
          offloading(immediate, offload_queue, settings.offload),
          log(settings.offload.cap),
          evictor(service.namespaces_, policy,
                  settings.through_oplog
                      ? static_cast<eviction::Reclaimer&>(oplog)
                  : settings.offload_on_evict
                      ? static_cast<eviction::Reclaimer&>(offloading)
                      : static_cast<eviction::Reclaimer&>(immediate),
                  {&metrics, &log}, settings.worker_threads),
          coordinator(
              settings.async.enabled
                  // Async: memory goes as copies land, so a put over the
                  // watermark does not run a round each, and a round that
                  // got nothing done waits for a copy to end.
                  ? eviction::EvictionCoordinator::Options{
                        .idle_sleep =
                            std::chrono::milliseconds(kEvictionThreadSleepMs),
                        .no_progress_backoff = settings.async.backoff,
                        .coalesce_high_watermark = true,
                    }
                  : eviction::EvictionCoordinator::Options{
                        .idle_sleep =
                            std::chrono::milliseconds(kEvictionThreadSleepMs),
                        .no_progress_backoff =
                            std::chrono::milliseconds(kEvictionThreadSleepMs),
                    }) {}

    static bool InPlan(const eviction::Plan& plan, const Replica& replica) {
        return std::find(plan.release.begin(), plan.release.end(),
                         replica.id()) != plan.release.end();
    }

    // Async: how eviction queues a copy, tracked in flight and bounded by
    // its owners' room.
    OffloadEnqueueOptions CopyOptions() const {
        return {.pending_limit = service.offload_config_.offloading_queue_limit,
                .track = true,
                .max_inflight = async.owner_room,
                .stall_window = async.stall_window,
                .expires_at = std::chrono::system_clock::now() +
                              service.put_start_release_timeout_sec_};
    }

    // Async: eviction's copies in flight (pending or taken), as
    // LocalSsdTaskDispatcher counts them per owner, and what eviction makes
    // of them.
    struct InFlight {
        uint64_t bytes = 0;
        uint64_t objects = 0;
        // Of the bytes, those of owners that are not stalled: memory about
        // to be freed.
        uint64_t live_bytes = 0;
        // Of the bytes, those of owners that reported a copy within
        // max_landing_wait: landing right now.
        uint64_t landing_bytes = 0;
        // An owner that accepts offloads, is not stalled and has room.
        bool any_owner_has_room = false;
    };
    InFlight Survey(const TenantId* tenant_id = nullptr) const {
        InFlight in_flight;
        const auto now = std::chrono::steady_clock::now();
        for (const auto& owner :
             service.local_ssd_task_dispatcher_.GetOffloadStates(tenant_id)) {
            const uint64_t bytes = owner.bytes();
            in_flight.bytes += bytes;
            in_flight.objects += owner.objects();
            const auto quiet = now - owner.last_progress;
            const bool stalled =
                owner.objects() > 0 && quiet > async.stall_window;
            if (owner.objects() > 0 && !stalled) {
                in_flight.live_bytes += bytes;
            }
            if (owner.objects() > 0 && quiet <= async.max_landing_wait) {
                in_flight.landing_bytes += bytes;
            }
            if (owner.offloading_enabled && !stalled &&
                owner.objects() < async.owner_room) {
                in_flight.any_owner_has_room = true;
            }
        }
        return in_flight;
    }

    static void PublishGauges(const InFlight& in_flight) {
        auto& metrics = MasterMetricManager::instance();
        metrics.set_offload_evict_pending(
            static_cast<int64_t>(in_flight.bytes),
            static_cast<int64_t>(in_flight.objects));
        metrics.set_offload_evict_stalled_bytes(
            static_cast<int64_t>(in_flight.bytes - in_flight.live_bytes));
    }

    struct AsyncRound {
        AsyncEvictionTick tick = AsyncEvictionTick::kIdle;
        bool made_progress = false;
    };
    // Async: the pool-wide round, which the eviction thread runs in place
    // of the watermark check. Judged on usage less the memory whose copy is
    // in flight to an owner that is not stalled; skipped while no owner has
    // room (kNoRoom). While the copies landing right now cover a failed
    // allocation, the round only frees what is already on disk
    // (kWaitForLandings). Pacing and backoff are the coordinator's.
    AsyncRound RunAsyncRound() {
        const StorageUsage usage = service.segment_pool_.GetMemoryUsage();
        if (usage.capacity_bytes == 0) {
            return {};
        }
        auto& metrics = MasterMetricManager::instance();
        const InFlight in_flight = Survey();
        PublishGauges(in_flight);
        const double capacity = static_cast<double>(usage.capacity_bytes);
        const double used_ratio = usage.used_ratio();
        const double effective_ratio =
            static_cast<double>(
                usage.used_bytes -
                std::min<uint64_t>(in_flight.live_bytes, usage.used_bytes)) /
            capacity;
        const double high_watermark = service.eviction_high_watermark_ratio_;
        const bool allocation_failed =
            service.need_mem_eviction_.load(std::memory_order_relaxed) &&
            service.eviction_ratio_ > 0.0;
        // With force_evict, usage halfway from the watermark to full is
        // pressure too: the landings are not keeping up and the next puts
        // would fail.
        const bool watermark_pressure =
            async.force_evict && used_ratio > (1.0 + high_watermark) / 2;
        const bool pressure = allocation_failed || watermark_pressure;
        if (effective_ratio <= high_watermark && !pressure) {
            return {};
        }
        if (!pressure && !in_flight.any_owner_has_room) {
            metrics.inc_offload_evict_round_skipped("no_room");
            return {.tick = AsyncEvictionTick::kNoRoom};
        }
        // The copies landing right now free at least a round's worth once
        // they land; a round now would only queue more for the same stores.
        // A store that has gone quiet for max_landing_wait is not waited on,
        // so a stuck one holds the pool back for at most that long.
        const bool wait = pressure && !async.force_evict &&
                          static_cast<double>(in_flight.landing_bytes) >=
                              service.eviction_ratio_ * capacity;
        const double target =
            std::max(service.eviction_ratio_, effective_ratio - high_watermark +
                                                  service.eviction_ratio_);
        const double lowerbound =
            std::max(target * 0.5, effective_ratio - high_watermark);
        LOG(INFO) << "[EVICT-TRIGGER] memory_ratio=" << used_ratio
                  << " effective_ratio=" << effective_ratio
                  << " offload_pending_bytes=" << in_flight.live_bytes
                  << " high_watermark=" << high_watermark
                  << " need_mem_eviction=" << allocation_failed
                  << " pressure=" << pressure << " wait_for_landings=" << wait
                  << " eviction_ratio=" << service.eviction_ratio_;
        const BatchEvictResult result =
            service.BatchEvict(target, lowerbound, watermark_pressure,
                               /*queue_offloads=*/!wait);
        LOG(INFO) << "[EVICT-DONE] BatchEvict execution completed.";
        if (wait) {
            // The next failed allocation raises the flag again.
            service.need_mem_eviction_.store(false, std::memory_order_relaxed);
            metrics.inc_offload_evict_round_skipped("wait_for_landings");
            metrics.inc_offload_evict_waited_for_frees();
            return {.tick = AsyncEvictionTick::kWaitForLandings,
                    .made_progress = result.made_progress};
        }
        return {.tick = AsyncEvictionTick::kRan,
                .made_progress = result.made_progress};
    }

    // Async: frees the memory of the object `accessor` holds, whose copy
    // eviction queued at `evict_queued_at` has just landed, unless it was
    // read, pinned or taken meanwhile. Returns the replicas taken, to be
    // freed once the key is let go.
    std::vector<Replica> FreeLandedOffloadSource(
        MetadataAccessorRW& accessor,
        std::chrono::system_clock::time_point evict_queued_at) {
        ObjectMetadata& metadata = accessor.Get();
        // A refused registration landed nothing, and an object with no
        // memory left has nothing to free.
        if (!metadata.HasReplica([](const Replica& replica) {
                return replica.is_local_disk_replica() &&
                       replica.is_completed();
            }) ||
            !metadata.HasReplica(&Replica::fn_is_memory_replica)) {
            return {};
        }
        auto& metrics = MasterMetricManager::instance();
        // Not const: ObjectMetadata::IsLeaseExpired takes it by reference.
        auto now = std::chrono::system_clock::now();
        // The lease ran out when eviction queued the object, and the store's
        // own read of the source takes none; a lease now means a reader came
        // back.
        if (metadata.IsHardPinned()) {
            metrics.inc_offload_evict_kept("pinned");
            return {};
        }
        if (!metadata.IsLeaseExpired(now)) {
            metrics.inc_offload_evict_kept("read_again");
            metrics.inc_offload_evict_lease_wait();
            return {};
        }
        auto plan = policy.Decide(
            eviction::Candidate{accessor.View(), now, /*fallback=*/false});
        if (!plan) {
            metrics.inc_offload_evict_kept(
                plan.error() == eviction::SkipReason::kNothingToRelease
                    ? "busy"
                    : "pinned");
            return {};
        }
        auto effect = immediate.Apply(accessor.Ns(), accessor.Guard(), *plan,
                                      eviction::Report{});
        if (!effect) {
            return {};
        }
        metrics.inc_offload_evict_freed(
            static_cast<int64_t>(effect->released_bytes));
        metrics.observe_offload_evict_free_latency(
            MicrosSince(evict_queued_at));
        return std::move(effect->detached);
    }

    MasterService& service;
    const AsyncOffload async;
    Policy policy;
    Policy dfs_policy;
    ImmediateReclaimer immediate;
    OpLogReclaimer oplog;
    OffloadQueue offload_queue;
    eviction::OffloadingReclaimer offloading;
    eviction::MetricsObserver metrics;
    eviction::LogObserver log;
    // Last, so everything it refers to is built first.
    eviction::Evictor evictor;
    eviction::EvictionCoordinator coordinator;
};

namespace {

RegionDriverRegistry CreateMasterRegionDrivers(
    const MasterServiceConfig& config) {
    RegionDriverConfig driver_config;
    driver_config.memory_allocator = config.memory_allocator;
    if (config.enable_cxl) {
        driver_config.cxl =
            CxlRegionDriverConfig{config.cxl_path, config.cxl_size};
    }
#ifdef USE_NOF
    driver_config.enable_nof = true;
#endif
    auto drivers = CreateRegionDrivers(driver_config);
    LOG_IF(FATAL, !drivers) << "Failed to initialize region drivers: "
                            << static_cast<int>(drivers.error());
    if (config.enable_cxl) {
        VLOG(1) << "action=start_cxl_global_allocator";
    }
    return std::move(*drivers);
}

}  // namespace

MasterService::MasterService() : MasterService(MasterServiceConfig()) {}

MasterService::MasterService(const MasterServiceConfig& config)
    : kv_event_publisher_(BuildKvEventConfig(config)),
      weight_manager_(weight_backend_,
                      config.weight_migration_max_members_per_round,
                      config.weight_migration_max_bytes_per_round),
      graceful_unmount_deadlines_(
          graceful_unmount_scheduler_,
          [this](const GracefulUnmountRecord& record) {
              auto result = this->CompleteGracefulUnmount(
                  record.segment_id, record.client_id, record.generation);
              if (!result.has_value()) {
                  LOG(WARNING)
                      << "Failed to complete graceful unmount, segment_id="
                      << record.segment_id << ", client_id=" << record.client_id
                      << ", generation=" << record.generation
                      << ", error=" << toString(result.error());
              }
          }),
      enable_async_segment_cleanup_(!config.enable_ha && !config.enable_cxl),
      default_kv_lease_ttl_(config.default_kv_lease_ttl),
      default_kv_soft_pin_ttl_(config.default_kv_soft_pin_ttl),
      max_kv_soft_pin_ttl_(config.max_kv_soft_pin_ttl),
      weight_reconciliation_interval_(
          std::chrono::milliseconds(config.weight_reconciliation_interval_ms)),
      allow_evict_soft_pinned_objects_(config.allow_evict_soft_pinned_objects),
      kv_cache_kind_policy_(
          ParseKVCacheKindPolicyOrDie(config.kv_cache_kind_evict)),
      eviction_ratio_(config.eviction_ratio),
      eviction_high_watermark_ratio_(config.eviction_high_watermark_ratio),
      nof_eviction_ratio_(config.nof_eviction_ratio),
      nof_eviction_high_watermark_ratio_(
          config.nof_eviction_high_watermark_ratio),
      eviction_age_ms_per_prefix_token_(
          config.eviction_age_ms_per_prefix_token),
      view_version_(config.view_version),
      client_sessions_(std::chrono::seconds(config.client_active_ttl_sec),
                       std::chrono::seconds(config.client_suspicion_ttl_sec),
                       [this] { return IsStarted(); }),
      nof_heartbeat_interval_sec_(
          std::chrono::seconds(config.nof_heartbeat_interval_sec)),
      nof_heartbeat_probe_timeout_ms_(
          std::chrono::milliseconds(config.nof_heartbeat_probe_timeout_ms)),
      nof_heartbeat_failures_threshold_(
          config.nof_heartbeat_failures_threshold),
      enable_ha_(config.enable_ha),
      dynamic_replication_(config.dynamic_replication_mode,
                           config.dynamic_replication_heat_window_seconds,
                           config.dynamic_replication_admission_qps_threshold,
                           config.dynamic_replication_max_memory_replicas),
      enable_oplog_(config.enable_ha && config.enable_oplog &&
                    ha::HaBackendSupportsOpLog(config.ha_backend_type)),
      enable_oplog_snapshot_(enable_oplog_ && config.enable_oplog_snapshot),
      oplog_prune_chunk_batch_count_(config.oplog_prune_chunk_batch_count),
      oplog_prune_max_batches_per_second_(
          config.oplog_prune_max_batches_per_second),
      weight_management_mutations_enabled_(
          !enable_oplog_ ||
          config.weight_management_oplog_capability_confirmed),
      weight_lineage_mutations_enabled_(
          weight_management_mutations_enabled_ &&
          (!enable_oplog_ || config.weight_lineage_oplog_capability_confirmed)),
      restore_repair_durable_timeout_ms_(
          config.restore_repair_durable_timeout_ms),
      cluster_id_(config.cluster_id),
      root_fs_dir_(config.root_fs_dir),
      enable_disk_eviction_(config.enable_disk_eviction),
      quota_bytes_(config.quota_bytes),
      enable_multi_tenants_(config.enable_multi_tenants),
      offload_config_(config.offload_config),
      segment_pool_(CreateMasterRegionDrivers(config)),
      local_ssd_task_dispatcher_(config.offload_config.enable_offload &&
                                 config.offload_config.offload_ordered_buckets),
      memory_allocator_type_(config.memory_allocator),
      allocation_strategy_type_(config.enable_cxl
                                    ? AllocationStrategyType::CXL
                                    : config.allocation_strategy_type),
      put_start_discard_timeout_sec_(config.put_start_discard_timeout_sec),
      put_start_release_timeout_sec_(config.put_start_release_timeout_sec),
      task_manager_(config.task_manager_config),
      drain_job_deadlines_(periodic_scheduler_,
                           [this](const std::weak_ptr<DrainJob>& job) {
                               HandleDrainJobTimeout(job);
                           }),
      ha_journal_(HaJournalConfig{
          .enabled = enable_oplog_,
          .multi_tenant = config.enable_multi_tenants,
          .cluster_id = config.cluster_id,
          .max_entries_per_batch = config.oplog_batch_max_entries,
          .view_version = config.view_version,
          .ha_backend_type = config.ha_backend_type,
          .ha_backend_connstring = config.ha_backend_connstring,
          .ha_redis_expected_replicas_per_shard =
              config.ha_redis_expected_replicas_per_shard,
      }),
      client_offboarding_worker_(client_sessions_,
                                 [this](ClientOffboardingJob& job) {
                                     return ProcessClientOffboardingJob(job);
                                 }) {
    if (default_kv_soft_pin_ttl_ > max_kv_soft_pin_ttl_) {
        LOG(ERROR) << "Invalid soft-pin TTL configuration: default="
                   << default_kv_soft_pin_ttl_
                   << ", max=" << max_kv_soft_pin_ttl_;
        throw std::invalid_argument("Invalid soft-pin TTL configuration");
    }

    if (config.weight_import_idle_timeout_ms == 0) {
        throw std::invalid_argument(
            "weight_import_idle_timeout_ms must be positive");
    }
    if (config.weight_reconciliation_interval_ms == 0) {
        throw std::invalid_argument(
            "weight_reconciliation_interval_ms must be positive");
    }
    if (config.weight_reconciliation_interval_ms >
        static_cast<uint64_t>(std::chrono::milliseconds::max().count())) {
        throw std::invalid_argument(
            "weight_reconciliation_interval_ms is too large");
    }
    weight_manager_.SetImportIdleTimeoutMs(
        config.weight_import_idle_timeout_ms);

    // Initialize the HTTP metadata key prefix from its component-owned
    // startup configuration.
    http_metadata_prefix_ =
        MasterMetadataConfig::FromEnvironment().HttpMetadataPrefix();
    if (allocation_strategy_type_ == AllocationStrategyType::LOCAL_FIRST) {
        LOG(INFO) << "Local-first allocation strategy enabled";
    }

    if (eviction_ratio_ < 0.0 || eviction_ratio_ > 1.0) {
        LOG(ERROR) << "Eviction ratio must be between 0.0 and 1.0, "
                   << "current value: " << eviction_ratio_;
        throw std::invalid_argument("Invalid eviction ratio");
    }
    if (eviction_high_watermark_ratio_ < 0.0 ||
        eviction_high_watermark_ratio_ > 1.0) {
        LOG(ERROR)
            << "Eviction high watermark ratio must be between 0.0 and 1.0, "
            << "current value: " << eviction_high_watermark_ratio_;
        throw std::invalid_argument("Invalid eviction high watermark ratio");
    }
    if (config.tenant_eviction_high_watermark_ratio < 0.0 ||
        config.tenant_eviction_high_watermark_ratio > 1.0) {
        LOG(ERROR) << "Tenant eviction high watermark ratio must be between "
                      "0.0 and 1.0, current value: "
                   << config.tenant_eviction_high_watermark_ratio;
        throw std::invalid_argument(
            "Invalid tenant eviction high watermark ratio");
    }
    if (!(eviction_age_ms_per_prefix_token_ >= 0.0) ||
        !std::isfinite(eviction_age_ms_per_prefix_token_)) {
        LOG(ERROR) << "Eviction age per prefix token must be finite and "
                   << "non-negative, "
                   << "current value: " << eviction_age_ms_per_prefix_token_;
        throw std::invalid_argument("Invalid eviction age per prefix token");
    }
    if (config.eviction_worker_threads > MAX_EVICTION_WORKER_THREADS) {
        LOG(ERROR) << "Eviction worker threads must be between 0 and "
                   << MAX_EVICTION_WORKER_THREADS
                   << ", current value: " << config.eviction_worker_threads;
        throw std::invalid_argument("Invalid eviction worker threads");
    }
    // Multi-tenancy is the namespace policy every namespace is created under,
    // so it is in place before the first one is.
    if (enable_multi_tenants_) {
        tenant_quota_policy_ = std::make_unique<TenantQuotaPolicy>(
            [this] { return segment_pool_.AllocatableMemoryBytes(); },
            TenantQuotaPolicy::Options{
                .eviction_high_watermark_ratio =
                    config.tenant_eviction_high_watermark_ratio,
                .eviction_ratio = eviction_ratio_});
        tenant_quota_policy_->OpenPolicyStoreOrThrow(
            config.tenant_quota_connector_type,
            config.tenant_quota_connector_uri, cluster_id_);
    }

    // Validate offload tuning knobs here (not only via gflags validator),
    // because values loaded from a configuration file bypass the gflags
    // validator chain.
    offload_config_.Validate();

    if (put_start_release_timeout_sec_ <= put_start_discard_timeout_sec_) {
        LOG(ERROR) << "put_start_release_timeout="
                   << put_start_release_timeout_sec_.count()
                   << " must be larger than put_start_discard_timeout_sec="
                   << put_start_discard_timeout_sec_.count();
        throw std::invalid_argument(
            "put_start_release_timeout must be larger than "
            "put_start_discard_timeout_sec");
    }

#ifdef USE_NOF
    if (nof_heartbeat_interval_sec_.count() <= 0) {
        LOG(ERROR) << "nof_heartbeat_interval_sec must be positive, current "
                   << nof_heartbeat_interval_sec_.count();
        throw std::invalid_argument("Invalid nof heartbeat interval");
    }
    if (nof_heartbeat_probe_timeout_ms_.count() <= 0) {
        LOG(ERROR) << "nof_heartbeat_probe_timeout_ms must be positive, "
                   << "current " << nof_heartbeat_probe_timeout_ms_.count();
        throw std::invalid_argument("Invalid nof heartbeat probe timeout");
    }
    if (nof_heartbeat_failures_threshold_ == 0) {
        LOG(ERROR) << "nof_heartbeat_failures_threshold must be positive";
        throw std::invalid_argument("Invalid nof heartbeat failure threshold");
    }

    nof_probe_fn_ = &DefaultProbeNofSegment;
#endif

    // Offload-on-evict: defer LOCAL_DISK offload to eviction time
    const bool offload_on_evict = offload_config_.ShouldOffloadOnEvict();
    if (offload_on_evict) {
        LOG(INFO) << "Offload-on-evict mode enabled: DRAM offload to "
                     "LOCAL_DISK will occur at eviction time instead of "
                     "PutEnd";
        if (offload_config_.offload_force_evict) {
            LOG(INFO) << "Force-evict enabled: objects exceeding offload "
                         "cap will be evicted without disk offload";
        }
    }
    MemoryEviction::AsyncOffload async_offload;
    if (offload_config_.offload_on_evict_async) {
        const double room =
            static_cast<double>(offload_config_.offloading_queue_limit) *
            offload_config_.offload_cap_ratio;
        async_offload.owner_room =
            room >= 1.0 ? static_cast<size_t>(room) : size_t{0};
        if (!offload_on_evict || enable_oplog_) {
            LOG(WARNING) << "offload_on_evict_async is set but ignored: "
                            "it needs --enable_offload=true, "
                            "--offload_on_evict=true and no OpLog "
                            "(enable_offload="
                         << offload_config_.enable_offload
                         << ", offload_on_evict="
                         << offload_config_.offload_on_evict
                         << ", oplog=" << enable_oplog_
                         << "); offload stays as configured";
        } else if (async_offload.owner_room == 0 ||
                   offload_config_.offload_on_evict_stall_ms == 0) {
            LOG(ERROR) << "offload_on_evict_async is set but ignored: it "
                          "needs offloading_queue_limit x offload_cap_ratio "
                          "of at least 1 and offload_on_evict_stall_ms above "
                          "0 (offloading_queue_limit="
                       << offload_config_.offloading_queue_limit
                       << ", offload_cap_ratio="
                       << offload_config_.offload_cap_ratio
                       << ", offload_on_evict_stall_ms="
                       << offload_config_.offload_on_evict_stall_ms
                       << "); offload-on-evict stays synchronous";
        } else {
            async_offload.enabled = true;
            async_offload.force_evict = offload_config_.offload_force_evict;
            async_offload.stall_window = std::chrono::milliseconds(
                offload_config_.offload_on_evict_stall_ms);
            async_offload.backoff = std::chrono::milliseconds(
                offload_config_.offload_on_evict_backoff_ms);
            async_offload.max_landing_wait =
                std::min<std::chrono::milliseconds>(
                    std::max<std::chrono::milliseconds>(
                        5 * async_offload.backoff, std::chrono::seconds(1)),
                    async_offload.stall_window);
            offload_async_ = true;
            LOG(INFO) << "offload_on_evict_async: eviction queues up to "
                      << async_offload.owner_room
                      << " offloads in flight per owner, counts them toward "
                         "its goal and frees their memory as they land; "
                      << (async_offload.force_evict
                              ? "force_evict drops what it cannot queue only "
                                "after a failed allocation or above usage "
                                "(1 + eviction_high_watermark_ratio) / 2"
                              : "force_evict off: nothing is dropped")
                      << ", backoff_ms=" << async_offload.backoff.count()
                      << ", stall_ms=" << async_offload.stall_window.count();
        }
    }
    if (local_ssd_task_dispatcher_.ordered_offloads()) {
        LOG(INFO) << "offload_ordered_buckets: offload tasks are handed to "
                     "the clients in enqueue order";
    }
    // With offload-on-evict and offload_force_evict, a round that has queued
    // offload_cap_ratio of the offloading queue limit lets the rest of the
    // memory it takes go without an offload.
    memory_eviction_ = std::make_unique<MemoryEviction>(
        *this,
        MemoryEviction::Settings{
            .worker_threads = config.eviction_worker_threads,
            .through_oplog = enable_oplog_,
            .allow_evict_soft_pinned = allow_evict_soft_pinned_objects_,
            .offload_on_evict = offload_on_evict,
            .offload = {.cap = offload_config_.OffloadCap(),
                        .force_evict = offload_config_.offload_force_evict,
                        .async = offload_async_},
            .async = async_offload});
    direct_ssd_mode_ = config.direct_ssd_mode &&
                       offload_config_.enable_offload && !enable_oplog_ &&
                       root_fs_dir_.empty();
    if (config.direct_ssd_mode && !direct_ssd_mode_) {
        LOG(WARNING) << "direct_ssd_mode=true ignored ("
                     << (!offload_config_.enable_offload
                             ? "enable_offload=false"
                             : (!root_fs_dir_.empty()
                                    ? "root_fs_dir/use_disk_replica is enabled"
                                    : "enable_oplog=true is not yet supported"))
                     << ")";
    } else if (direct_ssd_mode_) {
        LOG(INFO) << "Direct-SSD mode enabled";
    }
    // Promotion-on-hit: when Get observes a LOCAL_DISK-only key, queue an
    // async copy back to MEMORY. Only meaningful when offload is enabled
    // (otherwise no LOCAL_DISK replicas exist in the first place).
    promotion_on_hit_ =
        offload_config_.enable_offload && config.promotion_on_hit;
    promotion_admission_threshold_ = config.promotion_admission_threshold;
    promotion_queue_limit_ = config.promotion_queue_limit;
    promotion_max_per_heartbeat_ = config.promotion_max_per_heartbeat;
    // Clamp to >=1: 0 would make PromotionObjectHeartbeat return an empty
    // batch every call, silently disabling promotion delivery.
    if (promotion_max_per_heartbeat_ == 0) {
        promotion_max_per_heartbeat_ = 1;
    }
    // Defense-in-depth clamp: master.cpp clamps threshold into [1, 255]
    // at flag-parse time, but direct MasterServiceConfig construction
    // (tests, embedded users) bypasses that. Without the clamp here,
    // threshold=0 would silently bypass the frequency gate entirely
    // (freq < 0 is never true for uint8_t).
    if (promotion_admission_threshold_ == 0) {
        promotion_admission_threshold_ = 1;
    } else if (promotion_admission_threshold_ > 255) {
        promotion_admission_threshold_ = 255;
    }
    if (config.promotion_on_hit && !offload_config_.enable_offload) {
        LOG(WARNING) << "promotion_on_hit=true was requested but "
                     << "enable_offload=false; promotion is silently "
                     << "disabled because it requires offload to produce "
                     << "LOCAL_DISK replicas. Set enable_offload=true to "
                     << "use this feature.";
    }
    if (promotion_on_hit_) {
        promotion_sketch_ = std::make_unique<CountMinSketch>();
        LOG(INFO) << "Promotion-on-hit mode enabled: LOCAL_DISK-only Gets "
                     "will queue async promotion to MEMORY (threshold="
                  << promotion_admission_threshold_
                  << ", queue_limit=" << promotion_queue_limit_
                  << ", max_per_heartbeat=" << promotion_max_per_heartbeat_
                  << ")";
    }

    InitDfsAllocatorFromEnvironment(config);

    // Fence the producer during construction. Only a durable repair or
    // explicit startup needs the journal threads.
    if (ErrorCode err = ha_journal_.Prepare(); err != ErrorCode::OK) {
        throw std::runtime_error(
            fmt::format("failed to create HA batch-record OpLog writer: {}",
                        toString(err)));
    }

    // Create timers disabled during construction (no threads spawned until
    // Start()). TimerScheduler::RequestStop() cancels pending timers and blocks
    // re-arming from in-flight callbacks without needing per-timer stop flags.
    replica_cleanup_timer_ = replica_cleanup_scheduler_.CreateTimer([this]() {
        if (IsStarted()) {
            ClearInvalidHandles();
        }
    });

#ifdef USE_NOF
    nof_heartbeat_timer_ = nof_heartbeat_scheduler_.CreateTimer(
        [this](TimerScheduler::Timer& self) {
            self.Enable(RunNofHeartbeatTick());
        });
#endif

    job_dispatch_timer_ =
        periodic_scheduler_.CreateTimer([this](TimerScheduler::Timer& self) {
            RunJobDispatchTick();
            self.Enable(std::chrono::milliseconds(kJobDispatchThreadSleepMs));
        });

    task_cleanup_timer_ =
        periodic_scheduler_.CreateTimer([this](TimerScheduler::Timer& self) {
            RunTaskCleanupTick();
            self.Enable(std::chrono::milliseconds(kTaskCleanupThreadSleepMs));
        });

    weight_reconciliation_timer_ = weight_reconciliation_scheduler_.CreateTimer(
        [this](TimerScheduler::Timer& self) {
            RunWeightReconciliationTick();
            self.Enable(weight_reconciliation_interval_);
        });

    if (!root_fs_dir_.empty()) {
        use_disk_replica_ = true;
        if (config.global_file_segment_size ==
            std::numeric_limits<int64_t>::max()) {
            MasterMetricManager::instance().set_dfs_capacity_unlimited(true);
        } else {
            MasterMetricManager::instance().inc_total_file_capacity(
                config.global_file_segment_size);
        }
    }

    if (enable_oplog_) {
        piece_put_unsupported_reason_ =
            "HA OpLog mode is not supported by BatchPiecePutStart";
    } else if (use_disk_replica_) {
        piece_put_unsupported_reason_ =
            "disk replica mode (root_fs_dir) is not supported by "
            "BatchPiecePutStart";
    } else if (allocation_strategy_type_ == AllocationStrategyType::CXL) {
        piece_put_unsupported_reason_ =
            "CXL allocation mode is not supported by BatchPiecePutStart";
    }
}

tl::expected<int, ErrorCode> MasterService::GetDfsShardCount() const {
    return dfs_manager_.GetShardCount();
}

tl::expected<int, ErrorCode> MasterService::ExpandDfsShards(int shard_count) {
    return dfs_manager_.ExpandShards(shard_count);
}

StorageEvictionHost MasterService::MakeStorageEvictionHost() {
    return StorageEvictionHost{
        .namespaces = &namespaces_,
        .policy = &memory_eviction_->dfs_policy,
        .decide_dfs =
            [this](const metadata::ObjectView& object,
                   std::chrono::system_clock::time_point now, bool fallback) {
                const ObjectMetadata& metadata = object.metadata();
                if (metadata.IsGrouped() &&
                    weight_manager_.IsManagedGroup(metadata.group_id)) {
                    return DfsEvictionDecision::kReject;
                }
                if (IsSoftPinActive(object, now) &&
                    !allow_evict_soft_pinned_objects_) {
                    return DfsEvictionDecision::kReject;
                }
                const auto control = KindEvictControl(metadata);
                if (control == KVCacheEvictControl::PROTECT) {
                    return DfsEvictionDecision::kReject;
                }
                if (control == KVCacheEvictControl::DEFER && !fallback) {
                    return DfsEvictionDecision::kDefer;
                }
                return DfsEvictionDecision::kAccept;
            },
        .tear_down =
            [this](metadata::Namespace& ns, const route::WriteGuard& hold) {
                EraseMetadata(ns, hold, EraseMode::kFull);
            },
        .admits_workers = [this] { return IsStarted(); },
        .with_state_read_lock =
            [this](const std::function<void()>& fn) {
                std::shared_lock<std::shared_mutex> shared_lock(
                    master_state_mutex_);
                if (!IsStarted()) {
                    return false;
                }
                fn();
                return true;
            },
    };
}

void MasterService::ConfigureKvcsForTesting(
    std::unique_ptr<KvcsCapacityProvider> provider, bool eviction_enabled,
    double high_watermark, double low_watermark) {
    kvcs_manager_.ConfigureForTesting(
        std::move(provider), MakeStorageEvictionHost(),
        memory_eviction_->immediate, eviction_enabled, high_watermark,
        low_watermark, !enable_oplog_);
}

void MasterService::InitDfsAllocatorFromEnvironment(
    const MasterServiceConfig& config) {
    const auto dfs_config = DistributedStorageConfig::FromEnvironment();
    // KVCS is an object-storage backend and does not use the filesystem DFS
    // allocator, but it still enables the distributed-storage path.
    const bool enable_dfs =
        DfsEnablementConfig::FromEnvironment().enabled || dfs_config.UsesKvcs();
    if (!enable_dfs) return;

    const bool recovery_enabled = enable_oplog_;
    if (!dfs_config.Validate()) {
        LOG(ERROR) << "Invalid distributed storage config: {"
                   << dfs_config.FormatStr() << "}";
        if (recovery_enabled) {
            throw std::invalid_argument(
                "Invalid distributed storage config in recovery mode");
        }
        return;
    }
    if (!dfs_config.single_tenant) {
        LOG(ERROR) << "Currently, DFS backend is not supported in "
                      "multi-tenant mode";
        if (recovery_enabled) {
            throw std::invalid_argument(
                "Distributed storage recovery requires single-tenant mode");
        }
        return;
    }

    if (dfs_config.UsesKvcs()) {
        (void)kvcs_manager_.Init(dfs_config, MakeStorageEvictionHost(),
                                 memory_eviction_->immediate,
                                 /*allow_eviction=*/!enable_oplog_);
        return;
    }

    if (recovery_enabled) {
        LOG(ERROR) << "Filesystem DFS cannot be enabled with snapshot or oplog "
                      "recovery until allocator state restoration is supported";
        throw std::invalid_argument(
            "Filesystem DFS is incompatible with snapshot/oplog recovery");
    }

    (void)dfs_manager_.Init(dfs_config, MakeStorageEvictionHost());
}

namespace {

const char* LifecycleStateToString(MasterService::LifecycleState state) {
    switch (state) {
        case MasterService::LifecycleState::kInit:
            return "Init";
        case MasterService::LifecycleState::kRestoring:
            return "Restoring";
        case MasterService::LifecycleState::kRestoreFailed:
            return "RestoreFailed";
        case MasterService::LifecycleState::kRunning:
            return "Running";
        case MasterService::LifecycleState::kStopping:
            return "Stopping";
        case MasterService::LifecycleState::kStopped:
            return "Stopped";
    }
    return "Unknown";
}

}  // namespace

ErrorCode MasterService::Start(ErrorCode* kv_event_error) {
    if (kv_event_error != nullptr) {
        *kv_event_error = ErrorCode::OK;
    }
    std::lock_guard<std::mutex> lock(lifecycle_control_mutex_);
    const LifecycleState current = state_.load(std::memory_order_acquire);
    if (current == LifecycleState::kRunning) {
        return ErrorCode::OK;
    }
    if (current != LifecycleState::kInit) {
        LOG(ERROR) << "Start: refusing transition from "
                   << LifecycleStateToString(current);
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }

    struct StartRollback {
        MasterService* service;
        bool active{true};
        void Dismiss() noexcept { active = false; }
        ~StartRollback() {
            if (active) {
                service->StopWorkersAndPublisherLocked();
            }
        }
    } rollback{this};

    // Resolve KV publishing to active or disabled before launching workers
    // that can mutate KV state. On bind/config failure, log and keep serving
    // with publishing disabled, reporting the publisher error via
    // kv_event_error.
    const ErrorCode kv_err = kv_event_publisher_.Start();
    if (kv_err != ErrorCode::OK) {
        LOG(ERROR) << "Failed to start KV event publisher: " << toString(kv_err)
                   << "; continuing with KV event publishing disabled";
        if (kv_event_error != nullptr) {
            *kv_event_error = kv_err;
        }
    }

    try {
        // A restore with conflict repairs may already have started the
        // writer. Start is idempotent and runs before any other producer.
        if (const ErrorCode err = ha_journal_.Start(); err != ErrorCode::OK) {
            return err;
        }
        if (enable_oplog_snapshot_) {
            if (const ErrorCode err = ha_journal_.StartPruning(
                    oplog_prune_chunk_batch_count_,
                    oplog_prune_max_batches_per_second_);
                err != ErrorCode::OK) {
                LOG(ERROR) << "Failed to start batch OpLog pruning worker: "
                           << toString(err);
                return err;
            }
            LOG(INFO) << "Batch OpLog pruning worker started, chunk_batches="
                      << oplog_prune_chunk_batch_count_
                      << ", max_batches_per_second="
                      << oplog_prune_max_batches_per_second_;
        }

        // Start owned lifecycles before any raw std::thread so cleanup can
        // accept work before expiry can retire a session.
        client_offboarding_worker_.Start();
        client_sessions_.Start();
        VLOG(1) << "action=start_client_session_plane";
        kvcs_manager_.Start();
        dfs_manager_.Start();

        eviction_running_ = true;
        eviction_thread_ =
            std::thread(&MasterService::EvictionThreadFunc, this);
        VLOG(1) << "action=start_eviction_thread";

#ifdef USE_NOF
        nof_heartbeat_timer_->Enable();
        nof_heartbeat_scheduler_.Start();
        VLOG(1) << "action=start_nof_heartbeat_thread";
#endif

        // Start shared lightweight periodic timers (drain dispatch + task
        // cleanup).
        if (job_dispatch_timer_) {
            job_dispatch_timer_->Enable();
        }
        task_cleanup_timer_->Enable(
            std::chrono::milliseconds(kTaskCleanupThreadSleepMs));
        periodic_scheduler_.Start();
        VLOG(1) << "action=start_task_cleanup_thread";
        VLOG(1) << "action=start_job_dispatch_thread";

        weight_reconciliation_timer_->Enable(weight_reconciliation_interval_);
        weight_reconciliation_scheduler_.Start();

        StartReplicaCleanupWorker();

        if (!http_metadata_remote_url_.empty() &&
            !http_metadata_cleanup_thread_.joinable()) {
            http_metadata_cleanup_running_ = true;
            http_metadata_cleanup_thread_ = std::thread(
                &MasterService::HttpMetadataCleanupThreadFunc, this);
            LOG(INFO) << "HTTP metadata cleanup worker thread started";
        }

        dynamic_replication_.Start(
            [this](const TenantId& tenant_id, const std::string& key) {
                if (!IsStarted()) {
                    return;
                }
                std::shared_lock<std::shared_mutex> shared_lock(
                    master_state_mutex_);
                TrySubmitDynamicReplicaProposal(ObjectIdentity{tenant_id, key});
            });
    } catch (const std::exception& e) {
        LOG(ERROR) << "MasterService::Start failed launching workers: "
                   << e.what();
        return ErrorCode::INTERNAL_ERROR;
    } catch (...) {
        LOG(ERROR) << "MasterService::Start failed launching workers: unknown "
                      "exception";
        return ErrorCode::INTERNAL_ERROR;
    }

    // A concurrent RequestStop permanently closes admission. Never expose
    // even a transient running state after that signal.
    LifecycleState expected = LifecycleState::kInit;
    if (!state_.compare_exchange_strong(expected, LifecycleState::kRunning,
                                        std::memory_order_acq_rel,
                                        std::memory_order_acquire)) {
        LOG(WARNING) << "Start: stop requested concurrently during worker "
                        "startup; rolling back";
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }

    rollback.Dismiss();
    if (memory_eviction_) {
        memory_eviction_->coordinator.NotifyMemoryHighWatermark();
    }
    LOG(INFO) << "Master lifecycle -> Running";
    return ErrorCode::OK;
}

void MasterService::RequestStop(StopMode mode) {
    LifecycleState current = state_.load(std::memory_order_acquire);
    while (current != LifecycleState::kStopping &&
           current != LifecycleState::kStopped &&
           !state_.compare_exchange_weak(current, LifecycleState::kStopping,
                                         std::memory_order_acq_rel,
                                         std::memory_order_acquire)) {
    }

    ha_journal_.RequestStop(/*graceful_drain=*/mode ==
                            StopMode::kGracefulDrain);

    periodic_scheduler_.RequestStop();
    graceful_unmount_scheduler_.RequestStop();
    replica_cleanup_scheduler_.RequestStop();
    weight_reconciliation_scheduler_.RequestStop();
#ifdef USE_NOF
    nof_heartbeat_scheduler_.RequestStop();
#endif

    client_sessions_.RequestStop();
    dynamic_replication_.RequestStop();
    dfs_manager_.RequestStop();
    kvcs_manager_.RequestStop();
    eviction_running_ = false;
    if (memory_eviction_) {
        memory_eviction_->coordinator.Stop();
    }
    {
        std::lock_guard<std::mutex> lk(http_metadata_cleanup_mutex_);
        http_metadata_cleanup_running_ = false;
        http_metadata_cleanup_queue_.clear();
    }
    http_metadata_cleanup_cv_.notify_all();
}

void MasterService::Stop() {
    std::lock_guard<std::mutex> lock(lifecycle_control_mutex_);
    if (state_.load(std::memory_order_acquire) == LifecycleState::kStopped) {
        return;
    }
    StopWorkersAndPublisherLocked();
}

void MasterService::StopWorkersAndPublisherLocked() {
    // Stage 1: Signal producers without joining them. The runtime closes
    // ingress and issues the same signal before it drains in-flight RPCs.
    RequestStop(StopMode::kImmediate);

    // Stage 2: Stop the batch OpLog pruner and writer FIRST while namespaces
    // and kv_event_publisher_ remain alive. Stopping the writer rejects new
    // appends, wakes/fails any pending AwaitDurable waiters (unblocking weight
    // reconciliation), and drains durable callbacks.
    ha_journal_.Stop();

    // Stage 3: Close retirement publication after the last expiry pass.
    // Keep the offboarding consumer alive until publication is closed.
    client_sessions_.Stop();
    dfs_manager_.Stop();
    kvcs_manager_.Stop();
    periodic_scheduler_.Stop();
    graceful_unmount_scheduler_.Stop();
    StopReplicaCleanupWorker();

    if (eviction_thread_.joinable()) {
        eviction_thread_.join();
    }
#ifdef USE_NOF
    nof_heartbeat_scheduler_.Stop();
#endif
    weight_reconciliation_scheduler_.Stop();
    dynamic_replication_.Stop();

    client_offboarding_worker_.Stop();

    // Stage 4: Join async sinks after all producers have exited while
    // namespaces remain alive.
    StopHttpMetadataCleanupLocked();
    kv_event_publisher_.Stop();
    client_sessions_.Reset();

    state_.store(LifecycleState::kStopped, std::memory_order_release);
}

MasterService::~MasterService() {
    Stop();

    // Segments still mounted here never went through CommitUnmountSegment;
    // release their capacity contribution so the process-lifetime
    // MasterMetricManager stays consistent when the next leadership term
    // constructs a fresh MasterService and the clients remount.
    segment_pool_.ReleaseCapacityMetrics();
}

void MasterService::SetBatchOpLogTerminalCallback(
    OrderedOpLogWriter::TerminalCallback callback) {
    ha_journal_.SetTerminalCallback(std::move(callback));
}

TieredStorageUsageSnapshot MasterService::GetStorageUsageSnapshot() const {
    TieredStorageUsageSnapshot snapshot;
    {
        // Keep master_state_mutex_ ordered before segment_mutex_ and hold it
        // across the snapshot so a concurrent restore cannot swap the standby
        // accounting between the mount snapshot and the merge below.
        std::shared_lock<std::shared_mutex> state_lock(master_state_mutex_);
        snapshot.memory = segment_pool_.GetMemoryUsageSnapshot();
        // Standby-restored memory is not mounted yet, so it has no allocator
        // in the segment pool. Account for it from the restore bookkeeping
        // until ReMountSegment folds it into the mounted allocators.
        orphaned_segments_.ForEachChargedSegment(
            [&](const std::string& segment, uint64_t bytes) {
                const auto used = static_cast<size_t>(bytes);
                snapshot.memory.used_bytes += used;
                snapshot.memory.segments[segment].used_bytes += used;
            });
    }
    snapshot.nof = segment_pool_.GetNoFUsageSnapshot();
    snapshot.dfs = kvcs_manager_.IsEnabled() ? kvcs_manager_.Usage()
                                             : dfs_manager_.Usage();
    return snapshot;
}

auto MasterService::MountSegment(const Segment& segment, const UUID& client_id)
    -> tl::expected<void, ErrorCode> {
    // Reject writer backpressure before installing a segment. Otherwise the
    // primary can report success for a mount that standby replay never sees.
    std::optional<HaJournal::Reservation> reservation;
    std::optional<OpLogEntry> entry;
    if (ha_journal_.IsActive()) {
        // A reservation guarantees capacity, not entry validity. Validate the
        // exact record before installing state that an idempotent retry skips.
        auto prepared =
            BuildSegmentMountOpLogEntry(segment, segment.te_endpoint);
        if (!prepared) return tl::make_unexpected(prepared.error());
        entry.emplace(std::move(*prepared));
        auto reserved = ReserveBatchOpLogSlot();
        if (!reserved) return tl::make_unexpected(reserved.error());
        reservation.emplace(std::move(reserved.value()));
    }
    ErrorCode mount_result = ErrorCode::INTERNAL_ERROR;
    {
        auto registration = client_sessions_.BeginRegistration(client_id);
        if (!registration) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        {
            std::shared_lock<std::shared_mutex> snapshot_lock(
                master_state_mutex_);
            auto segment_access = segment_pool_.AcquireWriteAccess();
            LOG(INFO) << "client_id=" << client_id
                      << ", action=mount_segment, segment_name="
                      << segment.name;
            mount_result =
                segment_access.MountSegment(segment, registration->Session());
        }
        if (mount_result != ErrorCode::OK &&
            mount_result != ErrorCode::SEGMENT_ALREADY_EXISTS) {
            return tl::make_unexpected(mount_result);
        }
        if (mount_result == ErrorCode::OK) {
            registration->UpdateHostId(segment.host_id);
        }
        registration->Commit();
    }

    if (mount_result == ErrorCode::OK && reservation) {
        auto persisted = PersistSegmentOpForHA("MountSegment",
                                               std::move(*reservation), *entry);
        if (!persisted) return persisted;
    }
    if (mount_result == ErrorCode::OK) {
        NotifyPolicyCapacityChanged();
    }
    return {};
}

auto MasterService::MountNoFSegment(const NoFSegment& segment,
                                    const UUID& client_id)
    -> tl::expected<void, ErrorCode> {
#ifndef USE_NOF
    LOG(ERROR) << "client_id=" << client_id << ", segment_name=" << segment.name
               << ", error=nof_pool_disabled";
    return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
#else
    auto nof_segment_access = segment_pool_.AcquireWriteAccess();

    LOG(INFO) << "NoF segment mount: "
              << "client_id=" << client_id
              << ", action=mount_segment, segment_name=" << segment.name;

    auto err = nof_segment_access.MountNoFSegment(segment, client_id);
    if (err == ErrorCode::SEGMENT_ALREADY_EXISTS) {
        // Return OK because this is an idempotent operation
        return {};
    } else if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }
    return {};
#endif
}

ErrorCode MasterService::ImportRemountAllocator(
    RemountSegmentPlan& plan, BufferAllocatorType allocator_type) {
    if (plan.descriptors.empty()) {
        return ErrorCode::OK;
    }
    const RegionResourceSpec spec{plan.segment.id,
                                  plan.segment.name,
                                  plan.segment.base,
                                  plan.segment.size,
                                  plan.segment.te_endpoint,
                                  plan.segment.protocol,
                                  nullptr,
                                  std::nullopt};
    auto allocations = BuildRegionLiveAllocations(spec, plan.descriptors);
    if (!allocations) {
        return allocations.error();
    }
    auto imported = ImportBufferAllocator(
        allocator_type, plan.segment.name, plan.segment.base, plan.segment.size,
        plan.segment.te_endpoint, plan.segment.protocol, *allocations);
    if (!imported) {
        return imported.error();
    }
    if (imported->buffers.size() != plan.targets.size() ||
        std::any_of(imported->buffers.begin(), imported->buffers.end(),
                    [](const auto& buffer) { return !buffer; })) {
        return ErrorCode::INTERNAL_ERROR;
    }
    plan.restored_allocator = std::move(imported->allocator);
    plan.buffers = std::move(imported->buffers);
    return ErrorCode::OK;
}

tl::expected<MasterService::RemountPrepareStatus, ErrorCode>
MasterService::PrepareRemountPlans(const std::vector<Segment>& segments,
                                   const UUID& client_id,
                                   ClientSessionRegistry::Registration& remount,
                                   std::vector<RemountSegmentPlan>& plans) {
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    std::unordered_map<const OrphanedSegment*, std::vector<size_t>>
        orphan_groups;
    {
        auto segment_access = segment_pool_.AcquireWriteAccess();
        for (const auto& segment : segments) {
            auto standby_err = orphaned_segments_.Validate(segment);
            if (standby_err != ErrorCode::OK) {
                return tl::make_unexpected(standby_err);
            }
            auto seg_err =
                segment_access.ValidateRemountSegment(segment, client_id);
            if (seg_err != ErrorCode::OK) {
                return tl::make_unexpected(seg_err);
            }
        }
        if (!remount.NeedsRemount()) {
            LOG(WARNING) << "client_id=" << client_id
                         << ", warn=client_already_remounted";
            remount.Commit();
            return RemountPrepareStatus::kAlreadyRemounted;
        }

        plans.reserve(segments.size());
        for (size_t i = 0; i < segments.size(); ++i) {
            RemountSegmentPlan plan;
            if (const auto* mounted =
                    segment_access.Catalog().Find(segments[i].id)) {
                plan.segment = mounted->segment;
                plan.old_allocator =
                    segment_access.GetAllocator(segments[i].id);
            } else {
                plan.segment = segments[i];
            }
            if (const auto* orphan = orphaned_segments_.Find(plan.segment)) {
                // Re-adopting an orphan mounts its imported allocator directly;
                // replacing an already-mounted live allocator would risk
                // dropping concurrent allocations made against it.
                if (plan.old_allocator != nullptr) {
                    LOG(ERROR) << "segment_name=" << plan.segment.name
                               << ", error=orphan_segment_already_mounted";
                    return tl::make_unexpected(
                        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
                }
                plan.expects_orphan = true;
                orphan_groups[orphan].push_back(i);
            }
            plans.push_back(std::move(plan));
        }

        // Fast path: no segment re-adopts a standby orphan, so mount directly
        // under shared master_state_mutex_ without ever taking unique_lock.
        if (orphan_groups.empty()) {
            std::vector<SegmentPool::WriteAccess::RemountSegmentSpec> specs;
            specs.reserve(segments.size());
            for (const auto& segment : segments) {
                specs.push_back({&segment, nullptr, nullptr});
            }
            auto err =
                segment_access.ApplyRemountSegments(specs, remount.Session());
            if (err != ErrorCode::OK) {
                return tl::make_unexpected(err);
            }
            remount.Commit();
            return RemountPrepareStatus::kCommittedFastPath;
        }
    }

    // Collect surviving descriptors from each matched orphan's per-tenant
    // index using read-only key guards (no WriteGuard / observer side effects).
    for (const auto& [orphan, plan_indices] : orphan_groups) {
        for (const auto& [tenant_id, replicas] : orphan->replicas_by_tenant) {
            const metadata::Namespace* ns = namespaces_.Lookup(tenant_id);
            if (ns == nullptr) {
                continue;
            }
            for (const auto& restored : replicas) {
                auto guard = ns->objects.Read(restored.object);
                if (!guard || !guard->has_object()) {
                    continue;
                }
                const Replica* replica =
                    guard->metadata().GetReplicaByID(restored.replica_id);
                if (replica == nullptr || !replica->is_live_memory_replica()) {
                    continue;
                }
                auto descriptor = replica->get_descriptor()
                                      .get_memory_descriptor()
                                      .buffer_descriptor;
                if (descriptor.protocol_ == "cxl") {
                    return tl::make_unexpected(
                        ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
                }
                size_t match_idx = std::string::npos;
                for (const size_t idx : plan_indices) {
                    const Segment& seg = plans[idx].segment;
                    if (descriptor.buffer_address_ >= seg.base &&
                        descriptor.buffer_address_ - seg.base < seg.size) {
                        if (match_idx != std::string::npos) {
                            return tl::make_unexpected(
                                ErrorCode::INVALID_PARAMS);
                        }
                        match_idx = idx;
                    }
                }
                if (match_idx == std::string::npos) {
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                }
                descriptor.transport_endpoint_ =
                    plans[match_idx].segment.te_endpoint;
                plans[match_idx].targets.push_back(
                    {tenant_id, restored.object, restored.replica_id});
                plans[match_idx].descriptors.push_back(std::move(descriptor));
            }
        }
    }
    return RemountPrepareStatus::kNeedsImport;
}

tl::expected<bool, ErrorCode> MasterService::CommitRemountPlans(
    const std::vector<Segment>& segments,
    ClientSessionRegistry::Registration& remount,
    std::vector<RemountSegmentPlan>& plans) {
    std::unique_lock<std::shared_mutex> snapshot_lock(master_state_mutex_);
    // BeginRemount holds a shared lifecycle lock (excluding Restore/Reset) and
    // an exclusive client operation lock, so orphans can only be removed via
    // concurrent Adopt between Phase 1 and Phase 3, never inserted or replaced.
    for (const auto& plan : plans) {
        if (plan.expects_orphan &&
            orphaned_segments_.Find(plan.segment) == nullptr) {
            return false;  // concurrently adopted; retry from Phase 1
        }
    }

    {
        auto segment_access = segment_pool_.AcquireWriteAccess();
        std::vector<SegmentPool::WriteAccess::RemountSegmentSpec> specs;
        specs.reserve(plans.size());
        for (size_t i = 0; i < plans.size(); ++i) {
            if (segment_access.GetAllocator(segments[i].id) !=
                plans[i].old_allocator) {
                return false;  // segment mounted/unmounted concurrently; retry
            }
            specs.push_back(
                {&segments[i], plans[i].restored_allocator, &plans[i].buffers});
        }
        auto err =
            segment_access.ApplyRemountSegments(specs, remount.Session());
        if (err != ErrorCode::OK) {
            return tl::make_unexpected(err);
        }
    }

    // Rebind every surviving replica and refresh its lease under a single
    // write guard. Any replica deleted between Phase 1 and Phase 3 drops its
    // imported buffer, returning the region and its metrics cleanly.
    for (auto& plan : plans) {
        for (size_t i = 0; i < plan.targets.size(); ++i) {
            const auto& entry = plan.targets[i];
            MetadataAccessorRW accessor(this, entry.tenant_id, entry.object);
            if (!accessor.IsPublished()) {
                plan.buffers[i].reset();
                continue;
            }
            Replica* replica = accessor.Get().GetReplicaByID(entry.replica_id);
            if (replica == nullptr || !replica->is_live_memory_replica()) {
                plan.buffers[i].reset();
                continue;
            }
            (void)replica->replace_memory_buffer(std::move(plan.buffers[i]));
            accessor.Get().GrantReadLease(
                std::chrono::milliseconds(default_kv_lease_ttl_));
        }
    }
    // End adopted orphans only after every shared-endpoint segment has swapped
    // its buffers off the placeholder keepalive.
    for (const auto& plan : plans) {
        orphaned_segments_.Adopt(plan.segment);
    }
    remount.Commit();
    return true;
}

auto MasterService::ReMountSegment(const std::vector<Segment>& segments,
                                   const UUID& client_id)
    -> tl::expected<void, ErrorCode> {
    // A remount can contain several segments. Admit the complete event group
    // before rebinding any of them, rather than silently logging only a prefix.
    std::optional<HaJournal::Reservation> reservation;
    std::vector<OpLogEntry> entries;
    if (ha_journal_.IsActive() && !segments.empty()) {
        entries.reserve(segments.size());
        for (const auto& segment : segments) {
            auto prepared = BuildSegmentMountOpLogEntry(segment, segment.name);
            if (!prepared) return tl::make_unexpected(prepared.error());
            entries.push_back(std::move(*prepared));
        }
        auto reserved = ha_journal_.Reserve(segments.size());
        if (!reserved) return tl::make_unexpected(reserved.error());
        reservation.emplace(std::move(reserved.value()));
    }

    {
        auto remount = client_sessions_.BeginRemount(client_id);
        if (!remount) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        for (const auto& segment : segments) {
            if (!segment.host_id.empty()) {
                remount->UpdateHostId(segment.host_id);
                break;
            }
        }
        for (;;) {
            std::vector<RemountSegmentPlan> plans;
            auto status =
                PrepareRemountPlans(segments, client_id, *remount, plans);
            if (!status) {
                return tl::make_unexpected(status.error());
            }
            if (*status == RemountPrepareStatus::kAlreadyRemounted) {
                return {};
            }
            if (*status == RemountPrepareStatus::kCommittedFastPath) {
                break;
            }
            // Phase 2: build imported allocators outside master_state_mutex_.
            for (auto& plan : plans) {
                auto err = ImportRemountAllocator(plan, memory_allocator_type_);
                if (err != ErrorCode::OK) {
                    return tl::make_unexpected(err);
                }
            }
            auto committed = CommitRemountPlans(segments, *remount, plans);
            if (!committed) {
                return tl::make_unexpected(committed.error());
            }
            if (*committed) {
                break;
            }
        }
    }

    if (reservation) {
        auto persisted = reservation->Commit(std::move(entries), nullptr);
        if (!persisted) return tl::make_unexpected(persisted.error());
    }
    NotifyPolicyCapacityChanged();

    return {};
}

auto MasterService::ReMountNoFSegment(const std::vector<NoFSegment>& segments,
                                      const UUID& client_id)
    -> tl::expected<void, ErrorCode> {
#ifndef USE_NOF
    LOG(ERROR) << "client_id=" << client_id
               << ", segments_count=" << segments.size()
               << ", error=nof_pool_disabled";
    return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
#else
    auto nof_segment_access = segment_pool_.AcquireWriteAccess();
    ErrorCode err = nof_segment_access.ReMountNoFSegments(segments, client_id);
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }
    return {};
#endif
}

const TenantId& MasterService::ResolveRequestTenantId(
    const TenantId& tenant_id) const {
    assert(tenant_id.IsValid());
    if (!enable_multi_tenants_) {
        return TenantId::Default();
    }
    return tenant_id;
}

MasterService::ObjectIdentity MasterService::MakeObjectIdentityForRequest(
    const std::string& user_key, const TenantId& tenant_id) const {
    return {ResolveRequestTenantId(tenant_id), user_key};
}

bool MasterService::IsTenantRegistered(const TenantId& tenant_id) const {
    return tenant_quota_policy_ == nullptr ||
           tenant_quota_policy_->IsTenantRegistered(tenant_id);
}

tl::expected<TenantId, ErrorCode> MasterService::ResolveTenantIdForWrite(
    const TenantId& tenant_id) const {
    assert(tenant_id.IsValid());
    if (!enable_multi_tenants_) {
        return TenantId::Default();
    }
    if (!IsTenantRegistered(tenant_id)) {
        return tl::make_unexpected(ErrorCode::TENANT_NOT_REGISTERED);
    }
    return tenant_id;
}

tl::expected<std::optional<TenantQuotaSnapshot>, ErrorCode>
MasterService::DeleteTenantQuotaPolicy(const TenantId& tenant_id) {
    if (!tenant_quota_policy_) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return tenant_quota_policy_->DeletePolicy(tenant_id, namespaces_);
}

void MasterService::NotifyPolicyRestored() {
    if (tenant_quota_policy_) {
        tenant_quota_policy_->OnRestored(namespaces_);
    }
}

void MasterService::NotifyPolicyCapacityChanged() {
    if (tenant_quota_policy_) {
        tenant_quota_policy_->OnCapacityChanged();
    }
}

void MasterService::RunTenantEviction() {
    if (!tenant_quota_policy_) {
        return;
    }
    for (const auto& target : tenant_quota_policy_->CollectEvictionTargets(
             std::chrono::steady_clock::now())) {
        const auto result =
            EvictNamespaceMemory(target.tenant_id, target.target_bytes);
        VLOG(1) << "[TENANT-EVICT-DONE] tenant=" << target.tenant_id
                << " freed_bytes=" << result.freed_bytes
                << " evicted_objects=" << result.evicted_objects;
    }
}

WeightMetadataStore::Result<WeightRevisionMetadata>
MasterService::BeginWeightImport(const BeginWeightImportRequest& request) {
    return weight_manager_.BeginWeightImport(request);
}

WeightMetadataStore::Result<WeightRevisionMetadata>
MasterService::CommitWeightImport(const CommitWeightImportRequest& request) {
    return weight_manager_.CommitWeightImport(request);
}

WeightMetadataStore::Result<WeightRevisionMetadata>
MasterService::AbortWeightImport(const AbortWeightImportRequest& request) {
    return weight_manager_.AbortWeightImport(request);
}

WeightMetadataStore::Result<WeightRevisionView>
MasterService::GetWeightRevision(
    const GetWeightRevisionRequest& request) const {
    return weight_manager_.GetWeightRevision(request);
}

WeightMetadataStore::Result<ListWeightRevisionsResponse>
MasterService::ListWeightRevisions(
    const ListWeightRevisionsRequest& request) const {
    return weight_manager_.ListWeightRevisions(request);
}

WeightMetadataStore::Result<WeightRevisionLease>
MasterService::AcquireWeightRevisionLease(
    const AcquireWeightRevisionLeaseRequest& request) {
    return weight_manager_.AcquireWeightRevisionLease(request);
}

WeightMetadataStore::Result<WeightRevisionLease>
MasterService::RenewWeightRevisionLease(
    const RenewWeightRevisionLeaseRequest& request) {
    return weight_manager_.RenewWeightRevisionLease(request);
}

WeightMetadataStore::Result<void> MasterService::ReleaseWeightRevisionLease(
    const ReleaseWeightRevisionLeaseRequest& request) {
    return weight_manager_.ReleaseWeightRevisionLease(request);
}

WeightMetadataStore::Result<WeightResidencyOperation>
MasterService::StartWeightResidencyOperation(
    const StartWeightResidencyOperationRequest& request) {
    return weight_manager_.StartWeightResidencyOperation(request);
}

WeightMetadataStore::Result<WeightResidencyOperation>
MasterService::QueryWeightOperation(
    const QueryWeightOperationRequest& request) const {
    return weight_manager_.QueryWeightOperation(request);
}

WeightMetadataStore::Result<WeightRevisionMetadata>
MasterService::ReconcileWeightRevision(
    const ReconcileWeightRevisionRequest& request) {
    return weight_manager_.ReconcileWeightRevision(request);
}

WeightMetadataStore::Result<WeightRevisionMetadata>
MasterService::DeleteWeightRevision(
    const DeleteWeightRevisionRequest& request) {
    return weight_manager_.DeleteWeightRevision(request);
}

WeightMetadataStore::Result<WeightRevisionMetadata>
MasterService::UpdateWeightPolicy(const UpdateWeightPolicyRequest& request) {
    return weight_manager_.UpdateWeightPolicy(request);
}
std::vector<std::string> MasterService::GetGroupMemberKeys(
    const TenantId& tenant_id, const std::string& group_id) const {
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    const metadata::Namespace* ns = namespaces_.Lookup(tenant_id);
    if (ns == nullptr) {
        return {};
    }
    return ns->objects.GroupMembers(group_id);
}

bool MasterService::QueueManagedWeightMemberOffload(
    const WeightRevisionMetadata& revision, const std::string& member_key) {
    const TenantId tenant_id(revision.identity.tenant_id);
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    MetadataAccessorRW accessor(this,
                                MakeObjectIdentity(member_key, tenant_id));
    if (!accessor.Exists()) {
        return false;
    }
    if (accessor.InProcessing() || accessor.HasReplicationTask()) {
        return false;
    }
    auto& metadata = accessor.Get();
    if (metadata.group_id != revision.manifest.payload_group_id ||
        metadata.data_type != ObjectDataType::WEIGHT ||
        metadata.HasReplica([this](const Replica& replica) {
            return !replica.is_memory_replica() && IsReplicaReadable(replica);
        })) {
        return metadata.group_id == revision.manifest.payload_group_id &&
               metadata.data_type == ObjectDataType::WEIGHT;
    }
    if (auto* offloading_task = accessor.GetState().offloading_task()) {
        if (offloading_task->weight_operation_id.has_value() &&
            offloading_task->weight_operation_id != revision.operation_id) {
            return false;
        }
        if (!offloading_task->weight_operation_id.has_value() &&
            revision.operation_id.has_value()) {
            offloading_task->weight_operation_id = revision.operation_id;
        }
        return true;
    }
    ReplicaPin source_pin;
    std::vector<UUID> mirror_clients;
    uint64_t token = 0;
    // Async: tracked, so its source is kept for the store reading it if the
    // object goes, but outside eviction's room.
    std::optional<OffloadEnqueueOptions> tracked;
    if (offload_async_) {
        tracked = TrackedOffloadOptions();
    }
    metadata.VisitReplicas(
        [this](const Replica& replica) {
            return replica.is_memory_replica() && IsReplicaReadable(replica);
        },
        [&, this](Replica& replica) {
            if (source_pin.Active()) {
                return;
            }
            std::vector<UUID> replica_mirror_clients;
            auto queued = PushOffloadingQueue(
                MakeObjectIdentity(member_key, tenant_id), replica,
                &replica_mirror_clients, tracked ? &*tracked : nullptr, true);
            if (queued) {
                source_pin = replica.Pin();
                mirror_clients = std::move(replica_mirror_clients);
                token = *queued;
            }
        });
    if (source_pin.Active()) {
        const ReplicaID source_id = source_pin.replica_id();
        accessor.GetState().EmplaceOffloadingTask({
            .source_id = source_id,
            .start_time = std::chrono::system_clock::now(),
            .mirror_clients = std::move(mirror_clients),
            .source_pin = std::move(source_pin),
            .weight_operation_id = revision.operation_id,
            .token = token,
        });
        return true;
    }
    return false;
}

void MasterService::EvictManagedWeightMembersToCold(
    const WeightRevisionMetadata& revision,
    const std::vector<std::string>& member_keys) {
    const auto now_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    if (weight_manager_.HasActiveLease(revision.identity,
                                       revision.metadata_generation, now_ms)) {
        return;
    }
    if (member_keys.empty()) {
        return;
    }
    const TenantId tenant_id(revision.identity.tenant_id);
    const std::unordered_set<std::string> selected_members(member_keys.begin(),
                                                           member_keys.end());
    // Not const: ObjectMetadata::IsLeaseExpired takes it by reference.
    auto now = std::chrono::system_clock::now();
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    metadata::Namespace* ns = namespaces_.Lookup(tenant_id);
    if (ns == nullptr) {
        return;
    }
    // Memory eviction's own reclaimer, without the offload: a member goes cold
    // only when it holds a readable cold replica already.
    eviction::Reclaimer& reclaimer =
        enable_oplog_
            ? static_cast<eviction::Reclaimer&>(memory_eviction_->oplog)
            : memory_eviction_->immediate;
    for (const std::string& member_key :
         ns->objects.GroupMembers(revision.manifest.payload_group_id)) {
        if (!selected_members.contains(member_key)) {
            continue;
        }
        // Freed once the member's lock is let go.
        std::vector<Replica> detached;
        const std::optional<route::WriteGuard> hold =
            ns->objects.Write(member_key);
        if (!hold) {
            continue;
        }
        ObjectMetadata& metadata = hold->metadata();
        if (metadata.group_id != revision.manifest.payload_group_id ||
            metadata.data_type != ObjectDataType::WEIGHT) {
            continue;
        }
        const bool has_cold =
            metadata.HasReplica([this](const Replica& replica) {
                return !replica.is_memory_replica() &&
                       IsReplicaReadable(replica);
            });
        if (!has_cold || !metadata.IsLeaseExpired(now) ||
            IsSoftPinActive(ns->View(*hold), now)) {
            continue;
        }
        eviction::Plan plan;
        metadata.VisitReplicas([this, &plan](const Replica& replica) {
            if (IsEvictableMemoryReplica(replica)) {
                plan.release.push_back(replica.id());
            }
        });
        if (plan.release.empty()) {
            continue;
        }
        auto effect = reclaimer.Apply(*ns, *hold, plan, eviction::Report{});
        if (!effect) {
            break;
        }
        if (effect->needs_teardown) {
            reclaimer.TearDown(*ns, *hold);
        }
        detached = std::move(effect->detached);
    }
}

bool MasterService::HasCompletedMemoryCacheReplica(
    const ObjectMetadata& metadata) {
    return metadata.HasReplica([](const Replica& replica) {
        return replica.is_memory_replica() && replica.is_completed();
    });
}

bool MasterService::HasCompletedDiskCacheReplica(
    const ObjectMetadata& metadata) {
    // An object of several parts holds memory replicas only, which the write
    // path refuses to create any other way, so there is no disk medium to look
    // for and no scan to make on the per-part write path.
    if (metadata.PartCount() > 1) {
        return false;
    }
    return metadata.HasReplica([](const Replica& replica) {
        return (replica.is_disk_replica() || replica.is_local_disk_replica()) &&
               replica.is_completed();
    });
}

void MasterService::SyncCacheTotalAccounting(ObjectMetadata& metadata) {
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

void MasterService::AccountCacheTotalRemoval(ObjectMetadata& metadata) {
    if (metadata.memory_cache_total_accounted) {
        MasterMetricManager::instance().dec_mem_cache_nums();
        metadata.memory_cache_total_accounted = false;
    }
    if (metadata.disk_cache_total_accounted) {
        MasterMetricManager::instance().dec_file_cache_nums();
        metadata.disk_cache_total_accounted = false;
    }
}

std::vector<Replica> MasterService::PopReplicasWithCacheTotalAccounting(
    ObjectMetadata& metadata,
    const std::function<bool(const Replica&)>& pred_fn) {
    auto replicas = metadata.PopReplicas(pred_fn);
    SyncCacheTotalAccounting(metadata);
    return replicas;
}

std::vector<Replica> MasterService::PopReplicasWithCacheTotalAccounting(
    ObjectMetadata& metadata) {
    auto replicas = metadata.PopReplicas();
    SyncCacheTotalAccounting(metadata);
    return replicas;
}

size_t MasterService::EraseReplicasWithCacheTotalAccounting(
    MetadataAccessorRW& accessor,
    const std::function<bool(const Replica&)>& pred_fn,
    std::vector<ReplicaID>* erased_replica_ids) {
    ObjectMetadata& metadata = accessor.Get();
    auto erased_replicas =
        PopReplicasWithCacheTotalAccounting(metadata, pred_fn);
    if (erased_replica_ids != nullptr) {
        erased_replica_ids->reserve(erased_replica_ids->size() +
                                    erased_replicas.size());
        for (const auto& replica : erased_replicas) {
            erased_replica_ids->push_back(replica.id());
        }
    }
    std::vector<ReplicaID> erased_ids;
    erased_ids.reserve(erased_replicas.size());
    for (const auto& replica : erased_replicas) {
        erased_ids.push_back(replica.id());
    }
    dynamic_replication_.RecordReplicaRemoval(metadata, erased_ids);
    // Release SSD/local-disk usage for any local-disk replicas being removed.
    // No-op for memory/noF replicas, so it is safe to call unconditionally.
    ReleaseLocalDiskUsage(erased_replicas);
    dfs_manager_.FreeReplicas(accessor.GetKey(), erased_replicas);
    return erased_replicas.size();
}
void MasterService::FinalizeRemovedReplicasAfterDurable(
    const OpLogEntry& durable_entry,
    const std::vector<ReplicaID>& replica_ids) {
    if (replica_ids.empty()) {
        return;
    }

    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    const TenantId tenant_id(durable_entry.tenant_id);
    // Replica ids are never reused, so the replicas name the publication they
    // were removed from and no generation check is needed.
    MetadataAccessorRW accessor(
        this, ObjectIdentity{tenant_id, durable_entry.object_key});
    if (!accessor.IsPublished()) {
        return;
    }

    std::unordered_set<ReplicaID> ids(replica_ids.begin(), replica_ids.end());
    auto& metadata = accessor.Get();
    auto erased_replicas = PopReplicasWithCacheTotalAccounting(
        metadata, [&ids](const Replica& replica) {
            return replica.status() == ReplicaStatus::REMOVED &&
                   ids.contains(replica.id());
        });
    if (erased_replicas.empty()) {
        return;
    }
    std::vector<ReplicaID> erased_replica_ids;
    erased_replica_ids.reserve(erased_replicas.size());
    for (const auto& replica : erased_replicas) {
        erased_replica_ids.push_back(replica.id());
    }
    dynamic_replication_.RecordReplicaRemoval(metadata, erased_replica_ids);
    ReleaseLocalDiskUsage(erased_replicas);
    dfs_manager_.FreeReplicas(accessor.GetKey(), erased_replicas);
    CancelPromotionTaskForRemovedReplicas(accessor, erased_replica_ids);
    if (!metadata.IsValid()) {
        accessor.Erase();
    } else {
        ClearProcessingIfAllCompleted(accessor);
    }
}

void MasterService::FinalizeMetadataEraseAfterDurable(
    route::ObjectRef object, const TenantId& tenant_id) {
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    // Act on the pinned publication only: a same-key recreate that landed
    // while the erase was in flight must not be erased, and an object already
    // torn down is not released a second time (refcounts, KV removal
    // events).
    MetadataAccessorRW accessor(this, tenant_id, object);
    if (!accessor.IsPublished()) {
        return;
    }
    accessor.Erase();
}

void MasterService::FinalizeExpiredProcessingReplicasAfterDurable(
    route::ObjectRef object, const OpLogEntry& durable_entry,
    const std::chrono::system_clock::time_point& ttl) {
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    const TenantId tenant_id(durable_entry.tenant_id);
    // Identity gate: the durable cleanup was requested for the publication
    // that is still routed, so a same-key recreate that landed while the
    // cleanup was in flight keeps its replicas.
    MetadataAccessorRW accessor(this, tenant_id, object);
    if (!accessor.Exists()) {
        return;
    }

    auto& metadata = accessor.Get();
    auto replicas = PopReplicasWithCacheTotalAccounting(
        metadata, &Replica::fn_is_processing);
    if (!replicas.empty()) {
        ReleaseLocalDiskUsage(replicas);
        dfs_manager_.FreeReplicas(accessor.GetKey(), replicas);
        std::lock_guard lock(discarded_replicas_mutex_);
        discarded_replicas_.emplace_back(std::move(replicas), ttl);
    }
    if (!metadata.IsValid()) {
        accessor.Erase();
    }
}

void MasterService::FinalizeExpiredReplicationTaskAfterDurable(
    const OpLogEntry& durable_entry, ReplicaID source_id,
    const std::vector<ReplicaID>& target_ids,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch,
    const std::chrono::system_clock::time_point& ttl) {
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    const TenantId tenant_id(durable_entry.tenant_id);
    MetadataAccessorRW accessor(this, MakeObjectIdentityForRequest(
                                          durable_entry.object_key, tenant_id));
    if (!accessor.Exists()) {
        return;
    }

    if (!accessor.HasReplicationTask()) {
        return;
    }
    auto& task = accessor.GetReplicationTask();
    if (!task.durable_cleanup_pending || task.source_id != source_id ||
        task.replica_ids != target_ids ||
        task.dynamic_replication_lease_id != dynamic_replication_lease_id ||
        task.dynamic_replication_version_epoch !=
            dynamic_replication_version_epoch) {
        return;
    }

    auto& metadata = accessor.Get();

    std::unordered_set<ReplicaID> ids(target_ids.begin(), target_ids.end());
    auto replicas = PopReplicasWithCacheTotalAccounting(
        metadata,
        [&ids](const Replica& replica) { return ids.contains(replica.id()); });
    std::vector<ReplicaID> erased_replica_ids;
    erased_replica_ids.reserve(replicas.size());
    for (const auto& replica : replicas) {
        erased_replica_ids.push_back(replica.id());
    }
    const bool dynamic_task = dynamic_replication_lease_id != UUID{} ||
                              dynamic_replication_version_epoch != 0;
    dynamic_replication_.RecordReplicaRemoval(metadata, erased_replica_ids);
    if (!replicas.empty()) {
        dfs_manager_.FreeReplicas(accessor.GetKey(), replicas);
        ReleaseLocalDiskUsage(replicas);
        std::lock_guard lock(discarded_replicas_mutex_);
        discarded_replicas_.emplace_back(std::move(replicas), ttl);
    }
    if (dynamic_task) {
        dynamic_replication_.ClearPendingLocked(accessor.GetTenantId(),
                                                durable_entry.object_key,
                                                accessor.GetState());
    }
    if (!metadata.IsValid()) {
        accessor.Erase();
    } else {
        accessor.EraseReplicationTask();
    }
}

bool MasterService::IsStaleReplicaHandle(const Replica& replica) {
    // A segment restored from a snapshot and not mounted again yet keeps its
    // allocator, so its replicas are unavailable rather than gone: sweeping
    // them would drop an object that is only waiting for its owner.
    return (replica.has_dead_handle() ||
            replica.has_stale_local_disk_client()) &&
           replica.is_completed();
}

MasterService::StaleHandleCleanupPlan
MasterService::BuildStaleHandleCleanupPlan(
    const ObjectMetadata& metadata) const {
    return BuildStaleHandleCleanupPlan(metadata, IsDefaultStaleReplica);
}

MasterService::StaleHandleCleanupPlan
MasterService::BuildStaleHandleCleanupPlan(
    const ObjectMetadata& metadata,
    const std::function<bool(const Replica&)>& is_stale) const {
    StaleHandleCleanupPlan plan;
    bool has_valid_after_cleanup = false;
    metadata.VisitReplicas([&](const Replica& replica) {
        if (replica.status() == ReplicaStatus::REMOVED) {
            return;
        }
        if (is_stale(replica)) {
            plan.removed_ids.push_back(replica.id());
            plan.has_removed_complete |= replica.is_completed();
            return;
        }
        if (!replica.is_memory_replica() || !replica.has_invalid_mem_handle()) {
            has_valid_after_cleanup = true;
        }
    });
    plan.would_invalidate =
        metadata.TotalLength() == 0 || !has_valid_after_cleanup;
    return plan;
}

tl::expected<void, ErrorCode> MasterService::PersistStaleHandleCleanupForHA(
    const std::string& why, const TenantId& tenant_id, const std::string& key,
    ObjectMetadata& metadata, const StaleHandleCleanupPlan& plan) {
    if (plan.removed_ids.empty() || !enable_oplog_ ||
        !plan.has_removed_complete) {
        return {};
    }

    const std::unordered_set<ReplicaID> ids(plan.removed_ids.begin(),
                                            plan.removed_ids.end());
    const auto op_type =
        plan.would_invalidate ? OpType::REMOVE : OpType::PUT_END;
    std::string payload;
    if (!plan.would_invalidate) {
        std::vector<Replica::Descriptor> remaining;
        metadata.VisitReplicas([&](const Replica& replica) {
            if (ids.contains(replica.id()) ||
                replica.status() != ReplicaStatus::COMPLETE) {
                return;
            }
            if (replica.is_memory_replica() &&
                replica.has_invalid_mem_handle()) {
                LOG_EVERY_N(WARNING, 100)
                    << "StaleHandleCleanupForHA: skip dead-allocator "
                       "replica, key="
                    << key << ", replica_id=" << replica.id();
                return;
            }
            remaining.push_back(replica.get_descriptor());
        });
        payload = SerializeMetadataForOpLogFromReplicaDescriptors(metadata,
                                                                  remaining);
    }

    auto reservation = ReserveBatchOpLogSlot();
    if (!reservation) {
        return tl::make_unexpected(reservation.error());
    }
    auto result = AppendReservedOpLogWithDurableFinalize(
        std::move(reservation.value()), op_type, tenant_id.value(), key,
        payload,
        [this,
         removed_ids = plan.removed_ids](const OpLogEntry& durable_entry) {
            FinalizeRemovedReplicasAfterDurable(durable_entry, removed_ids);
        });
    if (!result) {
        LOG(WARNING) << why
                     << ": stale cleanup OpLog queue failed for key=" << key
                     << ", err=" << static_cast<int>(result.error());
        return tl::make_unexpected(result.error());
    }
    // Caller holds MetadataAccessorRW, so FinalizeRemovedReplicasAfterDurable
    // cannot acquire the key lock before these marks land.
    metadata.VisitReplicas(
        [&ids](const Replica& replica) { return ids.contains(replica.id()); },
        [](Replica& replica) { replica.mark_removed(); });
    return {};
}

void MasterService::VisitNamespaces(
    const std::function<void(const TenantId&, metadata::Namespace&)>& visit)
    const {
    namespaces_.Visit([&](const TenantId& tenant_id, metadata::Namespace& ns) {
        if (ns.objects.ObjectCount() != 0) {
            visit(tenant_id, ns);
        }
    });
}

auto MasterService::DiscardSweepKeys(const metadata::Namespace& ns)
    -> std::vector<std::string> {
    std::vector<std::string> keys;
    for (auto object : ns.objects.ReadCursor()) {
        // A part whose write is still open is judged by that write; an object
        // missing a part is judged by the object. Readability is not asked
        // here: an object whose replicas are merely out of reach is not the
        // sweep's.
        if (object.state().HasWorkInFlight() ||
            object.metadata().HasWriteInFlight() ||
            !object.metadata().HasEveryPart()) {
            keys.push_back(object.key());
        }
    }
    return keys;
}

void MasterService::CleanupInvalidMemoryReplicas(MetadataAccessorRW& accessor) {
    // Only memory replicas are checked here; stale local-disk replicas are
    // swept asynchronously by ClearInvalidHandles during unmount/offboarding.
    if (enable_ha_ && enable_oplog_) {
        return;
    }
    ObjectMetadata& metadata = accessor.Get();
    // Losing any fixed target replica aborts an active PiecePut assembly.
    if (accessor.GetPieceWrite() != nullptr &&
        metadata.HasReplica([](const Replica& replica) {
            return replica.has_invalid_mem_handle();
        })) {
        AbortPieceWriteLocked(
            accessor,
            std::chrono::system_clock::now() + put_start_release_timeout_sec_,
            ErrorCode::INVALID_VERSION);
        return;
    }
    // Erase invalid memory replicas (those with unmounted segments).
    std::vector<ReplicaID> removed_replica_ids;
    EraseReplicasWithCacheTotalAccounting(
        accessor,
        [](const Replica& replica) { return replica.has_dead_handle(); },
        &removed_replica_ids);
    CancelPromotionTaskForRemovedReplicas(accessor, removed_replica_ids);
    // If no valid replicas remain, delete the whole object, and with it every
    // task in flight for it.
    if (!metadata.IsValid()) {
        accessor.Erase();
    }
}

// EraseMetadata deletes the object and, with it, every task in flight for
// it. It gives back what each task holds first: the offload's and the
// replication's source refcount. Callers no longer need to clean these up
// before calling. What the object charged its tenant goes with it when the
// key's lock is let go.
//
// As a defensive safety net, if `state.piece_write` is still attached, any
// remaining replicas are moved to `discarded_replicas_` for delayed release so
// concurrent piece writers cannot RDMA-write into freed memory (normal
// PiecePut aborts call `AbortPieceWriteLocked` explicitly before erasing).
void MasterService::EraseMetadata(metadata::Namespace& ns,
                                  const route::WriteGuard& hold,
                                  EraseMode erase_mode) {
    auto& metadata = hold.metadata();
    auto& state = hold.state();
    const std::string& key = hold.key();
    const TenantId& tenant_id = ns.id();
    if (state.piece_write()) {
        auto replicas = PopReplicasWithCacheTotalAccounting(metadata);
        if (!replicas.empty()) {
            std::lock_guard lock(discarded_replicas_mutex_);
            discarded_replicas_.emplace_back(
                std::move(replicas), std::chrono::system_clock::now() +
                                         put_start_release_timeout_sec_);
        }
        state.ClearPieceWrite();
    }
    if (erase_mode == EraseMode::kFull) {
        ns.BeforeTearDown(hold);
    }

    // Clean up offloading_task before erasing metadata (releasing its
    // ReplicaPin automatically). When BatchEvict deletes metadata, Store
    // Worker may still have an in-flight offload for this key. Without this
    // cleanup the task becomes an orphan that only expires after 600s.
    if (state.offloading_task() && offload_async_) {
        // A store may be reading the source right now.
        DetachOrCancelOffload(metadata, state, ObjectIdentity{tenant_id, key});
    } else if (state.offloading_task()) {
        state.ClearOffloadingTask();

        // The mailbox entry must be dropped too, otherwise the next
        // OffloadObjectHeartbeat drains a task-less key back to the client and
        // produces an orphan bucket.
        local_ssd_task_dispatcher_.RemoveOffloadFromAll(tenant_id, key);
    }
    state.ClearReplicationTask();
    ErasePromotionTaskIfPresent(state);
    dynamic_replication_.ClearPendingLocked(tenant_id, key, state);
    // The candidate leaves the retry index with the object, or the index would
    // hold its slot toward the candidate limit until the retry loop reached it.
    promotion_candidates_.EraseLocked(tenant_id, key, state);

    // Both releases take one part at a time: a part's replicas are its own, and
    // across an object they are not one contiguous range.
    metadata.ForEachPart([this, &key](size_t, const ObjectPart& part) {
        ReleaseLocalDiskUsage(part.replicas());
        dfs_manager_.FreeReplicas(key, part.replicas());
    });
    AccountCacheTotalRemoval(metadata);
    if (metadata.GetCommittedSoftPinTimeout()) {
        soft_pin_deadline_index_.Remove(tenant_id.MakeScopedKey(key));
    }
    hold.TearDown();
}

void MasterService::ReleaseLocalDiskUsage(std::span<const Replica> replicas) {
    for (const auto& replica : replicas) {
        replica.release_local_disk_usage();
    }
}

void MasterService::SoftPinDeadlineIndex::MaybeCompactLocked() {
    const size_t live_count = registrations_.size();
    const size_t ratio_limit =
        live_count > std::numeric_limits<size_t>::max() / kCompactionRatio
            ? std::numeric_limits<size_t>::max()
            : live_count * kCompactionRatio;
    const size_t threshold = std::max(kMinCompactionThreshold, ratio_limit);
    if (heap_.size() <= threshold) {
        return;
    }

    decltype(heap_) rebuilt;
    for (const auto& [scoped_key, registration] : registrations_) {
        rebuilt.push(Entry{registration.deadline, scoped_key});
    }
    heap_.swap(rebuilt);
}

void MasterService::SoftPinDeadlineIndex::Upsert(std::string scoped_key,
                                                 const TimePoint& deadline) {
    std::lock_guard lock(mutex_);
    const auto it = registrations_.find(scoped_key);
    if (it != registrations_.end() && it->second.deadline == deadline) {
        return;
    }

    auto [registration_it, inserted] =
        registrations_.insert_or_assign(scoped_key, Registration{deadline});
    (void)inserted;
    heap_.push(Entry{deadline, registration_it->first});
    MaybeCompactLocked();
}

void MasterService::SoftPinDeadlineIndex::Remove(
    const std::string& scoped_key) {
    std::lock_guard lock(mutex_);
    if (registrations_.erase(scoped_key) > 0) {
        MaybeCompactLocked();
    }
}

void MasterService::SoftPinDeadlineIndex::RemoveIfMatches(
    const std::string& scoped_key, const TimePoint& deadline) {
    std::lock_guard lock(mutex_);
    const auto it = registrations_.find(scoped_key);
    if (it != registrations_.end() && it->second.deadline == deadline) {
        registrations_.erase(it);
        MaybeCompactLocked();
    }
}

std::vector<MasterService::SoftPinDeadlineIndex::Entry>
MasterService::SoftPinDeadlineIndex::PopExpired(const TimePoint& now) {
    std::vector<Entry> expired;
    std::lock_guard lock(mutex_);
    while (!heap_.empty() && heap_.top().deadline <= now) {
        Entry entry = heap_.top();
        heap_.pop();

        const auto it = registrations_.find(entry.scoped_key);
        if (it == registrations_.end() ||
            it->second.deadline != entry.deadline) {
            continue;
        }
        registrations_.erase(it);
        expired.push_back(std::move(entry));
    }
    MaybeCompactLocked();
    return expired;
}

void MasterService::SoftPinDeadlineIndex::Clear() {
    std::lock_guard lock(mutex_);
    registrations_.clear();
    decltype(heap_) empty;
    heap_.swap(empty);
}

auto MasterService::ResolveSoftPinRequest(const ReplicateConfig& config) const
    -> tl::expected<ResolvedSoftPinRequest, ErrorCode> {
    switch (config.soft_pin_action) {
        case SoftPinAction::PRESERVE:
        case SoftPinAction::DISABLE:
            if (config.soft_pin_ttl_ms.has_value()) {
                LOG(ERROR) << "soft_pin_action=" << config.soft_pin_action
                           << ", soft_pin_ttl_ms=" << *config.soft_pin_ttl_ms
                           << ", error=ttl_requires_enable";
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            return ResolvedSoftPinRequest{config.soft_pin_action,
                                          std::chrono::milliseconds::zero()};
        case SoftPinAction::ENABLE: {
            const uint64_t ttl_ms =
                config.soft_pin_ttl_ms.value_or(default_kv_soft_pin_ttl_);
            if (ttl_ms > max_kv_soft_pin_ttl_) {
                LOG(ERROR) << "soft_pin_ttl_ms=" << ttl_ms
                           << ", max_kv_soft_pin_ttl=" << max_kv_soft_pin_ttl_
                           << ", error=soft_pin_ttl_exceeds_limit";
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            return ResolvedSoftPinRequest{config.soft_pin_action,
                                          std::chrono::milliseconds(ttl_ms)};
        }
    }
    LOG(ERROR) << "soft_pin_action="
               << static_cast<uint32_t>(config.soft_pin_action)
               << ", error=invalid_soft_pin_action";
    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
}

auto MasterService::BatchUpdateSoftPin(const std::vector<std::string>& keys,
                                       const TenantId& tenant_id,
                                       uint64_t ttl_ms)
    -> std::vector<tl::expected<void, ErrorCode>> {
    ReplicateConfig config;
    config.soft_pin_action = SoftPinAction::ENABLE;
    config.soft_pin_ttl_ms = ttl_ms;
    auto request = ResolveSoftPinRequest(config);
    if (!tenant_id.IsValid() || !request) {
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    }
    std::shared_lock<std::shared_mutex> snapshot_lock(master_state_mutex_);
    const TenantId normalized_tenant = ResolveRequestTenantId(tenant_id);
    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(keys.size());
    for (const auto& key : keys) {
        if (key.empty()) {
            results.emplace_back(
                tl::make_unexpected(ErrorCode::INVALID_PARAMS));
            continue;
        }
        MetadataAccessorRW accessor(this,
                                    ObjectIdentity{normalized_tenant, key});
        if (!accessor.Exists()) {
            results.emplace_back(
                tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
            continue;
        }
        auto& metadata = accessor.Get();
        if (metadata.shared_kv_allocation_id != 0 ||
            metadata.HasReplica([](const Replica& replica) {
                return replica.is_shared_kv_replica();
            })) {
            results.emplace_back(tl::make_unexpected(ErrorCode::NOT_SUPPORTED));
            continue;
        }
        if (accessor.InProcessing() || metadata.pending_soft_pin_action ||
            !metadata.HasReplica(&Replica::fn_is_completed)) {
            results.emplace_back(
                tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY));
            continue;
        }
        ApplySoftPinEvaluation(
            accessor.View(),
            metadata.ApplySoftPin(*request, std::chrono::system_clock::now()));
        results.emplace_back();
    }
    return results;
}

void MasterService::ApplySoftPinMetricDelta(int metric_delta) {
    if (metric_delta > 0) {
        MasterMetricManager::instance().inc_soft_pin_key_count(metric_delta);
    } else if (metric_delta < 0) {
        MasterMetricManager::instance().dec_soft_pin_key_count(-metric_delta);
    }
}

void MasterService::ApplySoftPinEvaluation(
    const metadata::ObjectView& object,
    const ObjectMetadata::SoftPinEvaluation& result) const {
    if (!result.deadline_to_index && !result.removed_deadline) {
        ApplySoftPinMetricDelta(result.metric_delta);
        return;
    }

    const auto scoped_key = object.tenant_id().MakeScopedKey(object.key());
    if (result.deadline_to_index) {
        soft_pin_deadline_index_.Upsert(scoped_key, *result.deadline_to_index);
    } else if (result.removed_deadline) {
        soft_pin_deadline_index_.RemoveIfMatches(scoped_key,
                                                 *result.removed_deadline);
    }
    ApplySoftPinMetricDelta(result.metric_delta);
}

bool MasterService::IsSoftPinActive(
    const metadata::ObjectView& object,
    const std::chrono::system_clock::time_point& now) const {
    const auto evaluation = object.metadata().EvaluateSoftPin(now);
    ApplySoftPinEvaluation(object, evaluation);
    return evaluation.active;
}

void MasterService::CleanupExpiredSoftPins(
    const std::chrono::system_clock::time_point& now) {
    auto expired_entries = soft_pin_deadline_index_.PopExpired(now);

    // Each deadline is resolved on its own, under the key the scoped key
    // names: the key may have been republished since, and only the deadline
    // the index still holds may expire a soft pin.
    int expired_count = 0;
    for (const auto& entry : expired_entries) {
        auto [tenant_id, key] = TenantId::ParseScopedKey(entry.scoped_key);
        MetadataAccessorRO accessor(
            this, ObjectIdentity{std::move(tenant_id), std::move(key)});
        if (accessor.IsPublished() &&
            accessor.Get().ExpireSoftPinIfDeadlineMatches(entry.deadline,
                                                          now)) {
            ++expired_count;
        }
    }
    if (expired_count > 0) {
        MasterMetricManager::instance().dec_soft_pin_key_count(expired_count);
    }
}

void MasterService::StartReplicaCleanupWorker() {
    replica_cleanup_scheduler_.Start();
}

void MasterService::StopReplicaCleanupWorker() {
    replica_cleanup_scheduler_.Stop();
}

void MasterService::ScheduleReplicaCleanup() {
    if (!replica_cleanup_timer_) {
        return;
    }
    const LifecycleState state = state_.load(std::memory_order_acquire);
    if (state != LifecycleState::kStopping &&
        state != LifecycleState::kStopped) {
        replica_cleanup_timer_->Enable();
    }
}

void MasterService::ClearInvalidHandles() {
    std::shared_lock<std::shared_mutex> snapshot_lock(master_state_mutex_);
    ClearInvalidHandlesLocked();
}

void MasterService::ClearInvalidHandlesLocked() {
    (void)ClearStaleHandles(IsDefaultStaleReplica);
}

void MasterService::ClearLocalDiskHandlesOwnedBy(const UUID& owner) {
    std::shared_lock<std::shared_mutex> snapshot_lock(master_state_mutex_);
    (void)ClearStaleHandles([&owner](const Replica& replica) {
        return replica.is_local_disk_replica() &&
               replica.get_local_disk_client_id() == owner &&
               ((replica.has_unmounted_local_disk_mount() &&
                 (replica.is_completed() || replica.is_processing())) ||
                (!replica.has_local_disk_mount() && replica.is_completed()));
    });
}

tl::expected<void, ErrorCode> MasterService::ClearStaleHandles(
    const std::function<bool(const Replica&)>& is_stale) {
    std::optional<ErrorCode> first_persist_error;
    VisitNamespaces([&](const TenantId& tenant_id, metadata::Namespace& ns) {
        // Reader pre-check: an object with nothing to sweep never takes the
        // write lock. Each picked object is classified again under its own
        // write lock below, since it may have changed, and one torn down or
        // published again meanwhile is left alone.
        std::vector<route::ObjectRef> to_sweep;
        for (auto object : ns.objects.ReadCursor()) {
            const auto& metadata = object.metadata();
            const auto* piece_write = object.state().piece_write();
            if (metadata.HasReplica(is_stale) || !metadata.IsValid() ||
                (piece_write != nullptr &&
                 !piece_write->AreTargetsValid(PieceWriteReplicas(metadata)))) {
                to_sweep.push_back(object.ref());
            }
        }
        for (const auto& object : to_sweep) {
            // The by-reference accessor skips the invalid-replica cleanup,
            // which would drop the stale replicas before this pass could see
            // what it erased.
            MetadataAccessorRW accessor(this, tenant_id, object);
            if (!accessor.IsPublished()) {
                continue;
            }
            auto& metadata = accessor.Get();
            const auto cleanup_plan =
                BuildStaleHandleCleanupPlan(metadata, is_stale);
            if (!cleanup_plan.removed_ids.empty()) {
                if (enable_ha_ && enable_oplog_ &&
                    cleanup_plan.has_removed_complete) {
                    // The erase runs from the durable-finalize callback.
                    auto persist_result = PersistStaleHandleCleanupForHA(
                        "ClearStaleHandles", tenant_id, object.key, metadata,
                        cleanup_plan);
                    if (!persist_result && !first_persist_error) {
                        first_persist_error = persist_result.error();
                    }
                    continue;
                }
                if (!CleanupStaleHandles(accessor, is_stale)) {
                    continue;
                }
            } else if (const auto* piece_write = accessor.GetPieceWrite();
                       piece_write != nullptr &&
                       !piece_write->AreTargetsValid(
                           PieceWriteReplicas(metadata))) {
                AbortPieceWriteLocked(accessor,
                                      std::chrono::system_clock::now() +
                                          put_start_release_timeout_sec_,
                                      ErrorCode::INVALID_VERSION);
                continue;
            } else if (metadata.IsValid()) {
                continue;
            } else if (enable_ha_) {
                if (enable_oplog_) {
                    auto persist_result = AppendOpLogWithDurableFinalize(
                        OpType::REMOVE, tenant_id.value(), object.key, {},
                        [this, object](const OpLogEntry& durable_entry) {
                            FinalizeMetadataEraseAfterDurable(
                                object, TenantId(durable_entry.tenant_id));
                        });
                    if (!persist_result) {
                        LOG(WARNING)
                            << "ClearStaleHandles(last replica)"
                            << ": REMOVE persist failed for key=" << object.key
                            << ", err="
                            << static_cast<int>(persist_result.error());
                        if (!first_persist_error) {
                            first_persist_error = persist_result.error();
                        }
                    }
                }
                continue;
            }
            accessor.Erase();
        }
    });
    if (first_persist_error) {
        return tl::make_unexpected(*first_persist_error);
    }
    return {};
}

bool MasterService::AbortAffiliatedPieceWritesAndCheckProcessingLocked(
    const ClientOffboardingJob& job) {
    auto is_affiliated_processing = [&job](const Replica& replica) {
        return replica.is_processing() &&
               replica.isAffiliatedWith(job.retired_session);
    };
    bool unfinished_affiliated_replica = false;
    std::vector<std::pair<TenantId, route::ObjectRef>> affiliated_piece_writes;
    VisitNamespaces([&](const TenantId& tenant_id, metadata::Namespace& ns) {
        if (unfinished_affiliated_replica) {
            return;
        }
        for (auto object : ns.objects.ReadCursor()) {
            if (!object.metadata().HasReplica(is_affiliated_processing)) {
                continue;
            }
            if (object.state().piece_write()) {
                affiliated_piece_writes.emplace_back(tenant_id, object.ref());
                continue;
            }
            unfinished_affiliated_replica = true;
            break;
        }
    });
    const auto release_deadline =
        std::chrono::system_clock::now() + put_start_release_timeout_sec_;
    for (const auto& [tenant_id, ref] : affiliated_piece_writes) {
        MetadataAccessorRW accessor(this, tenant_id, ref);
        if (!accessor.IsPublished()) {
            continue;
        }
        if (accessor.GetPieceWrite() != nullptr) {
            if (accessor.Get().HasReplica(is_affiliated_processing)) {
                AbortPieceWriteLocked(accessor, release_deadline,
                                      ErrorCode::INVALID_VERSION);
            }
            continue;
        }
        // Raced to publish COMPLETE (or became another write) before we
        // acquired the write lock; retry offboarding so the next pass sweeps
        // any newly COMPLETE replica via ClearStaleHandles.
        if (accessor.Get().HasReplica([&job](const Replica& replica) {
                return (replica.is_processing() || replica.is_completed()) &&
                       replica.isAffiliatedWith(job.retired_session);
            })) {
            unfinished_affiliated_replica = true;
        }
    }
    return unfinished_affiliated_replica;
}

bool MasterService::ProcessClientOffboardingJob(ClientOffboardingJob& job) {
    if (job.retry_count == 0) {
        // Cancel deadlines before terminal cleanup prepares the same segments.
        graceful_unmount_deadlines_.RemoveIf(
            [&job](const GracefulUnmountRecord& pending) {
                return pending.client_id == job.client_id;
            });
    }

    std::unordered_set<UUID, boost::hash<UUID>> prepared_segment_ids;
    prepared_segment_ids.reserve(job.prepared_segments.size());
    for (const auto& prepared : job.prepared_segments) {
        prepared_segment_ids.insert(prepared.segment_id);
    }
    bool quota_recompute_needed = false;
    {
        std::shared_lock<std::shared_mutex> snapshot_lock(master_state_mutex_);

        {
            // Prepare whatever the client still owns and this job has not
            // prepared yet. The segments are enumerated again on every attempt
            // instead of being carried in the job.
            auto segment_access = segment_pool_.AcquireWriteAccess();
            std::vector<Segment> segments;
            for (const auto& mounted :
                 segment_access.Catalog().ClientRegions(job.client_id)) {
                if (IsMemoryRegionKind(mounted.kind)) {
                    segments.push_back(mounted.segment);
                }
            }
            bool unprepared_segment = false;
            for (const auto& segment : segments) {
                if (prepared_segment_ids.contains(segment.id)) {
                    continue;
                }
                auto txn = segment_access.PrepareUnmount(
                    segment.id, job.client_id, RegionMedia::MEMORY);
                if (txn.has_value()) {
                    job.prepared_segments.push_back(
                        {.segment_id = segment.id,
                         .segment_name = segment.name,
                         .transport_endpoint = segment.te_endpoint,
                         .unmount_txn = std::move(*txn)});
                    prepared_segment_ids.insert(segment.id);
                    continue;
                }
                if (txn.error() == ErrorCode::SEGMENT_NOT_FOUND) {
                    continue;
                }
                // An existing unmount owns the preparation; retry later
                // without taking over its capacity accounting or logging
                // errors.
                if (txn.error() != ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS) {
                    LOG(ERROR) << "client_id=" << job.client_id
                               << ", segment_name=" << segment.name
                               << ", action=prepare_client_offboarding"
                               << ", error=" << toString(txn.error());
                }
                unprepared_segment = true;
            }
            if (unprepared_segment) {
                return false;
            }
        }

        if (!job.local_ssd_unregistered) {
            if (auto result = UnregisterLocalSsdClient(job.client_id)) {
                if (result->reported_capacity > 0) {
                    MasterMetricManager::instance().dec_total_file_capacity(
                        result->reported_capacity);
                    quota_recompute_needed = true;
                }
                if (offload_async_) {
                    EndOffloads(result->ended_offloads);
                }
            }
            job.local_ssd_unregistered = true;
        }

        if (!job.metadata_cleanup_accepted) {
            const auto cleanup_result =
                ClearStaleHandles([&job](const Replica& replica) {
                    if (replica.is_local_disk_replica()) {
                        return (replica.is_completed() ||
                                replica.is_processing()) &&
                               (replica.get_local_disk_client_id() ==
                                    job.client_id ||
                                replica.isAffiliatedWith(job.retired_session));
                    }
                    return replica.is_completed() &&
                           replica.is_memory_replica() &&
                           replica.isAffiliatedWith(job.retired_session);
                });
            if (!cleanup_result) {
                LOG(ERROR) << "client_id=" << job.client_id
                           << ", action=queue_client_offboarding_metadata"
                           << ", error=" << toString(cleanup_result.error());
                snapshot_lock.unlock();
                if (quota_recompute_needed) NotifyPolicyCapacityChanged();
                return false;
            }
            if (AbortAffiliatedPieceWritesAndCheckProcessingLocked(job)) {
                LOG(ERROR)
                    << "client_id=" << job.client_id
                    << ", action=wait_client_offboarding_processing_replica";
                snapshot_lock.unlock();
                if (quota_recompute_needed) NotifyPolicyCapacityChanged();
                return false;
            }
            job.metadata_cleanup_accepted = true;
        }

        for (auto it = job.prepared_segments.begin();
             it != job.prepared_segments.end();) {
            ErrorCode commit_result = ErrorCode::OK;
            if (it->unmount_txn) {
                auto segment_access = segment_pool_.AcquireWriteAccess();
                commit_result = it->unmount_txn->Commit(
                    segment_access, /*retain_name_registration=*/true);
            }
            if (commit_result != ErrorCode::OK &&
                commit_result != ErrorCode::SEGMENT_NOT_FOUND) {
                LOG(ERROR) << "client_id=" << job.client_id
                           << ", segment_name=" << it->segment_name
                           << ", action=commit_client_offboarding"
                           << ", error=" << toString(commit_result);
                ++it;
                continue;
            }
            it->unmount_txn.reset();

            if (ha_journal_.IsActive() && !it->transport_endpoint.empty()) {
                SegmentUnmountOp op{it->transport_endpoint};
                auto bytes = struct_pack::serialize(op);
                auto persist_result = AppendOpLogVisibleBeforeDurable(
                    OpType::SEGMENT_UNMOUNT, TenantId::Default().value(),
                    it->transport_endpoint,
                    std::string(bytes.begin(), bytes.end()));
                if (!persist_result) {
                    LOG(ERROR)
                        << "client_id=" << job.client_id
                        << ", segment_name=" << it->segment_name
                        << ", action=queue_client_offboarding_unmount"
                        << ", error=" << toString(persist_result.error());
                    ++it;
                    continue;
                }
            }

            cleanupHttpMetadata(it->segment_name);
            {
                auto segment_access = segment_pool_.AcquireWriteAccess();
                segment_access.ReleaseUnmountedSegmentName(it->segment_id,
                                                           it->segment_name);
            }
            LOG(INFO) << "client_id=" << job.client_id
                      << ", segment_name=" << it->segment_name
                      << ", action=unmount_offline_mem_segment";
            quota_recompute_needed = true;
            it = job.prepared_segments.erase(it);
        }
    }

    if (quota_recompute_needed) {
        NotifyPolicyCapacityChanged();
    }
    if (!job.prepared_segments.empty()) {
        return false;
    }

    client_sessions_.Remove(job.client_id, job.retired_session);
    return true;
}

void MasterService::RunTaskCleanupTick() {
    if (!IsStarted()) {
        return;
    }

    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    {
        auto write_access = task_manager_.get_write_access();
        write_access.prune_expired_tasks();
        write_access.prune_finished_tasks();
    }
    CleanupExpiredSoftPins(std::chrono::system_clock::now());
    CleanupExpiredDynamicReplicationState();
}

void MasterService::RunWeightReconciliationTick() {
    if (!IsStarted()) {
        return;
    }
    const auto now_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    // This shared tick budget bounds all revisions together, independently
    // of the per-revision member/byte caps. Explicit reconciliation rounds
    // use the configured per-revision caps without this background bound.
    weight_manager_.ReconcileWeightMetadataStoreOnce(now_ms, 32);
}

auto MasterService::UnmountSegment(const UUID& segment_id,
                                   const UUID& client_id)
    -> tl::expected<void, ErrorCode> {
    return UnmountSegmentImpl(segment_id, client_id, std::nullopt);
}

auto MasterService::CompleteGracefulUnmount(const UUID& segment_id,
                                            const UUID& client_id,
                                            uint64_t generation)
    -> tl::expected<void, ErrorCode> {
    return UnmountSegmentImpl(segment_id, client_id, generation);
}

auto MasterService::UnmountSegmentImpl(
    const UUID& segment_id, const UUID& client_id,
    std::optional<uint64_t> expected_graceful_generation)
    -> tl::expected<void, ErrorCode> {
    // Capacity must be available before PrepareUnmount releases the allocator.
    // Returning an error afterwards would make retries unable to recover the
    // missing retirement event from an already-deleted segment.
    std::optional<HaJournal::Reservation> reservation;
    std::optional<OpLogEntry> entry;
    if (ha_journal_.IsActive()) {
        auto reserved = ReserveBatchOpLogSlot();
        if (!reserved) return tl::make_unexpected(reserved.error());
        reservation.emplace(std::move(reserved.value()));
    }
    std::optional<RegionUnmountTxn> unmount_txn;
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    // 1. Prepare to unmount the segment by invalidating its lifetime
    {
        auto segment_access = segment_pool_.AcquireWriteAccess();
        const auto* mounted = segment_access.Catalog().Find(segment_id);
        if (mounted == nullptr ||
            !MatchesRegionMedia(mounted->kind, RegionMedia::MEMORY)) {
            return {};  // Unmount is idempotent for a missing segment.
        }
        if (expected_graceful_generation.has_value() &&
            (mounted->client_id != client_id ||
             mounted->status != SegmentStatus::GRACEFULLY_UNMOUNTING ||
             mounted->generation != *expected_graceful_generation)) {
            return {};  // Stale graceful-unmount timer.
        }
        if (reservation && !mounted->segment.te_endpoint.empty()) {
            SegmentUnmountOp op{mounted->segment.te_endpoint};
            auto bytes = struct_pack::serialize(op);
            entry.emplace();
            entry->op_type = OpType::SEGMENT_UNMOUNT;
            entry->tenant_id = TenantId::Default().value();
            entry->object_key = mounted->segment.te_endpoint;
            entry->payload = std::string(bytes.begin(), bytes.end());
            // PrepareUnmount invalidates the allocator, so validating at
            // Commit would be too late to preserve state on a rejected entry.
            if (!ValidateOpLogBatchEntry(*entry)) {
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
        }
        auto txn = expected_graceful_generation.has_value()
                       ? segment_access.PrepareGracefulUnmountCompletion(
                             segment_id, client_id,
                             *expected_graceful_generation, RegionMedia::MEMORY)
                       : segment_access.PrepareUnmount(segment_id, client_id,
                                                       RegionMedia::MEMORY);
        if (!txn) {
            if (txn.error() == ErrorCode::SEGMENT_NOT_FOUND ||
                (expected_graceful_generation.has_value() &&
                 txn.error() == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS)) {
                // Return OK because unmount is idempotent or the timer is
                // stale.
                return {};
            }
            return tl::make_unexpected(txn.error());
        }
        unmount_txn.emplace(std::move(*txn));
    }

    // A logged retirement schedules cleanup after durability below: its
    // reservation must not consume the slot needed by the cleanup's REMOVE.
    // Invalidating the allocator already makes these replicas unreadable.
    if (!entry) {
        if (enable_async_segment_cleanup_) {
            ScheduleReplicaCleanup();
        } else {
            ClearInvalidHandlesLocked();
        }
    }

    // 3. Commit the unmount operation
    {
        auto segment_access = segment_pool_.AcquireWriteAccess();
        auto err = unmount_txn->Commit(segment_access);
        if (err != ErrorCode::OK) {
            return tl::make_unexpected(err);
        }
    }

    if (entry) {
        auto persisted = PersistSegmentOpForHA(
            "UnmountSegment", std::move(*reservation), *entry,
            [this](const OpLogEntry&) { ScheduleReplicaCleanup(); });
        if (!persisted) return persisted;
    }
    NotifyPolicyCapacityChanged();
    return {};
}

auto MasterService::GracefulUnmountSegment(const UUID& segment_id,
                                           const UUID& client_id,
                                           uint64_t grace_period_ms)
    -> tl::expected<void, ErrorCode> {
    {
        std::unique_lock<std::shared_mutex> lock(master_state_mutex_);
        auto segment_access = segment_pool_.AcquireWriteAccess();

        auto generation = segment_access.BeginGracefulUnmount(
            segment_id, client_id, RegionMedia::MEMORY);
        if (!generation) {
            if (generation.error() == ErrorCode::SEGMENT_NOT_FOUND) {
                return {};
            }
            if (generation.error() == ErrorCode::INVALID_PARAMS) {
                const auto regions =
                    segment_access.Catalog().ClientRegions(client_id);
                const bool has_memory_region =
                    std::any_of(regions.begin(), regions.end(),
                                [](const MountedRegion& mounted) {
                                    return IsMemoryRegionKind(mounted.kind);
                                });
                if (!has_memory_region) {
                    return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
                }
            }
            return tl::make_unexpected(generation.error());
        }

        const auto expire_time = TimerScheduler::Clock::now() +
                                 std::chrono::milliseconds(grace_period_ms);
        graceful_unmount_deadlines_.Schedule(
            {segment_id, client_id, *generation}, expire_time);
    }
    const LifecycleState state = state_.load(std::memory_order_acquire);
    if (state != LifecycleState::kStopping &&
        state != LifecycleState::kStopped) {
        graceful_unmount_scheduler_.Start();
    }
    return {};
}

auto MasterService::UnmountNoFSegment(const UUID& segment_id,
                                      const UUID& client_id)
    -> tl::expected<void, ErrorCode> {
#ifndef USE_NOF
    LOG(ERROR) << "client_id=" << client_id << ", segment_id=" << segment_id
               << ", error=nof_pool_disabled";
    return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
#else
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    std::optional<RegionUnmountTxn> unmount_txn;

    // 1. Prepare to unmount the segment by invalidating its lifetime
    {
        auto segment_access = segment_pool_.AcquireWriteAccess();
        auto txn = segment_access.PrepareUnmount(segment_id, client_id,
                                                 RegionMedia::NOF);
        if (!txn) {
            if (txn.error() == ErrorCode::SEGMENT_NOT_FOUND) {
                // Return OK because this is an idempotent operation
                return {};
            }
            return tl::make_unexpected(txn.error());
        }
        unmount_txn.emplace(std::move(*txn));
    }  // Release the pool lock before long-running step 2 and avoid deadlocks

    // 2. Remove the metadata of the related objects
    ClearInvalidHandlesLocked();

    // 3. Commit the unmount operation
    auto segment_access = segment_pool_.AcquireWriteAccess();
    auto err = unmount_txn->Commit(segment_access);
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }
    {
        std::lock_guard<std::mutex> lock(nof_heartbeat_mutex_);
        nof_heartbeat_states_.erase(segment_id);
    }
    return {};
#endif
}

auto MasterService::ExistKey(const std::string& key, const TenantId& tenant_id)
    -> tl::expected<bool, ErrorCode> {
    return ExistKeyImpl(key, tenant_id, /*grant_lease=*/true);
}

auto MasterService::ProbeKey(const std::string& key, const TenantId& tenant_id)
    -> tl::expected<bool, ErrorCode> {
    return ExistKeyImpl(key, tenant_id, /*grant_lease=*/false);
}

auto MasterService::ExistKeyImpl(const std::string& key,
                                 const TenantId& tenant_id, bool grant_lease)
    -> tl::expected<bool, ErrorCode> {
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    MetadataAccessorRO accessor(this,
                                MakeObjectIdentityForRequest(key, tenant_id));
    if (!accessor.Exists()) {
        VLOG(1) << "key=" << key << ", info=object_not_found";
        return false;
    }

    return ReadExistence(accessor.Get(), MakeReadLeaseDeadline(grant_lease));
}

std::optional<std::chrono::system_clock::time_point>
MasterService::MakeReadLeaseDeadline(bool grant_lease) const {
    if (!grant_lease) {
        return std::nullopt;
    }
    return std::chrono::system_clock::now() +
           std::chrono::milliseconds(default_kv_lease_ttl_);
}

bool MasterService::ReadExistence(
    const ObjectMetadata& metadata,
    std::optional<std::chrono::system_clock::time_point> lease_deadline) const {
    if (!metadata.IsReadable()) {
        return false;
    }

    if (lease_deadline.has_value()) {
        // Protect the live object for a follow-up read. The boolean response
        // carries no descriptor or client-side deadline.
        metadata.ExtendReadLeaseTo(*lease_deadline);
    }
    return true;
}

std::vector<tl::expected<bool, ErrorCode>> MasterService::BatchExistKey(
    const std::vector<std::string>& keys, const TenantId& tenant_id) {
    return BatchExistKeyImpl(keys, tenant_id, /*grant_lease=*/true);
}

std::vector<tl::expected<bool, ErrorCode>> MasterService::BatchProbeKey(
    const GrantLeasePolicy& policy, const std::vector<std::string>& keys,
    const TenantId& tenant_id) {
    if (keys.empty()) return {};
    std::string_view invalid_reason;
    if (policy.lease_mode != ProbeLeaseMode::None &&
        policy.lease_mode != ProbeLeaseMode::LastHitOnly) {
        invalid_reason = "unknown lease mode";
    } else if (policy.lease_mode == ProbeLeaseMode::LastHitOnly) {
        if (policy.candidate_size == 0) {
            invalid_reason = "candidate_size is zero";
        } else if (keys.size() % policy.candidate_size != 0) {
            invalid_reason = "key count is not divisible by candidate_size";
        }
    }
    if (!invalid_reason.empty()) {
        LOG(WARNING) << "BatchProbeKey: " << invalid_reason
                     << ", lease_mode=" << static_cast<int>(policy.lease_mode)
                     << ", candidate_size=" << policy.candidate_size
                     << ", key_count=" << keys.size();
        return std::vector<tl::expected<bool, ErrorCode>>(
            keys.size(), tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    }

    auto results = BatchExistKeyImpl(keys, tenant_id, /*grant_lease=*/false);
    if (policy.lease_mode == ProbeLeaseMode::None) return results;

    const auto is_readable = [](const auto& result) {
        return result.has_value() && result.value();
    };
    for (size_t end = keys.size(); end > 0; end -= policy.candidate_size) {
        const size_t begin = end - policy.candidate_size;
        if (!std::all_of(results.begin() + begin, results.begin() + end,
                         is_readable)) {
            continue;
        }

        const std::vector<std::string> candidate(keys.begin() + begin,
                                                 keys.begin() + end);
        auto leased =
            BatchExistKeyImpl(candidate, tenant_id, /*grant_lease=*/true);
        // Recheck under each key's own lock. Publish the fresh
        // results so a candidate lost since probing cannot remain all-true.
        // Failed candidates may retain partial leases until their TTL expires.
        std::copy(leased.begin(), leased.end(), results.begin() + begin);
        if (std::all_of(leased.begin(), leased.end(), is_readable)) {
            break;
        }
    }
    return results;
}

std::vector<tl::expected<bool, ErrorCode>> MasterService::BatchExistKeyImpl(
    const std::vector<std::string>& keys, const TenantId& tenant_id,
    bool grant_lease) {
    const TenantId& normalized_tenant = ResolveRequestTenantId(tenant_id);
    std::vector<tl::expected<bool, ErrorCode>> results(
        keys.size(), tl::expected<bool, ErrorCode>(false));
    if (keys.empty()) {
        return results;
    }

    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    const metadata::Namespace* ns = namespaces_.Lookup(normalized_tenant);
    if (ns == nullptr) {
        return results;
    }

    const auto lease_deadline = MakeReadLeaseDeadline(grant_lease);
    ns->objects.BatchRead(keys, [&](size_t i, const ObjectMetadata& metadata) {
        if (ReadExistence(metadata, lease_deadline)) {
            results[i] = true;
        }
    });
    return results;
}

auto MasterService::GetAllKeys(const TenantId& tenant_id)
    -> tl::expected<std::vector<std::string>, ErrorCode> {
    std::vector<std::string> all_keys;
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    const metadata::Namespace* ns =
        namespaces_.Lookup(ResolveRequestTenantId(tenant_id));
    if (ns == nullptr) {
        return all_keys;
    }
    for (auto object : ns->objects.ReadCursor()) {
        const auto& metadata = object.metadata();
        if (!metadata.IsReadable()) {
            continue;
        }
        all_keys.push_back(object.key());
    }
    return all_keys;
}

auto MasterService::GetAllSegments()
    -> tl::expected<std::vector<std::string>, ErrorCode> {
    auto segment_access = segment_pool_.AcquireReadAccess();
    std::vector<std::string> all_segments;
    for (const auto& mounted : segment_access.Catalog().Regions()) {
        if (IsMemoryRegionKind(mounted.kind) &&
            mounted.status == SegmentStatus::OK) {
            all_segments.push_back(mounted.segment.name);
        }
    }
    return all_segments;
}

auto MasterService::GetAllNoFSegments()
    -> tl::expected<std::vector<NoFSegment>, ErrorCode> {
    auto mounted_segments =
        segment_pool_.AcquireReadAccess().SnapshotNoFRegions();

    std::vector<NoFSegment> result;
    result.reserve(mounted_segments.size());
    for (const auto& segment : mounted_segments) {
        result.push_back(segment.segment);
    }

    return result;
}

auto MasterService::GetNoFSegmentsByName(const std::string& segment_name)
    -> tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode> {
    const auto owners =
        segment_pool_.AcquireReadAccess().GetNoFRegionOwners(segment_name);
    if (owners.empty()) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    std::vector<NoFSegmentOwnerInfo> result;
    result.reserve(owners.size());
    for (const auto& owner : owners) {
        result.emplace_back(owner.segment_id, owner.client_id);
    }
    return result;
}

auto MasterService::GetSegmentsDetail()
    -> tl::expected<std::vector<SegmentDetailInfo>, ErrorCode> {
    auto segment_access = segment_pool_.AcquireReadAccess();

    std::vector<SegmentDetailInfo> result;
    for (const auto& mounted : segment_access.Catalog().Regions()) {
        if (!IsMemoryRegionKind(mounted.kind)) {
            continue;
        }
        const Segment& segment = mounted.segment;
        SegmentDetailInfo info;
        info.segment_name = segment.name;
        info.segment_id = segment.id;
        info.client_id = mounted.client_id;
        info.base_address = segment.base;
        info.size_bytes = segment.size;
        info.te_endpoint = segment.te_endpoint;
        info.protocol = segment.protocol;

        // Query segment status
        if (const auto* preferred =
                segment_access.Catalog().FindPreferredByName(
                    segment.name, RegionMedia::MEMORY)) {
            info.status = preferred->status;
        }

        // Query allocator used/capacity
        size_t used = 0, capacity = 0;
        (void)segment_access.QueryMemorySegmentUsage(segment.name, used,
                                                     capacity);
        info.allocator_used_bytes = used;
        info.allocator_capacity_bytes = capacity;

        result.push_back(std::move(info));
    }

    return result;
}

auto MasterService::QuerySegments(const std::string& segment)
    -> tl::expected<std::pair<size_t, size_t>, ErrorCode> {
    auto segment_access = segment_pool_.AcquireReadAccess();
    size_t used = 0, capacity = 0;
    auto err = segment_access.QueryMemorySegmentUsage(segment, used, capacity);
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }
    return std::make_pair(used, capacity);
}

auto MasterService::QuerySegmentStatus(const std::string& segment_name)
    -> tl::expected<SegmentStatus, ErrorCode> {
    auto segment_access = segment_pool_.AcquireReadAccess();
    const auto* mounted = segment_access.Catalog().FindPreferredByName(
        segment_name, RegionMedia::MEMORY);
    if (!mounted) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    return mounted->status;
}

auto MasterService::QuerySegmentStatusById(const UUID& segment_id)
    -> tl::expected<SegmentStatus, ErrorCode> {
    auto segment_access = segment_pool_.AcquireReadAccess();
    const auto* mounted = segment_access.Catalog().Find(segment_id);
    if (!mounted || !IsMemoryRegionKind(mounted->kind)) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    return mounted->status;
}

namespace {

// Same scoping rule the bounded path uses: an explicit tenant_id on the
// entry wins over the scoped key spelling.
std::pair<TenantId, std::string> ResolveStandbyObject(
    const StandbyObjectEntry& entry) {
    auto [scoped_tenant_id, user_key] = TenantId::ParseScopedKey(entry.key);
    TenantId tenant_id(entry.tenant_id);
    if (tenant_id.IsDefault() && !scoped_tenant_id.IsDefault()) {
        tenant_id = std::move(scoped_tenant_id);
    }
    return std::make_pair(std::move(tenant_id), std::move(user_key));
}

}  // namespace

// Binds a buffer restored onto a segment the owner has not mounted again to
// that segment's lifetime, so the replica it backs reports itself unreadable
// until the mount happens.
void BindAwaitingLifetime(
    const std::unordered_map<std::string, SegmentLifetime>& awaiting_lifetimes,
    const std::string& endpoint, AllocatedBuffer& buffer) {
    const auto awaiting = awaiting_lifetimes.find(endpoint);
    if (awaiting != awaiting_lifetimes.end()) {
        buffer.bindSegmentLifetime(awaiting->second);
    }
}

// One object a restore installs: the record it came from and the replicas
// its one part holds once the record's dead ones are dropped.
struct MasterService::PreparedObject {
    const StandbyObjectEntry* entry;
    TenantId tenant_id;
    std::string user_key;
    std::vector<Replica> replicas;
};

// Shared state for the tolerant legacy-snapshot restore (#3760): one bad
// entry or descriptor must not cost the whole index. Validation runs in
// three phases — cheap per-entry validation, ambiguity-discard overlap
// resolution, then construction for the survivors — and only segment-level
// structural corruption stays fail-fast. The bounded handoff path keeps its
// fail-fast chunk loop: its chunks stream from a metadata store the standby
// wrote from its own live index, so the contents are internally consistent
// by construction, and deferring overlap resolution across chunk installs
// would break the bounded-memory shape.
struct MasterService::LegacyRestoreContext {
    const std::vector<StandbyObjectEntry>& objects;
    const std::unordered_map<std::string, OrphanedSegment*>& orphan_by_alias;
    std::unordered_map<std::string, std::shared_ptr<BufferAllocatorBase>>&
        nof_allocators;
    std::unordered_map<std::string, uint64_t>& accounted_bytes;
    size_t& rejected_count;
    size_t& already_existing_count;
    std::vector<std::pair<TenantId, std::string>>& repair_remove_keys;
    std::vector<std::pair<TenantId, std::string>>& repair_canonical_keys;
    std::vector<std::pair<TenantId, route::ObjectRef>>& installed;
    // Owners of restored local-disk replicas; staged until the restore
    // commits.
    ClientSessionRegistry::RestoreBatch& owners;

    struct AcceptedEntry {
        const StandbyObjectEntry* entry;
        TenantId tenant_id;
        std::string user_key;
    };
    std::vector<AcceptedEntry> accepted;
    std::unordered_set<std::string> object_ids;
    // segment -> (address, size, index into `accepted`, descriptor index)
    std::unordered_map<
        const StandbySegmentInfo*,
        std::vector<std::tuple<uintptr_t, uint64_t, size_t, size_t>>>
        pending_ranges;
    std::unordered_map<size_t, std::unordered_set<size_t>> discarded_replicas;
    std::vector<PreparedObject> prepared;
};

void MasterService::NoteLegacyStandbyRejection(LegacyRestoreContext& ctx,
                                               const StandbyObjectEntry& entry,
                                               const char* reason) {
    ++ctx.rejected_count;
    LOG(WARNING) << "RestoreFromStandbySnapshot: skipping object, key="
                 << entry.key << ", reason=" << reason;
    MasterMetricManager::instance().inc_standby_restore_rejected_objects(
        reason);
}

tl::expected<void, ErrorCode> MasterService::ValidateLegacyStandbyEntries(
    LegacyRestoreContext& ctx) {
    for (const auto& entry : ctx.objects) {
        auto [tenant_id, user_key] = ResolveStandbyObject(entry);
        if (!tenant_id.IsValid()) {
            NoteLegacyStandbyRejection(ctx, entry, "invalid_tenant_id");
            continue;
        }
        // A record describes one object at one length: every replica it carries
        // has to describe that length.
        if (!ctx.object_ids.insert(tenant_id.MakeScopedKey(user_key)).second) {
            NoteLegacyStandbyRejection(ctx, entry, "duplicate_object");
            continue;
        }
        if (MetadataAccessorRO(this, {tenant_id, user_key}).IsPublished()) {
            NoteLegacyStandbyRejection(ctx, entry, "object_already_exists");
            ++ctx.already_existing_count;
            continue;
        }
        bool valid = true;
        // (segment, address, size, descriptor index) for this object's
        // live memory replicas. They join ctx.pending_ranges only after the
        // object is ctx.accepted, so a rejected object never leaves ranges
        // whose owner index a later ctx.accepted object would reuse.
        std::vector<
            std::tuple<const StandbySegmentInfo*, uintptr_t, uint64_t, size_t>>
            object_ranges;
        for (size_t desc_idx = 0; desc_idx < entry.metadata.replicas.size();
             ++desc_idx) {
            const auto& desc = entry.metadata.replicas[desc_idx];
            if (!desc.is_memory_replica()) {
                continue;
            }
            const auto& buffer = desc.get_memory_descriptor().buffer_descriptor;
            auto orphan_it =
                ctx.orphan_by_alias.find(buffer.transport_endpoint_);
            if (orphan_it == ctx.orphan_by_alias.end()) {
                NoteLegacyStandbyRejection(ctx, entry, "unknown_endpoint");
                valid = false;
                break;
            }
            if (buffer.size_ != entry.metadata.size || buffer.size_ == 0 ||
                buffer.buffer_address_ >
                    std::numeric_limits<uintptr_t>::max() - buffer.size_) {
                NoteLegacyStandbyRejection(ctx, entry,
                                           "invalid_memory_descriptor");
                valid = false;
                break;
            }
            if (desc.status != ReplicaStatus::REMOVED &&
                desc.status != ReplicaStatus::FAILED) {
                object_ranges.emplace_back(&orphan_it->second->info,
                                           buffer.buffer_address_, buffer.size_,
                                           desc_idx);
            }
        }
        if (!valid) {
            continue;
        }
        const size_t owner = ctx.accepted.size();
        ctx.accepted.push_back(
            {&entry, std::move(tenant_id), std::move(user_key)});
        for (const auto& [segment, addr, size, desc_idx] : object_ranges) {
            ctx.pending_ranges[segment].emplace_back(addr, size, owner,
                                                     desc_idx);
        }
    }

    // Overlap is ambiguity, not recency: the promotion context carries no
    // replay order (the standby snapshot enumerates unordered maps), so an
    // overlapping pair cannot prove which descriptor is newer. Every
    // descriptor in a transitively overlapping group is discarded,
    // replicas independent of the conflict are kept, and an object is
    // dropped only when no reliable replica remains (#3760).
    for (auto& [segment, ranges] : ctx.pending_ranges) {
        std::sort(ranges.begin(), ranges.end());
        size_t run_start = 0;
        while (run_start < ranges.size()) {
            const auto range_end = [&](size_t idx) -> uintptr_t {
                return std::get<0>(ranges[idx]) + std::get<1>(ranges[idx]);
            };
            size_t run_last = run_start;
            uintptr_t run_end = range_end(run_start);
            while (run_last + 1 < ranges.size() &&
                   std::get<0>(ranges[run_last + 1]) < run_end) {
                ++run_last;
                run_end = std::max(run_end, range_end(run_last));
            }
            if (run_last > run_start) {
                for (size_t j = run_start; j <= run_last; ++j) {
                    const auto& [addr, size, owner, desc_idx] = ranges[j];
                    ctx.discarded_replicas[owner].insert(desc_idx);
                    LOG(WARNING)
                        << "RestoreFromStandbySnapshot: discarding "
                        << "ambiguous overlapping replica, segment="
                        << segment->segment_name << ", addr=0x" << std::hex
                        << addr << "+0x" << size << std::dec
                        << ", key=" << ctx.accepted[owner].entry->key;
                }
            }
            run_start = run_last + 1;
        }
    }
    for (size_t owner = 0; owner < ctx.accepted.size(); ++owner) {
        auto& accepted_entry = ctx.accepted[owner];
        if (accepted_entry.entry == nullptr) {
            continue;
        }
        const auto discarded_it = ctx.discarded_replicas.find(owner);
        size_t reliable = 0;
        const auto& descriptors = accepted_entry.entry->metadata.replicas;
        for (size_t desc_idx = 0; desc_idx < descriptors.size(); ++desc_idx) {
            const auto& desc = descriptors[desc_idx];
            if (desc.status == ReplicaStatus::REMOVED ||
                desc.status == ReplicaStatus::FAILED ||
                (discarded_it != ctx.discarded_replicas.end() &&
                 discarded_it->second.contains(desc_idx))) {
                continue;
            }
            ++reliable;
        }
        if (reliable == 0) {
            // Covers both overlap casualties and objects that arrived with
            // every replica already REMOVED/FAILED: an object with no
            // readable replica is dropped instead of lingering as
            // metadata-only, and the durable REMOVE below stops a later
            // promotion from replaying it.
            NoteLegacyStandbyRejection(ctx, *accepted_entry.entry,
                                       "no_reliable_replica");
            ctx.repair_remove_keys.emplace_back(accepted_entry.tenant_id,
                                                accepted_entry.user_key);
            accepted_entry.entry = nullptr;
        } else if (discarded_it != ctx.discarded_replicas.end()) {
            // Survives with some descriptors discarded: the canonical
            // repair record carries only the survivors.
            ctx.repair_canonical_keys.emplace_back(accepted_entry.tenant_id,
                                                   accepted_entry.user_key);
        }
    }

    return {};
}

tl::expected<void, ErrorCode> MasterService::ConstructLegacyStandbyReplicas(
    LegacyRestoreContext& ctx) {
    // Construction phase: build replicas and accounting for survivors
    // only.
    for (size_t owner = 0; owner < ctx.accepted.size(); ++owner) {
        const auto& accepted_entry = ctx.accepted[owner];
        if (accepted_entry.entry == nullptr) {
            continue;
        }
        const auto& entry = *accepted_entry.entry;
        const auto& standby_meta = entry.metadata;
        const auto discarded_it = ctx.discarded_replicas.find(owner);
        std::vector<Replica> replicas;
        replicas.reserve(standby_meta.replicas.size());
        bool construction_ok = true;
        // Per-object bytes join the segment totals only once the whole
        // object validates, so a mid-construction rejection never leaves
        // phantom accounting behind for later capacity checks or metrics.
        std::unordered_map<std::string, uint64_t> object_bytes;

        for (size_t desc_idx = 0; desc_idx < standby_meta.replicas.size();
             ++desc_idx) {
            if (discarded_it != ctx.discarded_replicas.end() &&
                discarded_it->second.contains(desc_idx)) {
                continue;
            }
            const auto& desc = standby_meta.replicas[desc_idx];
            if (desc.is_memory_replica()) {
                const auto& buffer =
                    desc.get_memory_descriptor().buffer_descriptor;
                OrphanedSegment* orphan =
                    ctx.orphan_by_alias.at(buffer.transport_endpoint_);
                const StandbySegmentInfo& segment = orphan->info;
                if (desc.status != ReplicaStatus::REMOVED &&
                    desc.status != ReplicaStatus::FAILED) {
                    const uint64_t used =
                        ctx.accounted_bytes[segment.segment_name] +
                        object_bytes[segment.segment_name];
                    if (used > segment.capacity ||
                        buffer.size_ > segment.capacity - used) {
                        NoteLegacyStandbyRejection(ctx, entry,
                                                   "capacity_overflow");
                        construction_ok = false;
                        break;
                    }
                    object_bytes[segment.segment_name] += buffer.size_;
                }

                auto restored_buffer = std::make_unique<AllocatedBuffer>(
                    orphan->keepalive, buffer);
                restored_buffer->bindSegmentLifetime(orphan->lifetime);
                replicas.push_back(
                    Replica(desc.id, std::move(restored_buffer), desc.status));
            } else if (desc.is_nof_replica()) {
                const auto& buffer =
                    desc.get_nof_descriptor().buffer_descriptor;
                if (buffer.size_ != standby_meta.size || buffer.size_ == 0) {
                    NoteLegacyStandbyRejection(ctx, entry,
                                               "invalid_nof_descriptor");
                    construction_ok = false;
                    break;
                }
                auto& alloc = ctx.nof_allocators[buffer.transport_endpoint_];
                if (!alloc) {
                    alloc = std::make_shared<DummyBufferAllocator>(
                        buffer.transport_endpoint_, buffer.transport_endpoint_);
                }
                replicas.push_back(Replica(
                    desc.id, std::make_unique<AllocatedBuffer>(alloc, buffer),
                    desc.status, ReplicaType::NOF_SSD));
            } else if (desc.is_disk_replica()) {
                const auto& disk_desc = desc.get_disk_descriptor();
                if (disk_desc.object_size != standby_meta.size) {
                    NoteLegacyStandbyRejection(ctx, entry,
                                               "invalid_disk_descriptor");
                    construction_ok = false;
                    break;
                }
                replicas.push_back(Replica(desc.id, disk_desc.file_path,
                                           disk_desc.object_size, desc.status));
            } else if (desc.is_local_disk_replica()) {
                const auto& local_disk_desc = desc.get_local_disk_descriptor();
                if (local_disk_desc.object_size != standby_meta.size) {
                    NoteLegacyStandbyRejection(ctx, entry,
                                               "invalid_local_disk_descriptor");
                    construction_ok = false;
                    break;
                }
                replicas.push_back(Replica(
                    desc.id, local_disk_desc.client_id,
                    local_disk_desc.object_size,
                    local_disk_desc.transport_endpoint, desc.status,
                    ctx.owners.FindOrCreate(local_disk_desc.client_id)));
            } else if (desc.is_dfs_replica()) {
                const auto& dfs_desc = desc.get_dfs_descriptor();
                if (!kvcs_manager_.IsEnabled() ||
                    dfs_desc.object_size != standby_meta.size) {
                    NoteLegacyStandbyRejection(ctx, entry,
                                               "invalid_dfs_descriptor");
                    construction_ok = false;
                    break;
                }
                replicas.push_back(Replica(desc.id, dfs_desc, desc.status));
            } else {
                LOG(ERROR) << "RestoreFromStandbySnapshot: unsupported replica "
                           << "descriptor, tenant="
                           << accepted_entry.tenant_id.value()
                           << ", key=" << accepted_entry.user_key;
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            if (!construction_ok) {
                break;
            }
        }
        if (!construction_ok) {
            continue;
        }
        for (const auto& [segment_name, bytes] : object_bytes) {
            ctx.accounted_bytes[segment_name] += bytes;
        }
        ctx.prepared.push_back(
            {accepted_entry.entry, std::move(accepted_entry.tenant_id),
             std::move(accepted_entry.user_key), std::move(replicas)});
    }

    return {};
}

tl::expected<size_t, ErrorCode> MasterService::InstallLegacyStandbyObjects(
    LegacyRestoreContext& ctx) {
    const size_t restored_count = ctx.prepared.size();
    // A snapshot whose objects all fail to land is a failed restore, not
    // an empty cluster: reporting success here would let the supervisor
    // serve on zero state. Duplicates of already-served objects are the
    // exception, since their state is present already. How partial
    // restores gate serving is N07/N08 scope (#3808), not this stop-gap.
    if (!ctx.objects.empty() && restored_count == 0 &&
        ctx.already_existing_count < ctx.objects.size()) {
        LOG(ERROR) << "RestoreFromStandbySnapshot: every standby object "
                   << "was rejected, objects=" << ctx.objects.size()
                   << ", rejected=" << ctx.rejected_count;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    if (auto published = PublishRestoredObjects(ctx.prepared, ctx.installed,
                                                ctx.orphan_by_alias);
        !published) {
        return tl::make_unexpected(published.error());
    }
    return restored_count;
}

tl::expected<void, ErrorCode> MasterService::PublishRestoredObjects(
    std::vector<PreparedObject>& objects,
    std::vector<std::pair<TenantId, route::ObjectRef>>& installed,
    const std::unordered_map<std::string, OrphanedSegment*>& orphan_by_alias) {
    for (const auto& object : objects) {
        if (MetadataAccessorRO(this, {object.tenant_id, object.user_key})
                .IsPublished()) {
            return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
        }
    }

    const auto now = std::chrono::system_clock::now();
    for (auto& object : objects) {
        const auto& standby_meta = object.entry->metadata;
        MetadataAccessorRW accessor(this, {object.tenant_id, object.user_key},
                                    MetadataAccessorRW::CreateKey{});
        if (accessor.IsPublished()) {
            // The pass above found none, and a restore runs with every
            // writer held off, so this is a key the objects name twice.
            return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
        }
        const route::Generation generation = accessor.Publish(
            /*part_count=*/1, standby_meta.group_id, standby_meta.data_type,
            standby_meta.hard_pinned.value_or(false), std::nullopt,
            standby_meta.residency_affinity_id.value_or(""),
            standby_meta.kv_cache_kind.value_or(KVCacheKind::UNSPECIFIED));
        auto& metadata = accessor.Get();
        auto begin_write = metadata.BeginWrite(
            /*index=*/0, standby_meta.size, std::move(object.replicas),
            standby_meta.client_id, standby_meta.session_id.value_or(""), now);
        if (!begin_write) {
            LOG(ERROR) << "RestoreFromStandbySnapshot: could not install "
                       << "key=" << object.user_key
                       << ", error=" << static_cast<int>(begin_write.error());
            return tl::make_unexpected(begin_write.error());
        }
        metadata.MutablePart(0).SetChecksum(standby_meta.object_checksum);
        // Counted like a LOCAL_DISK replica added, since erasing the object
        // uncounts it. The group lease came with the publication.
        SyncCacheTotalAccounting(metadata);
        KvEventPublisher::SeedRestoredObject(metadata, accessor.GetState());
        route::ObjectRef ref{object.user_key, generation};
        // Record each live memory replica on its orphaned segment while the
        // object is already held, avoiding a second pass over installed keys.
        if (!orphan_by_alias.empty()) {
            metadata.VisitReplicas([&](const Replica& replica) {
                if (!replica.is_live_memory_replica()) {
                    return;
                }
                const auto endpoint = replica.transport_endpoint();
                if (!endpoint) {
                    return;
                }
                auto orphan_it = orphan_by_alias.find(*endpoint);
                if (orphan_it != orphan_by_alias.end()) {
                    orphan_it->second->replicas_by_tenant[object.tenant_id]
                        .push_back({ref, replica.id()});
                }
            });
        }
        installed.emplace_back(object.tenant_id, std::move(ref));
    }
    return {};
}

tl::expected<void, ErrorCode> MasterService::SetSegmentStatus(
    const std::string& segment_name, SegmentStatus status) {
    if (status != SegmentStatus::OK && status != SegmentStatus::DRAINING) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto segment_access = segment_pool_.AcquireWriteAccess();
    if (segment_access.IsDrainSourceFenced(segment_name)) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    const auto* mounted = segment_access.Catalog().FindPreferredByName(
        segment_name, RegionMedia::MEMORY);
    if (!mounted) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    if (mounted->status != SegmentStatus::OK &&
        mounted->status != SegmentStatus::DRAINING) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto err = segment_access.SetSegmentStatusByName(segment_name, status);
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }
    return {};
}

tl::expected<void, ErrorCode> MasterService::RestoreFromStandbySnapshot(
    const std::vector<StandbyObjectEntry>& objects,
    uint64_t initial_oplog_sequence_id,
    const std::vector<StandbySegmentInfo>& segments,
    const WeightMetadataSnapshot& weight_metadata) {
    return RestoreFromStandbyState(&objects, nullptr, initial_oplog_sequence_id,
                                   segments, objects.size(), std::nullopt,
                                   &weight_metadata);
}

tl::expected<void, ErrorCode> MasterService::RestoreFromBatchOpLogPromotion(
    const BatchOpLogPromotionHandoff& handoff, size_t chunk_object_count) {
    if (!handoff.metadata_store) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return RestoreFromBatchOpLogPromotion(
        *handoff.metadata_store, handoff.applied_cursor, handoff.segments,
        handoff.max_replica_id, chunk_object_count);
}

tl::expected<void, ErrorCode> MasterService::RestoreFromBatchOpLogPromotion(
    const StandbyMetadataStore& metadata_store, DurablePrefix applied_cursor,
    const std::vector<StandbySegmentInfo>& segments, ReplicaID max_replica_id,
    size_t chunk_object_count) {
    if (chunk_object_count == 0 ||
        ((applied_cursor.batch_id == 0) != (applied_cursor.last_seq == 0))) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return RestoreFromStandbyState(nullptr, &metadata_store,
                                   applied_cursor.last_seq, segments,
                                   chunk_object_count, max_replica_id, nullptr);
}

tl::expected<void, ErrorCode> MasterService::RestoreFromStandbyState(
    const std::vector<StandbyObjectEntry>* legacy_objects,
    const StandbyMetadataStore* metadata_store,
    uint64_t initial_oplog_sequence_id,
    const std::vector<StandbySegmentInfo>& segments, size_t chunk_object_count,
    std::optional<ReplicaID> expected_max_replica_id,
    const WeightMetadataSnapshot* legacy_weight_metadata) {
    // A private candidate can retry from kInit or kRestoreFailed until Start()
    // or RequestStop() closes restore admission. kRestoring excludes a second
    // restore while the first rewrites metadata outside
    // lifecycle_control_mutex_.
    {
        std::lock_guard<std::mutex> lock(lifecycle_control_mutex_);
        LifecycleState expected = state_.load(std::memory_order_acquire);
        if (expected != LifecycleState::kInit &&
            expected != LifecycleState::kRestoreFailed) {
            LOG(ERROR) << "RestoreFromStandbyState: refusing restore in state="
                       << LifecycleStateToString(expected);
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        if (!state_.compare_exchange_strong(
                expected, LifecycleState::kRestoring, std::memory_order_acq_rel,
                std::memory_order_acquire)) {
            LOG(ERROR) << "RestoreFromStandbyState: refusing restore in state="
                       << LifecycleStateToString(expected);
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
    }

    auto result = RestoreFromStandbyStateCore(
        legacy_objects, metadata_store, initial_oplog_sequence_id, segments,
        chunk_object_count, expected_max_replica_id, legacy_weight_metadata);

    const LifecycleState next = result.has_value()
                                    ? LifecycleState::kInit
                                    : LifecycleState::kRestoreFailed;
    LifecycleState expected = LifecycleState::kRestoring;
    if (state_.compare_exchange_strong(expected, next,
                                       std::memory_order_acq_rel,
                                       std::memory_order_acquire)) {
        LOG(INFO) << "Master lifecycle -> " << LifecycleStateToString(next);
    } else {
        LOG(INFO) << "Master lifecycle remained "
                  << LifecycleStateToString(expected) << " after restore";
    }
    return result;
}

tl::expected<void, ErrorCode> MasterService::RestoreFromStandbyStateCore(
    const std::vector<StandbyObjectEntry>* legacy_objects,
    const StandbyMetadataStore* metadata_store,
    uint64_t initial_oplog_sequence_id,
    const std::vector<StandbySegmentInfo>& segments, size_t chunk_object_count,
    std::optional<ReplicaID> expected_max_replica_id,
    const WeightMetadataSnapshot* legacy_weight_metadata) {
    if (dfs_manager_.IsEnabled()) {
        LOG(ERROR) << "RestoreFromStandbySnapshot: DFS allocator state "
                      "restoration is not supported";
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    if ((legacy_objects == nullptr) == (metadata_store == nullptr) ||
        (metadata_store && chunk_object_count == 0) ||
        (legacy_objects && legacy_weight_metadata == nullptr)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const WeightMetadataSnapshot weight_metadata =
        metadata_store ? metadata_store->SnapshotWeightMetadata()
                       : *legacy_weight_metadata;
    if (!ValidateWeightMetadataSnapshot(weight_metadata)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    // Exclude registration/removal before taking the snapshot lock. Restore
    // holds the lifecycle barrier, not the registry lock, so Ping can continue.
    auto restore = client_sessions_.BeginRestore();
    std::unique_lock snapshot_lock(master_state_mutex_);
    // The ordered writer initializes its sequence from durable_prefix.
    const auto& resolve_standby_object = ResolveStandbyObject;

    ReplicaID max_live_id = 0;
    if (metadata_store) {
        if (!expected_max_replica_id ||
            !metadata_store->ValidateReplicaIds(max_live_id) ||
            max_live_id != *expected_max_replica_id) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    } else {
        for (const auto& entry : *legacy_objects) {
            auto [tenant_id, user_key] = resolve_standby_object(entry);
            std::unordered_set<ReplicaID> object_replica_ids;
            for (const auto& desc : entry.metadata.replicas) {
                if (desc.id == 0 ||
                    desc.id == std::numeric_limits<ReplicaID>::max() ||
                    !object_replica_ids.insert(desc.id).second) {
                    LOG(ERROR)
                        << "RestoreFromStandbySnapshot: invalid or duplicate "
                        << "replica id=" << desc.id
                        << ", tenant=" << tenant_id.value()
                        << ", key=" << user_key;
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                }
                max_live_id = std::max(max_live_id, desc.id);
            }
        }
    }

    std::vector<OrphanedSegment> orphans;
    orphans.reserve(segments.size());
    std::vector<bool> orphan_readable;
    orphan_readable.reserve(segments.size());
    // Maps both transport_endpoint and segment_name to the entry in `orphans`
    // (whose addresses stay stable because of the reserve above).
    std::unordered_map<std::string, OrphanedSegment*> orphan_by_alias;
    std::unordered_map<std::string, std::shared_ptr<BufferAllocatorBase>>
        restored_nof_allocators_map;
    for (const auto& seg : segments) {
        if (!seg.is_memory_segment) {
            continue;
        }
        if (seg.segment_name.empty() || seg.transport_endpoint.empty() ||
            seg.capacity == 0) {
            LOG(ERROR) << "RestoreFromStandbySnapshot: invalid memory segment "
                       << "name=" << seg.segment_name
                       << ", endpoint=" << seg.transport_endpoint
                       << ", capacity=" << seg.capacity;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (orphan_by_alias.contains(seg.transport_endpoint) ||
            (seg.segment_name != seg.transport_endpoint &&
             orphan_by_alias.contains(seg.segment_name))) {
            LOG(ERROR)
                << "RestoreFromStandbySnapshot: ambiguous memory segment "
                << "name=" << seg.segment_name
                << ", endpoint=" << seg.transport_endpoint;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }

        // Take over the live orphan only on an exact endpoint match.
        // Restored buffers hold their allocator by weak_ptr, so a later
        // snapshot that replaces the orphan must not expire the buffers an
        // earlier snapshot restored onto the same endpoint, and the remount
        // still has to find those replicas. A name match with a changed
        // endpoint is a different physical segment: reusing its allocator
        // would make the replica report the stale endpoint and look readable
        // before the new endpoint remounts.
        const bool already_mounted =
            segment_pool_.AcquireReadAccess().HasSegmentByEndpoint(
                seg.transport_endpoint);
        OrphanedSegment orphan;
        orphan.info = seg;
        if (const auto* previous =
                orphaned_segments_.FindAtEndpoint(seg.transport_endpoint)) {
            orphan.keepalive = previous->keepalive;
            orphan.lifetime = previous->lifetime;
            orphan.charged_bytes = previous->charged_bytes;
            orphan.replicas_by_tenant = previous->replicas_by_tenant;
        } else {
            orphan.keepalive = std::make_shared<DummyBufferAllocator>(
                seg.segment_name, seg.transport_endpoint);
            orphan.lifetime = SegmentLifetime::Standby(already_mounted);
        }
        orphans.push_back(std::move(orphan));
        orphan_readable.push_back(already_mounted);
        OrphanedSegment* slot = &orphans.back();
        orphan_by_alias.emplace(slot->info.transport_endpoint, slot);
        if (slot->info.segment_name != slot->info.transport_endpoint) {
            orphan_by_alias.emplace(slot->info.segment_name, slot);
        }
    }

    // Batch restore spans chunks, so it needs an ordered cross-chunk index.
    std::unordered_map<const StandbySegmentInfo*, std::map<uintptr_t, uint64_t>>
        bounded_memory_ranges;
    std::unordered_map<std::string, uint64_t> restored_accounted_memory_bytes;
    size_t restored_object_count = 0;
    size_t dropped_stale_replica_count = 0;
    size_t skipped_stale_object_count = 0;

    size_t rejected_count = 0;
    // Objects skipped because the live index already holds them are not
    // losses: their state is present, just not from this snapshot.
    size_t already_existing_count = 0;
    // Conflict-derived discards become durable repair records after the index
    // installs, so a later promotion cannot replay them: full drops as
    // key-level REMOVE, partial discards as a canonical PUT_END carrying only
    // the survivors.
    std::vector<std::pair<TenantId, std::string>> repair_remove_keys;
    std::vector<std::pair<TenantId, std::string>> repair_canonical_keys;
    // The publications this call installed, so a failed restore can roll its
    // own state back before reporting the error.
    std::vector<std::pair<TenantId, route::ObjectRef>> installed;

    const auto restore_chunk =
        [&](const std::vector<StandbyObjectEntry>& objects)
        -> tl::expected<void, ErrorCode> {
        std::vector<PreparedObject> prepared;
        std::unordered_set<std::string> chunk_object_ids;
        size_t chunk_skipped_objects = 0;
        for (const auto& entry : objects) {
            auto [tenant_id, user_key] = resolve_standby_object(entry);
            if (!tenant_id.IsValid()) {
                LOG(ERROR) << "RestoreFromStandbySnapshot: invalid tenant_id="
                           << entry.tenant_id << ", key=" << entry.key;
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            if (!chunk_object_ids.insert(tenant_id.MakeScopedKey(user_key))
                     .second) {
                LOG(ERROR)
                    << "RestoreFromStandbySnapshot: duplicate object, tenant="
                    << tenant_id.value() << ", key=" << user_key;
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            if (MetadataAccessorRO(this, {tenant_id, user_key}).IsPublished()) {
                LOG(ERROR)
                    << "RestoreFromStandbySnapshot: object already exists, "
                    << "tenant=" << tenant_id.value() << ", key=" << user_key;
                return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
            }
            const auto& standby_meta = entry.metadata;
            std::vector<Replica> replicas;
            replicas.reserve(standby_meta.replicas.size());
            bool dropped_stale_replica = false;

            for (const auto& desc : standby_meta.replicas) {
                if (desc.is_memory_replica()) {
                    const auto& buffer =
                        desc.get_memory_descriptor().buffer_descriptor;
                    auto orphan_it =
                        orphan_by_alias.find(buffer.transport_endpoint_);
                    if (orphan_it == orphan_by_alias.end()) {
                        // The snapshot can still carry replicas on segments
                        // that were unloaded before the handoff. Those are
                        // gone for good, so drop just these replicas instead
                        // of failing the whole promotion.
                        LOG(WARNING)
                            << "RestoreFromStandbySnapshot: dropping replica "
                            << "id=" << desc.id << " on unknown memory "
                            << "endpoint=" << buffer.transport_endpoint_
                            << ", tenant=" << tenant_id.value()
                            << ", key=" << user_key;
                        ++dropped_stale_replica_count;
                        dropped_stale_replica = true;
                        continue;
                    }
                    if (buffer.size_ != standby_meta.size ||
                        buffer.size_ == 0 ||
                        buffer.buffer_address_ >
                            std::numeric_limits<uintptr_t>::max() -
                                buffer.size_) {
                        LOG(ERROR)
                            << "RestoreFromStandbySnapshot: invalid memory "
                            << "descriptor, tenant=" << tenant_id.value()
                            << ", key=" << user_key;
                        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                    }

                    OrphanedSegment* orphan = orphan_it->second;
                    const auto* segment = &orphan->info;
                    if (desc.status != ReplicaStatus::REMOVED &&
                        desc.status != ReplicaStatus::FAILED) {
                        auto& bytes =
                            restored_accounted_memory_bytes[segment
                                                                ->segment_name];
                        if (bytes > segment->capacity ||
                            buffer.size_ > segment->capacity - bytes) {
                            LOG(ERROR)
                                << "RestoreFromStandbySnapshot: memory "
                                   "descriptors exceed segment capacity, "
                                   "segment="
                                << segment->segment_name;
                            return tl::make_unexpected(
                                ErrorCode::INVALID_PARAMS);
                        }
                        auto& ranges = bounded_memory_ranges[segment];
                        auto next = ranges.lower_bound(buffer.buffer_address_);
                        const uintptr_t end =
                            buffer.buffer_address_ + buffer.size_;
                        if ((next != ranges.end() && end > next->first) ||
                            (next != ranges.begin() &&
                             std::prev(next)->first + std::prev(next)->second >
                                 buffer.buffer_address_)) {
                            LOG(ERROR) << "RestoreFromStandbySnapshot: "
                                          "overlapping "
                                          "memory descriptors";
                            return tl::make_unexpected(
                                ErrorCode::INVALID_PARAMS);
                        }
                        ranges.emplace(buffer.buffer_address_, buffer.size_);
                        bytes += buffer.size_;
                    }

                    auto restored_buffer = std::make_unique<AllocatedBuffer>(
                        orphan->keepalive, buffer);
                    restored_buffer->bindSegmentLifetime(orphan->lifetime);
                    replicas.push_back(Replica(
                        desc.id, std::move(restored_buffer), desc.status));
                } else if (desc.is_nof_replica()) {
                    const auto& buffer =
                        desc.get_nof_descriptor().buffer_descriptor;
                    if (buffer.size_ != standby_meta.size ||
                        buffer.size_ == 0) {
                        LOG(ERROR) << "RestoreFromStandbySnapshot: invalid NoF "
                                   << "descriptor, tenant=" << tenant_id.value()
                                   << ", key=" << user_key;
                        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                    }
                    auto& alloc =
                        restored_nof_allocators_map[buffer.transport_endpoint_];
                    if (!alloc) {
                        alloc = std::make_shared<DummyBufferAllocator>(
                            buffer.transport_endpoint_,
                            buffer.transport_endpoint_);
                    }
                    auto restored_buffer =
                        std::make_unique<AllocatedBuffer>(alloc, buffer);
                    replicas.push_back(
                        Replica(desc.id, std::move(restored_buffer),
                                desc.status, ReplicaType::NOF_SSD));
                } else if (desc.is_disk_replica()) {
                    const auto& disk_desc = desc.get_disk_descriptor();
                    if (disk_desc.object_size != standby_meta.size) {
                        LOG(ERROR)
                            << "RestoreFromStandbySnapshot: invalid disk "
                            << "descriptor, tenant=" << tenant_id.value()
                            << ", key=" << user_key;
                        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                    }
                    replicas.push_back(Replica(desc.id, disk_desc.file_path,
                                               disk_desc.object_size,
                                               desc.status));
                } else if (desc.is_local_disk_replica()) {
                    const auto& local_disk_desc =
                        desc.get_local_disk_descriptor();
                    if (local_disk_desc.object_size != standby_meta.size) {
                        LOG(ERROR)
                            << "RestoreFromStandbySnapshot: invalid local disk "
                            << "descriptor, tenant=" << tenant_id.value()
                            << ", key=" << user_key;
                        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                    }
                    replicas.push_back(Replica(
                        desc.id, local_disk_desc.client_id,
                        local_disk_desc.object_size,
                        local_disk_desc.transport_endpoint, desc.status,
                        restore.FindOrCreate(local_disk_desc.client_id)));
                } else if (desc.is_dfs_replica()) {
                    const auto& dfs_desc = desc.get_dfs_descriptor();
                    if (!kvcs_manager_.IsEnabled() ||
                        dfs_desc.object_size != standby_meta.size) {
                        LOG(ERROR)
                            << "RestoreFromStandbySnapshot: invalid DFS "
                               "descriptor, tenant="
                            << tenant_id.value() << ", key=" << user_key
                            << ", descriptor_size=" << dfs_desc.object_size
                            << ", expected_size=" << standby_meta.size;
                        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                    }
                    replicas.push_back(Replica(desc.id, dfs_desc, desc.status));
                } else {
                    LOG(ERROR)
                        << "RestoreFromStandbySnapshot: unsupported replica "
                        << "descriptor, tenant=" << tenant_id.value()
                        << ", key=" << user_key;
                    return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                }
            }
            if (replicas.empty() && dropped_stale_replica) {
                // An object whose every replica sat on an unloaded segment is
                // gone, and a record with no replica serves nothing.
                LOG(WARNING) << "RestoreFromStandbySnapshot: skipping object "
                                "with no surviving replicas, tenant="
                             << tenant_id.value() << ", key=" << user_key;
                ++chunk_skipped_objects;
                continue;
            }
            prepared.push_back({&entry, std::move(tenant_id),
                                std::move(user_key), std::move(replicas)});
        }

        if (auto published =
                PublishRestoredObjects(prepared, installed, orphan_by_alias);
            !published) {
            return tl::make_unexpected(published.error());
        }
        restored_object_count += objects.size() - chunk_skipped_objects;
        skipped_stale_object_count += chunk_skipped_objects;
        return {};
    };

    if (legacy_objects) {
        LegacyRestoreContext legacy_ctx{*legacy_objects,
                                        orphan_by_alias,
                                        restored_nof_allocators_map,
                                        restored_accounted_memory_bytes,
                                        rejected_count,
                                        already_existing_count,
                                        repair_remove_keys,
                                        repair_canonical_keys,
                                        installed,
                                        restore};
        if (auto r = ValidateLegacyStandbyEntries(legacy_ctx); !r) {
            return tl::make_unexpected(r.error());
        }
        if (auto r = ConstructLegacyStandbyReplicas(legacy_ctx); !r) {
            return tl::make_unexpected(r.error());
        }
        auto installed = InstallLegacyStandbyObjects(legacy_ctx);
        if (!installed) {
            return tl::make_unexpected(installed.error());
        }
        restored_object_count += *installed;
    } else {
        // Copy, do not drain. The supervisor keeps the promotion handoff
        // until serving is established so a failed restore or a lost lease
        // can still PreservePromotionBaseline from the applied cursor.
        std::vector<StandbyObjectEntry> objects;
        auto cursor = metadata_store->BeginSnapshotTraversal();
        for (;;) {
            if (!metadata_store->CopyNextSnapshotChunk(chunk_object_count,
                                                       cursor, objects)) {
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            if (objects.empty()) {
                break;
            }
            auto restored = restore_chunk(objects);
            if (!restored) {
                return restored;
            }
        }
    }

    // A failed restore leaves nothing behind: installed keys go back out
    // through the canonical removal, and staged orphans, NoF allocators, and
    // owner sessions in `restore` are simply discarded on scope exit without
    // touching `orphaned_segments_`. The orphan table is swapped in only once
    // the restore can no longer fail.
    const auto rollback_restored_state = [&]() {
        for (const auto& [tenant, ref] : installed) {
            MetadataAccessorRW accessor(this, tenant, ref);
            if (accessor.IsPublished()) {
                accessor.Erase();
            }
        }
        NotifyPolicyRestored();
    };

    if (max_live_id != 0) {
        const ReplicaID desired_next_id = max_live_id + 1;
        ReplicaID current_next_id = Replica::next_id_.load();
        while (current_next_id < desired_next_id &&
               !Replica::next_id_.compare_exchange_weak(current_next_id,
                                                        desired_next_id)) {
        }
    }

    NotifyPolicyRestored();

    auto restored_weight_metadata =
        weight_manager_.RestoreSnapshot(weight_metadata);
    if (!restored_weight_metadata) {
        // Same fail-closed contract as the repair paths below: leave nothing
        // behind; uncommitted owner sessions in `restore` drop on return.
        rollback_restored_state();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Durable repair for conflict-derived discards: a later promotion must
    // not replay what this one dropped. The whole repair set goes out as one
    // indivisible batch record (REMOVE for full drops, canonical PUT_END
    // carrying only the survivors for partial ones), and the restore fails
    // unless that record becomes durable, so the candidate never serves an
    // index whose discards could resurrect. Committing the entries one by
    // one would let the set split across batch records, and a durable
    // prefix covering only part of it leaves exactly one side of a conflict
    // pair able to survive a later replay on its own. With no OpLog
    // configured there is nothing to replay into, so the local filter
    // stands alone. With OpLog enabled but no writer available (e.g. no HA
    // backend connection string), a filtered discard would be silently
    // unrepaired, so the restore fails explicitly instead.
    if ((!repair_remove_keys.empty() || !repair_canonical_keys.empty()) &&
        ha_journal_.IsEnabled() && !ha_journal_.IsActive()) {
        LOG(ERROR) << "RestoreFromStandbySnapshot: conflict discards need "
                      "durable repair but no OpLog writer is available; "
                      "failing the restore";
        rollback_restored_state();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if ((!repair_remove_keys.empty() || !repair_canonical_keys.empty()) &&
        ha_journal_.IsActive()) {
        // A private candidate may start the journal for durable repair,
        // never the KV publisher or business workers.
        if (auto err = ha_journal_.Start(); err != ErrorCode::OK) {
            RequestStop();
            rollback_restored_state();
            return tl::make_unexpected(err);
        }
        std::vector<OpLogEntry> repair_entries;
        repair_entries.reserve(repair_remove_keys.size() +
                               repair_canonical_keys.size());
        for (const auto& [tenant, key] : repair_remove_keys) {
            OpLogEntry entry;
            entry.op_type = OpType::REMOVE;
            entry.tenant_id = tenant.value();
            entry.object_key = key;
            repair_entries.push_back(std::move(entry));
        }
        for (const auto& [tenant, key] : repair_canonical_keys) {
            MetadataAccessorRO accessor(this, {tenant, key});
            OpLogEntry entry;
            entry.tenant_id = tenant.value();
            entry.object_key = key;
            if (!accessor.IsPublished()) {
                // Survived the conflict but failed construction (e.g.
                // capacity): nothing installed, so the canonical state is
                // absence. Repudiate the key outright.
                entry.op_type = OpType::REMOVE;
            } else {
                entry.op_type = OpType::PUT_END;
                entry.payload = SerializeMetadataForOpLog(accessor.Get());
            }
            repair_entries.push_back(std::move(entry));
        }

        const size_t total = repair_entries.size();
        struct RepairWaitState {
            std::mutex mutex;
            std::condition_variable cv;
            size_t remaining{0};
            bool failed{false};
            ErrorCode error{ErrorCode::OK};
        };
        auto wait_state = std::make_shared<RepairWaitState>();
        wait_state->remaining = total;
        auto on_durable = [wait_state](const OpLogEntry&) {
            std::lock_guard lock(wait_state->mutex);
            if (wait_state->remaining > 0 && --wait_state->remaining == 0) {
                wait_state->cv.notify_all();
            }
        };

        ErrorCode repair_err = ErrorCode::OK;
        uint64_t last_seq = 0;
        auto reservation = ha_journal_.Reserve(total);
        if (!reservation) {
            repair_err = reservation.error();
        } else {
            auto committed = reservation->Commit(std::move(repair_entries),
                                                 std::move(on_durable));
            if (!committed) {
                repair_err = committed.error();
            } else {
                last_seq = committed.value();
            }
        }
        if (repair_err == ErrorCode::OK) {
            // Unblock immediately if Stop() or a terminal writer error prevents
            // durability from ever completing.
            [[maybe_unused]] auto failure_watch =
                ha_journal_.AwaitDurable(last_seq).thenValue(
                    [wait_state](ErrorCode err) {
                        if (err != ErrorCode::OK) {
                            std::lock_guard lock(wait_state->mutex);
                            wait_state->failed = true;
                            wait_state->error = err;
                            wait_state->cv.notify_all();
                        }
                    });
            std::unique_lock lock(wait_state->mutex);
            const auto done = [&wait_state] {
                return wait_state->remaining == 0 || wait_state->failed;
            };
            if (restore_repair_durable_timeout_ms_ == 0) {
                wait_state->cv.wait(lock, done);
            } else if (!wait_state->cv.wait_for(
                           lock,
                           std::chrono::milliseconds(
                               restore_repair_durable_timeout_ms_),
                           done)) {
                LOG(ERROR) << "RestoreFromStandbySnapshot: repair batch not "
                              "durable within "
                           << restore_repair_durable_timeout_ms_
                           << "ms, failing the restore";
                repair_err = ErrorCode::INTERNAL_ERROR;
            }
            if (repair_err == ErrorCode::OK && wait_state->failed) {
                repair_err = wait_state->error;
            }
        }
        if (repair_err != ErrorCode::OK) {
            LOG(ERROR) << "RestoreFromStandbySnapshot: durable repair failed, "
                          "error="
                       << toString(repair_err);
            rollback_restored_state();
            return tl::make_unexpected(repair_err);
        }
        LOG(INFO) << "RestoreFromStandbySnapshot: durable repair records="
                  << total;
    }

    // Commit the orphan table and NoF keepalives only after nothing can fail
    // anymore: the fail-closed paths above leave prior orphans untouched, and
    // the client/snapshot mutexes held here prevent any reader from observing
    // a partial swap.
    size_t unreadable_segments = 0;
    for (size_t i = 0; i < orphans.size(); ++i) {
        auto charged =
            restored_accounted_memory_bytes.find(orphans[i].info.segment_name);
        if (charged != restored_accounted_memory_bytes.end()) {
            orphans[i].charged_bytes += charged->second;
        }
        if (!orphan_readable[i]) {
            ++unreadable_segments;
        }
        orphans[i].lifetime.SetServing(orphan_readable[i]);
    }
    orphaned_segments_.Reset(std::move(orphans));
    restored_nof_allocators_.clear();
    for (auto& [endpoint, allocator] : restored_nof_allocators_map) {
        restored_nof_allocators_.push_back(std::move(allocator));
    }

    LOG(INFO) << "Restored from standby: " << restored_object_count
              << " objects, " << segments.size()
              << " segments, initial_seq_id=" << initial_oplog_sequence_id
              << ", unreadable_segments=" << unreadable_segments
              << ", rejected_objects=" << rejected_count;
    if (dropped_stale_replica_count > 0) {
        LOG(WARNING) << "Restored from standby dropped "
                     << dropped_stale_replica_count
                     << " stale replicas on unloaded segments, skipped "
                     << skipped_stale_object_count << " objects";
    }
    restore.Commit();
    return {};
}

auto MasterService::QueryIp(const UUID& client_id)
    -> tl::expected<std::vector<std::string>, ErrorCode> {
    auto segment_access = segment_pool_.AcquireReadAccess();
    std::vector<Segment> segments;
    for (const auto& mounted :
         segment_access.Catalog().ClientRegions(client_id)) {
        if (IsMemoryRegionKind(mounted.kind)) {
            segments.push_back(mounted.segment);
        }
    }
    if (segments.empty()) {
        VLOG(1) << "QueryIp: client_id=" << client_id
                << " not found or has no segments";
        return tl::make_unexpected(ErrorCode::CLIENT_NOT_FOUND);
    }

    std::unordered_set<std::string> unique_ips;
    unique_ips.reserve(segments.size());
    for (const auto& segment : segments) {
        if (!segment.te_endpoint.empty()) {
            unique_ips.emplace(getHostNameWithoutPort(segment.te_endpoint));
        }
    }

    if (unique_ips.empty()) {
        LOG(WARNING) << "QueryIp: client_id=" << client_id
                     << " has no valid IP addresses";
        return {};
    }
    std::vector<std::string> result(unique_ips.begin(), unique_ips.end());
    return result;
}

auto MasterService::BatchQueryIp(const std::vector<UUID>& client_ids)
    -> tl::expected<
        std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
        ErrorCode> {
    std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>
        results;
    results.reserve(client_ids.size());
    for (const auto& client_id : client_ids) {
        auto ip_result = QueryIp(client_id);
        if (ip_result.has_value()) {
            results.emplace(client_id, std::move(ip_result.value()));
        }
    }
    return results;
}

auto MasterService::BatchReplicaClear(
    const std::vector<std::string>& object_keys, const UUID& client_id,
    const std::string& segment_name, const std::string& tenant_id)
    -> tl::expected<std::vector<std::string>, ErrorCode> {
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    std::vector<std::string> cleared_keys;
    cleared_keys.reserve(object_keys.size());
    const bool clear_all_segments = segment_name.empty();
    const TenantId requested_tenant(tenant_id);
    if (!requested_tenant.IsValid()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const TenantId& normalized_tenant =
        ResolveRequestTenantId(requested_tenant);

    for (const auto& key : object_keys) {
        if (key.empty()) {
            LOG(WARNING) << "BatchReplicaClear: tenant=" << normalized_tenant
                         << " empty key, skipping";
            continue;
        }
        MetadataAccessorRW accessor(this,
                                    MakeObjectIdentity(key, normalized_tenant));
        if (!accessor.Exists()) {
            LOG(WARNING) << "BatchReplicaClear: tenant=" << normalized_tenant
                         << " key=" << key << " not found, skipping";
            continue;
        }

        auto& metadata = accessor.Get();

        // A part object has no single owner to check this against, and its
        // clearing is not part of this transition.
        if (metadata.PartCount() > 1) {
            LOG(WARNING) << "BatchReplicaClear: tenant=" << normalized_tenant
                         << " key=" << key << " has " << metadata.PartCount()
                         << " parts, skipping";
            continue;
        }

        // Security check: Ensure the requesting client owns the object.
        const auto* owner = metadata.GetAttempt(0);
        if (owner != nullptr && owner->writer != client_id) {
            LOG(WARNING) << "BatchReplicaClear: tenant=" << normalized_tenant
                         << " key=" << key
                         << " belongs to different client_id=" << owner->writer
                         << ", expected=" << client_id << ", skipping";
            continue;
        }

        // Safety check: Do not clear an object that has an active lease.
        if (!metadata.IsLeaseExpired()) {
            LOG(WARNING) << "BatchReplicaClear: tenant=" << normalized_tenant
                         << " key=" << key << " has active lease, skipping";
            continue;
        }

        if (clear_all_segments) {
            // Check if all replicas are complete. Incomplete replicas could
            // indicate an ongoing Put operation, and clearing during this time
            // could lead to an inconsistent state or interfere with the write.
            if (!metadata.AllReplicas(&Replica::fn_is_completed)) {
                LOG(WARNING)
                    << "BatchReplicaClear: tenant=" << normalized_tenant
                    << " key=" << key << " has incomplete replicas, skipping";
                continue;
            }

            if (enable_ha_) {
                if (enable_oplog_) {
                    auto reservation = ReserveBatchOpLogSlot();
                    if (!reservation) {
                        continue;
                    }
                    std::vector<ReplicaID> removed_ids;
                    metadata.VisitReplicas(
                        &Replica::fn_is_completed,
                        [&removed_ids](Replica& replica) {
                            removed_ids.push_back(replica.id());
                            replica.mark_removed();
                        });
                    auto persist_result =
                        AppendReservedOpLogWithDurableFinalize(
                            std::move(reservation.value()), OpType::REMOVE,
                            normalized_tenant.value(), key, {},
                            [this, removed_ids = std::move(removed_ids)](
                                const OpLogEntry& durable_entry) {
                                FinalizeRemovedReplicasAfterDurable(
                                    durable_entry, removed_ids);
                            });
                    if (!persist_result) {
                        continue;
                    }
                    cleared_keys.emplace_back(key);
                    VLOG(1)
                        << "BatchReplicaClear: tenant=" << normalized_tenant
                        << " successfully cleared all replicas for key=" << key
                        << " for client_id=" << client_id;
                    continue;
                }
            }

            // Erase the entire metadata (all replicas will be deallocated)
            accessor.Erase();
            cleared_keys.emplace_back(key);
            VLOG(1) << "BatchReplicaClear: tenant=" << normalized_tenant
                    << " successfully cleared all replicas for key=" << key
                    << " for client_id=" << client_id;
        } else {
            // Clear only replicas on the specified segment_name
            const auto match_replica_on_segment =
                [&](const Replica& replica) -> bool {
                if (!replica.is_completed()) {
                    return false;
                }
                const auto segment_names = replica.get_segment_names();
                for (const auto& seg_name : segment_names) {
                    if (seg_name.has_value() &&
                        seg_name.value() == segment_name) {
                        return true;
                    }
                }
                return false;
            };

            if (!metadata.HasReplica(match_replica_on_segment)) {
                LOG(WARNING)
                    << "BatchReplicaClear: tenant=" << normalized_tenant
                    << " key=" << key
                    << " has no replica on segment_name=" << segment_name
                    << ", skipping";
                continue;
            }

            if (enable_ha_) {
                if (enable_oplog_) {
                    auto reservation = ReserveBatchOpLogSlot();
                    if (!reservation) {
                        continue;
                    }
                    auto remaining = BuildRemainingReplicaDescriptors(
                        metadata,
                        [&match_replica_on_segment](const Replica& r) {
                            return match_replica_on_segment(r);
                        });
                    std::vector<ReplicaID> removed_ids;
                    metadata.VisitReplicas(
                        match_replica_on_segment,
                        [&removed_ids](Replica& replica) {
                            removed_ids.push_back(replica.id());
                            replica.mark_removed();
                        });

                    tl::expected<uint64_t, ErrorCode> persist_result;
                    if (remaining.empty()) {
                        persist_result = AppendReservedOpLogWithDurableFinalize(
                            std::move(reservation.value()), OpType::REMOVE,
                            normalized_tenant.value(), key, {},
                            [this, removed_ids = std::move(removed_ids)](
                                const OpLogEntry& durable_entry) {
                                FinalizeRemovedReplicasAfterDurable(
                                    durable_entry, removed_ids);
                            });
                    } else {
                        persist_result = AppendReservedOpLogWithDurableFinalize(
                            std::move(reservation.value()), OpType::PUT_END,
                            normalized_tenant.value(), key,
                            SerializeMetadataForOpLogFromReplicaDescriptors(
                                metadata, remaining),
                            [this, removed_ids = std::move(removed_ids)](
                                const OpLogEntry& durable_entry) {
                                FinalizeRemovedReplicasAfterDurable(
                                    durable_entry, removed_ids);
                            });
                    }
                    if (!persist_result) {
                        continue;
                    }
                    cleared_keys.emplace_back(key);
                    VLOG(1) << "BatchReplicaClear: tenant=" << normalized_tenant
                            << " successfully cleared replicas on segment_name="
                            << segment_name << " for key=" << key
                            << " for client_id=" << client_id;
                    continue;
                }
            }

            // Async: a store may be reading the source of the object's copy
            // from this segment.
            if (offload_async_ && accessor.GetState().offloading_task()) {
                const Replica* source = metadata.GetReplicaByID(
                    accessor.GetState().offloading_task()->source_id);
                if (source != nullptr && match_replica_on_segment(*source)) {
                    DetachOrCancelOffload(
                        metadata, accessor.GetState(),
                        MakeObjectIdentity(key, normalized_tenant));
                }
            }
            EraseReplicasWithCacheTotalAccounting(accessor,
                                                  match_replica_on_segment);

            // If no valid replicas remain, erase the entire metadata
            if (!metadata.IsValid()) {
                accessor.Erase();
            }

            cleared_keys.emplace_back(key);
            VLOG(1) << "BatchReplicaClear: tenant=" << normalized_tenant
                    << " successfully cleared replicas on segment_name="
                    << segment_name << " for key=" << key
                    << " for client_id=" << client_id;
        }
    }

    return cleared_keys;
}

bool MasterService::TryGetReadableReplicaDescriptor(
    const Replica& replica, Replica::Descriptor& descriptor) const {
    return replica.is_readable() &&
           replica.getDescriptorIfAvailable(descriptor);
}

std::vector<Replica::Descriptor> MasterService::GetReadableReplicaDescriptors(
    const ObjectMetadata& metadata) const {
    std::vector<Replica::Descriptor> descriptors;
    // Sized by the replicas the walk finds, not by the part count the object
    // declares: an object of many parts holds slots only for the parts that
    // were written, and a read must not cost more than what is there.
    metadata.VisitReplicas([this, &descriptors](const Replica& replica) {
        Replica::Descriptor descriptor;
        if (TryGetReadableReplicaDescriptor(replica, descriptor)) {
            descriptors.push_back(std::move(descriptor));
        }
    });
    return descriptors;
}

tl::expected<MasterService::PartReadOutcome, ErrorCode> MasterService::ReadPart(
    const std::string& key, const ObjectMetadata& metadata,
    std::optional<uint32_t> part_index,
    std::optional<bool> object_readable) const {
    // A read that names no part asks for a whole object. An object of several
    // parts has no whole to hand out: its parts are read one at a time, and a
    // reader that cannot say which part it wants is too old to be given any.
    if (!part_index.has_value()) {
        if (const auto refusal =
                RefusesPartedObject("read_without_part", key, metadata)) {
            return tl::make_unexpected(*refusal);
        }
    }
    const uint32_t resolved = part_index.value_or(0);
    if (resolved >= metadata.PartCount()) {
        LOG(WARNING) << "key=" << key << ", part_index=" << resolved
                     << ", part_count=" << metadata.PartCount()
                     << ", error=part_index_out_of_range";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    // Readability is the object's, so a reader of one part waits for the whole
    // object. A batch of items naming parts of one key asks this once and hands
    // the answer in: nothing changes under the shard lock the batch holds.
    const bool readable =
        object_readable.has_value() ? *object_readable : metadata.IsReadable();
    if (!readable) {
        const bool has_live_replica =
            metadata.HasReplica([](const Replica& replica) {
                return replica.status() != ReplicaStatus::REMOVED;
            });
        if (!has_live_replica) {
            VLOG(1) << "key=" << key << ", info=object_not_found";
            return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }
        LOG(WARNING) << "key=" << key << ", part_index=" << resolved
                     << ", error=replica_not_ready";
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }

    PartReadOutcome outcome;
    outcome.part_count = static_cast<uint32_t>(metadata.PartCount());
    const ObjectPart* part = metadata.GetPart(resolved);
    outcome.part_length = part != nullptr ? part->length() : 0;
    outcome.replicas.clear();
    if (part != nullptr) {
        outcome.replicas.reserve(part->replicas().size());
        for (const auto& replica : part->replicas()) {
            Replica::Descriptor descriptor;
            if (TryGetReadableReplicaDescriptor(replica, descriptor)) {
                outcome.replicas.push_back(std::move(descriptor));
            }
        }
    }
    // The object was readable a moment ago; a segment can go away between that
    // check and this walk, and the reader waits for the object to be whole
    // again rather than receiving a part with nothing in it.
    if (outcome.replicas.empty()) {
        LOG(WARNING) << "key=" << key << ", part_index=" << resolved
                     << ", error=replica_not_ready";
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }
    outcome.checksum = part != nullptr ? part->checksum() : std::nullopt;
    return outcome;
}

bool MasterService::IsReplicaReadable(const Replica& replica) const {
    return replica.is_completed() && replica.is_available();
}

GetReplicaListResponse MasterService::MakeReadResponse(
    std::vector<Replica::Descriptor>&& replicas,
    std::optional<uint64_t> checksum, uint32_t part_count) const {
    GetReplicaListResponse response(std::move(replicas), default_kv_lease_ttl_,
                                    checksum);
    response.part_count = part_count;
    return response;
}

bool MasterService::IsEvictableMemoryReplica(const Replica& replica) const {
    return replica.is_memory_replica() && replica.is_readable() &&
           replica.get_refcnt() == 0;
}

std::optional<ErrorCode> MasterService::RefusesPartedObject(
    const char* action, const std::string& key,
    const ObjectMetadata& metadata) const {
    if (metadata.PartCount() <= 1) {
        return std::nullopt;
    }
    LOG(WARNING) << "key=" << key << ", part_count=" << metadata.PartCount()
                 << ", action=" << action
                 << ", error=parted_object_has_no_single_replica_set";
    return ErrorCode::INVALID_PARAMS;
}

auto MasterService::GetReplicaListByRegex(const std::string& regex_pattern,
                                          const TenantId& tenant_id)
    -> tl::expected<
        std::unordered_map<std::string, std::vector<Replica::Descriptor>>,
        ErrorCode> {
    std::unordered_map<std::string, std::vector<Replica::Descriptor>> results;
    std::regex pattern;

    try {
        pattern = std::regex(regex_pattern, std::regex::ECMAScript);
    } catch (const std::regex_error& e) {
        LOG(ERROR) << "Invalid regex pattern: " << regex_pattern
                   << ", error: " << e.what();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    const metadata::Namespace* ns =
        namespaces_.Lookup(ResolveRequestTenantId(tenant_id));
    if (ns == nullptr) {
        return results;
    }
    for (auto object : ns->objects.ReadCursor()) {
        const std::string& key = object.key();
        if (std::regex_search(key, pattern)) {
            const auto& metadata = object.metadata();
            // A regex answers with whole objects, and an object of several
            // parts has no whole to hand out, so the key stays out of the
            // answer rather than failing the whole query.
            if (RefusesPartedObject("regex_list", key, metadata)) {
                continue;
            }
            auto replica_list = GetReadableReplicaDescriptors(metadata);

            if (replica_list.empty()) {
                LOG(WARNING)
                    << "key=" << key
                    << " matched by regex, but has no complete replicas.";
                continue;
            }

            results.emplace(key, std::move(replica_list));
            metadata.GrantReadLease(
                std::chrono::milliseconds(default_kv_lease_ttl_));
        }
    }

    return results;
}

auto MasterService::GetReplicaList(const std::string& key,
                                   const TenantId& tenant_id,
                                   std::optional<uint32_t> part_index)
    -> tl::expected<GetReplicaListResponse, ErrorCode> {
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);

    ReadFollowUps follow_ups;
    auto resp = [&]() -> tl::expected<GetReplicaListResponse, ErrorCode> {
        MetadataAccessorRO accessor(this, object_id);

        MasterMetricManager::instance().inc_total_get_nums();

        if (!accessor.Exists()) {
            VLOG(1) << "key=" << key << ", info=object_not_found";
            return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }
        return ReadReplicaList(object_id.tenant_id, key, accessor.Get(),
                               follow_ups, part_index);
    }();
    // RO accessor released. Safe to take a fresh RW accessor now.
    follow_ups.Run(*this);
    return resp;
}

auto MasterService::ReadReplicaList(const TenantId& tenant_id,
                                    const std::string& key,
                                    const ObjectMetadata& metadata,
                                    ReadFollowUps& follow_ups,
                                    std::optional<uint32_t> part_index,
                                    std::optional<bool> object_readable)
    -> tl::expected<GetReplicaListResponse, ErrorCode> {
    auto read = ReadPart(key, metadata, part_index, object_readable);
    if (!read.has_value()) {
        return tl::make_unexpected(read.error());
    }
    auto& replica_list = read->replicas;
    if (dfs_manager_.IsEnabled()) {
        dfs_manager_.TouchReplicas(key, replica_list);
    }

    // TODO: NoF SSD support (ranhaojia)
    if (replica_list[0].is_memory_replica()) {
        MasterMetricManager::instance().inc_mem_cache_hit_nums();
        MasterMetricManager::instance().inc_mem_cache_hit_bytes(
            static_cast<int64_t>(read->part_length));
    } else if (replica_list[0].is_local_disk_replica() ||
               replica_list[0].is_disk_replica()) {
        MasterMetricManager::instance().inc_file_cache_hit_nums();
        MasterMetricManager::instance().inc_file_cache_hit_bytes(
            static_cast<int64_t>(read->part_length));
    }
    MasterMetricManager::instance().inc_valid_get_nums();
    // Grant the lease while the key still protects the advertised replicas.
    metadata.GrantReadLease(std::chrono::milliseconds(default_kv_lease_ttl_));

    // Promotion-on-hit and dynamic replication move a whole object, so they
    // only apply to an object of one part.
    // Promotion-on-hit eligibility: only when no MEMORY replica is
    // present but at least one LOCAL_DISK replica is. Decided here while
    // the key is held; the actual enqueue happens once it is released, to
    // avoid lock-upgrade complexity.
    if (promotion_on_hit_ && metadata.PartCount() == 1) {
        const bool any_memory =
            std::any_of(replica_list.begin(), replica_list.end(),
                        [](const auto& descriptor) {
                            return descriptor.is_memory_replica();
                        });
        const bool any_local_disk =
            std::any_of(replica_list.begin(), replica_list.end(),
                        [](const auto& descriptor) {
                            return descriptor.is_local_disk_replica();
                        });
        if (!any_memory && any_local_disk) {
            follow_ups.Promote(tenant_id, key);
        }
    }
    if (dynamic_replication_.Enabled() && metadata.PartCount() == 1) {
        const size_t memory_replicas =
            std::count_if(replica_list.begin(), replica_list.end(),
                          [](const auto& descriptor) {
                              return descriptor.is_memory_replica();
                          });
        if (dynamic_replication_.WantsAnotherMemoryReplica(memory_replicas)) {
            follow_ups.RecordAccess(tenant_id, key);
        }
    }

    return MakeReadResponse(std::move(replica_list), read->checksum,
                            read->part_count);
}

void MasterService::ReadFollowUps::Run(MasterService& service) const {
    for (const auto& object_id : promotions_) {
        service.TryPushPromotionQueue(object_id);
    }
    for (const auto& object_id : accesses_) {
        service.dynamic_replication_.RecordAccess(object_id.tenant_id,
                                                  object_id.user_key);
    }
}

auto MasterService::GetReplicaListForAdmin(const std::string& key,
                                           const TenantId& tenant_id)
    -> tl::expected<GetReplicaListResponse, ErrorCode> {
    assert(tenant_id.IsValid());
    const auto object_id = MakeObjectIdentity(key, tenant_id);

    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    MetadataAccessorRO accessor(this, object_id);

    if (!accessor.Exists()) {
        VLOG(1) << "key=" << key << ", info=object_not_found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }
    auto resp = ReadReplicaListForAdmin(key, accessor.Get());
    if (!resp.has_value()) {
        LOG(WARNING) << "key=" << key << ", error=replica_not_ready";
    }
    return resp;
}

auto MasterService::ReadReplicaListForAdmin(
    const std::string& key, const ObjectMetadata& metadata) const
    -> tl::expected<GetReplicaListResponse, ErrorCode> {
    // The admin view shows an object as a whole, and the admin surfaces do not
    // speak parts, so an object of several parts has nothing to show here.
    if (const auto refusal = RefusesPartedObject("admin_read", key, metadata)) {
        return tl::make_unexpected(*refusal);
    }
    auto replica_list = GetReadableReplicaDescriptors(metadata);

    if (replica_list.empty()) {
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }

    const ObjectPart* part = metadata.GetPart(0);
    return MakeReadResponse(std::move(replica_list),
                            part != nullptr ? part->checksum() : std::nullopt,
                            static_cast<uint32_t>(metadata.PartCount()));
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
MasterService::BatchGetReplicaList(
    const std::vector<std::string>& keys, const TenantId& tenant_id,
    const std::vector<std::optional<uint32_t>>& part_indices) {
    using GetResult = tl::expected<GetReplicaListResponse, ErrorCode>;

    assert(tenant_id.IsValid());
    assert(part_indices.empty() || part_indices.size() == keys.size());

    std::vector<GetResult> results(
        keys.size(), tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
    if (keys.empty()) {
        return results;
    }

    const TenantId& normalized_tenant = ResolveRequestTenantId(tenant_id);
    ReadFollowUps follow_ups;
    // Items naming parts of one key ask the same whole-object question, and it
    // cannot change under the lock this visit holds: whether every part is
    // readable. A batch that names no part has one item per object and keeps
    // no map.
    std::unordered_map<std::string, bool> readable_by_key;
    const bool share_answers_by_key = !part_indices.empty();
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    for (size_t original_idx = 0; original_idx < keys.size(); ++original_idx) {
        const std::string& key = keys[original_idx];
        MasterMetricManager::instance().inc_total_get_nums();
        MetadataAccessorRO accessor(this, normalized_tenant, key);
        if (!accessor.Exists()) {
            VLOG(1) << "key=" << key << ", info=object_not_found";
            continue;
        }
        std::optional<bool> object_readable;
        if (share_answers_by_key) {
            auto [it, inserted] = readable_by_key.try_emplace(key, false);
            if (inserted) {
                it->second = accessor.Get().IsReadable();
            }
            object_readable = it->second;
        }
        results[original_idx] = ReadReplicaList(
            normalized_tenant, key, accessor.Get(), follow_ups,
            part_indices.empty() ? std::nullopt : part_indices[original_idx],
            object_readable);
    }
    follow_ups.Run(*this);
    return results;
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
MasterService::BatchGetReplicaListForAdmin(const std::vector<std::string>& keys,
                                           const TenantId& tenant_id) {
    using GetResult = tl::expected<GetReplicaListResponse, ErrorCode>;

    assert(tenant_id.IsValid());

    std::vector<GetResult> results(
        keys.size(), tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
    if (keys.empty()) {
        return results;
    }

    const TenantId& normalized_tenant = tenant_id;
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    for (size_t original_idx = 0; original_idx < keys.size(); ++original_idx) {
        MetadataAccessorRO accessor(this, normalized_tenant,
                                    keys[original_idx]);
        if (accessor.Exists()) {
            // The admin view shows an object as a whole.
            results[original_idx] =
                ReadReplicaListForAdmin(accessor.GetKey(), accessor.Get());
        }
    }
    return results;
}

tl::expected<std::vector<Replica>, ErrorCode>
MasterService::AllocateMemoryReplicas(const ReplicaAllocationRequest& request,
                                      PlacementDiagnostics* diagnostics) const {
    switch (allocation_strategy_type_) {
        case AllocationStrategyType::FREE_RATIO_FIRST:
            return segment_pool_.AllocateReplicas(
                request, FreeRatioFirstPlacementPolicy{}, diagnostics);
        case AllocationStrategyType::CXL:
            return segment_pool_.AllocateReplicas(
                request,
                PreferredOnlyPlacementPolicy(AllocationCandidateKind::CXL),
                diagnostics);
        case AllocationStrategyType::SSD_FREE_RATIO_FIRST:
            return segment_pool_.AllocateReplicas(
                request,
                SsdFreeRatioFirstPlacementPolicy{
                    LocalSSDMetricsView(local_ssd_manager_)},
                diagnostics);
        case AllocationStrategyType::LOCAL_FIRST:
        case AllocationStrategyType::RANDOM:
        default:
            return segment_pool_.AllocateReplicas(
                request, RandomPlacementPolicy{}, diagnostics);
    }
}

tl::expected<Replica, ErrorCode> MasterService::AllocateInMemorySegment(
    std::string_view segment_name, size_t size,
    std::span<const std::string> preferred_hca_names) const {
    if (allocation_strategy_type_ == AllocationStrategyType::CXL) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    return segment_pool_.AllocateInSegment(
        segment_name, AllocationCandidateKind::NATIVE, size,
        ReplicaType::MEMORY, preferred_hca_names);
}

#ifdef USE_NOF
tl::expected<std::vector<Replica>, ErrorCode>
MasterService::AllocateNoFReplicas(
    const ReplicaAllocationRequest& request) const {
    switch (allocation_strategy_type_) {
        case AllocationStrategyType::FREE_RATIO_FIRST:
            return segment_pool_.AllocateReplicas(
                request, FreeRatioFirstPlacementPolicy{});
        case AllocationStrategyType::LOCAL_FIRST:
        case AllocationStrategyType::CXL:
        case AllocationStrategyType::SSD_FREE_RATIO_FIRST:
        case AllocationStrategyType::RANDOM:
        default:
            return segment_pool_.AllocateReplicas(request,
                                                  RandomPlacementPolicy{});
    }
}
#endif

tl::expected<void, ErrorCode> MasterService::PopulateWriteSpecs(
    const ReplicateConfig& config, WeightResidencyState member_tier,
    WriteStartPlan& plan, uint32_t part_count) const {
    if (member_tier == WeightResidencyState::COLD) {
        if (config.replica_num != 1 || config.nof_replica_num != 0 ||
            config.dfs_replica_num != 0 ||
            config.shared_nvme_kv_replica_num != 0) {
            return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
        }
        plan.local_disk_alloc = WriteStartPlan::LocalDiskAllocSpec{
            .capacity_policy = LocalDiskCapacityPolicy::kStrictFree,
            .owner_scope = LocalDiskOwnerScope::kAnyEligible,
            .fallback_to_memory = false,
        };
        plan.reject_unready_duplicate = true;
        return {};
    }
    if (direct_ssd_mode_ && !use_disk_replica_ && part_count == 1 &&
        IsDirectSsdPutEligible(config, plan.group_id,
                               plan.residency_affinity_id)) {
        plan.local_disk_alloc = WriteStartPlan::LocalDiskAllocSpec{
            .capacity_policy = LocalDiskCapacityPolicy::kAllowEviction,
            .owner_scope = LocalDiskOwnerScope::kWriterOnly,
            .fallback_to_memory = true,
        };
    }
    return {};
}

auto MasterService::AllocateReplicas(const std::string& key,
                                     uint64_t value_length,
                                     const ReplicateConfig& config,
                                     const std::string& writer_host_id,
                                     bool require_exact_memory_replicas)
    -> tl::expected<std::vector<Replica>, AllocationError> {
    std::vector<Replica> replicas;
    const auto write_mode = DetermineReplicaWriteMode(config);
    size_t allocated_memory_replicas = 0;
    size_t allocated_nof_replicas = 0;
    bool should_request_memory_eviction = false;

    if (config.replica_num > 0) {
        auto resolved = ResolvePlacementRequest(config);
        if (!resolved) {
            return tl::make_unexpected(resolved.error());
        }
        ReplicaAllocationRequest request;
        request.replicas.size = value_length;
        request.replicas.count = config.replica_num;
        request.replicas.type = ReplicaType::MEMORY;
        request.replicas.candidate_kind = AllocationCandidateKind::NATIVE;
        if (!config.preferred_segment.empty()) {
            request.placement.preferred_segment_name = config.preferred_segment;
        } else {
            request.placement.preferred_segment_names =
                config.preferred_segments;
        }
        if (StoreHcaAffinityEnabled() && config.preferred_hca_names) {
            request.placement.preferred_hca_names = *config.preferred_hca_names;
        }
        request.placement.fabric_domain = resolved->fabric_domain;
        request.placement.requester = std::move(resolved->requester);
        if (!writer_host_id.empty() && !config.fabric_domain &&
            !config.requester_placement && !config.requester_self_id) {
            request.host_affinity.writer_host_id = writer_host_id;
            request.host_affinity.object_key = key;
        }

        PlacementDiagnostics diagnostics;
        auto allocation_result = AllocateMemoryReplicas(request, &diagnostics);
        should_request_memory_eviction =
            diagnostics.has_sufficient_active_entry_count &&
            diagnostics.has_serving_capacity_for_size;

        if (!allocation_result.has_value()) {
            VLOG(1) << "Failed to allocate replicas for key=" << key
                    << ", error: " << allocation_result.error();
            if (allocation_result.error() == ErrorCode::INVALID_PARAMS) {
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            if (write_mode != ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA) {
                MasterMetricManager::instance().inc_put_start_alloc_failures();
                if (should_request_memory_eviction) {
                    need_mem_eviction_ = true;
                    if (eviction_ratio_ > 0.0) {
                        memory_eviction_->coordinator
                            .NotifyMemoryAllocFailure();
                    }
                }
                return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            }
        } else {
            allocated_memory_replicas = allocation_result->size();
            replicas = std::move(allocation_result.value());
        }
    }

#ifdef USE_NOF
    if (config.nof_replica_num > 0 && segment_pool_.HasNoFRegions()) {
        ReplicaAllocationRequest nof_request;
        nof_request.replicas.size = value_length;
        nof_request.replicas.count = config.nof_replica_num;
        nof_request.replicas.type = ReplicaType::NOF_SSD;
        nof_request.replicas.candidate_kind = AllocationCandidateKind::NOF;
        nof_request.placement.preferred_segment_names =
            config.preferred_nof_segments;

        auto allocation_result = AllocateNoFReplicas(nof_request);

        if (!allocation_result.has_value()) {
            VLOG(1) << "Failed to allocate nof replicas for key=" << key
                    << ", error: " << allocation_result.error();
            if (allocation_result.error() == ErrorCode::INVALID_PARAMS) {
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            if (write_mode != ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA) {
                MasterMetricManager::instance().inc_put_start_alloc_failures();
                need_nof_eviction_ = true;
                return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            }
        } else {
            allocated_nof_replicas = allocation_result->size();
            for (auto& replica : allocation_result.value()) {
                replicas.push_back(std::move(replica));
            }
        }
    }
#endif

    const bool satisfied =
        require_exact_memory_replicas
            ? (allocated_memory_replicas == config.replica_num &&
               allocated_nof_replicas == config.nof_replica_num)
            : HasExpectedReplicaAllocation(config, allocated_memory_replicas,
                                           allocated_nof_replicas);
    if (!satisfied) {
        if ((config.replica_num > 0 &&
             allocated_memory_replicas != config.replica_num) ||
            (config.nof_replica_num > 0 &&
             allocated_nof_replicas != config.nof_replica_num)) {
            MasterMetricManager::instance().inc_put_start_alloc_failures();
            if (config.replica_num > 0 &&
                allocated_memory_replicas != config.replica_num &&
                should_request_memory_eviction) {
                need_mem_eviction_ = true;
                if (eviction_ratio_ > 0.0) {
                    memory_eviction_->coordinator.NotifyMemoryAllocFailure();
                }
            }
            if (config.nof_replica_num > 0 &&
                allocated_nof_replicas != config.nof_replica_num) {
                need_nof_eviction_ = true;
            }
        }
        VLOG(1) << "Failed to satisfy replica allocation requirement for key="
                << key << ", requested_memory_replicas=" << config.replica_num
                << ", allocated_memory_replicas=" << allocated_memory_replicas
                << ", requested_nof_replicas=" << config.nof_replica_num
                << ", allocated_nof_replicas=" << allocated_nof_replicas;
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }

    // Best-effort / flexible modes may pass the check above with fewer
    // replicas than requested (see HasExpectedReplicaAllocation). Surface
    // the degradation so callers and operators can detect the reduced
    // redundancy instead of failing silently.
    if (allocated_memory_replicas < config.replica_num ||
        allocated_nof_replicas < config.nof_replica_num) {
        MasterMetricManager::instance().inc_put_start_partial_allocations();
        LOG(WARNING) << "key=" << key << ", action=put_start_partial_allocation"
                     << ", requested_memory_replicas=" << config.replica_num
                     << ", allocated_memory_replicas="
                     << allocated_memory_replicas
                     << ", requested_nof_replicas=" << config.nof_replica_num
                     << ", allocated_nof_replicas=" << allocated_nof_replicas;
    }

    if (use_disk_replica_) {
        std::string file_path =
            FileUtil::ResolvePathFromKey(key, root_fs_dir_, cluster_id_);
        replicas.emplace_back(file_path, value_length,
                              ReplicaStatus::PROCESSING);
    }

    if (config.dfs_replica_num > 0) {
        if (kvcs_manager_.IsEnabled()) {
            replicas.emplace_back(kvcs_manager_.MakeDescriptor(value_length),
                                  ReplicaStatus::PROCESSING);
        } else {
            auto alloc = dfs_manager_.Allocate(key, value_length);
            if (!alloc) {
                return tl::make_unexpected(alloc.error());
            }
            replicas.emplace_back(std::move(*alloc), ReplicaStatus::PROCESSING);
        }
    }

    // Publish only after the client confirms the complete physical Store.
    if (config.shared_nvme_kv_replica_num > 0) {
        auto allocation_id = shared_kv_id_allocator_.Allocate();
        if (!allocation_id) {
            dfs_manager_.FreeReplicas(key, replicas);
            LOG(ERROR) << "Shared KV ID allocation failed: "
                       << toString(allocation_id.error());
            return tl::make_unexpected(allocation_id.error());
        }

        replicas.emplace_back(SharedKvDescriptor{value_length, *allocation_id},
                              ReplicaStatus::PROCESSING);
    }

    if (allocated_memory_replicas > 0 &&
        segment_pool_.GetMemoryUsage().used_ratio() >
            eviction_high_watermark_ratio_) {
        memory_eviction_->coordinator.NotifyMemoryHighWatermark();
    }

    return replicas;
}

auto MasterService::OpenPartWrite(
    MetadataAccessorRW& accessor, const UUID& client_id, uint64_t length,
    size_t part_index, const std::string& session_id,
    const ResolvedSoftPinRequest& soft_pin_request,
    std::vector<Replica>&& replicas,
    const std::optional<std::chrono::system_clock::time_point>&
        committed_soft_pin_timeout,
    std::chrono::system_clock::time_point now)
    -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode> {
    auto& metadata = accessor.Get();
    const std::string& key = accessor.GetKey();
    const TenantId& tenant_id = accessor.GetTenantId();

    uint64_t shared_allocation_id = 0;
    std::vector<Replica::Descriptor> replica_list;
    std::unordered_set<ReplicaID> eligible_replica_ids;
    replica_list.reserve(replicas.size());
    eligible_replica_ids.reserve(replicas.size());
    int i = 0;
    VLOG(1) << "PutStart, create replicas: client_id=" << client_id
            << ", key=" << key << ", part_index=" << part_index
            << ", value_length=" << length;
    for (const auto& replica : replicas) {
        const auto desc = replica.get_descriptor();
        replica_list.emplace_back(desc);
        eligible_replica_ids.insert(replica.id());
        if (replica.is_shared_kv_replica()) {
            shared_allocation_id =
                desc.get_shared_kv_descriptor().allocation_id;
        }

        if (replica.is_memory_replica()) {
            const auto& mem_desc = desc.get_memory_descriptor();
            VLOG(1) << "Replica #" << ++i << ": buffer_address="
                    << mem_desc.buffer_descriptor.buffer_address_
                    << ", transport_endpoint="
                    << mem_desc.buffer_descriptor.transport_endpoint_;
        } else if (replica.is_nof_replica()) {
            const auto& nof_desc = desc.get_nof_descriptor();
            VLOG(1) << "Replica #" << ++i << ": buffer_address="
                    << nof_desc.buffer_descriptor.buffer_address_
                    << ", transport_endpoint="
                    << nof_desc.buffer_descriptor.transport_endpoint_;
        } else if (replica.is_dfs_replica()) {
            const auto& dfs_desc = desc.get_dfs_descriptor();
            VLOG(1) << "Replica #" << ++i << ": dfs_file=" << dfs_desc.file_path
                    << ", offset=" << dfs_desc.offset
                    << ", shard_idx=" << dfs_desc.shard_idx;
        }
    }

    auto begin_write = metadata.BeginWrite(
        part_index, length, std::move(replicas), client_id, session_id, now);
    if (!begin_write) {
        dfs_manager_.FreeReplicas(key, replicas);
        return tl::make_unexpected(begin_write.error());
    }
    metadata.shared_kv_allocation_id = shared_allocation_id;
    metadata.BeginSoftPinAction(soft_pin_request,
                                std::move(eligible_replica_ids));
    if (committed_soft_pin_timeout) {
        soft_pin_deadline_index_.Upsert(tenant_id.MakeScopedKey(key),
                                        *committed_soft_pin_timeout);
    }
    return replica_list;
}

auto MasterService::InsertMetadata(
    MetadataAccessorRW& accessor, const UUID& client_id, uint64_t value_length,
    const ReplicateConfig& config, const std::string& group_id,
    const std::string& residency_affinity_id,
    const std::chrono::system_clock::time_point& now,
    const ResolvedSoftPinRequest& soft_pin_request,
    std::vector<Replica>&& replicas,
    std::optional<std::chrono::system_clock::time_point>
        committed_soft_pin_timeout,
    size_t part_count, size_t part_index)
    -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode> {
    assert(!accessor.IsPublished());
    accessor.Publish(part_count, group_id, config.data_type,
                     config.with_hard_pin, committed_soft_pin_timeout,
                     residency_affinity_id, config.KVCacheKindForKey(0));
    accessor.SetEvictionAgeMs(PrefixEvictionAgeMs(config));
    auto write_result = OpenPartWrite(
        accessor, client_id, value_length, part_index, config.SessionId(),
        soft_pin_request, std::move(replicas), committed_soft_pin_timeout, now);
    if (!write_result) {
        // The object was published here alone, so erasing it drops exactly
        // what this call put under the key.
        accessor.Erase();
        return write_result;
    }
    // The group lease came with the publication, under the same key.
    return write_result;
}

tl::expected<void, ErrorCode> MasterService::DiscardStalePartWrite(
    MetadataAccessorRW& accessor, size_t part_index,
    std::chrono::system_clock::time_point release_deadline) {
    const TenantId& tenant_id = accessor.GetTenantId();
    const std::string& key = accessor.GetKey();
    auto& metadata = accessor.Get();
    const ObjectPart* part = metadata.GetPart(part_index);
    if (part == nullptr) {
        return {};
    }
    bool any_processing = false;
    for (const auto& replica : part->replicas()) {
        if (replica.is_processing()) {
            any_processing = true;
            break;
        }
    }
    if (!any_processing) {
        return {};
    }

    // The part is about to be written again, so the state that has to survive a
    // crash is the object without it.
    if (ha_journal_.IsActive()) {
        std::vector<Replica::Descriptor> remaining;
        metadata.ForEachPart(
            [&remaining, part_index](size_t index, const ObjectPart& each) {
                for (const auto& replica : each.replicas()) {
                    if (index == part_index && replica.is_processing()) {
                        continue;
                    }
                    if (replica.is_completed()) {
                        remaining.push_back(replica.get_descriptor());
                    }
                }
            });
        if (remaining.empty()) {
            auto remove_result = PersistRemoveForHA(
                "PutStart(stale part cleanup REMOVE)", tenant_id, key);
            if (!remove_result) {
                return tl::make_unexpected(remove_result.error());
            }
        } else {
            auto persist_result = AppendOpLogVisibleBeforeDurable(
                OpType::PUT_END, tenant_id.value(), key,
                SerializeMetadataForOpLogFromReplicaDescriptors(metadata,
                                                                remaining));
            if (!persist_result) {
                return tl::make_unexpected(persist_result.error());
            }
        }
    }

    auto popped =
        metadata.PopPartReplicas(part_index, &Replica::fn_is_processing);
    SyncCacheTotalAccounting(metadata);
    metadata.ClearPendingSoftPinIfNoViableReplica();
    if (!popped.empty()) {
        dfs_manager_.FreeReplicas(key, popped);
        ReleaseLocalDiskUsage(popped);
        std::lock_guard lock(discarded_replicas_mutex_);
        discarded_replicas_.emplace_back(std::move(popped), release_deadline);
    }
    return {};
}

auto MasterService::AllocateAndInsertMetadata(
    MetadataAccessorRW& accessor, const UUID& client_id, uint64_t value_length,
    const ReplicateConfig& config, const std::string& writer_host_id,
    const std::string& group_id, const std::string& residency_affinity_id,
    const std::chrono::system_clock::time_point& now,
    const ResolvedSoftPinRequest& soft_pin_request,
    std::optional<std::chrono::system_clock::time_point>
        committed_soft_pin_timeout,
    size_t part_count, size_t part_index,
    std::optional<WriteStartPlan::LocalDiskAllocSpec> local_disk_alloc)
    -> tl::expected<std::vector<Replica::Descriptor>, AllocationError> {
    assert(!accessor.IsPublished());
    const std::string& key = accessor.GetKey();

    if (local_disk_alloc) {
        DCHECK(part_count == 1 && part_index == 0);
        if (auto res = local_ssd_manager_.Reserve(
                client_id, value_length, local_disk_alloc->capacity_policy,
                local_disk_alloc->owner_scope)) {
            auto mount = res->mount;
            std::vector<Replica> replicas;
            replicas.emplace_back(res->owner, value_length,
                                  std::move(res->write_endpoint),
                                  ReplicaStatus::PROCESSING, mount,
                                  /*usage_accounted=*/true);
            res->Disarm();
            auto replica_list = InsertMetadata(
                accessor, client_id, value_length, config, group_id,
                residency_affinity_id, now, soft_pin_request,
                std::move(replicas), committed_soft_pin_timeout, part_count,
                part_index);
            // Pairs with LocalSsdManager::UnregisterClient's seq_cst fence so a
            // concurrent unmount on an empty namespace never leaves a dead
            // replica.
            std::atomic_thread_fence(std::memory_order_seq_cst);
            if (mount->valid.load(std::memory_order_seq_cst) &&
                mount->owner_session &&
                mount->owner_session->ShouldRetainResources()) {
                return replica_list;
            }
            accessor.Erase();
        }
        if (!local_disk_alloc->fallback_to_memory) {
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
    }

    auto grown =
        accessor.Grow(SaturatingMultiply(value_length, config.replica_num));
    if (!grown) {
        return tl::make_unexpected(grown.error());
    }

    auto allocation_result =
        AllocateReplicas(key, value_length, config, writer_host_id);
    if (!allocation_result) {
        return tl::make_unexpected(allocation_result.error());
    }

    auto accepted = RejectNonMemoryReplicasOfAPartedObject(
        key, part_count, part_index, allocation_result.value());
    if (!accepted) {
        dfs_manager_.FreeReplicas(key, allocation_result.value());
        return tl::make_unexpected(accepted.error());
    }

    return InsertMetadata(accessor, client_id, value_length, config, group_id,
                          residency_affinity_id, now, soft_pin_request,
                          std::move(allocation_result.value()),
                          std::move(committed_soft_pin_timeout), part_count,
                          part_index);
}

auto MasterService::PrepareWriteStart(
    const UUID& client_id, const std::string& key, const TenantId& tenant_id,
    uint64_t slice_length, const ReplicateConfig& config,
    std::string_view action, uint32_t part_index, uint32_t part_count)
    -> tl::expected<WriteStartPlan, ErrorCode> {
    if ((config.replica_num == 0 && config.nof_replica_num == 0 &&
         config.dfs_replica_num == 0 &&
         config.shared_nvme_kv_replica_num == 0) ||
        key.empty() || slice_length == 0) {
        LOG(ERROR) << "key=" << key << ", replica_num=" << config.replica_num
                   << ", nof_replica_num=" << config.nof_replica_num
                   << ", dfs_replica_num=" << config.dfs_replica_num
                   << ", slice_length=" << slice_length
                   << ", key_size=" << key.size() << ", error=invalid_params";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    // The part count is fixed by the first write, and bounded here as well as
    // at the RPC boundary so a caller that reaches the service directly cannot
    // declare a shape no client can use.
    if (part_count == 0 || part_count > kMaxPartsPerObject ||
        part_index >= part_count) {
        LOG(ERROR) << "key=" << key << ", part_index=" << part_index
                   << ", part_count=" << part_count
                   << ", max_parts=" << kMaxPartsPerObject
                   << ", error=invalid_part_position";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    // A primary persists every write it accepts, and a standby promoted from
    // those records may be an older build that knows no parts: it would read a
    // parted object as one with no usable replica and drop it, so a deployment
    // that replicates metadata refuses to create one.
    if (enable_oplog_ && part_count > 1) {
        LOG(ERROR) << "key=" << key << ", part_count=" << part_count
                   << ", error=parted_objects_need_a_master_without_oplog";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    // Offload, copy and move act on a whole object at one length, so an object
    // written part by part holds memory replicas only. That is judged on what
    // the allocator produces, in RejectNonMemoryReplicasOfAPartedObject: this
    // far the allocation has not run, and the request does not say everything
    // about the media the allocator will add.

    if (config.shared_nvme_kv_replica_num > 0 &&
        (config.shared_nvme_kv_replica_num > kMaxSharedKvReplicaCount ||
         !tenant_id.IsDefault())) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }

    // TODO: Support pin guarantees for mixed replicas with shared KV.
    // Retention and required-success policies need Master-driven reclamation.
    if (config.shared_nvme_kv_replica_num > 0 &&
        (config.with_hard_pin ||
         config.soft_pin_action == SoftPinAction::ENABLE ||
         config.soft_pin_ttl_ms.has_value())) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }

    if (config.dfs_replica_num > 1) {
        LOG(ERROR) << "key=" << key
                   << ", dfs_replica_num=" << config.dfs_replica_num
                   << ", error=dfs_replica_num_must_be_0_or_1";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (config.dfs_replica_num > 0 && !tenant_id.IsDefault()) {
        LOG(ERROR) << "key=" << key << ", tenant_id=" << tenant_id
                   << ", error=dfs_currently_requires_default_tenant";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (config.dfs_replica_num > 0 && !kvcs_manager_.IsEnabled() &&
        !dfs_manager_.IsEnabled()) {
        LOG(ERROR) << "key=" << key
                   << ", dfs_replica_num=" << config.dfs_replica_num
                   << ", error=dfs_service_unavailable";
        return tl::make_unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }
    if (config.prefer_alloc_in_same_node && config.nof_replica_num > 0) {
        LOG(ERROR) << "key=" << key
                   << ", nof_replica_num=" << config.nof_replica_num
                   << ", prefer_alloc_in_same_node="
                   << config.prefer_alloc_in_same_node
                   << ", error=nof_not_supported_with_prefer_same_node";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
#ifndef USE_NOF
    if (config.nof_replica_num > 0) {
        LOG(ERROR) << "key=" << key
                   << ", nof_replica_num=" << config.nof_replica_num
                   << ", error=nof_pool_disabled";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
#endif

    auto soft_pin_request = ResolveSoftPinRequest(config);
    if (!soft_pin_request) {
        return tl::make_unexpected(soft_pin_request.error());
    }
    if (config.replica_num > 0) {
        auto placement = ResolvePlacementRequest(config);
        if (!placement) {
            return tl::make_unexpected(placement.error());
        }
    }

    client_sessions_.UpdateHostId(client_id, config.host_id);
    std::string writer_host_id;
    if ((allocation_strategy_type_ == AllocationStrategyType::LOCAL_FIRST ||
         config.prefer_alloc_in_same_node) &&
        config.replica_num == 1) {
        writer_host_id = config.host_id.empty()
                             ? client_sessions_.GetHostId(client_id)
                             : config.host_id;
    }

    if ((memory_allocator_type_ == BufferAllocatorType::CACHELIB) &&
        (slice_length > kMaxSliceSize)) {
        LOG(ERROR) << "key=" << key << ", slice_length=" << slice_length
                   << ", max_size=" << kMaxSliceSize
                   << ", error=invalid_slice_size";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    VLOG(1) << "key=" << key << ", value_length=" << slice_length
            << ", part_index=" << part_index << ", part_count=" << part_count
            << ", config=" << config << ", action=" << action << "_begin";

    if (!config.ValidSessionIds(1) || !config.ValidKVCacheKinds(1) ||
        (config.prefix_positions && config.prefix_positions->size() != 1)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto group_id = GetGroupIdForKey(config, 1, 0);
    if (!group_id) {
        return tl::make_unexpected(group_id.error());
    }
    // Refused before the key is taken: taking it creates the tenant's
    // namespace, which stays once created. Grow(0) under the key still has
    // the last word.
    if (!IsTenantRegistered(tenant_id)) {
        return tl::make_unexpected(ErrorCode::TENANT_NOT_REGISTERED);
    }
    auto affinity_id = GetResidencyAffinityIdForKey(config, 1, 0);
    if (!affinity_id) {
        return tl::make_unexpected(affinity_id.error());
    }
    return WriteStartPlan{.soft_pin_request = std::move(*soft_pin_request),
                          .writer_host_id = std::move(writer_host_id),
                          .group_id = std::move(*group_id),
                          .residency_affinity_id = std::move(*affinity_id)};
}

auto MasterService::PutStartLocked(
    MetadataAccessorRW& accessor, const WriteStartPlan& plan,
    const UUID& client_id, const std::string& key, uint64_t slice_length,
    const ReplicateConfig& config, uint32_t part_index, uint32_t part_count,
    std::chrono::system_clock::time_point now)
    -> tl::expected<std::vector<Replica::Descriptor>, AllocationError> {
    if (accessor.IsPublished()) {
        auto& metadata = accessor.Get();
        // The count is the only thing about the shape the master can check: the
        // layout that produced it, and which (stage, rank) a part index stands
        // for, belong to the key's own convention and are never sent here.
        if (metadata.PartCount() != part_count) {
            LOG(ERROR) << "key=" << key << ", part_index=" << part_index
                       << ", part_count=" << part_count
                       << ", object_part_count=" << metadata.PartCount()
                       << ", error=part_count_mismatch";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (const auto* piece_write = accessor.GetPieceWrite();
            piece_write != nullptr) {
            if (!piece_write->IsExpired(now, put_start_discard_timeout_sec_)) {
                if (plan.reject_unready_duplicate) {
                    return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
                }
                return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
            }
            AbortPieceWriteLocked(
                accessor,
                piece_write->ReleaseAnchor() + put_start_release_timeout_sec_,
                ErrorCode::LEASE_EXPIRED);
        }
    }
    if (accessor.IsPublished()) {
        auto& metadata = accessor.Get();
        const ObjectPart* part = metadata.GetPart(part_index);
        if (part != nullptr) {
            const bool has_completed = std::ranges::any_of(
                part->replicas(),
                [](const Replica& r) { return r.is_completed(); });
            const auto* part_write = metadata.GetAttempt(part_index);
            const bool write_is_live =
                part_write != nullptr &&
                part_write->started + put_start_discard_timeout_sec_ >= now;
            if (has_completed || write_is_live) {
                // A put of what the store already holds is a read of it: the
                // writer just showed the object is still wanted.
                if (metadata.IsReadable()) {
                    metadata.GrantReadLease(
                        std::chrono::milliseconds(default_kv_lease_ttl_));
                }
                if (plan.reject_unready_duplicate && !metadata.IsReadable()) {
                    return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
                }
                return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
            }
            // The write that filled this part went silent after it had been
            // handed its replicas. Take the part over.
            auto discard_result = DiscardStalePartWrite(
                accessor, part_index,
                part_write->started + put_start_release_timeout_sec_);
            if (!discard_result) {
                return tl::make_unexpected(discard_result.error());
            }
            if (accessor.IsPublished() && !accessor.Get().IsValid()) {
                accessor.Erase();
            }
        }
        if (accessor.IsPublished()) {
            // The part is free and the object stays: grow the account by what
            // this part's replicas will hold, allocate them, and open the
            // write. A failure after the growth needs no rollback: releasing
            // the key settles the account to what the object holds then.
            auto grown = accessor.Grow(
                SaturatingMultiply(slice_length, config.replica_num));
            if (!grown) {
                return tl::make_unexpected(grown.error());
            }
            auto allocation_result = AllocateReplicas(key, slice_length, config,
                                                      plan.writer_host_id);
            if (!allocation_result) {
                return tl::make_unexpected(allocation_result.error());
            }
            auto accepted = RejectNonMemoryReplicasOfAPartedObject(
                key, metadata.PartCount(), part_index,
                allocation_result.value());
            if (!accepted) {
                dfs_manager_.FreeReplicas(key, allocation_result.value());
                return tl::make_unexpected(accepted.error());
            }
            return OpenPartWrite(
                accessor, client_id, slice_length, part_index,
                SessionIdForWrite(config, metadata), plan.soft_pin_request,
                std::move(allocation_result.value()), std::nullopt, now);
        }
    }

    // Reaching here means the key holds nothing: either it never did, or
    // the discard above emptied the last part of it.
    return AllocateAndInsertMetadata(
        accessor, client_id, slice_length, config, plan.writer_host_id,
        plan.group_id, plan.residency_affinity_id, now, plan.soft_pin_request,
        std::nullopt, part_count, part_index, plan.local_disk_alloc);
}

auto MasterService::PutStart(const UUID& client_id, const std::string& key,
                             const TenantId& tenant_id,
                             const uint64_t slice_length,
                             const ReplicateConfig& config, uint32_t part_index,
                             uint32_t part_count)
    -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode> {
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    auto plan =
        PrepareWriteStart(client_id, key, object_id.tenant_id, slice_length,
                          config, "put_start", part_index, part_count);
    if (!plan) {
        return tl::make_unexpected(plan.error());
    }
    std::optional<std::unique_lock<std::mutex>> weight_group_operation_lock;
    if (!plan->group_id.empty() &&
        weight_manager_.IsManagedGroup(plan->group_id)) {
        weight_group_operation_lock.emplace(
            weight_manager_.LockGroup(object_id.tenant_id, plan->group_id));
        if (!weight_manager_.AllowsGroupMemberMutation(plan->group_id)) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
    }

    auto member_tier = weight_manager_.ResolveImportMemberTier(
        object_id.tenant_id, plan->group_id, key, slice_length,
        plan->residency_affinity_id, config.data_type);
    if (!member_tier) return tl::make_unexpected(member_tier.error());
    if (*member_tier == WeightResidencyState::COLD &&
        (part_count != 1 || part_index != 0)) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }
    if (auto populated =
            PopulateWriteSpecs(config, *member_tier, *plan, part_count);
        !populated) {
        return tl::make_unexpected(populated.error());
    }

    auto admit = [&]()
        -> tl::expected<std::vector<Replica::Descriptor>, AllocationError> {
        auto now = std::chrono::system_clock::now();
        std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
        // The accessor holds the key across the stale cleanup and the create,
        // so no other writer of the key lands in between.
        MetadataAccessorRW accessor(this, object_id,
                                    MetadataAccessorRW::CreateKey{});
        // Zero bytes asks only whether the namespace admits writes.
        if (auto admitted = accessor.Grow(0); !admitted) {
            return tl::make_unexpected(admitted.error());
        }
        if (auto cleaned =
                CleanupStaleBeforeWrite("PutStart(stale cleanup)", accessor);
            !cleaned) {
            return tl::make_unexpected(cleaned.error());
        }
        return PutStartLocked(accessor, *plan, client_id, key, slice_length,
                              config, part_index, part_count, now);
    };

    // Tenant over-quota remains a background-eviction concern. Bucket-count
    // exhaustion is different: see AdmitWithDfsRecovery.
    auto result = AdmitWithDfsRecovery(config, admit);
    if (!result && result.error() == ErrorCode::TENANT_QUOTA_EXCEEDED) {
        MasterMetricManager::instance().inc_tenant_quota_reject(
            object_id.tenant_id.value(), "quota_exceeded");
    }
    if (result && weight_group_operation_lock) {
        weight_manager_.RecordImportWrite(object_id.tenant_id, plan->group_id);
    }
    return result;
}

bool MasterService::BatchListsDifferInLength(
    const char* call, size_t count,
    std::initializer_list<std::pair<const char*, std::optional<size_t>>> lists)
    const {
    for (const auto& [name, length] : lists) {
        if (!length.has_value() || *length == count) {
            continue;
        }
        LOG(ERROR) << call << ": item count=" << count << ", " << name << "="
                   << *length << ", error=item_count_mismatch";
        return true;
    }
    return false;
}

auto MasterService::CleanupStaleBeforeWrite(const char* why,
                                            MetadataAccessorRW& accessor)
    -> tl::expected<void, ErrorCode> {
    if (!accessor.IsPublished()) {
        return {};
    }
    const std::string& key = accessor.GetKey();
    const TenantId& tenant_id = accessor.GetTenantId();
    auto& metadata = accessor.Get();
    // The plan carries a descriptor for every replica of the object, and a
    // write reads it only to learn whether anything is stale. An object whose
    // handles are all alive is what every write of it after the first sees, so
    // that answer is taken from a scan that stops at the first stale replica.
    if (!metadata.HasReplica(IsDefaultStaleReplica)) {
        return {};
    }
    auto cleanup_plan = BuildStaleHandleCleanupPlan(metadata);
    if (cleanup_plan.removed_ids.empty()) {
        return {};
    }
    auto persist_result = PersistStaleHandleCleanupForHA(
        why, tenant_id, key, metadata, cleanup_plan);
    if (!persist_result) {
        return tl::make_unexpected(persist_result.error());
    }
    if (enable_oplog_ && cleanup_plan.has_removed_complete) {
        return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
    }
    if (CleanupStaleHandles(accessor)) {
        // EraseMetadata gives back what the object's tasks hold before they
        // go with it.
        accessor.Erase();
    }
    return {};
}

template <typename Admit>
auto MasterService::AdmitWithDfsRecovery(const ReplicateConfig& config,
                                         const Admit& admit)
    -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode> {
    // Reclaim at most twice: once behind any concurrent bucket eviction already
    // in flight, then once more if the newly freed bucket was claimed first.
    constexpr size_t kMaxRecoveryAttempts = 2;
    auto result = admit();
    for (size_t attempt = 0; attempt < kMaxRecoveryAttempts && !result &&
                             result.error().dfs_exhaustion_epoch.has_value() &&
                             config.dfs_replica_num > 0;
         ++attempt) {
        if (!dfs_manager_.TryReclaimOnExhaustion(
                *result.error().dfs_exhaustion_epoch)) {
            break;
        }
        result = admit();
    }
    if (!result) {
        return tl::make_unexpected(result.error().code);
    }
    return std::move(*result);
}

bool MasterService::IsProcessingWriteExpired(
    const std::chrono::system_clock::time_point& put_start_time,
    const std::chrono::system_clock::time_point& now) const noexcept {
    return put_start_time + put_start_discard_timeout_sec_ <= now;
}

void MasterService::DiscardProcessingReplicasLocked(
    MetadataAccessorRW& accessor,
    std::chrono::system_clock::time_point release_deadline) {
    auto& metadata = accessor.Get();
    auto processing_replicas = PopReplicasWithCacheTotalAccounting(
        metadata, &Replica::fn_is_processing);
    if (!processing_replicas.empty()) {
        dfs_manager_.FreeReplicas(accessor.GetKey(), processing_replicas);
        ReleaseLocalDiskUsage(processing_replicas);
        std::lock_guard lock(discarded_replicas_mutex_);
        discarded_replicas_.emplace_back(std::move(processing_replicas),
                                         release_deadline);
    }
}

void MasterService::RecordAbortedPieceWriteLocked(
    MetadataAccessorRW& accessor, ErrorCode reason,
    std::chrono::system_clock::time_point now) {
    const auto* piece_write = accessor.GetPieceWrite();
    if (piece_write == nullptr) {
        return;
    }
    const auto ttl = std::max(put_start_discard_timeout_sec_,
                              put_start_release_timeout_sec_);
    const auto effective_ttl =
        ttl > std::chrono::seconds::zero() ? ttl : std::chrono::seconds(1);
    aborted_piece_writes_.Record(accessor.GetTenantId().value(),
                                 accessor.GetKey(), piece_write->write_id,
                                 reason, now + effective_ttl, now);
}

void MasterService::AbortPieceWriteLocked(
    MetadataAccessorRW& accessor,
    std::chrono::system_clock::time_point release_deadline,
    std::optional<ErrorCode> abort_reason) {
    if (abort_reason.has_value()) {
        RecordAbortedPieceWriteLocked(accessor, *abort_reason,
                                      std::chrono::system_clock::now());
    }
    DiscardProcessingReplicasLocked(accessor, release_deadline);
    accessor.EraseFromProcessing();
    accessor.Erase();
}

void MasterService::PublishPieceWriteLocked(
    MetadataAccessorRW& accessor,
    const std::chrono::system_clock::time_point& now) {
    auto& metadata = accessor.Get();
    auto* piece_write = accessor.GetPieceWrite();
    DCHECK(piece_write != nullptr);
    for (const auto id : piece_write->replica_ids) {
        auto* replica = metadata.GetReplicaByID(id);
        DCHECK(replica != nullptr);
        replica->mark_complete();
    }
    const auto pin = metadata.CommitPendingSoftPin(now);
    ApplySoftPinEvaluation(accessor.View(), pin);
    accessor.EraseFromProcessing();
    FinishWritePublicationLocked(accessor, ReplicaType::MEMORY);
}

void MasterService::DiscardExpiredProcessingObjectLocked(
    MetadataAccessorRW& accessor) {
    const auto* piece_write = accessor.GetPieceWrite();
    const auto release_deadline =
        (piece_write != nullptr
             ? piece_write->ReleaseAnchor()
             : accessor.Get().GetLastPutStartTime().value_or(
                   std::chrono::system_clock::time_point::min())) +
        put_start_release_timeout_sec_;
    if (piece_write != nullptr) {
        AbortPieceWriteLocked(accessor, release_deadline,
                              ErrorCode::LEASE_EXPIRED);
        return;
    }
    DiscardProcessingReplicasLocked(accessor, release_deadline);
    accessor.Erase();
}

auto MasterService::BeginPieceWriteLocked(
    MetadataAccessorRW& accessor, const UUID& client_id,
    const PiecePutStartItem& item, const ReplicateConfig& config,
    const WriteStartPlan& plan, const PieceWriteSpec& spec,
    const std::chrono::system_clock::time_point& now)
    -> tl::expected<PieceWriteState*, ErrorCode> {
    const auto& target = item.target;
    if (accessor.IsPublished()) {
        if (const auto* piece_write = accessor.GetPieceWrite();
            piece_write != nullptr) {
            if (!piece_write->IsExpired(now, put_start_discard_timeout_sec_)) {
                if (plan.reject_unready_duplicate) {
                    return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
                }
                return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
            }
            AbortPieceWriteLocked(
                accessor,
                piece_write->ReleaseAnchor() + put_start_release_timeout_sec_,
                ErrorCode::LEASE_EXPIRED);
        }
    }
    if (accessor.IsPublished()) {
        auto& metadata = accessor.Get();
        const auto last_put = metadata.GetLastPutStartTime();
        if (!last_put.has_value() ||
            !IsProcessingWriteExpired(*last_put, now)) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        DiscardExpiredProcessingObjectLocked(accessor);
    }

    auto grown = accessor.Grow(
        SaturatingMultiply(target.total_size, config.replica_num));
    if (!grown) {
        return tl::make_unexpected(grown.error());
    }
    auto allocation_result = AllocateReplicas(
        accessor.GetKey(), target.total_size, config, plan.writer_host_id,
        /*require_exact_memory_replicas=*/true);
    if (!allocation_result || allocation_result->size() != config.replica_num) {
        return tl::make_unexpected(allocation_result
                                       ? ErrorCode::NO_AVAILABLE_HANDLE
                                       : allocation_result.error().code);
    }

    auto inserted =
        InsertMetadata(accessor, client_id, target.total_size, config,
                       plan.group_id, plan.residency_affinity_id, now,
                       plan.soft_pin_request, std::move(*allocation_result));
    if (!inserted) {
        return tl::make_unexpected(inserted.error());
    }

    return &accessor.GetState().EmplacePieceWrite(PieceWriteState::Open(
        target.write_id, spec, PieceWriteReplicas(accessor.Get()),
        target.offset, item.size, client_id, now));
}

auto MasterService::StartPiecePut(const UUID& client_id,
                                  const PiecePutStartItem& item,
                                  const ReplicateConfig& config,
                                  const TenantId& tenant_id)
    -> tl::expected<PiecePutStartResponse, ErrorCode> {
    if (detail::ValidatePiecePutStartItem(item) != ErrorCode::OK) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto& target = item.target;

    auto placement = ResolvePlacementRequest(config);
    if (!placement) {
        return tl::make_unexpected(placement.error());
    }

    const auto object_id = MakeObjectIdentityForRequest(item.key, tenant_id);
    auto plan = PrepareWriteStart(client_id, item.key, object_id.tenant_id,
                                  target.total_size, config, "put_start_piece");
    if (!plan) {
        return tl::make_unexpected(plan.error());
    }
    if (!plan->group_id.empty() &&
        weight_manager_.IsManagedGroup(plan->group_id)) {
        VLOG(1) << "PiecePut start rejected: managed weight group"
                << ", key=" << item.key << ", group_id=" << plan->group_id;
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }
    const PieceWriteSpec spec{
        .total_size = target.total_size,
        .replica_num = config.replica_num,
        .data_type = config.data_type,
        .kv_cache_kind = config.KVCacheKindForKey(0),
        .hard_pinned = config.with_hard_pin,
        .fabric_domain = std::move(placement->fabric_domain),
        .group_id = plan->group_id,
        .residency_affinity_id = plan->residency_affinity_id,
        .session_id = config.SessionId(),
        .soft_pin = plan->soft_pin_request,
    };

    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    // Defer invalid-replica cleanup so an active PiecePut with a lost target
    // replica is handled explicitly via AreTargetsValid (returning
    // INVALID_VERSION to joining peers instead of silently restarting a round).
    MetadataAccessorRW accessor(
        this, object_id,
        MetadataAccessorRW::CreateKey{.cleanup_invalid = false});
    if (auto admitted = accessor.Grow(0); !admitted) {
        return tl::make_unexpected(admitted.error());
    }
    if (accessor.IsPublished() && accessor.GetPieceWrite() == nullptr) {
        CleanupInvalidMemoryReplicas(accessor);
    }
    if (auto cleaned =
            CleanupStaleBeforeWrite("StartPiecePut(stale cleanup)", accessor);
        !cleaned) {
        return tl::make_unexpected(cleaned.error());
    }

    const auto now = std::chrono::system_clock::now();
    auto* piece_write = accessor.GetPieceWrite();
    if (piece_write != nullptr) {
        std::optional<ErrorCode> abort_reason;
        auto release_deadline = now + put_start_release_timeout_sec_;
        if (piece_write->IsExpired(now, put_start_discard_timeout_sec_)) {
            abort_reason = ErrorCode::LEASE_EXPIRED;
            release_deadline =
                piece_write->ReleaseAnchor() + put_start_release_timeout_sec_;
        } else if (!piece_write->AreTargetsValid(
                       PieceWriteReplicas(accessor.Get()))) {
            abort_reason = ErrorCode::INVALID_VERSION;
        }
        if (abort_reason.has_value()) {
            const bool same_write_id =
                (piece_write->write_id == target.write_id);
            AbortPieceWriteLocked(accessor, release_deadline, *abort_reason);
            piece_write = nullptr;
            if (same_write_id) {
                VLOG(1) << "PiecePut round aborted, key=" << item.key
                        << ", write_id=" << target.write_id
                        << ", reason=" << toString(*abort_reason);
                return tl::make_unexpected(*abort_reason);
            }
        }
    }

    // Already-published COMPLETE objects return OBJECT_ALREADY_EXISTS and grant
    // a read lease regardless of write_id.
    if (piece_write == nullptr && accessor.IsPublished()) {
        auto& metadata = accessor.Get();
        if (metadata.HasReplica(&Replica::fn_is_completed)) {
            if (metadata.IsReadable()) {
                metadata.GrantReadLease(
                    std::chrono::milliseconds(default_kv_lease_ttl_));
            }
            return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
        }
    }

    // Reject any previously aborted write_id that is not joining a matching
    // live PiecePut round.
    if (piece_write == nullptr || piece_write->write_id != target.write_id) {
        if (auto aborted = aborted_piece_writes_.Find(
                object_id.tenant_id.value(), item.key, target.write_id, now)) {
            VLOG(1) << "PiecePut start rejected: write_id was previously "
                       "aborted, key="
                    << item.key << ", write_id=" << target.write_id
                    << ", reason=" << toString(*aborted);
            return tl::make_unexpected(*aborted);
        }
    }

    if (piece_write != nullptr) {
        if (const auto err =
                piece_write->Join(client_id, target.write_id, target.offset,
                                  item.size, spec, now, item.key);
            err != ErrorCode::OK) {
            return tl::make_unexpected(err);
        }
    } else {
        auto started = BeginPieceWriteLocked(accessor, client_id, item, config,
                                             *plan, spec, now);
        if (!started) {
            return tl::make_unexpected(started.error());
        }
        piece_write = *started;
    }

    auto sliced = piece_write->SliceReplicas(PieceWriteReplicas(accessor.Get()),
                                             target.offset, item.size);
    // Re-check after building descriptors: UnmountSegment can destroy a target
    // allocator concurrently without taking the per-key WriteGuard.
    if (!piece_write->AreTargetsValid(PieceWriteReplicas(accessor.Get()))) {
        AbortPieceWriteLocked(accessor, now + put_start_release_timeout_sec_,
                              ErrorCode::INVALID_VERSION);
        return tl::make_unexpected(ErrorCode::INVALID_VERSION);
    }
    return PiecePutStartResponse{
        .replicas = std::move(sliced),
        .token =
            WriteToken{
                .key = item.key,
                .target = target,
                .replica_ids = piece_write->replica_ids,
                .view_version = view_version_,
            },
    };
}

auto MasterService::FinishPiecePut(const UUID& client_id,
                                   const PiecePutFinishRequest& request,
                                   const TenantId& tenant_id)
    -> tl::expected<void, ErrorCode> {
    if (detail::ValidatePiecePutFinishRequest(request) != ErrorCode::OK) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto& token = request.token;
    const auto& target = token.target;
    if (token.view_version != view_version_) {
        return tl::make_unexpected(ErrorCode::INVALID_VERSION);
    }

    const auto object_id = MakeObjectIdentityForRequest(token.key, tenant_id);
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    // Use AsIs so an active PiecePut with a lost target replica is handled
    // deterministically via AreTargetsValid (returning INVALID_VERSION) rather
    // than silently erased in the accessor ctor (which would yield
    // OBJECT_NOT_FOUND).
    MetadataAccessorRW accessor(this, object_id, MetadataAccessorRW::AsIs{});
    const auto now = std::chrono::system_clock::now();
    auto* piece_write =
        accessor.IsPublished() ? accessor.GetPieceWrite() : nullptr;
    if (piece_write == nullptr) {
        // An abnormally aborted write_id always reports its abort reason
        // regardless of whether the key is currently absent, preempted by an
        // ordinary Put/Upsert, or published by another writer. Published rounds
        // are not fenced, so duplicate Finish after publication still returns
        // INVALID_WRITE.
        if (auto aborted = aborted_piece_writes_.Find(
                object_id.tenant_id.value(), token.key, target.write_id, now)) {
            return tl::make_unexpected(*aborted);
        }
        if (!accessor.IsPublished()) {
            return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }
        CleanupInvalidMemoryReplicas(accessor);
        if (!accessor.Exists()) {
            return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }

    auto& metadata = accessor.Get();
    DCHECK_EQ(metadata.TotalLength(), piece_write->spec.total_size);
    const bool same_incarnation = piece_write->MatchesIncarnation(
        target.write_id, target.total_size, token.replica_ids);
    if (piece_write->IsExpired(now, put_start_discard_timeout_sec_)) {
        VLOG(1) << "PiecePut finish rejected: round expired"
                << ", key=" << token.key
                << ", active_write_id=" << piece_write->write_id
                << ", token_write_id=" << target.write_id;
        AbortPieceWriteLocked(
            accessor,
            piece_write->ReleaseAnchor() + put_start_release_timeout_sec_,
            ErrorCode::LEASE_EXPIRED);
        return tl::make_unexpected(same_incarnation
                                       ? ErrorCode::LEASE_EXPIRED
                                       : ErrorCode::INVALID_VERSION);
    }
    if (!same_incarnation) {
        VLOG(1) << "PiecePut finish rejected: token incarnation mismatch"
                << ", key=" << token.key << ", write_id=" << target.write_id;
        return tl::make_unexpected(ErrorCode::INVALID_VERSION);
    }
    if (!piece_write->AreTargetsValid(PieceWriteReplicas(metadata))) {
        AbortPieceWriteLocked(accessor, now + put_start_release_timeout_sec_,
                              ErrorCode::INVALID_VERSION);
        return tl::make_unexpected(ErrorCode::INVALID_VERSION);
    }

    const auto action = piece_write->FinishSpan(client_id, target.offset,
                                                request.commit, now, token.key);
    if (!action) {
        return tl::make_unexpected(action.error());
    }
    switch (*action) {
        case PieceWriteState::FinishAction::kPartial:
            return {};
        case PieceWriteState::FinishAction::kAbort:
            // Caller rolled back the sole uncompleted span; do not fence the
            // write_id so a clean retry can proceed.
            AbortPieceWriteLocked(accessor,
                                  now + put_start_release_timeout_sec_);
            return {};
        case PieceWriteState::FinishAction::kComplete:
            // All disjoint in-bound spans cover `[0, total_size)`. Publish all
            // fixed replicas together and drop transient assembly state.
            PublishPieceWriteLocked(accessor, now);
            return {};
    }
    return {};
}

std::vector<tl::expected<PiecePutStartResponse, ErrorCode>>
MasterService::BatchPiecePutStart(const UUID& client_id,
                                  const TenantId& tenant_id,
                                  const std::vector<PiecePutStartItem>& items,
                                  const ReplicateConfig& config) {
    assert(tenant_id.IsValid());
    if (piece_put_unsupported_reason_.has_value()) {
        LOG(WARNING) << "BatchPiecePutStart rejected: "
                     << *piece_put_unsupported_reason_;
        return std::vector<tl::expected<PiecePutStartResponse, ErrorCode>>(
            items.size(), tl::make_unexpected(ErrorCode::NOT_SUPPORTED));
    }
    if (const auto validation = detail::ValidatePiecePutConfig(config);
        !validation.ok()) {
        VLOG(1) << "BatchPiecePutStart rejected: " << toString(validation.error)
                << ", reason=" << validation.reason;
        return std::vector<tl::expected<PiecePutStartResponse, ErrorCode>>(
            items.size(), tl::make_unexpected(validation.error));
    }
    if (!config.HasValidBatchPerKeyHints(items.size())) {
        return std::vector<tl::expected<PiecePutStartResponse, ErrorCode>>(
            items.size(), tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (items.empty()) {
        return {};
    }

    ReplicateConfig key_config = config;
    std::vector<tl::expected<PiecePutStartResponse, ErrorCode>> results;
    results.reserve(items.size());
    for (size_t i = 0; i < items.size(); ++i) {
        key_config.SetKeyIds(config, i);
        results.emplace_back(
            StartPiecePut(client_id, items[i], key_config, tenant_id));
    }
    return results;
}

std::vector<tl::expected<void, ErrorCode>> MasterService::BatchPiecePutFinish(
    const UUID& client_id, const TenantId& tenant_id,
    const std::vector<PiecePutFinishRequest>& items) {
    assert(tenant_id.IsValid());
    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(items.size());
    for (const auto& item : items) {
        results.emplace_back(FinishPiecePut(client_id, item, tenant_id));
    }
    return results;
}

tl::expected<std::string, ErrorCode> MasterService::ValidateColdWrite(
    const ColdWriteRequest& request) {
    std::shared_lock lock(master_state_mutex_);
    if (!HasMountedLocalDiskSegment(request.owner))
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    MetadataAccessorRW accessor(
        this,
        MakeObjectIdentityForRequest(request.key, TenantId(request.tenant)));
    if (!accessor.Exists())
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    auto& metadata = accessor.Get();
    const auto* part_write = metadata.GetAttempt(0);
    if (metadata.PartCount() != 1 || part_write == nullptr ||
        part_write->writer != request.writer ||
        metadata.TotalLength() != request.size ||
        (!request.group_id.empty() && metadata.group_id != request.group_id) ||
        !metadata.HasReplica([&](const Replica& replica) {
            return replica.id() == request.reservation &&
                   (replica.is_completed() ||
                    (replica.is_processing() &&
                     weight_manager_.AllowsGroupMemberMutation(
                         metadata.group_id) &&
                     request.deadline_ms >
                         std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::system_clock::now()
                                 .time_since_epoch())
                             .count())) &&
                   replica.is_local_disk_replica() &&
                   replica.get_local_disk_client_id() == request.owner &&
                   !replica.has_invalid_local_disk_handle();
        }))
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    return metadata.group_id;
}

tl::expected<void, ErrorCode> MasterService::ReattachColdWrite(
    const UUID& owner, const ColdWriteRequest& request) {
    if (request.reservation == 0 || request.size == 0)
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    const auto matches = [&](const WeightColdReplicaToken& token) {
        return token.key == request.key && token.size == request.size &&
               token.writer == request.writer &&
               token.original_owner == request.owner &&
               token.reservation == request.reservation &&
               token.checksum == request.checksum;
    };
    auto recovery = weight_manager_.GetColdReplica(
        request.group_id, request.key, request.reservation);
    if (!recovery || recovery->identity.tenant_id != request.tenant ||
        MakeWeightPayloadGroupId(recovery->identity) != request.group_id ||
        !matches(recovery->token) ||
        (recovery->availability != WeightAvailabilityState::READY &&
         recovery->availability != WeightAvailabilityState::DEGRADED))
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    const auto identity = recovery->identity;
    auto lineage_lock =
        weight_manager_.LockLineage(ToWeightLineageIdentity(identity));
    auto group_lock = weight_manager_.LockGroup(TenantId(identity.tenant_id),
                                                request.group_id);
    recovery = weight_manager_.GetColdReplica(request.group_id, request.key,
                                              request.reservation);
    if (!recovery || !matches(recovery->token) ||
        (recovery->availability != WeightAvailabilityState::READY &&
         recovery->availability != WeightAvailabilityState::DEGRADED))
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    if (recovery->has_operation)
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    const auto token = recovery->token;
    auto owner_guard = client_sessions_.TryAcquireRetainingSession(owner);
    if (!owner_guard)
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    const TenantId tenant(identity.tenant_id);
    {
        std::shared_lock lock(master_state_mutex_);
        // An unmounted disk has already relinquished its routes. Otherwise
        // recovery must wait for the old incarnation's terminal fence.
        if (token.current_owner != owner &&
            HasMountedLocalDiskSegment(token.current_owner) &&
            client_sessions_.TryAcquireRetainingSession(token.current_owner))
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        if (!local_ssd_manager_.GetWriteEndpoint(owner))
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        MetadataAccessorRO accessor(this,
                                    MakeObjectIdentity(request.key, tenant));
        if (accessor.Exists()) {
            const auto& metadata = accessor.Get();
            const auto* part0 = metadata.GetPart(0);
            const auto* part_write = metadata.GetAttempt(0);
            if (metadata.PartCount() != 1 || part0 == nullptr ||
                part_write == nullptr ||
                metadata.group_id != request.group_id ||
                metadata.TotalLength() != token.size ||
                part_write->writer != token.writer ||
                part0->checksum() != token.checksum)
                return tl::make_unexpected(ErrorCode::INVALID_WRITE);
            for (const auto& replica : part0->replicas()) {
                const auto other = replica.get_local_disk_client_id();
                if (other && *other != owner &&
                    client_sessions_.TryAcquireRetainingSession(*other))
                    return tl::make_unexpected(
                        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
        }
    }
    // Persist the owner CAS before publishing its route. A crash between the
    // two leaves a retryable token, never a second live owner.
    auto rebound = weight_manager_.ReattachColdReplica(
        identity, token.reservation, token.current_owner, owner);
    if (!rebound) return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    std::shared_lock lock(master_state_mutex_);
    auto mount_lock = local_ssd_mount_lock_.LockShared(owner);
    const auto write_endpoint = local_ssd_manager_.GetWriteEndpoint(owner);
    if (!write_endpoint)
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    auto current = weight_manager_.GetColdReplica(request.group_id, request.key,
                                                  request.reservation);
    if (!current ||
        (current->availability != WeightAvailabilityState::READY &&
         current->availability != WeightAvailabilityState::DEGRADED) ||
        !matches(current->token) || current->token.current_owner != owner)
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    MetadataAccessorRW accessor(this, MakeObjectIdentity(request.key, tenant),
                                MetadataAccessorRW::CreateKey{});
    const bool freshly_published = !accessor.IsPublished();
    if (freshly_published) {
        accessor.Publish(size_t{1}, request.group_id, ObjectDataType::WEIGHT,
                         false, std::nullopt, token.affinity_id);
    }
    auto& metadata = accessor.Get();
    if (!freshly_published) {
        const auto* part_write = metadata.GetAttempt(0);
        if (metadata.PartCount() != 1 || part_write == nullptr ||
            metadata.group_id != request.group_id ||
            metadata.TotalLength() != token.size ||
            part_write->writer != token.writer)
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
        if (metadata.HasReplica([&](const Replica& replica) {
                return replica.is_completed() &&
                       replica.get_local_disk_client_id() == owner &&
                       !replica.has_invalid_local_disk_handle();
            }))
            return {};
    }
    Replica recovered(owner, token.size, *write_endpoint,
                      ReplicaStatus::COMPLETE, owner_guard->Session());
    if (ha_journal_.IsActive()) {
        std::vector<Replica::Descriptor> post;
        if (const auto* part0 = metadata.GetPart(0); part0 != nullptr) {
            for (const auto& replica : part0->replicas())
                if (!replica.is_local_disk_replica() && replica.is_completed())
                    post.push_back(replica.get_descriptor());
        }
        post.push_back(recovered.get_descriptor());
        auto persisted = AppendOpLogVisibleBeforeDurable(
            OpType::PUT_END, tenant.value(), request.key,
            SerializeMetadataForOpLogFromReplicaDescriptors(metadata, post));
        if (!persisted) return tl::make_unexpected(persisted.error());
    }
    auto removed = PopReplicasWithCacheTotalAccounting(
        metadata, &Replica::fn_is_local_disk_replica);
    ReleaseLocalDiskUsage(removed);
    recovered.BindLocalDiskMount(local_ssd_manager_.GetMountState(owner),
                                 /*account_usage=*/true);
    std::vector<Replica> replicas;
    replicas.emplace_back(std::move(recovered));
    if (metadata.GetPart(0) == nullptr) {
        auto begun = metadata.BeginWrite(0, token.size, std::move(replicas),
                                         token.writer, std::string{},
                                         std::chrono::system_clock::now());
        if (!begun) return tl::make_unexpected(begun.error());
        metadata.MutablePart(0).SetChecksum(token.checksum);
    } else {
        metadata.AddReplicas(std::move(replicas));
    }
    SyncCacheTotalAccounting(metadata);
    return {};
}

tl::expected<void, ErrorCode> MasterService::FinishColdWrite(
    const ColdWriteRequest& request) {
    auto valid = ValidateColdWrite(request);
    if (!valid) return tl::make_unexpected(valid.error());
    return PutEnd(request.writer, ObjectMeta{request.key, request.checksum},
                  TenantId(request.tenant), ReplicaType::LOCAL_DISK, 0,
                  std::nullopt, request.reservation);
}

auto MasterService::PutEnd(const UUID& client_id, const ObjectMeta& object_meta,
                           const TenantId& tenant_id, ReplicaType replica_type,
                           uint32_t part_index,
                           std::optional<std::vector<ReplicaID>> replica_ids,
                           std::optional<ReplicaID> cold_reservation)
    -> tl::expected<void, ErrorCode> {
    if (replica_ids.has_value() && replica_ids->empty()) {
        LOG(ERROR) << "key=" << object_meta.key << ", part_index=" << part_index
                   << ", error=empty_replica_ids";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    const auto request_object_id =
        MakeObjectIdentityForRequest(object_meta.key, tenant_id);
    MetadataAccessorRW accessor(this, request_object_id);
    if (!accessor.Exists()) {
        LOG(ERROR) << "key=" << object_meta.key << ", error=object_not_found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }
    // What the object says before this End completes anything, so the answer
    // below can tell whether this End made it readable.
    const bool readable_before = accessor.Get().IsReadable();
    std::optional<WeightStoreManager::ImportWriteGuard> import_write;
    auto ended = PutEndPartLocked(
        accessor, client_id, object_meta, replica_type, part_index,
        std::move(replica_ids), &import_write, cold_reservation);
    if (!ended) {
        return ended;
    }
    // The guard is dropped once the object-level End is done, so the group's
    // import activity covers the durable record and not only the in-memory
    // mutation.
    return PutEndObjectLocked(accessor, replica_type, readable_before);
}

auto MasterService::PutEndPartLocked(
    MetadataAccessorRW& accessor, const UUID& client_id,
    const ObjectMeta& object_meta, ReplicaType replica_type,
    uint32_t part_index, std::optional<std::vector<ReplicaID>> replica_ids,
    std::optional<WeightStoreManager::ImportWriteGuard>* held_import_write,
    std::optional<ReplicaID> cold_reservation)
    -> tl::expected<void, ErrorCode> {
    const auto& key = object_meta.key;
    if (accessor.GetPieceWrite() != nullptr) {
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }

    auto& metadata = accessor.Get();
    if (part_index >= metadata.PartCount()) {
        LOG(ERROR) << "key=" << key << ", part_index=" << part_index
                   << ", part_count=" << metadata.PartCount()
                   << ", error=part_index_out_of_range";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto* part_write = metadata.GetAttempt(part_index);
    if (part_write == nullptr || client_id != part_write->writer) {
        LOG(ERROR) << "Illegal client " << client_id << " to PutEnd key " << key
                   << ", part_index=" << part_index << ", was PutStart-ed by "
                   << (part_write != nullptr ? UuidToString(part_write->writer)
                                             : std::string("nobody"));
        return tl::make_unexpected(ErrorCode::ILLEGAL_CLIENT);
    }

    // Fence delayed completions before changing any replica or checksum.
    if (IsForegroundWrite(replica_type) &&
        metadata.shared_kv_allocation_id !=
            object_meta.shared_kv_allocation_id) {
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }
    if ((cold_reservation || replica_type == ReplicaType::LOCAL_DISK) &&
        !metadata.HasReplica([&](const Replica& replica) {
            return replica.is_local_disk_replica() &&
                   (!cold_reservation || replica.id() == *cold_reservation) &&
                   (replica.is_processing() || replica.is_completed()) &&
                   !replica.has_invalid_local_disk_handle();
        })) {
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }

    auto is_target_replica = [replica_type,
                              cold_reservation](const Replica& replica) {
        if (cold_reservation) {
            return replica.is_local_disk_replica() &&
                   replica.id() == *cold_reservation &&
                   !replica.has_invalid_local_disk_handle();
        }
        if (replica_type == ReplicaType::ALL) {
            return (replica.is_memory_replica() &&
                    !replica.has_invalid_mem_handle()) ||
                   (replica.is_nof_replica() &&
                    !replica.has_invalid_nof_handle()) ||
                   replica.is_dfs_replica() || replica.is_shared_kv_replica();
        }
        if (replica_type == ReplicaType::MEMORY) {
            return replica.is_memory_replica() &&
                   !replica.has_invalid_mem_handle();
        }
        if (replica_type == ReplicaType::NOF_SSD) {
            return replica.is_nof_replica() &&
                   !replica.has_invalid_nof_handle();
        }
        if (replica_type == ReplicaType::LOCAL_DISK) {
            return replica.is_local_disk_replica() &&
                   !replica.has_invalid_local_disk_handle();
        }
        return replica.type() == replica_type;
    };
    // The End names replicas of one part. An End that names none acknowledges
    // every replica of the requested type this part's write handed out.
    std::vector<ReplicaID> ended_ids;
    if (replica_ids.has_value()) {
        ended_ids = *replica_ids;
    } else {
        const ObjectPart* part = metadata.GetPart(part_index);
        if (part != nullptr) {
            for (const auto& replica : part->replicas()) {
                if (!is_target_replica(replica) ||
                    std::ranges::find(part_write->replica_ids, replica.id()) ==
                        part_write->replica_ids.end()) {
                    continue;
                }
                ended_ids.push_back(replica.id());
            }
        }
    }
    auto names_replica = [&replica_ids](const Replica& replica) {
        return !replica_ids.has_value() ||
               std::ranges::find(*replica_ids, replica.id()) !=
                   replica_ids->end();
    };

    // A successful End removes the processing marker. Treat a retry as a
    // no-op only when every replica targeted by that End is already COMPLETE.
    // In particular, a promotion-owned PROCESSING replica keeps this check
    // from accepting a MEMORY/ALL End and is never modified here.
    if (!accessor.InProcessing()) {
        const ObjectPart* part = metadata.GetPart(part_index);
        bool has_target_replica = false;
        bool all_target_replicas_complete = true;
        if (part != nullptr) {
            for (const auto& replica : part->replicas()) {
                if (!is_target_replica(replica) || !names_replica(replica)) {
                    continue;
                }
                has_target_replica = true;
                if (!replica.is_completed()) {
                    all_target_replicas_complete = false;
                }
            }
        }
        if (has_target_replica && all_target_replicas_complete) {
            return {};
        }
        LOG(ERROR) << "key=" << key << ", part_index=" << part_index
                   << ", error=no_primary_write_in_progress";
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }

    // Do not take the group lock while holding the object shard. The guard
    // arbitrates timeout admission without holding a lock across durability.
    auto import_write = weight_manager_.TrackImportWrite(accessor.GetTenantId(),
                                                         metadata.group_id);
    if (!import_write) {
        return tl::make_unexpected(import_write.error());
    }

    if (dfs_manager_.UsesImmutableBuckets() &&
        (replica_type == ReplicaType::ALL ||
         replica_type == ReplicaType::DFS)) {
        if (const ObjectPart* part = metadata.GetPart(part_index);
            part != nullptr) {
            auto committed =
                dfs_manager_.CommitPendingReplicas(key, part->replicas());
            if (!committed) {
                return tl::make_unexpected(committed.error());
            }
        }
    }

    // A pending soft pin commits when the object gains its first completed
    // replica and that replica is the pinned one, so both scans are skipped
    // unless this End names a pinned replica.
    const bool names_pending_replica =
        std::ranges::any_of(ended_ids, [&metadata](ReplicaID id) {
            return metadata.PendingSoftPinOwnsReplica(id);
        });
    const bool had_completed_replica =
        names_pending_replica && metadata.HasReplica(&Replica::fn_is_completed);
    const bool advanced_primary_write =
        metadata.HasReplica([&is_target_replica](const Replica& replica) {
            return replica.is_processing() && is_target_replica(replica);
        });
    if (!advanced_primary_write &&
        metadata.HasReplica([](const Replica& replica) {
            return replica.is_local_disk_replica() && replica.is_processing();
        }) &&
        !metadata.HasReplica([&is_target_replica](const Replica& replica) {
            return replica.is_completed() && is_target_replica(replica);
        })) {
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }
    auto end_result = metadata.EndWrite(part_index, ended_ids);
    if (!end_result) {
        LOG(ERROR) << "key=" << key << ", part_index=" << part_index
                   << ", error=" << toString(end_result.error());
        return tl::make_unexpected(end_result.error());
    }
    const std::vector<ReplicaID> completed_ids = std::move(*end_result);
    // A replica of this part became complete, which is what the group's pending
    // import write was waiting for. The guard outlives this call, so the
    // activity timestamp is taken once the object-level End is durable.
    if (!completed_ids.empty()) {
        import_write->Accept();
    }
    bool completed_pending_replica = false;
    for (auto& replica : metadata.MutablePart(part_index).replicas()) {
        if (std::ranges::find(completed_ids, replica.id()) ==
            completed_ids.end()) {
            continue;
        }
        if (metadata.PendingSoftPinOwnsReplica(replica.id())) {
            completed_pending_replica = true;
        }
        if (replica.is_dfs_replica()) {
            dfs_manager_.Touch(key, replica.get_dfs_descriptor());
        }
    }

    if (!had_completed_replica && completed_pending_replica &&
        metadata.HasReplica(&Replica::fn_is_completed)) {
        const auto soft_pin_result =
            metadata.CommitPendingSoftPin(std::chrono::system_clock::now());
        ApplySoftPinEvaluation(accessor.View(), soft_pin_result);
    }

    if (object_meta.object_checksum.has_value() ||
        replica_type == ReplicaType::ALL ||
        replica_type == ReplicaType::MEMORY ||
        replica_type == ReplicaType::NOF_SSD) {
        metadata.MutablePart(part_index)
            .SetChecksum(object_meta.object_checksum);
    }
    if (held_import_write != nullptr) {
        held_import_write->emplace(std::move(*import_write));
    }
    return {};
}

auto MasterService::PutEndObjectLocked(MetadataAccessorRW& accessor,
                                       ReplicaType replica_type,
                                       bool readable_before)
    -> tl::expected<void, ErrorCode> {
    auto& metadata = accessor.Get();
    const std::string& key = accessor.GetKey();
    const ObjectIdentity object_id{accessor.GetTenantId(), key};

    FinishWritePublicationLocked(accessor, replica_type);
    if (!metadata.IsReadable()) {
        // Other parts are still being written, so the object is not one a
        // reader can see yet: no lease is granted yet.
        return {};
    }
    if (!readable_before) {
        // This is the End that made the object readable.
        metadata.GrantReadLease(std::chrono::milliseconds::zero());
    }

    if (ha_journal_.IsActive()) {
        std::string payload = SerializeMetadataForOpLog(metadata);
        auto result = AppendOpLogVisibleBeforeDurable(
            OpType::PUT_END, object_id.tenant_id.value(), key, payload);
        if (!result) {
            LOG(WARNING) << "PutEnd: OpLog queue failed for key=" << key
                         << ", err=" << static_cast<int>(result.error());
        }
    }
    return {};
}

void MasterService::FinishWritePublicationLocked(MetadataAccessorRW& accessor,
                                                 ReplicaType replica_type) {
    auto& metadata = accessor.Get();
    // Offload pushes a whole object to the local SSD and has no per-part form,
    // so an object of several parts is never queued here.
    if (replica_type != ReplicaType::DFS &&
        offload_config_.ShouldOffloadOnPutEnd() && metadata.PartCount() == 1 &&
        !accessor.GetState().offloading_task() &&
        !metadata.HasReplica([](const Replica& replica) {
            return replica.is_dfs_replica() && replica.is_processing();
        })) {
        const ObjectIdentity object_id{accessor.GetTenantId(),
                                       accessor.GetKey()};
        auto& state = accessor.GetState();
        // One marker covers every mirror pushed below, so the mirrors are
        // collected before the marker is recorded.
        ReplicaPin source_pin;
        std::vector<UUID> mirror_clients;
        const bool managed_weight =
            metadata.data_type == ObjectDataType::WEIGHT &&
            weight_manager_.IsManagedGroup(metadata.group_id);
        metadata.VisitReplicas(
            [](const Replica& replica) {
                return replica.is_completed() && replica.is_memory_replica();
            },
            [this, &object_id, &source_pin, &mirror_clients,
             managed_weight](Replica& replica) {
                auto result =
                    PushOffloadingQueue(object_id, replica, &mirror_clients,
                                        nullptr, managed_weight);
                if (result && !source_pin.Active()) {
                    source_pin = replica.Pin();
                }
            });
        if (source_pin.Active()) {
            const ReplicaID source_id = source_pin.replica_id();
            state.EmplaceOffloadingTask(
                {source_id, std::chrono::system_clock::now(),
                 std::move(mirror_clients), std::move(source_pin)});
        }
    }

    SyncCacheTotalAccounting(metadata);
    // TODO: add inc_nof_cache_nums() (ranhaojia)
    if (accessor.GetPieceWrite() == nullptr && metadata.PartCount() > 1) {
        return;
    }
    metadata.GrantReadLease(std::chrono::milliseconds::zero());
}

auto MasterService::AddReplica(const UUID& client_id, const std::string& key,
                               const TenantId& tenant_id, Replica& replica)
    -> tl::expected<bool, ErrorCode> {
    auto retaining_guard =
        client_sessions_.TryAcquireRetainingSession(client_id);
    if (!retaining_guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto owner_session = retaining_guard->Session();
    replica.bindLocalDiskSession(owner_session);
    return AddReplicaForRetainedClient(client_id, key, tenant_id, replica);
}

auto MasterService::AddReplicaForRetainedClient(const UUID& client_id,
                                                const std::string& key,
                                                const TenantId& tenant_id,
                                                Replica& replica)
    -> tl::expected<bool, ErrorCode> {
    assert(tenant_id.IsValid());
    const TenantId& normalized_tenant = ResolveRequestTenantId(tenant_id);
    // Held for the whole request, so the policy's control plane cannot revoke
    // the tenant between the admission and the write.
    TenantQuotaPolicy::AdmissionGuard admission;
    if (tenant_quota_policy_) {
        auto admitted = tenant_quota_policy_->AdmitWrite(normalized_tenant);
        if (!admitted) {
            return tl::make_unexpected(admitted.error());
        }
        admission = std::move(admitted.value());
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    // Same admission rule as NotifyOffloadSuccess's existing-object path:
    // hold the per-client mount lock shared across both the
    // registration check and the KeySlot write below, so a concurrent
    // UnmountLocalDiskSegment cannot land its deregistration + sweep in
    // between without blocking unrelated clients.
    LocalSsdMountLock::SharedGuard mount_lock;
    if (offload_config_.enable_offload) {
        mount_lock = local_ssd_mount_lock_.LockShared(client_id);
    }
    if (offload_config_.enable_offload &&
        !HasMountedLocalDiskSegment(client_id)) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    const ObjectIdentity object_id{normalized_tenant, key};
    MetadataAccessorRW accessor(this, object_id,
                                MetadataAccessorRW::CreateKey{});
    if (accessor.GetPieceWrite() != nullptr) {
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }
    if (!accessor.IsPublished()) {
        const auto now = std::chrono::system_clock::now();
        accessor.Publish(/*part_count=*/1, std::string{},
                         ObjectDataType::UNKNOWN, /*hard_pinned=*/false,
                         std::nullopt);
        // The object's content is the disk replica the offload produced, so the
        // part it lands in is opened here, at the length the offload reports,
        // and the write it belongs to names the client that produced it.
        auto opened = accessor.Get().BeginWrite(
            /*index=*/0,
            replica.get_descriptor().get_local_disk_descriptor().object_size,
            std::vector<Replica>{}, client_id, std::string{}, now);
        if (!opened) {
            LOG(ERROR) << "key=" << key
                       << ", error=" << static_cast<int>(opened.error());
            accessor.Erase();
            return tl::make_unexpected(opened.error());
        }
    }
    auto& metadata = accessor.Get();
    if (const auto refusal =
            RefusesPartedObject("add_replica", key, metadata)) {
        return tl::make_unexpected(*refusal);
    }
    if (replica.type() != ReplicaType::LOCAL_DISK) {
        LOG(ERROR) << "Invalid replica type: " << replica.type()
                   << ". Expected ReplicaType::LOCAL_DISK.";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    return UpsertLocalDiskReplicaLocked(accessor, client_id, replica,
                                        /*persist_for_ha=*/true);
}

auto MasterService::UpsertLocalDiskReplicaLocked(MetadataAccessorRW& accessor,
                                                 const UUID& client_id,
                                                 Replica& replica,
                                                 bool persist_for_ha)
    -> tl::expected<bool, ErrorCode> {
    auto& metadata = accessor.Get();
    const auto new_desc = replica.get_descriptor().get_local_disk_descriptor();
    const auto summary = ClassifyLocalDiskReplicas(metadata, client_id);

    if (summary.has_live_processing) {
        if (metadata.data_type != ObjectDataType::WEIGHT ||
            !summary.has_same_owner_processing) {
            return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
        }
        if (new_desc.object_size != metadata.TotalLength()) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        metadata.VisitReplicas(
            [&client_id](const Replica& rep) {
                return rep.is_local_disk_replica() && rep.is_processing() &&
                       !IsDeadLocalDiskReplica(rep) &&
                       rep.get_local_disk_client_id() == client_id;
            },
            [&new_desc](Replica& rep) {
                rep.update_local_disk_metadata(new_desc.transport_endpoint,
                                               new_desc.object_size);
            });
        return false;
    }

    const bool republish_dead_object =
        summary.has_dead_disk && !summary.has_remaining_replica;
    if (!republish_dead_object &&
        new_desc.object_size != metadata.TotalLength()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    const bool replacing_existing =
        summary.has_same_owner_complete || summary.has_other_live_complete;
    if (persist_for_ha && ha_journal_.IsActive()) {
        std::string payload =
            republish_dead_object
                ? SerializeFreshLocalDiskOpLog(client_id, new_desc.object_size,
                                               replica.get_descriptor())
                : SerializeMetadataForOpLogFromReplicaDescriptors(
                      metadata,
                      BuildLocalDiskOpLogDescriptors(
                          metadata, client_id, replica, new_desc,
                          summary.has_same_owner_complete, replacing_existing));
        auto persist_result = AppendOpLogVisibleBeforeDurable(
            OpType::PUT_END, accessor.GetTenantId().value(), accessor.GetKey(),
            payload);
        if (!persist_result) {
            return tl::make_unexpected(persist_result.error());
        }
    }

    if (republish_dead_object) {
        accessor.Erase();
        accessor.Publish(size_t{1}, std::string{}, ObjectDataType::UNKNOWN,
                         false, std::nullopt, std::string{});
    } else if (summary.has_dead_disk) {
        EraseReplicasWithCacheTotalAccounting(accessor, IsDeadLocalDiskReplica);
    }

    auto& target_metadata = accessor.Get();
    auto mount = local_ssd_manager_.GetMountState(client_id);
    bool added = false;
    if (republish_dead_object) {
        replica.BindLocalDiskMount(std::move(mount), true);
        std::vector<Replica> replicas;
        replicas.emplace_back(std::move(replica));
        auto begun = target_metadata.BeginWrite(
            0, new_desc.object_size, std::move(replicas), client_id,
            std::string{}, std::chrono::system_clock::now());
        if (!begun) {
            return tl::make_unexpected(begun.error());
        }
        SyncCacheTotalAccounting(target_metadata);
        added = true;
    } else if (!replacing_existing) {
        replica.BindLocalDiskMount(std::move(mount), true);
        std::vector<Replica> replicas;
        replicas.emplace_back(std::move(replica));
        target_metadata.AddReplicas(std::move(replicas));
        SyncCacheTotalAccounting(target_metadata);
        added = true;
    } else if (summary.has_same_owner_complete) {
        target_metadata.VisitReplicas(
            [client_id](const Replica& rep) {
                return rep.is_local_disk_replica() && rep.is_completed() &&
                       rep.get_local_disk_client_id() == client_id;
            },
            [&new_desc, &mount](Replica& rep) {
                rep.BindLocalDiskMount(mount, true);
                rep.update_local_disk_metadata(new_desc.transport_endpoint,
                                               new_desc.object_size);
            });
    }
    ClearProcessingIfAllCompleted(accessor);
    return added;
}

auto MasterService::PutRevoke(const UUID& client_id, const std::string& key,
                              const TenantId& tenant_id,
                              ReplicaType replica_type, uint32_t part_index,
                              std::optional<std::vector<ReplicaID>> replica_ids,
                              uint64_t expected_shared_allocation_id,
                              std::optional<ReplicaID> cold_reservation)
    -> tl::expected<void, ErrorCode> {
    if (replica_ids.has_value() && replica_ids->empty()) {
        LOG(ERROR) << "key=" << key << ", part_index=" << part_index
                   << ", error=empty_replica_ids";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    const auto request_object_id = MakeObjectIdentityForRequest(key, tenant_id);
    MetadataAccessorRW accessor(this, request_object_id);
    if (!accessor.Exists()) {
        LOG(INFO) << "key=" << key << ", info=object_not_found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }
    // What the object says before this Revoke, for the medium change an object
    // that stays announces.
    auto revoked =
        PutRevokePartLocked(accessor, client_id, key, replica_type, part_index,
                            std::move(replica_ids),
                            expected_shared_allocation_id, cold_reservation);
    if (!revoked) {
        return tl::make_unexpected(revoked.error());
    }
    if (!*revoked) {
        return {};
    }
    return PutRevokeObjectLocked(accessor);
}

auto MasterService::PutRevokePartLocked(
    MetadataAccessorRW& accessor, const UUID& client_id, const std::string& key,
    ReplicaType replica_type, uint32_t part_index,
    std::optional<std::vector<ReplicaID>> replica_ids,
    uint64_t expected_shared_allocation_id,
    std::optional<ReplicaID> cold_reservation)
    -> tl::expected<bool, ErrorCode> {
    if (accessor.GetPieceWrite() != nullptr) {
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }

    auto& metadata = accessor.Get();
    // The accessor already resolved the tenant this object lives under.
    const ObjectIdentity object_id{accessor.GetTenantId(), key};
    if (part_index >= metadata.PartCount()) {
        LOG(ERROR) << "key=" << key << ", part_index=" << part_index
                   << ", part_count=" << metadata.PartCount()
                   << ", error=part_index_out_of_range";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto* part_write = metadata.GetAttempt(part_index);
    if (part_write == nullptr || client_id != part_write->writer) {
        LOG(ERROR) << "Illegal client " << client_id << " to PutRevoke key "
                   << key << ", part_index=" << part_index
                   << ", was PutStart-ed by "
                   << (part_write != nullptr ? UuidToString(part_write->writer)
                                             : std::string("nobody"));
        return tl::make_unexpected(ErrorCode::ILLEGAL_CLIENT);
    }

    // The Revoke acts on one part. Naming the replicas it gives up makes it
    // idempotent: a name the part does not hold any more revokes nothing, and
    // saying so twice says the same thing twice.
    const ObjectPart* part = metadata.GetPart(part_index);
    std::unordered_set<ReplicaID> part_ids;
    if (part != nullptr) {
        for (const auto& replica : part->replicas()) {
            part_ids.insert(replica.id());
        }
    }
    bool names_nothing_of_ours = false;
    if (replica_ids.has_value()) {
        names_nothing_of_ours = true;
        for (const auto id : *replica_ids) {
            if (part_ids.contains(id)) {
                names_nothing_of_ours = false;
                break;
            }
        }
    }
    if (names_nothing_of_ours) {
        LOG(INFO) << "key=" << key << ", part_index=" << part_index
                  << ", info=revoke_names_no_replica_of_part";
        // Nothing changed, so the object has nothing to settle or announce.
        return false;
    }

    // Reject stale revocations whose allocation ID does not match
    // the current write.
    if (IsForegroundWrite(replica_type) &&
        metadata.shared_kv_allocation_id != expected_shared_allocation_id) {
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }
    if (cold_reservation && !metadata.HasReplica([&](const Replica& replica) {
            return replica.id() == *cold_reservation &&
                   replica.is_local_disk_replica() && replica.is_processing();
        })) {
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }

    if (!accessor.InProcessing()) {
        LOG(ERROR) << "key=" << key << ", error=no_primary_write_in_progress";
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }

    auto names_replica = [&replica_ids](const Replica& replica) {
        return !replica_ids.has_value() ||
               std::ranges::find(*replica_ids, replica.id()) !=
                   replica_ids->end();
    };

    if (!cold_reservation && part != nullptr) {
        for (const auto& replica : part->replicas()) {
            if (!names_replica(replica)) {
                continue;
            }
            const bool of_requested_type =
                replica_type == ReplicaType::ALL
                    ? (replica.is_memory_replica() ||
                       replica.is_nof_replica() || replica.is_dfs_replica() ||
                       replica.is_shared_kv_replica())
                    : replica.type() == replica_type;
            if (of_requested_type && !replica.is_processing()) {
                LOG(ERROR) << "key=" << key << ", part_index=" << part_index
                           << ", status=" << replica.status()
                           << ", error=invalid_replica_status";
                return tl::make_unexpected(ErrorCode::INVALID_WRITE);
            }
        }
    }

    auto target_pred = [replica_type, cold_reservation, &part_ids,
                        &names_replica](const Replica& r) {
        if (!part_ids.contains(r.id()) || !r.is_processing() ||
            !names_replica(r)) {
            return false;
        }
        if (cold_reservation) {
            return r.is_local_disk_replica() && r.id() == *cold_reservation;
        }
        if (replica_type == ReplicaType::ALL) {
            return r.is_memory_replica() || r.is_nof_replica() ||
                   r.is_dfs_replica() || r.is_shared_kv_replica();
        }
        return r.type() == replica_type;
    };
    if (!cold_reservation &&
        (replica_type == ReplicaType::LOCAL_DISK ||
         metadata.HasReplica([](const Replica& replica) {
             return replica.is_local_disk_replica() && replica.is_processing();
         })) &&
        !metadata.HasReplica(target_pred)) {
        return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }

    // The object's complete replicas once this part gives up its own.
    auto remaining_descriptors = [&metadata, part_index, &target_pred]() {
        std::vector<Replica::Descriptor> remaining;
        metadata.ForEachPart([&remaining, part_index, &target_pred](
                                 size_t index, const ObjectPart& each) {
            for (const auto& replica : each.replicas()) {
                if (index == part_index && target_pred(replica)) {
                    continue;
                }
                if (replica.is_completed()) {
                    remaining.push_back(replica.get_descriptor());
                }
            }
        });
        return remaining;
    };

    if (ha_journal_.IsActive()) {
        // DISK here is an unwritten file reservation. Once the OpLog update
        // has been queued, remove it under the key lock so a subsequent
        // PutEnd(MEMORY) and Remove see no outstanding DISK replica.
        const bool defer_removal = replica_type != ReplicaType::DISK;
        auto remaining = remaining_descriptors();
        auto reservation = ReserveBatchOpLogSlot();
        if (!reservation) {
            return tl::make_unexpected(reservation.error());
        }
        DurableFinalizeCallback finalize;
        if (defer_removal) {
            std::vector<ReplicaID> removed_ids;
            for (auto& replica : metadata.MutablePart(part_index).replicas()) {
                if (!target_pred(replica)) {
                    continue;
                }
                removed_ids.push_back(replica.id());
                replica.mark_removed();
            }
            metadata.ClearPendingSoftPinIfNoViableReplica();
            finalize = [this, removed_ids = std::move(removed_ids)](
                           const OpLogEntry& durable_entry) {
                FinalizeRemovedReplicasAfterDurable(durable_entry, removed_ids);
            };
        }
        auto persist_result = AppendReservedOpLogWithDurableFinalize(
            std::move(reservation.value()),
            remaining.empty() ? OpType::REMOVE : OpType::PUT_END,
            object_id.tenant_id.value(), key,
            remaining.empty() ? std::string{}
                              : SerializeMetadataForOpLogFromReplicaDescriptors(
                                    metadata, remaining),
            std::move(finalize));
        if (!persist_result) {
            return tl::make_unexpected(persist_result.error());
        }
        if (defer_removal) {
            return false;
        }
    }

    EraseReplicasWithCacheTotalAccounting(accessor, target_pred);
    metadata.ClearPendingSoftPinIfNoViableReplica();
    return true;
}

auto MasterService::PutRevokeObjectLocked(MetadataAccessorRW& accessor)
    -> tl::expected<void, ErrorCode> {
    auto& metadata = accessor.Get();
    const std::string& key = accessor.GetKey();
    const ObjectIdentity object_id{accessor.GetTenantId(), key};

    // An object whose last usable replica went goes with it.
    if (!metadata.IsValid()) {
        accessor.Erase();
        return {};
    }

    return {};
}

auto MasterService::PutEnd(const UUID& client_id, const std::string& key,
                           const TenantId& tenant_id, ReplicaType replica_type,
                           uint32_t part_index,
                           std::optional<std::vector<ReplicaID>> replica_ids)
    -> tl::expected<void, ErrorCode> {
    return PutEnd(client_id, ObjectMeta{key, std::nullopt}, tenant_id,
                  replica_type, part_index, std::move(replica_ids));
}

std::vector<tl::expected<void, ErrorCode>> MasterService::BatchPutEnd(
    const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
    const TenantId& tenant_id, ReplicaType replica_type,
    std::optional<std::vector<uint32_t>> part_indices,
    std::optional<std::vector<std::vector<ReplicaID>>> replica_ids) {
    assert(tenant_id.IsValid());
    const size_t count = object_metas.size();
    if (BatchListsDifferInLength(
            "BatchPutEnd", count,
            {{"part_indices", OptionalLength(part_indices)},
             {"replica_ids", OptionalLength(replica_ids)}})) {
        return std::vector<tl::expected<void, ErrorCode>>(
            count, tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    }

    // Items are grouped by the key they name, so a batch carrying many parts of
    // one object holds that key once instead of once per part. Each group is
    // served under that one hold, in the caller's order.
    std::vector<tl::expected<void, ErrorCode>> results(count);
    std::vector<std::vector<size_t>> groups;
    std::unordered_map<std::string, size_t> group_of_key;
    std::vector<ObjectIdentity> identities;
    identities.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        identities.push_back(
            MakeObjectIdentityForRequest(object_metas[i].key, tenant_id));
        const std::string scoped_key =
            identities[i].tenant_id.MakeScopedKey(object_metas[i].key);
        auto [it, inserted] =
            group_of_key.try_emplace(scoped_key, groups.size());
        if (inserted) {
            groups.emplace_back();
        }
        groups[it->second].push_back(i);
    }

    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    for (const auto& group : groups) {
        MetadataAccessorRW accessor(this, identities[group.front()]);
        // What the object says before the group and after it, not once per
        // item: it becomes readable when its last part lands, and only that
        // transition is worth announcing.
        const bool holds_object = accessor.Exists();
        const bool readable_before =
            holds_object ? accessor.Get().IsReadable() : false;
        std::optional<size_t> last_ended;
        std::optional<WeightStoreManager::ImportWriteGuard> import_write;
        for (size_t position = 0; position < group.size(); ++position) {
            const size_t i = group[position];
            std::optional<std::vector<ReplicaID>> item_replica_ids;
            if (replica_ids.has_value()) {
                item_replica_ids = replica_ids->at(i);
            }
            const uint32_t part_index =
                part_indices.has_value() ? part_indices->at(i) : 0;
            if (!accessor.Exists()) {
                results[i] = tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                continue;
            }
            results[i] = PutEndPartLocked(
                accessor, client_id, object_metas[i], replica_type, part_index,
                std::move(item_replica_ids), &import_write);
            if (results[i].has_value()) {
                last_ended = i;
            }
        }
        if (!last_ended.has_value() || !accessor.Exists()) {
            continue;
        }
        if (auto finished =
                PutEndObjectLocked(accessor, replica_type, readable_before);
            !finished) {
            results[*last_ended] = tl::make_unexpected(finished.error());
        }
    }
    return results;
}

std::vector<tl::expected<void, ErrorCode>> MasterService::BatchPutRevoke(
    const UUID& client_id, const std::vector<std::string>& keys,
    const TenantId& tenant_id, ReplicaType replica_type,
    std::optional<std::vector<uint32_t>> part_indices,
    std::optional<std::vector<std::vector<ReplicaID>>> replica_ids) {
    assert(tenant_id.IsValid());
    const size_t count = keys.size();
    if (BatchListsDifferInLength(
            "BatchPutRevoke", count,
            {{"part_indices", OptionalLength(part_indices)},
             {"replica_ids", OptionalLength(replica_ids)}})) {
        return std::vector<tl::expected<void, ErrorCode>>(
            count, tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    }

    // Items are grouped by the key they name, so a batch carrying many parts of
    // one object holds that key once instead of once per part.
    std::vector<tl::expected<void, ErrorCode>> results(count);
    std::vector<std::vector<size_t>> groups;
    std::unordered_map<std::string, size_t> group_of_key;
    std::vector<ObjectIdentity> identities;
    identities.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        identities.push_back(MakeObjectIdentityForRequest(keys[i], tenant_id));
        const std::string scoped_key =
            identities[i].tenant_id.MakeScopedKey(keys[i]);
        auto [it, inserted] =
            group_of_key.try_emplace(scoped_key, groups.size());
        if (inserted) {
            groups.emplace_back();
        }
        groups[it->second].push_back(i);
    }

    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    for (const auto& group : groups) {
        MetadataAccessorRW accessor(this, identities[group.front()]);
        // One snapshot and one charge for the group: what the object announces
        // and what its tenant gets back follow what the group revoked.
        std::optional<size_t> last_revoked;
        for (size_t position = 0; position < group.size(); ++position) {
            const size_t i = group[position];
            std::optional<std::vector<ReplicaID>> item_replica_ids;
            if (replica_ids.has_value()) {
                item_replica_ids = replica_ids->at(i);
            }
            const uint32_t part_index =
                part_indices.has_value() ? part_indices->at(i) : 0;
            if (!accessor.Exists()) {
                results[i] = tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                continue;
            }
            auto revoked =
                PutRevokePartLocked(accessor, client_id, keys[i], replica_type,
                                    part_index, std::move(item_replica_ids));
            if (!revoked) {
                results[i] = tl::make_unexpected(revoked.error());
                continue;
            }
            results[i] = {};
            if (*revoked) {
                last_revoked = i;
            }
        }
        if (!last_revoked.has_value() || !accessor.Exists()) {
            continue;
        }
        if (auto finished = PutRevokeObjectLocked(accessor); !finished) {
            results[*last_revoked] = tl::make_unexpected(finished.error());
        }
    }
    return results;
}

std::vector<tl::expected<void, ErrorCode>>
MasterService::BatchFinishLocalDiskPut(
    const UUID& client_id, const std::vector<LocalDiskObjectRef>& objects,
    bool commit, const TenantId& tenant_id) {
    assert(tenant_id.IsValid());
    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(objects.size());
    for (const auto& obj : objects) {
        results.emplace_back(
            commit ? PutEnd(client_id, ObjectMeta{obj.key, obj.checksum},
                            tenant_id, ReplicaType::LOCAL_DISK,
                            /*part_index=*/0, /*replica_ids=*/std::nullopt,
                            obj.reservation)
                   : PutRevoke(client_id, obj.key, tenant_id,
                               ReplicaType::LOCAL_DISK, /*part_index=*/0,
                               /*replica_ids=*/std::nullopt,
                               /*expected_shared_allocation_id=*/0,
                               obj.reservation));
    }
    return results;
}

// UpsertStart — insert-or-update entry point.
//
// Three-way dispatch depending on key state:
//   Case A: key does not exist  → allocate new buffers (same as PutStart)
//   Case B: key exists, same size, no readers → in-place update
//   Case C: key exists, different size, bucket DFS, or leased memory → allocate
//           new buffers
//
// Before reaching Case B/C the function runs safety checks and may preempt
// an in-progress Put/Upsert on the same key.  Preempted PROCESSING replicas
// are moved to discarded_replicas_ for delayed release (the previous writer
// may still be performing RDMA writes to those buffers).
//
// Note: during Case B the key is temporarily unreadable (all replicas are
// PROCESSING).  Readers will get REPLICA_IS_NOT_READY until UpsertEnd.
auto MasterService::UpsertStart(const UUID& client_id, const std::string& key,
                                const TenantId& tenant_id,
                                const uint64_t slice_length,
                                const ReplicateConfig& config)
    -> tl::expected<std::vector<Replica::Descriptor>, ErrorCode> {
    if (config.shared_nvme_kv_replica_num > 0) {
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    }

    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    auto placement = ResolvePlacementRequest(config);
    if (!placement) return tl::make_unexpected(placement.error());
    auto plan = PrepareWriteStart(client_id, key, object_id.tenant_id,
                                  slice_length, config, "upsert_start");
    if (!plan) {
        return tl::make_unexpected(plan.error());
    }
    std::optional<std::unique_lock<std::mutex>> weight_group_operation_lock;
    if (!plan->group_id.empty() &&
        weight_manager_.IsManagedGroup(plan->group_id)) {
        weight_group_operation_lock.emplace(
            weight_manager_.LockGroup(object_id.tenant_id, plan->group_id));
        if (!weight_manager_.AllowsGroupMemberMutation(plan->group_id)) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
    }
    const std::string& writer_host_id = plan->writer_host_id;
    const std::string& group_id = plan->group_id;
    const std::string& residency_affinity_id = plan->residency_affinity_id;
    const ResolvedSoftPinRequest& soft_pin_request = plan->soft_pin_request;

    auto member_tier = weight_manager_.ResolveImportMemberTier(
        object_id.tenant_id, group_id, key, slice_length, residency_affinity_id,
        config.data_type);
    if (!member_tier) return tl::make_unexpected(member_tier.error());
    if (*member_tier == WeightResidencyState::COLD)
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);

    ReplicateConfig allocation_config = config;
    std::string allocation_group_id = group_id;
    std::string allocation_session_id;
    std::string allocation_residency_affinity_id = residency_affinity_id;
    std::optional<std::chrono::system_clock::time_point>
        allocation_committed_soft_pin_timeout;
    auto admit = [&]()
        -> tl::expected<std::vector<Replica::Descriptor>, AllocationError> {
        auto now = std::chrono::system_clock::now();
        {
            // --- Lock acquisition ---
            std::shared_lock<std::shared_mutex> shared_lock(
                master_state_mutex_);
            // The whole read-modify-write runs under the key's lock, held
            // whether or not the key holds an object, so a replacement is
            // published under the same lock that took the old object down
            // and no other writer of the key lands in between.
            MetadataAccessorRW accessor(
                this, object_id,
                MetadataAccessorRW::CreateKey{.cleanup_invalid = false});
            if (auto admitted = accessor.Grow(0); !admitted) {
                return tl::make_unexpected(admitted.error());
            }

            // Group membership is immutable while an object exists, including
            // when stale replicas need cleanup.
            if (accessor.IsPublished() && config.group_ids.has_value() &&
                accessor.Get().group_id != group_id) {
                LOG(ERROR) << "key=" << key
                           << ", error=group_membership_is_immutable";
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }

            if (accessor.IsPublished() && config.residency_affinity_ids &&
                accessor.Get().residency_affinity_id != residency_affinity_id) {
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }

            // Reject existing shared objects even if this request omits them.
            if (accessor.IsPublished() &&
                (accessor.Get().shared_kv_allocation_id != 0 ||
                 accessor.Get().HasReplica([](const Replica& replica) {
                     return replica.is_shared_kv_replica();
                 }))) {
                return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
            }

            // Managed writes must acquire the group lock before the shard
            // lock. Require an explicit group before any stale cleanup.
            if (accessor.IsPublished() && !weight_group_operation_lock &&
                weight_manager_.IsManagedGroup(accessor.Get().group_id)) {
                return tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
            // Cleanup follows the membership checks so rejected writes leave
            // managed objects and their replicas unchanged.
            if (accessor.IsPublished()) {
                // A legacy writer may omit both fields. Preserve the KV
                // classification even when this write has to replace the
                // object.
                const auto& current = accessor.Get();
                allocation_config = config;
                if (config.data_type == ObjectDataType::UNKNOWN &&
                    current.data_type == ObjectDataType::KVCACHE) {
                    allocation_config.data_type = current.data_type;
                }
                if (!config.kv_cache_kinds &&
                    current.data_type == ObjectDataType::KVCACHE &&
                    allocation_config.data_type == ObjectDataType::KVCACHE &&
                    current.kv_cache_kind != KVCacheKind::UNSPECIFIED) {
                    allocation_config.kv_cache_kinds =
                        std::vector<KVCacheKind>{current.kv_cache_kind};
                }
                CleanupInvalidMemoryReplicas(accessor);
            }
            // --- Step 0: stale handle cleanup ---
            if (auto cleaned = CleanupStaleBeforeWrite(
                    "UpsertStart(stale cleanup)", accessor);
                !cleaned) {
                return tl::make_unexpected(cleaned.error());
            }

            // --- Step 1: safety checks and preemption (only if key exists) ---
            if (accessor.IsPublished()) {
                auto& metadata = accessor.Get();
                auto& state = accessor.GetState();

                // An upsert rewrites one object at one length. An object of
                // several parts has one length per part, and every part is
                // written on its own, so there is no single write for an
                // upsert to open.
                if (const auto refusal =
                        RefusesPartedObject("upsert", key, metadata)) {
                    return tl::make_unexpected(*refusal);
                }

                // Reject if a Copy/Move task is actively reading this key's
                // replicas.
                if (state.replication_task()) {
                    LOG(INFO) << "key=" << key
                              << ", error=object_has_replication_task";
                    return tl::make_unexpected(
                        ErrorCode::OBJECT_HAS_REPLICATION_TASK);
                }

                if (state.promotion_task()) {
                    LOG(INFO)
                        << "key=" << key << ", error=object_has_promotion_task";
                    return tl::make_unexpected(
                        ErrorCode::OBJECT_HAS_REPLICATION_TASK);
                }

                // An in-place Upsert returns and overwrites the existing
                // buffers, so every completed Client-owned target must still
                // be serving before any queue or metadata state is changed.
                if (metadata.TotalLength() == slice_length &&
                    metadata.HasReplica([](const Replica& replica) {
                        if (!replica.is_completed() ||
                            !replica.is_memory_replica()) {
                            return false;
                        }
                        Replica::Descriptor descriptor;
                        return !replica.getDescriptorIfAvailable(descriptor);
                    })) {
                    return tl::make_unexpected(
                        ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
                }

                // In-place reuse must obey the same fabric boundary as fresh
                // allocation. Reject a domain change before preempting writes
                // or modifying metadata; callers can explicitly replace
                // instead.
                if (metadata.TotalLength() == slice_length) {
                    auto access = segment_pool_.AcquireReadAccess();
                    if (metadata.HasReplica([&](const Replica& replica) {
                            if (!replica.is_completed() ||
                                !replica.is_memory_replica())
                                return false;
                            for (const auto& name :
                                 replica.get_segment_names()) {
                                if (name &&
                                    !access.IsFabricEligible(
                                        *name, placement->fabric_domain))
                                    return true;
                            }
                            return false;
                        }))
                        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                }

                // Cancel a still-queued offload so the upsert can take the key
                // over. Once a store worker owns the task it is reading the
                // source buffer for its SSD write, so the upsert waits for
                // NotifyOffloadSuccess to clear the marker instead.
                if (!CancelQueuedOffloadTask(accessor.GetState(), object_id)) {
                    LOG(INFO) << "key=" << key
                              << ", error=object_has_offloading_task";
                    return tl::make_unexpected(
                        ErrorCode::OBJECT_HAS_REPLICATION_TASK);
                }

                // Preempt an in-progress Put/Upsert on the same key.  The
                // previous writer's PROCESSING replicas are moved to
                // discarded_replicas_ with a TTL so they are not freed while
                // the old writer may still be doing RDMA writes.  Unlike
                // PutStart (which only preempts after a timeout), UpsertStart
                // preempts immediately.
                if (metadata.HasWriteInFlight()) {
                    if (accessor.GetPieceWrite() != nullptr) {
                        RecordAbortedPieceWriteLocked(
                            accessor, ErrorCode::INVALID_VERSION, now);
                    }
                    DiscardProcessingReplicasLocked(
                        accessor, now + put_start_release_timeout_sec_);
                    metadata.ClearPendingSoftPinAction();
                    accessor.EraseFromProcessing();

                    // If no COMPLETE replicas survive the preemption, this key
                    // effectively does not exist — fall through to Case A.
                    if (!metadata.HasReplica(&Replica::fn_is_completed)) {
                        // The replacement write carries on the session of the
                        // object it replaces.
                        allocation_session_id =
                            SessionIdForWrite(config, metadata);
                        allocation_config.session_ids =
                            std::vector<std::string>{allocation_session_id};
                        allocation_residency_affinity_id =
                            metadata.residency_affinity_id;
                        allocation_committed_soft_pin_timeout =
                            metadata.GetCommittedSoftPinTimeout();
                        if (allocation_committed_soft_pin_timeout &&
                            *allocation_committed_soft_pin_timeout <= now) {
                            allocation_committed_soft_pin_timeout.reset();
                        }
                        accessor.Erase();
                    }
                }
            }

            // --- Case A: key does not exist (or was erased above) ---
            // Allocate fresh buffers, identical to PutStart. Objects are always
            // routed by hash(tenant, key); group_id does not affect routing.
            if (!accessor.IsPublished()) {
                VLOG(1) << "key=" << key << ", action=upsert_start_case_a";
                auto result = AllocateAndInsertMetadata(
                    accessor, client_id, slice_length, allocation_config,
                    writer_host_id, allocation_group_id,
                    allocation_residency_affinity_id, now, soft_pin_request,
                    allocation_committed_soft_pin_timeout);
                return result;
            } else {
                // --- Step 2: key exists with COMPLETE replicas → Case B or C
                // ---
                auto& metadata = accessor.Get();

                // Reject if any reader holds a reference (refcnt > 0).
                // Overwriting a buffer that an RDMA read is streaming from
                // would cause data corruption. The client should retry after
                // readers finish.
                if (metadata.HasReplica(&Replica::fn_is_busy)) {
                    LOG(INFO) << "key=" << key << ", error=object_replica_busy";
                    return tl::make_unexpected(ErrorCode::OBJECT_REPLICA_BUSY);
                }

                bool restore_missing_bucket_dfs = false;
                if (metadata.TotalLength() == slice_length) {
                    // Validate same-size DFS topology before changing storage.
                    const size_t existing_dfs_replicas =
                        metadata.CountReplicas(&Replica::fn_is_dfs_replica);
                    if (config.dfs_replica_num > 0 ||
                        existing_dfs_replicas > 0) {
                        const size_t existing_memory_replicas =
                            metadata.CountReplicas(
                                &Replica::fn_is_memory_replica);
                        const size_t existing_nof_replicas =
                            metadata.CountReplicas(&Replica::fn_is_nof_replica);
                        restore_missing_bucket_dfs =
                            dfs_manager_.UsesImmutableBuckets() &&
                            existing_memory_replicas == config.replica_num &&
                            existing_nof_replicas == config.nof_replica_num &&
                            existing_dfs_replicas == 0 &&
                            config.dfs_replica_num > 0;
                        if (existing_memory_replicas != config.replica_num ||
                            existing_nof_replicas != config.nof_replica_num ||
                            (existing_dfs_replicas != config.dfs_replica_num &&
                             !restore_missing_bucket_dfs)) {
                            LOG(ERROR)
                                << "key=" << key
                                << ", error=dfs_upsert_topology_mismatch"
                                << ", existing_memory="
                                << existing_memory_replicas
                                << ", requested_memory=" << config.replica_num
                                << ", existing_nof=" << existing_nof_replicas
                                << ", requested_nof=" << config.nof_replica_num
                                << ", existing_dfs=" << existing_dfs_replicas
                                << ", requested_dfs=" << config.dfs_replica_num;
                            return tl::make_unexpected(
                                ErrorCode::INVALID_PARAMS);
                        }
                    }
                }

                const bool has_read_lease = !metadata.IsLeaseExpired(now);
                if (has_read_lease &&
                    metadata.HasReplica([](const Replica& replica) {
                        return !replica.is_memory_replica();
                    })) {
                    // File-backed reads can resolve storage by key, so they
                    // cannot retain an old version across replacement.
                    return tl::make_unexpected(ErrorCode::OBJECT_HAS_LEASE);
                }

                const bool has_bucket_dfs_replica =
                    dfs_manager_.UsesImmutableBuckets() &&
                    metadata.HasReplica(&Replica::fn_is_dfs_replica);
                const bool has_local_disk_replica =
                    metadata.HasReplica(&Replica::fn_is_local_disk_replica);
                if (metadata.TotalLength() == slice_length && !has_read_lease &&
                    !has_bucket_dfs_replica && !has_local_disk_replica &&
                    !restore_missing_bucket_dfs) {
                    if (metadata.data_type == ObjectDataType::KVCACHE ||
                        allocation_config.data_type ==
                            ObjectDataType::KVCACHE) {
                        metadata.data_type = allocation_config.data_type;
                    }
                    metadata.kv_cache_kind =
                        allocation_config.KVCacheKindForKey(0);

                    // The in-place write reuses the buffers, so it takes the
                    // replicas out and hands them back to the part as the
                    // content of a fresh write record. A rewrite that names no
                    // session keeps the one the object carries.
                    const std::string session_id =
                        SessionIdForWrite(config, metadata);
                    auto reused_replicas = metadata.PopReplicas();
                    auto begin_write = metadata.BeginWrite(
                        /*index=*/0, slice_length, std::move(reused_replicas),
                        client_id, session_id, now);
                    if (!begin_write) {
                        return tl::make_unexpected(begin_write.error());
                    }

                    // Mark COMPLETE → PROCESSING so readers won't see stale
                    // data mid-transfer.  The key becomes unreadable until
                    // UpsertEnd.
                    std::unordered_set<ReplicaID> eligible_replica_ids;
                    metadata.VisitReplicas(
                        &Replica::fn_is_completed,
                        [&eligible_replica_ids](Replica& replica) {
                            eligible_replica_ids.insert(replica.id());
                            replica.mark_processing();
                        });
                    // Pending durable removals may still retain a tier, but
                    // no replica may advertise the contents being overwritten.
                    if (!eligible_replica_ids.empty()) {
                        KvEventPublisher::InvalidateContent(
                            accessor.GetState());
                    }
                    accessor.SetEvictionAgeMs(PrefixEvictionAgeMs(config));
                    metadata.BeginSoftPinAction(
                        soft_pin_request, std::move(eligible_replica_ids));
                    SyncCacheTotalAccounting(metadata);

                    // Return the existing descriptors — same buffer addresses
                    // as before.
                    std::vector<Replica::Descriptor> replica_list;
                    metadata.VisitReplicas(
                        [&replica_list](const Replica& replica) {
                            replica_list.emplace_back(replica.get_descriptor());
                        });

                    VLOG(1) << "key=" << key
                            << ", action=upsert_start_case_b_inplace";
                    return replica_list;
                }

                // --- Case C: different size, bucket DFS (including a replica
                // lost to bucket eviction), or active readers — reallocate
                // --- Old buffers cannot be reused.  Move them to
                // discarded_replicas_ for delayed release (readers may still
                // hold descriptors without refcnt), then allocate fresh buffers
                // at the new size.
                //
                // Preserve hard_pin and soft_pin from the old metadata so that
                // eviction protection survives a size-changing upsert (RFC
                // §2.2.2).
                allocation_config.with_hard_pin =
                    allocation_config.with_hard_pin || metadata.IsHardPinned();
                allocation_committed_soft_pin_timeout =
                    metadata.GetCommittedSoftPinTimeout();
                if (allocation_committed_soft_pin_timeout &&
                    *allocation_committed_soft_pin_timeout <= now) {
                    allocation_committed_soft_pin_timeout.reset();
                }

                allocation_group_id = metadata.group_id;
                // The replacement write carries on the session of the object
                // it replaces.
                allocation_session_id = SessionIdForWrite(config, metadata);
                allocation_config.session_ids =
                    std::vector<std::string>{allocation_session_id};
                allocation_residency_affinity_id =
                    metadata.residency_affinity_id;
                // Pre-allocate before erasing so alloc failure preserves leased
                // memory or local-disk objects instead of dropping the key.
                std::optional<std::vector<Replica>> replacement_replicas;
                if (has_read_lease || has_local_disk_replica) {
                    auto grown = accessor.Grow(SaturatingMultiply(
                        slice_length, allocation_config.replica_num));
                    if (!grown) {
                        return tl::make_unexpected(grown.error());
                    }
                    auto allocation_result = AllocateReplicas(
                        key, slice_length, allocation_config, writer_host_id);
                    if (!allocation_result) {
                        return tl::make_unexpected(allocation_result.error());
                    }
                    replacement_replicas.emplace(
                        std::move(allocation_result.value()));
                }

                // A query granted before this write lock can retain its
                // descriptor for a full read TTL. Keep the old allocation for
                // at least that long as well as the writer grace period.
                const auto release_at =
                    std::chrono::system_clock::now() +
                    std::max(
                        std::chrono::milliseconds(default_kv_lease_ttl_),
                        std::chrono::duration_cast<std::chrono::milliseconds>(
                            put_start_release_timeout_sec_));
                // What the old object charges stays on the key until the
                // replacement's write settles.
                accessor.BeforeReplace();
                auto old_replicas =
                    PopReplicasWithCacheTotalAccounting(metadata);
                if (!old_replicas.empty()) {
                    ReleaseLocalDiskUsage(old_replicas);
                    dfs_manager_.FreeReplicas(key, old_replicas);
                    std::lock_guard lock(discarded_replicas_mutex_);
                    discarded_replicas_.emplace_back(std::move(old_replicas),
                                                     release_at);
                }
                // The replacement is published under this same lock, so no
                // reader or writer finds the key between the two objects.
                // `metadata` is not used past this point.
                accessor.Erase(EraseMode::kReplace);

                VLOG(1) << "key=" << key
                        << ", action=upsert_start_case_c_reallocate";
                tl::expected<std::vector<Replica::Descriptor>, AllocationError>
                    allocate_result =
                        replacement_replicas.has_value()
                            ? tl::expected<std::vector<Replica::Descriptor>,
                                           AllocationError>(InsertMetadata(
                                  accessor, client_id, slice_length,
                                  allocation_config, allocation_group_id,
                                  allocation_residency_affinity_id, now,
                                  soft_pin_request,
                                  std::move(*replacement_replicas),
                                  allocation_committed_soft_pin_timeout))
                            : AllocateAndInsertMetadata(
                                  accessor, client_id, slice_length,
                                  allocation_config, writer_host_id,
                                  allocation_group_id,
                                  allocation_residency_affinity_id, now,
                                  soft_pin_request,
                                  allocation_committed_soft_pin_timeout);
                return allocate_result;
            }
        }
    };

    // Over-quota is rejected outright. Making room is the namespace policy's
    // maintenance pass, not the write path's: this write fails, the evictor
    // builds headroom, the next one succeeds.
    auto result = AdmitWithDfsRecovery(config, admit);
    if (result && weight_group_operation_lock) {
        weight_manager_.RecordImportWrite(object_id.tenant_id, group_id);
    }
    return result;
}

auto MasterService::UpsertEnd(const UUID& client_id,
                              const ObjectMeta& object_meta,
                              const TenantId& tenant_id,
                              ReplicaType replica_type)
    -> tl::expected<void, ErrorCode> {
    return PutEnd(client_id, object_meta, tenant_id, replica_type);
}

auto MasterService::UpsertEnd(const UUID& client_id, const std::string& key,
                              const TenantId& tenant_id,
                              ReplicaType replica_type)
    -> tl::expected<void, ErrorCode> {
    return UpsertEnd(client_id, ObjectMeta{key, std::nullopt}, tenant_id,
                     replica_type);
}

auto MasterService::UpsertRevoke(const UUID& client_id, const std::string& key,
                                 const TenantId& tenant_id,
                                 ReplicaType replica_type)
    -> tl::expected<void, ErrorCode> {
    return PutRevoke(client_id, key, tenant_id, replica_type);
}

std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
MasterService::BatchUpsertStart(const UUID& client_id,
                                const std::vector<std::string>& keys,
                                const TenantId& tenant_id,
                                const std::vector<uint64_t>& slice_lengths,
                                const ReplicateConfig& config) {
    assert(tenant_id.IsValid());
    if (keys.size() != slice_lengths.size()) {
        LOG(ERROR) << "BatchUpsertStart: keys.size()=" << keys.size()
                   << " != slice_lengths.size()=" << slice_lengths.size();
        return std::vector<
            tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>(
            keys.size(), tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (!config.ValidSessionIds(keys.size())) {
        return {keys.size(), tl::make_unexpected(ErrorCode::INVALID_PARAMS)};
    }
    if (!config.HasValidKeyHints(keys.size())) {
        LOG(ERROR)
            << "BatchUpsertStart: per-key hint count does not match keys";
        return std::vector<
            tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>(
            keys.size(), tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    }
    std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
        results;
    results.reserve(keys.size());
    ReplicateConfig key_config = config;
    for (size_t i = 0; i < keys.size(); ++i) {
        key_config.SetKeyIds(config, i);
        results.emplace_back(UpsertStart(client_id, keys[i], tenant_id,
                                         slice_lengths[i], key_config));
    }
    return results;
}

std::vector<tl::expected<void, ErrorCode>> MasterService::BatchUpsertEnd(
    const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
    const TenantId& tenant_id) {
    return BatchPutEnd(client_id, object_metas, tenant_id, ReplicaType::ALL);
}

std::vector<tl::expected<void, ErrorCode>> MasterService::BatchUpsertRevoke(
    const UUID& client_id, const std::vector<std::string>& keys,
    const TenantId& tenant_id) {
    return BatchPutRevoke(client_id, keys, tenant_id);
}

tl::expected<void, ErrorCode> MasterService::InvalidateSharedKv(
    const std::string& key, const TenantId& tenant_id,
    uint64_t expected_allocation_id) {
    if (!expected_allocation_id) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    MetadataAccessorRW accessor(this,
                                MakeObjectIdentityForRequest(key, tenant_id));
    if (!accessor.Exists()) {
        return {};
    }

    auto& metadata = accessor.Get();
    EraseReplicasWithCacheTotalAccounting(
        accessor, [expected_allocation_id](const Replica& r) {
            return r.is_shared_kv_replica() && r.is_completed() &&
                   r.get_shared_kv_descriptor().allocation_id ==
                       expected_allocation_id;
        });

    if (!metadata.IsValid()) {
        accessor.Erase();
    }

    return {};
}

auto MasterService::EvictDiskReplicaImpl(const UUID& client_id,
                                         const std::string& key,
                                         const TenantId& tenant_id,
                                         ReplicaType replica_type,
                                         const ReplicaID* expected_replica_id)
    -> tl::expected<bool, ErrorCode> {
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        LOG(INFO) << "key=" << key
                  << ", tenant_id=" << object_id.tenant_id.value()
                  << ", info=object_not_found_for_eviction";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    auto& metadata = accessor.Get();
    if (weight_manager_.IsManagedGroup(metadata.group_id)) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    const bool supports_dfs_condition = replica_type == ReplicaType::DFS &&
                                        expected_replica_id != nullptr &&
                                        kvcs_manager_.IsEnabled();
    if (replica_type != ReplicaType::DISK &&
        replica_type != ReplicaType::LOCAL_DISK && !supports_dfs_condition) {
        LOG(ERROR) << "key=" << key
                   << ", error=invalid_replica_type_for_eviction";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto target_pred = [this, replica_type, &client_id,
                        expected_replica_id](const Replica& r) {
        if (replica_type == ReplicaType::DISK) {
            return r.is_disk_replica();
        } else if (replica_type == ReplicaType::LOCAL_DISK) {
            return r.is_local_disk_replica() && r.is_completed() &&
                   r.get_local_disk_client_id() == client_id;
        } else if (replica_type == ReplicaType::DFS) {
            return kvcs_manager_.IsEnabled() &&
                   expected_replica_id != nullptr && r.is_dfs_replica() &&
                   r.id() == *expected_replica_id;
        }
        return false;
    };

    if (expected_replica_id != nullptr &&
        !metadata.HasReplica([&](const Replica& r) {
            return target_pred(r) && r.id() == *expected_replica_id;
        })) {
        // The replica the caller failed on is no longer the current record:
        // it was replaced or already evicted. Leave whatever is there now
        // untouched and report the precondition miss.
        LOG(INFO) << "key=" << key << ", replica_id=" << *expected_replica_id
                  << ", info=eviction_precondition_miss";
        return false;
    }

    if (!metadata.HasReplica(target_pred)) {
        return true;
    }

    if (ha_journal_.IsActive()) {
        auto remaining =
            BuildRemainingReplicaDescriptors(metadata, target_pred);
        auto reservation = ReserveBatchOpLogSlot();
        if (!reservation) {
            return tl::make_unexpected(reservation.error());
        }
        std::vector<ReplicaID> removed_ids;
        metadata.VisitReplicas(target_pred, [&removed_ids](Replica& replica) {
            removed_ids.push_back(replica.id());
            replica.mark_removed();
        });

        tl::expected<uint64_t, ErrorCode> persist_result;
        if (remaining.empty()) {
            persist_result = AppendReservedOpLogWithDurableFinalize(
                std::move(reservation.value()), OpType::REMOVE,
                accessor.GetTenantId().value(), key, {},
                [this, removed_ids = std::move(removed_ids)](
                    const OpLogEntry& durable_entry) {
                    FinalizeRemovedReplicasAfterDurable(durable_entry,
                                                        removed_ids);
                });
        } else {
            persist_result = AppendReservedOpLogWithDurableFinalize(
                std::move(reservation.value()), OpType::PUT_END,
                accessor.GetTenantId().value(), key,
                SerializeMetadataForOpLogFromReplicaDescriptors(metadata,
                                                                remaining),
                [this, removed_ids = std::move(removed_ids)](
                    const OpLogEntry& durable_entry) {
                    FinalizeRemovedReplicasAfterDurable(durable_entry,
                                                        removed_ids);
                });
        }
        if (!persist_result) {
            return tl::make_unexpected(persist_result.error());
        }
        return true;
    }

    if (replica_type == ReplicaType::DISK || replica_type == ReplicaType::DFS) {
        EraseReplicasWithCacheTotalAccounting(accessor, target_pred);
    } else if (replica_type == ReplicaType::LOCAL_DISK) {
        EraseReplicasWithCacheTotalAccounting(accessor, target_pred);
    }

    if (!metadata.IsValid()) {
        accessor.Erase();
    }
    return true;
}

auto MasterService::EvictDiskReplica(const UUID& client_id,
                                     const std::string& key,
                                     const TenantId& tenant_id,
                                     ReplicaType replica_type)
    -> tl::expected<void, ErrorCode> {
    auto result =
        EvictDiskReplicaImpl(client_id, key, tenant_id, replica_type, nullptr);
    if (!result) {
        return tl::make_unexpected(result.error());
    }
    return {};
}

auto MasterService::EvictDiskReplicaIfCurrent(const UUID& client_id,
                                              const std::string& key,
                                              const TenantId& tenant_id,
                                              ReplicaType replica_type,
                                              ReplicaID expected_replica_id)
    -> tl::expected<bool, ErrorCode> {
    return EvictDiskReplicaImpl(client_id, key, tenant_id, replica_type,
                                &expected_replica_id);
}

std::vector<tl::expected<void, ErrorCode>> MasterService::BatchEvictDiskReplica(
    const UUID& client_id, const std::vector<std::string>& keys,
    const TenantId& tenant_id, ReplicaType replica_type) {
    assert(tenant_id.IsValid());
    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(keys.size());
    for (const auto& key : keys) {
        results.push_back(
            EvictDiskReplica(client_id, key, tenant_id, replica_type));
    }
    return results;
}

std::vector<tl::expected<void, ErrorCode>>
MasterService::BatchEvictLocalDiskBuckets(
    const UUID& client_id, const std::vector<std::string>& scoped_keys,
    const std::vector<uint32_t>& bucket_ends) {
    using Result = tl::expected<void, ErrorCode>;
    if (!std::is_sorted(bucket_ends.begin(), bucket_ends.end()) ||
        (bucket_ends.empty() ? 0 : bucket_ends.back()) != scoped_keys.size()) {
        return std::vector<Result>(
            bucket_ends.size(), tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    }

    const eviction::LocalDiskUnitPolicy policy(
        client_id,
        {.managed_group =
             [this](const std::string& group) {
                 return weight_manager_.IsManagedGroup(group);
             },
         .readable = [this](const Replica& r) { return IsReplicaReadable(r); },
         .kind_control =
             [this](const ObjectMetadata& meta) {
                 return KindEvictControl(meta);
             },
         .soft_pin_active =
             [this](const eviction::Candidate& c) {
                 return IsSoftPinActive(c.object, c.now);
             },
         .allow_soft_pinned = allow_evict_soft_pinned_objects_});
    const auto target = [&policy](const Replica& r) {
        return policy.Targets(r);
    };
    auto evict = [&](size_t begin, size_t end) -> Result {
        if (begin == end) return {};
        std::vector<std::pair<TenantId, std::string>> keys;
        keys.reserve(end - begin);
        for (size_t i = begin; i < end; ++i) {
            auto [tenant, key] = TenantId::ParseScopedKey(scoped_keys[i]);
            if (!tenant.IsValid() || key.empty()) {
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            keys.emplace_back(ResolveRequestTenantId(tenant), std::move(key));
        }
        // Normalize before deduplication: different wire keys may name
        // the same slot when multi-tenancy is off.
        std::sort(keys.begin(), keys.end());
        keys.erase(std::unique(keys.begin(), keys.end()), keys.end());

        std::shared_lock state_lock(master_state_mutex_);
        std::deque<MetadataAccessorRW> victims;
        for (const auto& [tenant, key] : keys) {
            auto* ns = namespaces_.Lookup(tenant);
            if (!ns) continue;
            bool busy;
            auto guard = ns->objects.TryWrite(key, &busy);
            if (busy) {
                return tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
            if (!guard || !guard->metadata().HasReplica(target)) continue;
            victims.emplace_back(this, *ns, std::move(*guard));
        }

        // Hold every target through commit. A concurrent lookup of any
        // target either grants its lease before this check or sees removal.
        if (victims.empty()) return {};
        const bool journal = ha_journal_.IsActive();
        std::vector<std::vector<ReplicaID>> removed_ids;
        if (journal) removed_ids.reserve(victims.size());
        const auto now = eviction::Clock::now();
        for (auto& victim : victims) {
            auto plan = policy.Decide({victim.View(), now, /*fallback=*/false});
            if (!plan) {
                return tl::make_unexpected(
                    plan.error() == eviction::SkipReason::kLeaseActive
                        ? ErrorCode::OBJECT_HAS_LEASE
                        : ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
            if (journal) removed_ids.push_back(std::move(plan->release));
        }
        if (journal) {
            return JournalLocalDiskBucketEviction(victims, target,
                                                  std::move(removed_ids));
        }
        for (auto& victim : victims) {
            EraseReplicasWithCacheTotalAccounting(victim, target);
            if (!victim.Get().IsValid()) victim.Erase();
        }
        return {};
    };

    std::vector<Result> results;
    results.reserve(bucket_ends.size());
    size_t begin = 0;
    for (auto end : bucket_ends) {
        results.push_back(evict(begin, end));
        begin = end;
    }
    return results;
}

tl::expected<void, ErrorCode> MasterService::JournalLocalDiskBucketEviction(
    std::deque<MetadataAccessorRW>& victims,
    const std::function<bool(const Replica&)>& target,
    std::vector<std::vector<ReplicaID>> removed_ids) {
    // Admit the whole bucket to the journal before changing any replica.
    auto reservation = ha_journal_.Reserve(victims.size());
    if (!reservation) return tl::make_unexpected(reservation.error());
    std::vector<OpLogEntry> entries;
    entries.reserve(victims.size());
    for (auto& victim : victims) {
        const auto& meta = victim.Get();
        auto& entry = entries.emplace_back();
        entry.tenant_id = victim.GetTenantId().value();
        entry.object_key = victim.GetKey();
        auto remaining = BuildRemainingReplicaDescriptors(meta, target);
        entry.op_type = remaining.empty() ? OpType::REMOVE : OpType::PUT_END;
        if (!remaining.empty()) {
            entry.payload = SerializeMetadataForOpLogFromReplicaDescriptors(
                meta, remaining);
        }
    }
    // CommitBatch copies its callback per entry but invokes those copies
    // serially in journal order. Share one cursor for this bucket only.
    struct Cleanup {
        std::vector<std::vector<ReplicaID>> ids;
        size_t next = 0;
    };
    auto cleanup = std::make_shared<Cleanup>();
    cleanup->ids = std::move(removed_ids);
    auto committed = reservation->Commit(
        std::move(entries), [this, cleanup](const OpLogEntry& entry) {
            if (cleanup->next >= cleanup->ids.size()) {
                LOG(ERROR) << "Unexpected bucket eviction callback, sequence="
                           << entry.sequence_id;
                return;
            }
            FinalizeRemovedReplicasAfterDurable(entry,
                                                cleanup->ids[cleanup->next++]);
        });
    if (!committed) return tl::make_unexpected(committed.error());
    // Durable callbacks take the same key locks and will see these marks.
    for (auto& victim : victims) {
        victim.Get().VisitReplicas(target,
                                   [](Replica& r) { r.mark_removed(); });
    }
    return {};
}

tl::expected<CopyStartResponse, ErrorCode> MasterService::CopyStart(
    const UUID& client_id, const std::string& key, const TenantId& tenant_id,
    const std::string& src_segment,
    const std::vector<std::string>& tgt_segments,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    auto normalized_tenant_result = ResolveTenantIdForWrite(tenant_id);
    if (!normalized_tenant_result) {
        return tl::make_unexpected(normalized_tenant_result.error());
    }
    const ObjectIdentity object_id{std::move(normalized_tenant_result.value()),
                                   key};
    const bool dynamic_copy = dynamic_replication_lease_id != UUID{};
    auto serving_guard = client_sessions_.TryAcquireServingSession(client_id);
    if (!serving_guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    if (!dynamic_copy) {
        auto segment_access = segment_pool_.AcquireReadAccess();
        for (const auto& tgt_segment : tgt_segments) {
            if (!segment_access.ExistsMemorySegmentName(tgt_segment)) {
                LOG(ERROR) << "key=" << key << ", tgt_segment=" << tgt_segment
                           << ", error=target_segment_not_found";
                return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
            }
            if (!segment_access.IsMemorySegmentAllocatable(tgt_segment)) {
                LOG(ERROR) << "key=" << key << ", tgt_segment=" << tgt_segment
                           << ", error=target_segment_not_allocatable";
                return tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
        }
    }
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        LOG(ERROR) << "key=" << key << ", object not found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    if (accessor.HasReplicationTask()) {
        LOG(ERROR) << "key=" << key
                   << " already has an ongoing replication task";
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_REPLICATION_TASK);
    }

    auto& metadata = accessor.Get();
    if (const auto refusal = RefusesPartedObject("copy", key, metadata)) {
        return tl::make_unexpected(*refusal);
    }
    auto& state = accessor.GetState();

    size_t new_replica_count = 0;
    for (const auto& tgt_segment : tgt_segments) {
        if (metadata.GetReplicaBySegmentName(tgt_segment) == nullptr) {
            ++new_replica_count;
        }
    }

    auto pending_validation = ValidateDynamicReplicaPendingForCopyStart(
        state, object_id.tenant_id, key, dynamic_replication_lease_id,
        client_id, src_segment,
        DynamicReplicationController::VersionEpoch(metadata),
        dynamic_replication_version_epoch, tgt_segments);
    if (!pending_validation) {
        return tl::make_unexpected(pending_validation.error());
    }
    // Every failure from here on gives up the pending task a dynamic copy was
    // admitted for.
    DynamicReplicationController::PendingCopyGuard pending_guard(
        dynamic_replication_, object_id.tenant_id, key, state, dynamic_copy);
    if (new_replica_count == 0 && dynamic_copy) {
        return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
    }
    if (dynamic_copy) {
        auto segment_access = segment_pool_.AcquireReadAccess();
        for (const auto& tgt_segment : tgt_segments) {
            if (!segment_access.ExistsMemorySegmentName(tgt_segment)) {
                LOG(ERROR) << "key=" << key << ", tgt_segment=" << tgt_segment
                           << ", error=target_segment_not_found";
                return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
            }
            if (!segment_access.IsMemorySegmentAllocatable(tgt_segment)) {
                LOG(ERROR) << "key=" << key << ", tgt_segment=" << tgt_segment
                           << ", error=target_segment_not_allocatable";
                return tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
        }
    }

    auto source = metadata.GetReplicaBySegmentName(src_segment);
    if (source == nullptr || !source->is_completed() ||
        source->has_invalid_mem_handle()) {
        LOG(ERROR) << "key=" << key << ", src_segment=" << src_segment
                   << ", replica not found or not valid";
        return tl::make_unexpected(ErrorCode::REPLICA_NOT_FOUND);
    }
    Replica::Descriptor source_descriptor;
    if (!TryGetReadableReplicaDescriptor(*source, source_descriptor)) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    if (auto grown = accessor.Grow(
            SaturatingMultiply(static_cast<uint64_t>(metadata.TotalLength()),
                               static_cast<uint64_t>(new_replica_count)));
        !grown) {
        return tl::make_unexpected(grown.error());
    }

    std::vector<Replica> replicas;
    replicas.reserve(new_replica_count);
    std::vector<std::string> new_target_segments;
    new_target_segments.reserve(new_replica_count);
    // Target allocation acquires the target owner's guard. Do not retain the
    // executor's guard across it: source/target Clients may be identical, and
    // two opposite copy operations must not hold their source guards while
    // waiting for each other's target guard. This CopyStart was already
    // admitted while the source guard was held; the key remains
    // locked, so terminal cleanup cannot pass this operation before its
    // metadata changes become visible.
    serving_guard.reset();

    for (const auto& tgt_segment : tgt_segments) {
        if (metadata.GetReplicaBySegmentName(tgt_segment) != nullptr) {
            // Skip used segments.
            continue;
        }
        if (!segment_pool_.AcquireReadAccess().CanCopyWithinFabric(
                src_segment, tgt_segment)) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }

        auto replica =
            AllocateInMemorySegment(tgt_segment, metadata.TotalLength());
        if (!replica.has_value()) {
            LOG(ERROR) << "key=" << key << ", tgt_segment=" << tgt_segment
                       << ", failed to allocate replica";
            return tl::make_unexpected(replica.error());
        }
        replicas.push_back(std::move(*replica));
        new_target_segments.push_back(tgt_segment);
    }

    CopyStartResponse response;
    response.targets.reserve(replicas.size());
    std::vector<ReplicaID> replica_ids;
    replica_ids.reserve(replicas.size());

    response.source = std::move(source_descriptor);
    for (const auto& replica : replicas) {
        replica_ids.push_back(replica.id());
        Replica::Descriptor descriptor;
        if (!replica.getDescriptorIfAvailable(descriptor)) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        response.targets.push_back(std::move(descriptor));
    }

    // Create replication task for tracking, pinning source to protect it from
    // eviction until the task ends or is discarded.
    if (state.replication_task()) {
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_REPLICATION_TASK);
    }
    auto& replication_task = state.EmplaceReplicationTask({
        .client_id = client_id,
        .start_time = std::chrono::system_clock::now(),
        .type = ReplicationTask::Type::COPY,
        .source_id = source->id(),
        .replica_ids = std::move(replica_ids),
        .dynamic_replication_lease_id = dynamic_replication_lease_id,
        .dynamic_replication_version_epoch = dynamic_replication_version_epoch,
        .source_pin = source->Pin(),
    });

    dynamic_replication_.RegisterCopyStartLocked(
        metadata, state, src_segment,
        DynamicReplicationController::VersionEpoch(metadata),
        new_target_segments, replication_task.replica_ids);
    pending_guard.Release();

    // Add replicas to the object.
    // DO NOT ACCESS source AFTER THIS !!!
    metadata.AddReplicas(std::move(replicas));

    return response;
}

tl::expected<void, ErrorCode> MasterService::CopyEnd(
    const UUID& client_id, const std::string& key, const TenantId& tenant_id,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    auto retaining_guard =
        client_sessions_.TryAcquireRetainingSession(client_id);
    if (!retaining_guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    MetadataAccessorRW accessor(this,
                                MakeObjectIdentityForRequest(key, tenant_id));
    if (!accessor.Exists()) {
        LOG(ERROR) << "key=" << key << ", error=object_not_found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    if (!accessor.HasReplicationTask()) {
        LOG(ERROR) << "key=" << key
                   << ", error=object has no ongoing replication task";
        return tl::make_unexpected(ErrorCode::OBJECT_NO_REPLICATION_TASK);
    }

    auto& task = accessor.GetReplicationTask();
    if (task.client_id != client_id) {
        LOG(ERROR) << "Illegal client " << client_id << " to CopyEnd key "
                   << key << ", was CopyStart-ed by " << task.client_id;
        return tl::make_unexpected(ErrorCode::ILLEGAL_CLIENT);
    }

    if (task.type != ReplicationTask::Type::COPY) {
        LOG(ERROR) << "Ongoing replication task type is MOVE instead of COPY";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (task.durable_cleanup_pending) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (task.dynamic_replication_lease_id != dynamic_replication_lease_id ||
        task.dynamic_replication_version_epoch !=
            dynamic_replication_version_epoch) {
        LOG(ERROR) << "key=" << key
                   << ", error=dynamic_replication_token_mismatch";
        return tl::make_unexpected(ErrorCode::INVALID_VERSION);
    }

    auto& metadata = accessor.Get();
    auto source_id = task.source_id;
    auto source = metadata.GetReplicaByID(source_id);
    if (source == nullptr || !source->is_completed() ||
        source->has_invalid_mem_handle()) {
        LOG(ERROR) << "key=" << key << ", source_id=" << source_id
                   << ", status=" << (source == nullptr ? "nullptr" : "invalid")
                   << ", copy source becomes invalid during data transfer";
        // Discard target replicas and clear the replication task (releasing
        // source_pin automatically).
        EraseReplicasWithCacheTotalAccounting(
            accessor, [&task](const Replica& replica) {
                return std::find(task.replica_ids.begin(),
                                 task.replica_ids.end(),
                                 replica.id()) != task.replica_ids.end();
            });
        accessor.EraseReplicationTask();
        dynamic_replication_.ClearPendingLocked(accessor.GetTenantId(), key,
                                                accessor.GetState());
        if (!metadata.IsValid()) {
            // Remove the object if it does not have any replicas.
            accessor.Erase();
        }
        return tl::make_unexpected(ErrorCode::REPLICA_IS_GONE);
    }

    // First validate that all target replicas are still healthy. If any
    // replica is invalid we won't be able to mark it complete; this affects
    // the post-mutation descriptor list.
    bool all_complete = true;
    std::vector<ReplicaID> commit_target_ids;
    std::vector<ReplicaID> failed_target_ids;
    commit_target_ids.reserve(task.replica_ids.size());
    for (const auto& replica_id : task.replica_ids) {
        auto replica = metadata.GetReplicaByID(replica_id);
        if (replica == nullptr || replica->has_invalid_mem_handle()) {
            LOG(WARNING)
                << "key=" << key << ", replica_id=" << replica_id
                << ", copy target becomes invalid during data transfer";
            all_complete = false;
            failed_target_ids.push_back(replica_id);
        } else {
            commit_target_ids.push_back(replica_id);
        }
    }

    std::optional<HaJournal::Reservation> batch_reservation;
    if (enable_ha_ && enable_oplog_) {
        auto reservation = ReserveBatchOpLogSlot();
        if (!reservation) {
            return tl::make_unexpected(reservation.error());
        }
        batch_reservation = std::move(reservation.value());
    }

    for (const auto& replica_id : commit_target_ids) {
        auto replica = metadata.GetReplicaByID(replica_id);
        if (replica != nullptr) {
            replica->mark_complete();
        }
    }

    metadata.MarkDynamicReplicasComplete(commit_target_ids);
    metadata.ForgetDynamicReplicas(failed_target_ids);
    if (!failed_target_ids.empty()) {
        std::unordered_set<ReplicaID> failed_ids(failed_target_ids.begin(),
                                                 failed_target_ids.end());
        EraseReplicasWithCacheTotalAccounting(
            accessor, [&failed_ids](const Replica& replica) {
                return failed_ids.contains(replica.id());
            });
    }

    dynamic_replication_.ClearPendingLocked(accessor.GetTenantId(), key,
                                            accessor.GetState());

    if (ha_journal_.IsActive()) {
        std::vector<Replica::Descriptor> post;
        metadata.VisitReplicas(&Replica::fn_is_completed,
                               [&post](const Replica& replica) {
                                   post.push_back(replica.get_descriptor());
                               });
        auto payload =
            SerializeMetadataForOpLogFromReplicaDescriptors(metadata, post);
        if (batch_reservation) {
            auto persist_result = AppendReservedOpLogWithDurableFinalize(
                std::move(*batch_reservation), OpType::PUT_END,
                tenant_id.value(), key, payload, nullptr);
            if (!persist_result) {
                LOG(WARNING)
                    << "CopyEnd: PUT_END persist failed for key=" << key
                    << ", err=" << static_cast<int>(persist_result.error());
            }
        } else {
            auto persist_result = AppendOpLogVisibleBeforeDurable(
                OpType::PUT_END, tenant_id.value(), key, payload);
            if (!persist_result) {
                LOG(WARNING)
                    << "CopyEnd: PUT_END persist failed for key=" << key
                    << ", err=" << static_cast<int>(persist_result.error());
            }
        }
    }

    SyncCacheTotalAccounting(metadata);

    accessor.EraseReplicationTask();

    return all_complete ? tl::expected<void, ErrorCode>()
                        : tl::make_unexpected(ErrorCode::REPLICA_IS_GONE);
}

tl::expected<void, ErrorCode> MasterService::CopyRevoke(
    const UUID& client_id, const std::string& key, const TenantId& tenant_id,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    auto retaining_guard =
        client_sessions_.TryAcquireRetainingSession(client_id);
    if (!retaining_guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    MetadataAccessorRW accessor(this,
                                MakeObjectIdentityForRequest(key, tenant_id));
    if (!accessor.Exists()) {
        LOG(ERROR) << "key=" << key << ", error=object_not_found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    if (!accessor.HasReplicationTask()) {
        LOG(ERROR) << "key=" << key
                   << ", error=object has no ongoing replication task";
        return tl::make_unexpected(ErrorCode::OBJECT_NO_REPLICATION_TASK);
    }

    auto& task = accessor.GetReplicationTask();
    if (task.client_id != client_id) {
        LOG(ERROR) << "Illegal client " << client_id << " to CopyRevoke key "
                   << key << ", was CopyStart-ed by " << task.client_id;
        return tl::make_unexpected(ErrorCode::ILLEGAL_CLIENT);
    }

    if (task.type != ReplicationTask::Type::COPY) {
        LOG(ERROR) << "Ongoing replication task type is MOVE instead of COPY";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (task.durable_cleanup_pending) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (task.dynamic_replication_lease_id != dynamic_replication_lease_id ||
        task.dynamic_replication_version_epoch !=
            dynamic_replication_version_epoch) {
        LOG(ERROR) << "key=" << key
                   << ", error=dynamic_replication_token_mismatch";
        return tl::make_unexpected(ErrorCode::INVALID_VERSION);
    }

    auto& metadata = accessor.Get();
    const auto replica_ids = task.replica_ids;

    // Erase all replica_ids
    for (const auto& replica_id : replica_ids) {
        EraseReplicasWithCacheTotalAccounting(
            accessor, [&replica_id](const Replica& replica) {
                return replica.id() == replica_id;
            });
    }

    accessor.EraseReplicationTask();
    dynamic_replication_.ClearPendingLocked(accessor.GetTenantId(), key,
                                            accessor.GetState());

    if (!metadata.IsValid()) {
        // Remove the object if it does not have any replicas.
        accessor.Erase();
    }

    return {};
}

tl::expected<MoveStartResponse, ErrorCode> MasterService::MoveStart(
    const UUID& client_id, const std::string& key, const TenantId& tenant_id,
    const std::string& src_segment, const std::string& tgt_segment) {
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    auto serving_guard = client_sessions_.TryAcquireServingSession(client_id);
    if (!serving_guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    if (src_segment == tgt_segment) {
        LOG(ERROR) << "key=" << key << ", move_tgt=" << tgt_segment
                   << " cannot be the same as move_src=" << src_segment;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    {
        auto segment_access = segment_pool_.AcquireReadAccess();
        if (!segment_access.ExistsMemorySegmentName(tgt_segment)) {
            LOG(ERROR) << "key=" << key << ", tgt_segment=" << tgt_segment
                       << ", error=target_segment_not_found";
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        }
        if (!segment_access.IsMemorySegmentAllocatable(tgt_segment)) {
            LOG(ERROR) << "key=" << key << ", tgt_segment=" << tgt_segment
                       << ", error=target_segment_not_allocatable";
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
    }

    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        LOG(ERROR) << "key=" << key << ", object not found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    if (accessor.HasReplicationTask()) {
        LOG(ERROR) << "key=" << key
                   << " already has an ongoing replication task";
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_REPLICATION_TASK);
    }

    auto& metadata = accessor.Get();
    if (const auto refusal = RefusesPartedObject("move", key, metadata)) {
        return tl::make_unexpected(*refusal);
    }
    auto source = metadata.GetReplicaBySegmentName(src_segment);
    if (source == nullptr || !source->is_completed() ||
        source->has_invalid_mem_handle()) {
        LOG(ERROR) << "key=" << key << ", src_segment=" << src_segment
                   << ", replica not found or not completed";
        return tl::make_unexpected(ErrorCode::REPLICA_NOT_FOUND);
    }
    if (accessor.InProcessing() || accessor.GetState().offloading_task() ||
        source->is_busy()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    Replica::Descriptor source_descriptor;
    if (!TryGetReadableReplicaDescriptor(*source, source_descriptor)) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    const auto* target = metadata.GetReplicaBySegmentName(tgt_segment);
    if (target != nullptr && !IsReplicaReadable(*target)) {
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }

    std::vector<Replica> replicas;
    // See CopyStart: target allocation owns its own Client guard and must not
    // be nested under the source executor's guard. The key's lock keeps
    // terminal cleanup ordered after this already-admitted MoveStart.
    serving_guard.reset();
    if (!segment_pool_.AcquireReadAccess().CanCopyWithinFabric(src_segment,
                                                               tgt_segment)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const bool needs_target = target == nullptr;
    if (auto grown = accessor.Grow(
            needs_target ? static_cast<uint64_t>(metadata.TotalLength()) : 0);
        !grown) {
        return tl::make_unexpected(grown.error());
    }
    if (needs_target) {
        auto replica =
            AllocateInMemorySegment(tgt_segment, metadata.TotalLength());
        if (!replica.has_value()) {
            LOG(ERROR) << "key=" << key << ", tgt_segment=" << tgt_segment
                       << ", failed to allocate replica";
            return tl::make_unexpected(replica.error());
        }
        replicas.push_back(std::move(*replica));
    }

    MoveStartResponse response;
    std::vector<ReplicaID> replica_ids;

    response.source = std::move(source_descriptor);
    if (!replicas.empty()) {
        replica_ids.push_back(replicas[0].id());
        Replica::Descriptor descriptor;
        if (!replicas[0].getDescriptorIfAvailable(descriptor)) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        response.target = std::move(descriptor);
    } else {
        response.target = std::nullopt;
    }

    // Create replication task for tracking, pinning source to protect it from
    // eviction until the move ends or is discarded.
    if (accessor.GetState().replication_task()) {
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_REPLICATION_TASK);
    }
    auto& replication_task = accessor.GetState().EmplaceReplicationTask({
        .client_id = client_id,
        .start_time = std::chrono::system_clock::now(),
        .type = ReplicationTask::Type::MOVE,
        .source_id = source->id(),
        .replica_ids = std::move(replica_ids),
        .source_pin = source->Pin(),
    });
    if (target != nullptr) {
        replication_task.existing_move_target = target->id();
    }

    // Add replicas to the object.
    // DO NOT ACCESS source AFTER THIS !!!
    metadata.AddReplicas(std::move(replicas));

    return response;
}

tl::expected<void, ErrorCode> MasterService::MoveEnd(
    const UUID& client_id, const std::string& key, const TenantId& tenant_id) {
    auto retaining_guard =
        client_sessions_.TryAcquireRetainingSession(client_id);
    if (!retaining_guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    MetadataAccessorRW accessor(this,
                                MakeObjectIdentityForRequest(key, tenant_id));
    if (!accessor.Exists()) {
        LOG(ERROR) << "key=" << key << ", error=object_not_found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    if (!accessor.HasReplicationTask()) {
        LOG(ERROR) << "key=" << key
                   << ", error=object has no ongoing replication task";
        return tl::make_unexpected(ErrorCode::OBJECT_NO_REPLICATION_TASK);
    }

    auto& task = accessor.GetReplicationTask();
    if (task.client_id != client_id) {
        LOG(ERROR) << "Illegal client " << client_id << " to MoveEnd key "
                   << key << ", was MoveStart-ed by " << task.client_id;
        return tl::make_unexpected(ErrorCode::ILLEGAL_CLIENT);
    }

    if (task.type != ReplicationTask::Type::MOVE) {
        LOG(ERROR) << "Ongoing replication task type is COPY instead of MOVE";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto& metadata = accessor.Get();
    auto source_id = task.source_id;
    auto source = metadata.GetReplicaByID(source_id);
    if (source == nullptr || !source->is_completed() ||
        source->has_invalid_mem_handle()) {
        LOG(ERROR) << "key=" << key << ", source_id=" << source_id
                   << ", status=" << (source == nullptr ? "nullptr" : "invalid")
                   << ", move source becomes invalid during data transfer";
        // Discard target replica and clear the replication task (releasing
        // source_pin automatically).
        EraseReplicasWithCacheTotalAccounting(
            accessor, [&task](const Replica& replica) {
                return std::find(task.replica_ids.begin(),
                                 task.replica_ids.end(),
                                 replica.id()) != task.replica_ids.end();
            });
        accessor.EraseReplicationTask();
        if (!metadata.IsValid()) {
            // Remove the object if it does not have any replicas.
            accessor.Erase();
        }
        return tl::make_unexpected(ErrorCode::REPLICA_IS_GONE);
    }

    // The Move owns one reference. A task that still needs the source must
    // release its reference while the replica is still in the metadata.
    if (source->get_refcnt() != 1 || accessor.GetState().offloading_task()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    // Freeze the lease under the same key lock that hides the source. Later
    // lookups (including shared group lease grants) only affect live replicas.
    const auto read_deadline = metadata.EvictionDeadline();
    const auto now = std::chrono::system_clock::now();
    if (enable_ha_ && read_deadline > now) {
        // HA replay only imports the replicas in the post-move metadata and
        // cannot reserve a removed source across failover.
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_LEASE);
    }

    // Validate the target replica before any mutation. Target mark_complete
    // and releasing the source ReplicaPin (via EraseReplicationTask) are
    // deferred until after persist.
    if (task.existing_move_target) {
        const auto* target =
            metadata.GetReplicaByID(*task.existing_move_target);
        if (target == nullptr || !IsReplicaReadable(*target)) {
            return tl::make_unexpected(ErrorCode::REPLICA_IS_GONE);
        }
    }
    bool has_target = !task.replica_ids.empty();
    ReplicaID target_id = has_target ? task.replica_ids[0] : ReplicaID{};
    if (has_target) {
        auto replica = metadata.GetReplicaByID(target_id);
        if (replica == nullptr || !replica->is_available()) {
            LOG(WARNING)
                << "key=" << key << ", replica_id=" << target_id
                << ", move target becomes invalid during data transfer";
            // Discard target replica and clear the replication task (releasing
            // source_pin automatically).
            EraseReplicasWithCacheTotalAccounting(
                accessor, [&task](const Replica& replica) {
                    return std::find(task.replica_ids.begin(),
                                     task.replica_ids.end(),
                                     replica.id()) != task.replica_ids.end();
                });
            accessor.EraseReplicationTask();
            return tl::make_unexpected(ErrorCode::REPLICA_IS_GONE);
        }
    }

    if (ha_journal_.IsActive()) {
        // Build post-mutation descriptors:
        //   - existing COMPLETE replicas, except the source (about to be
        //   popped)
        //   - target (if any) flipped to COMPLETE
        std::vector<Replica::Descriptor> post;
        metadata.VisitReplicas([&](const Replica& rep) {
            if (rep.id() == source_id) return;
            if (rep.status() == ReplicaStatus::COMPLETE) {
                post.push_back(rep.get_descriptor());
                return;
            }
            if (has_target && rep.id() == target_id) {
                Replica::Descriptor desc = rep.get_descriptor();
                desc.status = ReplicaStatus::COMPLETE;
                post.push_back(std::move(desc));
            }
        });
        tl::expected<uint64_t, ErrorCode> persist_result;
        auto reservation = ReserveBatchOpLogSlot();
        if (!reservation) {
            return tl::make_unexpected(reservation.error());
        }
        persist_result = AppendReservedOpLogWithDurableFinalize(
            std::move(reservation.value()), OpType::PUT_END,
            accessor.GetTenantId().value(), key,
            SerializeMetadataForOpLogFromReplicaDescriptors(metadata, post),
            [this, removed_ids = std::vector<ReplicaID>{source_id}](
                const OpLogEntry& durable_entry) {
                FinalizeRemovedReplicasAfterDurable(durable_entry, removed_ids);
            });
        if (!persist_result) {
            return tl::make_unexpected(persist_result.error());
        }
        source->mark_removed();
    }

    // Persist OK — apply local commit.
    if (has_target) {
        auto replica = metadata.GetReplicaByID(target_id);
        if (replica != nullptr) {
            replica->mark_complete();
        }
    }
    if (!(enable_ha_ && enable_oplog_)) {
        const auto release_at =
            source->is_memory_replica()
                ? read_deadline
                : std::max(read_deadline, now + put_start_release_timeout_sec_);
        auto source_replica = PopReplicasWithCacheTotalAccounting(
            metadata, [&source_id](const Replica& replica) {
                return replica.id() == source_id;
            });
        if (!source_replica.empty()) {
            dfs_manager_.FreeReplicas(key, source_replica);
            std::lock_guard lock(discarded_replicas_mutex_);
            discarded_replicas_.emplace_back(std::move(source_replica),
                                             release_at);
        }
    }

    accessor.EraseReplicationTask();

    return {};
}

tl::expected<void, ErrorCode> MasterService::MoveRevoke(
    const UUID& client_id, const std::string& key, const TenantId& tenant_id) {
    auto retaining_guard =
        client_sessions_.TryAcquireRetainingSession(client_id);
    if (!retaining_guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    MetadataAccessorRW accessor(this,
                                MakeObjectIdentityForRequest(key, tenant_id));
    if (!accessor.Exists()) {
        LOG(ERROR) << "key=" << key << ", error=object_not_found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    if (!accessor.HasReplicationTask()) {
        LOG(ERROR) << "key=" << key
                   << ", error=object has no ongoing replication task";
        return tl::make_unexpected(ErrorCode::OBJECT_NO_REPLICATION_TASK);
    }

    auto& task = accessor.GetReplicationTask();
    if (task.client_id != client_id) {
        LOG(ERROR) << "Illegal client " << client_id << " to MoveRevoke key "
                   << key << ", was MoveStart-ed by " << task.client_id;
        return tl::make_unexpected(ErrorCode::ILLEGAL_CLIENT);
    }

    if (task.type != ReplicationTask::Type::MOVE) {
        LOG(ERROR) << "Ongoing replication task type is COPY instead of MOVE";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto& metadata = accessor.Get();

    // Erase all replica_ids (in MOVE operation, there should be at most one)
    for (const auto& replica_id : task.replica_ids) {
        EraseReplicasWithCacheTotalAccounting(
            accessor, [&replica_id](const Replica& replica) {
                return replica.id() == replica_id;
            });
    }

    accessor.EraseReplicationTask();

    if (!metadata.IsValid()) {
        // Remove the object if it does not have any replicas.
        accessor.Erase();
    }

    return {};
}

// How a single-key remove reports a refusal: a held lease is routine, while
// the other refusals mean a write or a copy is still on the object.
static void LogRemoveRefused(const std::string& key, ErrorCode error) {
    if (error == ErrorCode::OBJECT_HAS_LEASE) {
        VLOG(1) << "key=" << key << ", error=object_has_lease";
    } else if (error == ErrorCode::REPLICA_IS_NOT_READY) {
        LOG(ERROR) << "key=" << key << ", error=replica_not_ready";
    } else {
        LOG(ERROR) << "key=" << key << ", error=object_has_replication_task";
    }
}

auto MasterService::Remove(const std::string& key, const TenantId& tenant_id,
                           bool force) -> tl::expected<void, ErrorCode> {
    return RemoveObject(key, tenant_id, force, false);
}

auto MasterService::RemoveObject(const std::string& key,
                                 const TenantId& tenant_id, bool force,
                                 bool allow_managed_weight)
    -> tl::expected<void, ErrorCode> {
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        VLOG(1) << "key=" << key << ", error=object_not_found";
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    auto& metadata = accessor.Get();
    if (!allow_managed_weight &&
        weight_manager_.IsManagedGroup(metadata.group_id)) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto removable = CheckRemovable(metadata, accessor.GetState(), force,
                                    std::chrono::system_clock::now());
    if (!removable) {
        LogRemoveRefused(key, removable.error());
        return removable;
    }

    if (enable_ha_ && enable_oplog_) {
        return MarkRemovedAndPersist(object_id.tenant_id, key, metadata);
    }
    accessor.Erase();
    return {};
}

tl::expected<void, ErrorCode> MasterService::MarkRemovedAndPersist(
    const TenantId& tenant_id, const std::string& key,
    ObjectMetadata& metadata) {
    auto reservation = ReserveBatchOpLogSlot();
    if (!reservation) {
        return tl::make_unexpected(reservation.error());
    }
    std::vector<ReplicaID> removed_ids;
    metadata.VisitReplicas(&Replica::fn_is_completed,
                           [&removed_ids](const Replica& replica) {
                               removed_ids.push_back(replica.id());
                           });
    auto persist_result = AppendReservedOpLogWithDurableFinalize(
        std::move(reservation.value()), OpType::REMOVE, tenant_id.value(), key,
        {},
        [this, removed_ids =
                   std::move(removed_ids)](const OpLogEntry& durable_entry) {
            FinalizeRemovedReplicasAfterDurable(durable_entry, removed_ids);
        });
    if (!persist_result) {
        return tl::make_unexpected(persist_result.error());
    }
    // Marked only once the REMOVE is queued, so a failed append leaves the
    // object as it was. The durable finalizer takes this object's key lock,
    // which the caller holds, so it cannot run before the marks land.
    metadata.VisitReplicas(&Replica::fn_is_completed,
                           [](Replica& replica) { replica.mark_removed(); });
    return {};
}

tl::expected<void, ErrorCode> MasterService::CheckRemovable(
    const ObjectMetadata& metadata, const route::ObjectState& state, bool force,
    std::chrono::system_clock::time_point now) {
    if (!force && !metadata.IsLeaseExpired(now)) {
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_LEASE);
    }
    /**
     * The reason the force operation here does not bypass the replica
     * check is that put operations (which could also be copy or move)
     * and remove operations might be happening concurrently, making it
     * extremely dangerous to perform a direct removal at this point.
     */
    if (!metadata.AllReplicas(&Replica::fn_is_completed)) {
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }
    if (state.replication_task()) {
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_REPLICATION_TASK);
    }
    return {};
}

MasterService::RemoveResult MasterService::RemoveTenantObjects(
    const TenantId& tenant_id, bool force,
    std::chrono::system_clock::time_point now,
    const std::function<bool(const std::string& key)>& matches_key) {
    RemoveResult result;
    const metadata::Namespace* ns = namespaces_.Lookup(tenant_id);
    if (ns == nullptr) {
        return result;
    }
    const auto removable = [&](const std::string& key,
                               const ObjectMetadata& metadata,
                               const route::ObjectState& state) {
        if (weight_manager_.IsManagedGroup(metadata.group_id)) {
            return false;
        }
        auto checked = CheckRemovable(metadata, state, force, now);
        if (!checked) {
            VLOG(1) << "key=" << key << ", action=remove_skipped"
                    << ", error=" << toString(checked.error());
        }
        return checked.has_value();
    };
    // The walk only names the objects that look removable: each is judged
    // again under its own lock below, and one torn down or published again
    // meanwhile is left alone.
    std::vector<route::ObjectRef> candidates;
    for (auto object : ns->objects.ReadCursor()) {
        if (matches_key && !matches_key(object.key())) {
            continue;
        }
        result.saw_object = true;
        if (removable(object.key(), object.metadata(), object.state())) {
            candidates.push_back(object.ref());
        } else {
            result.skipped_object = true;
        }
    }
    for (const auto& candidate : candidates) {
        MetadataAccessorRW accessor(this, tenant_id, candidate);
        if (!accessor.IsPublished()) {
            continue;
        }
        auto& metadata = accessor.Get();
        if (!removable(candidate.key, metadata, accessor.GetState())) {
            result.skipped_object = true;
            continue;
        }
        const uint64_t freed_bytes =
            metadata.SumReplicaBytes(&Replica::fn_is_memory_replica);
        const int64_t freed =
            freed_bytes >
                    static_cast<uint64_t>(std::numeric_limits<int64_t>::max())
                ? std::numeric_limits<int64_t>::max()
                : static_cast<int64_t>(freed_bytes);
        if (enable_ha_ && enable_oplog_) {
            auto persisted =
                MarkRemovedAndPersist(tenant_id, candidate.key, metadata);
            if (!persisted) {
                if (result.first_persist_error == ErrorCode::OK) {
                    result.first_persist_error = persisted.error();
                }
                result.skipped_object = true;
                continue;
            }
        } else {
            accessor.Erase();
        }
        result.freed_bytes += freed;
        result.removed_count++;
    }
    return result;
}

auto MasterService::RemoveByPrefixes(const std::vector<std::string>& prefixes,
                                     const TenantId& tenant_id, bool force)
    -> tl::expected<long, ErrorCode> {
    assert(tenant_id.IsValid());
    if (prefixes.empty()) return 0L;
    const auto matcher = PrefixMatcher::Create(prefixes);
    if (!matcher) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    const auto result = RemoveTenantObjects(
        ResolveRequestTenantId(tenant_id), force,
        std::chrono::system_clock::now(),
        [&matcher](const std::string& key) { return matcher->Matches(key); });
    if (result.first_persist_error != ErrorCode::OK) {
        return tl::make_unexpected(result.first_persist_error);
    }
    VLOG(1) << "action=remove_by_prefixes, prefix_count=" << prefixes.size()
            << ", removed_count=" << result.removed_count;
    return result.removed_count;
}

auto MasterService::RemoveByRegex(const std::string& regex_pattern,
                                  const TenantId& tenant_id, bool force)
    -> tl::expected<long, ErrorCode> {
    assert(tenant_id.IsValid());
    std::regex pattern;

    try {
        pattern = std::regex(regex_pattern, std::regex::ECMAScript);
    } catch (const std::regex_error& e) {
        LOG(ERROR) << "Invalid regex pattern: " << regex_pattern
                   << ", error: " << e.what();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    const RemoveResult result = RemoveTenantObjects(
        ResolveRequestTenantId(tenant_id), force,
        std::chrono::system_clock::now(), [&pattern](const std::string& key) {
            return std::regex_search(key, pattern);
        });

    VLOG(1) << "action=remove_by_regex, pattern=" << regex_pattern
            << ", removed_count=" << result.removed_count;
    // Preserve the regex API's partial-success count for existing callers.
    // RemoveByPrefixes exposes the first OpLog error so its callers can retry.
    return result.removed_count;
}

long MasterService::RemoveAll(bool force) {
    long removed_count = 0;
    int64_t total_freed_size = 0;
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    auto now = std::chrono::system_clock::now();
    // Baselines must be read before the scan starts, not at first sight of each
    // tenant: a commit can land in a tenant the walk already passed while that
    // tenant is still unseen, and a per-tenant read would then fold that commit
    // into its own baseline and wrongly conclude nothing raced.
    // Tracking which tenants ended up empty costs a hash insert per visited
    // tenant, so it is skipped entirely when nobody is listening for `cleared`.
    const auto epoch_baseline = kv_event_publisher_.SnapshotEpochs();
    const bool track_cleared_tenants = epoch_baseline.has_value();
    std::unordered_set<std::string> tenants_seen;
    std::unordered_set<std::string> tenants_with_remaining_objects;

    // Remove per object so managed weights and concurrent imports survive.
    VisitNamespaces(
        [&](const TenantId& tenant_id, metadata::Namespace& /*ns*/) {
            const RemoveResult result =
                RemoveTenantObjects(tenant_id, force, now, nullptr);
            removed_count += result.removed_count;
            total_freed_size += result.freed_bytes;
            // Record the tenant only once the walk actually reached an object.
            // A tenant row can outlive its objects, and recording it
            // unconditionally made every empty-but-present tenant look like a
            // fresh wipe and emit a spurious `cleared`. Under HA+oplog the
            // erase is deferred to the durable callback, so only a skipped
            // object means the tenant is not empty.
            if (track_cleared_tenants && result.saw_object) {
                tenants_seen.insert(tenant_id.value());
                if (result.skipped_object) {
                    tenants_with_remaining_objects.insert(tenant_id.value());
                }
            }
            if (kv_remove_all_tenant_hook_) {
                kv_remove_all_tenant_hook_(tenant_id);
            }
        });

    // tenants_seen holds only tenants that actually held an object, so this
    // difference is "held objects and lost all of them" — a real wipe. Both
    // sets stay empty unless track_cleared_tenants was set.
    if (track_cleared_tenants) {
        for (const auto& tenant : tenants_seen) {
            if (!tenants_with_remaining_objects.contains(tenant)) {
                const TenantId tid(tenant);
                kv_event_publisher_.PublishClearedIfEpochUnchanged(
                    tid, *epoch_baseline);
            }
        }
    }

    VLOG(1) << "action=remove_all_objects"
            << ", removed_count=" << removed_count
            << ", total_freed_size=" << total_freed_size;
    return removed_count;
}

long MasterService::RemoveAll(const TenantId& tenant_id, bool force) {
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    auto now = std::chrono::system_clock::now();
    const TenantId& normalized_tenant = ResolveRequestTenantId(tenant_id);
    // This overload knows its tenant up front, so the epoch can be read before
    // the scan starts rather than at first sight of an object.
    const auto entry_epoch = kv_event_publisher_.ReadEpoch(normalized_tenant);

    // A `cleared` event means "this tenant is now empty". Deciding that from
    // the tenant's remaining objects is wrong in both directions: a tenant
    // that never existed looks empty, and under HA+oplog the erase is deferred
    // to the durable callback so a full wipe still looks non-empty. Count what
    // the walk actually did instead.
    const RemoveResult result =
        RemoveTenantObjects(normalized_tenant, force, now, nullptr);
    if (kv_remove_all_tenant_hook_) {
        kv_remove_all_tenant_hook_(normalized_tenant);
    }

    if (entry_epoch.has_value() && result.saw_object &&
        !result.skipped_object) {
        kv_event_publisher_.PublishClearedIfEpochUnchanged(normalized_tenant,
                                                           *entry_epoch);
    }

    VLOG(1) << "action=remove_all_objects"
            << ", tenant_id=" << normalized_tenant.value()
            << ", removed_count=" << result.removed_count
            << ", total_freed_size=" << result.freed_bytes;
    return result.removed_count;
}

auto MasterService::BatchRemove(const std::vector<std::string>& keys,
                                const TenantId& tenant_id, bool force)
    -> std::vector<tl::expected<void, ErrorCode>> {
    std::vector<tl::expected<void, ErrorCode>> results(keys.size());
    const TenantId& normalized_tenant = ResolveRequestTenantId(tenant_id);

    std::shared_lock<std::shared_mutex> snapshot_lock(master_state_mutex_);

    const auto now = std::chrono::system_clock::now();
    for (size_t original_idx = 0; original_idx < keys.size(); ++original_idx) {
        const std::string& key = keys[original_idx];
        // Every check and the erase run under the key's lock, so a
        // concurrent write on this key cannot slip between them.
        MetadataAccessorRW accessor(this,
                                    MakeObjectIdentity(key, normalized_tenant));
        if (!accessor.IsPublished()) {
            VLOG(1) << "key=" << key << ", error=object_not_found";
            results[original_idx] =
                tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
            continue;
        }

        if (weight_manager_.IsManagedGroup(accessor.Get().group_id)) {
            results[original_idx] =
                tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            continue;
        }

        // Clean up stale replica handles (consistent with single Remove).
        auto cleanup_plan = BuildStaleHandleCleanupPlan(accessor.Get());
        if (!cleanup_plan.removed_ids.empty()) {
            auto persist_result = PersistStaleHandleCleanupForHA(
                "BatchRemove(stale cleanup)", normalized_tenant, key,
                accessor.Get(), cleanup_plan);
            if (!persist_result) {
                results[original_idx] =
                    tl::make_unexpected(persist_result.error());
                continue;
            }
            if (enable_oplog_ && cleanup_plan.has_removed_complete) {
                results[original_idx] =
                    tl::make_unexpected(cleanup_plan.would_invalidate
                                            ? ErrorCode::OBJECT_NOT_FOUND
                                            : ErrorCode::OBJECT_ALREADY_EXISTS);
                continue;
            } else if (CleanupStaleHandles(accessor)) {
                accessor.Erase();
                results[original_idx] =
                    tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                continue;
            }
        }
        if (!accessor.Exists()) {
            results[original_idx] =
                tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
            continue;
        }

        auto& metadata = accessor.Get();
        auto removable =
            CheckRemovable(metadata, accessor.GetState(), force, now);
        if (!removable) {
            LogRemoveRefused(key, removable.error());
            results[original_idx] = removable;
            continue;
        }

        if (enable_ha_ && enable_oplog_) {
            results[original_idx] =
                MarkRemovedAndPersist(normalized_tenant, key, metadata);
            continue;
        }
        accessor.Erase();
        results[original_idx] = {};  // Success
    }

    return results;
}

void MasterService::CancelPromotionTaskForRemovedReplicas(
    MetadataAccessorRW& accessor,
    const std::vector<ReplicaID>& removed_replica_ids) {
    if (removed_replica_ids.empty()) {
        return;
    }

    auto& state = accessor.GetState();
    const auto* task = state.promotion_task();
    if (!task || task->alloc_id == 0 ||
        std::find(removed_replica_ids.begin(), removed_replica_ids.end(),
                  task->alloc_id) == removed_replica_ids.end()) {
        return;
    }

    const UUID holder_id = task->holder_id;
    ErasePromotionTaskIfPresent(state);

    // Best-effort cleanup of a task that may still be queued on the holder.
    local_ssd_task_dispatcher_.RemovePromotion(
        holder_id, accessor.GetTenantId(), accessor.GetKey());
}

bool MasterService::CleanupStaleHandles(MetadataAccessorRW& accessor) {
    return CleanupStaleHandles(accessor, IsDefaultStaleReplica);
}

bool MasterService::CleanupStaleHandles(
    MetadataAccessorRW& accessor,
    const std::function<bool(const Replica&)>& is_stale) {
    std::vector<ReplicaID> removed_replica_ids;
    EraseReplicasWithCacheTotalAccounting(accessor, is_stale,
                                          &removed_replica_ids);
    CancelPromotionTaskForRemovedReplicas(accessor, removed_replica_ids);

    auto& metadata = accessor.Get();
    if (!metadata.IsValid()) {
        return true;
    }
    ClearProcessingIfAllCompleted(accessor);
    return false;
}

void MasterService::ClearProcessingIfAllCompleted(
    MetadataAccessorRW& accessor) {
    auto& metadata = accessor.Get();
    if (accessor.InProcessing() &&
        metadata.AllReplicas(&Replica::fn_is_completed)) {
        metadata.ClearPendingSoftPinIfNoViableReplica();
        accessor.EraseFromProcessing();
    }
}

size_t MasterService::GetKeyCount() const {
    size_t total = 0;
    VisitNamespaces(
        [&total](const TenantId& /*tenant_id*/, metadata::Namespace& ns) {
            total += ns.objects.ObjectCount();
        });
    return total;
}

auto MasterService::Ping(const UUID& client_id)
    -> tl::expected<PingResponse, ErrorCode> {
    PingResponse response(view_version_, client_sessions_.Ping(client_id));
    // Bit 0: this master accepts the part arguments on the write calls and
    // answers a read with the object's part count. A client that wants to write
    // or read by part has to see it first, because a master that predates parts
    // ignores those arguments silently.
    response.supported_features = kPartSupportFeature;
    return response;
}

tl::expected<std::string, ErrorCode> MasterService::GetFsdir() const {
    if (root_fs_dir_.empty() || cluster_id_.empty()) {
        LOG(INFO)
            << "Storage root directory or cluster ID is not set. persisting "
               "data is disabled.";
        return std::string();
    }
    return root_fs_dir_ + "/" + cluster_id_;
}

tl::expected<GetStorageConfigResponse, ErrorCode>
MasterService::GetStorageConfig() const {
    if (root_fs_dir_.empty() || cluster_id_.empty()) {
        LOG(INFO)
            << "Storage root directory or cluster ID is not set. persisting "
               "data is disabled.";
        return GetStorageConfigResponse("", enable_disk_eviction_,
                                        quota_bytes_);
    }
    std::string fsdir = root_fs_dir_ + "/" + cluster_id_;
    return GetStorageConfigResponse(fsdir, enable_disk_eviction_, quota_bytes_);
}

void MasterService::RegisterLocalSsdClient(
    const UUID& client_id, bool enable_offloading,
    const std::string& write_endpoint, ClientSessionSharedPtr owner_session) {
    auto mount_lock = local_ssd_mount_lock_.LockExclusive(client_id);
    if (auto replaced = local_ssd_manager_.RegisterClient(
            client_id, write_endpoint, std::move(owner_session));
        replaced && *replaced > 0) {
        MasterMetricManager::instance().dec_total_file_capacity(*replaced);
    }
    local_ssd_task_dispatcher_.RegisterClient(client_id, enable_offloading);
}

std::optional<MasterService::LocalSsdUnregisterResult>
MasterService::UnregisterLocalSsdClient(const UUID& client_id) {
    auto mount_lock = local_ssd_mount_lock_.LockExclusive(client_id);
    auto capacity = local_ssd_manager_.UnregisterClient(client_id);
    auto ended = local_ssd_task_dispatcher_.UnregisterClient(client_id);
    if (!capacity && !ended) {
        return std::nullopt;
    }
    DCHECK_EQ(capacity.has_value(), ended.has_value());
    return LocalSsdUnregisterResult{
        .reported_capacity = capacity.value_or(0),
        .ended_offloads = std::move(ended).value_or(
            std::vector<LocalSsdTaskDispatcher::EndedOffload>{})};
}

auto MasterService::MountLocalDiskSegment(const UUID& client_id,
                                          bool enable_offloading,
                                          const std::string& write_endpoint)
    -> tl::expected<void, ErrorCode> {
    if (!offload_config_.enable_offload) {
        LOG(ERROR) << "	The offload functionality is not enabled";
        return tl::make_unexpected(ErrorCode::UNABLE_OFFLOAD);
    }
    auto registration = client_sessions_.BeginRegistration(client_id);
    if (!registration) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    {
        std::shared_lock shared_lock(master_state_mutex_);
        RegisterLocalSsdClient(client_id, enable_offloading, write_endpoint,
                               registration->Session());
    }
    registration->Commit();

    return {};
}

auto MasterService::UnmountLocalDiskSegment(const UUID& client_id)
    -> tl::expected<void, ErrorCode> {
    if (!offload_config_.enable_offload) {
        LOG(ERROR) << "The offload functionality is not enabled";
        return tl::make_unexpected(ErrorCode::UNABLE_OFFLOAD);
    }

    // Drop the client's LOCAL_DISK registration first: from here on
    // OffloadObjectHeartbeat answers SEGMENT_NOT_FOUND, so the master hands
    // this client no further offload work. Then sweep the replicas it still
    // owns, so no reader can be given a replica whose owner is about to stop
    // serving. The sweep walks every namespace, so it must run without
    // the registry lock or per-client mount lock held -- the same order as
    // the client offboarding worker.
    //
    // The deregistration takes the per-client mount lock exclusively
    // without blocking unrelated clients or taking master_state_mutex_
    // exclusively. NotifyOffloadSuccess admits a disk-replica registration
    // by checking this client's registration under the shared per-client
    // mount lock spanning the KeySlot metadata write, so that section lands
    // entirely before this deregistration (the sweep below erases it) or
    // entirely after (the check refuses it).
    std::optional<LocalSsdUnregisterResult> unregistered;
    {
        std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
        unregistered = UnregisterLocalSsdClient(client_id);
    }
    if (!unregistered) {
        // Idempotent, the same way MountLocalDiskSegment treats an
        // already-mounted segment as success.
        return {};
    }
    if (unregistered->reported_capacity > 0) {
        MasterMetricManager::instance().dec_total_file_capacity(
            unregistered->reported_capacity);
    }
    if (offload_async_ && !unregistered->ended_offloads.empty()) {
        std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
        EndOffloads(unregistered->ended_offloads);
    }

    // Explicit unmount removes this owner's disk replicas even while its
    // session still retains resources; generic stale-session cleanup would
    // deliberately preserve them.
    ClearLocalDiskHandlesOwnedBy(client_id);

    LOG(INFO) << "client_id=" << client_id
              << ", action=unmount_local_disk_segment_by_request";
    return {};
}

bool MasterService::HasMountedLocalDiskSegment(const UUID& client_id) {
    return local_ssd_manager_.HasClient(client_id);
}

auto MasterService::OffloadObjectHeartbeat(const UUID& client_id,
                                           bool enable_offloading)
    -> tl::expected<std::vector<OffloadTaskItem>, ErrorCode> {
    auto serving_guard = client_sessions_.TryAcquireServingSession(client_id);
    if (!serving_guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    auto pending = local_ssd_task_dispatcher_.SetOffloadingAndTakePending(
        client_id, enable_offloading);
    if (!pending) {
        LOG(ERROR) << "Local disk segment not found with client id = "
                   << client_id;
        return tl::make_unexpected(pending.error());
    }
    if (enable_offloading) {
        return std::move(*pending);
    }
    // Offloading is disabled: clear the pending queue to prevent unbounded
    // growth that would trigger KEYS_ULTRA_LIMIT in PushOffloadingQueue. We
    // must also clean up the corresponding offloading tasks (releasing their
    // source ReplicaPins) to avoid resource leaks and blocked writes
    // (OBJECT_HAS_REPLICATION_TASK).
    // Async: a tracked copy ended with its entry, this store's copy only.
    std::vector<LocalSsdTaskDispatcher::EndedOffload> ended;
    for (auto& task : *pending) {
        if (task.token.value_or(0) != 0) {
            ended.push_back(LocalSsdTaskDispatcher::EndedOffload{
                .client_id = client_id,
                .tenant_id = TenantId(task.tenant_id),
                .key = std::move(task.key),
                .token = *task.token});
            continue;
        }
        const auto object_id =
            MakeObjectIdentity(task.key, TenantId(task.tenant_id));
        MetadataAccessorRW accessor(this, object_id);
        if (accessor.Exists()) {
            accessor.GetState().ClearOffloadingTask();
        }
    }
    if (!ended.empty()) {
        EndOffloads(ended);
    }
    return std::vector<OffloadTaskItem>{};
}

auto MasterService::PollRemoveAll(const UUID& client_id)
    -> tl::expected<bool, ErrorCode> {
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    return local_ssd_task_dispatcher_.ConsumeRemoveAll(client_id);
}

auto MasterService::ReportSsdCapacity(const UUID& client_id,
                                      int64_t ssd_total_capacity_bytes)
    -> tl::expected<void, ErrorCode> {
    if (ssd_total_capacity_bytes < 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto retaining_guard =
        client_sessions_.TryAcquireRetainingSession(client_id);
    if (!retaining_guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    auto capacity =
        local_ssd_manager_.ReportCapacity(client_id, ssd_total_capacity_bytes);
    if (!capacity) {
        if (capacity.error() == ErrorCode::SEGMENT_NOT_FOUND) {
            LOG(ERROR) << "Local disk segment not found with client id = "
                       << client_id;
        }
        return tl::make_unexpected(capacity.error());
    }
    int64_t old_capacity = capacity->previous_bytes;
    if (ssd_total_capacity_bytes != old_capacity) {
        if (old_capacity > 0) {
            MasterMetricManager::instance().dec_total_file_capacity(
                old_capacity);
        }
        if (ssd_total_capacity_bytes > 0) {
            MasterMetricManager::instance().inc_total_file_capacity(
                ssd_total_capacity_bytes);
        }
    }
    return {};
}

auto MasterService::NotifyOffloadSuccess(
    const UUID& client_id, const std::vector<OffloadTaskItem>& tasks,
    const std::vector<StorageObjectMetadata>& metadatas)
    -> tl::expected<void, ErrorCode> {
    if (tasks.size() != metadatas.size()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto retaining_guard =
        client_sessions_.TryAcquireRetainingSession(client_id);
    if (!retaining_guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto owner_session = retaining_guard->Session();
    // Set when an entry's replica registration is refused because the client
    // no longer has a LOCAL_DISK segment entry (see the per-entry checks
    // below). NACK cleanups still run for the rest of the batch; the caller
    // gets SEGMENT_NOT_FOUND so a rescan stops re-registering.
    bool refused_unmounted = false;
    std::vector<uint64_t> failed_weight_operation_ids;
    std::optional<ErrorCode> batch_error;
    // Async: a tracked copy ended, so its owner has room again.
    bool tracked_ended = false;

    for (size_t i = 0; i < tasks.size(); ++i) {
        const auto& task = tasks[i];
        const auto& metadata = metadatas[i];
        const TenantId task_tenant = enable_multi_tenants_
                                         ? TenantId(task.tenant_id)
                                         : TenantId::Default();
        const auto request_object_id =
            MakeObjectIdentityForRequest(task.key, task_tenant);
        // Async: the report is for the copy queued with this token, and only
        // the task that still carries it is that copy's. A report without
        // one, or a task without one (untracked), matches as before.
        const uint64_t token = task.token.value_or(0);
        const auto is_this_copy = [token](const OffloadingTask& offload) {
            return token == 0 || offload.token == 0 || offload.token == token;
        };
        // A tracked task ends with the copy of each store it lists
        // (eviction's lists one, its source's host). An untracked task ends
        // with its first report, as before.
        const auto ends_task = [&client_id](OffloadingTask& offload) {
            if (offload.token == 0) {
                return true;
            }
            std::erase(offload.mirror_clients, client_id);
            return offload.mirror_clients.empty();
        };
        // Async: the store's copy ended, landed or not, so its tracked
        // entry goes, and a source detached for it with it (under
        // master_state_mutex_, as the other paths release theirs). Before
        // the key is held: until the task below goes, no round queues the
        // key again.
        if (offload_async_) {
            std::shared_lock<std::shared_mutex> shared_lock(
                master_state_mutex_);
            tracked_ended |= local_ssd_task_dispatcher_.CompleteOffload(
                client_id, task_tenant, task.key, token);
        }

        // NACK sentinel: offload failed on worker. Clean up the
        // offloading_task (auto-unpinning source via ReplicaPin) and skip
        // AddReplica.
        if (metadata.data_size < 0) {
            std::shared_lock<std::shared_mutex> shared_lock(
                master_state_mutex_);
            MetadataAccessorRW accessor(this, request_object_id);
            if (accessor.Exists()) {
                auto* offloading_task = accessor.GetState().offloading_task();
                if (offloading_task && is_this_copy(*offloading_task) &&
                    ends_task(*offloading_task)) {
                    if (offloading_task->weight_operation_id.has_value()) {
                        failed_weight_operation_ids.push_back(
                            *offloading_task->weight_operation_id);
                    }
                    accessor.GetState().ClearOffloadingTask();
                    MasterMetricManager::instance().inc_offload_failed(
                        UuidToString(client_id));
                    // Async: the next round would queue the key again at
                    // once, for the store that just failed it. The key keeps
                    // its rank, and a round that may drop ignores the wait.
                    if (offload_async_) {
                        accessor.GetState().DelayOffloadRetry(
                            std::chrono::system_clock::now() +
                            kOffloadNackBackoff);
                    }
                }
            }
            continue;
        }

        Replica replica(client_id, metadata.data_size,
                        metadata.transport_endpoint, ReplicaStatus::COMPLETE,
                        owner_session);
        bool handled_existing_object = false;
        {
            std::shared_lock<std::shared_mutex> shared_lock(
                master_state_mutex_);
            // Async: the memory a landed offload freed, let go after the key
            // and the per-client mount lock.
            std::vector<Replica> freed_on_landing;
            // A disk replica may only be registered for a client whose
            // LOCAL_DISK segment entry still exists. Checked under the
            // shared per-client mount lock spanning the KeySlot
            // metadata write below, so the check and write cannot straddle
            // UnmountLocalDiskSegment's exclusive deregistration without
            // stalling unrelated clients.
            LocalSsdMountLock::SharedGuard mount_lock;
            if (offload_config_.enable_offload) {
                mount_lock = local_ssd_mount_lock_.LockShared(client_id);
            }
            const bool segment_mounted = !offload_config_.enable_offload ||
                                         HasMountedLocalDiskSegment(client_id);
            MetadataAccessorRW accessor(this, request_object_id);
            if (accessor.Exists()) {
                auto& obj_metadata = accessor.Get();
                // Nothing queues a part object for offload, so this can only be
                // a registration that arrived for one: drop the task and refuse
                // it rather than give one part a disk replica of its own.
                if (RefusesPartedObject("offload", task.key, obj_metadata)) {
                    if (accessor.GetState().offloading_task()) {
                        accessor.GetState().ClearOffloadingTask();
                    }
                    continue;
                }
                auto* offloading_task = accessor.GetState().offloading_task();
                const bool ours =
                    offloading_task && is_this_copy(*offloading_task);
                if (ours && replica.type() != ReplicaType::LOCAL_DISK) {
                    LOG(ERROR) << "Invalid replica type: " << replica.type()
                               << ". Expected ReplicaType::LOCAL_DISK.";
                    // Async: this store's tracked entry went above
                    // (CompleteOffload), and no reaper ends a tracked task
                    // without one.
                    if (offloading_task->token != 0 &&
                        ends_task(*offloading_task)) {
                        accessor.GetState().ClearOffloadingTask();
                    }
                    batch_error = ErrorCode::INVALID_PARAMS;
                    break;
                }

                // Existing orphan objects can only bypass tenant registration
                // for a master-admitted offload completion. Without this task
                // marker, fall through to the regular registration check.
                if (ours) {
                    // Async: eviction's own copy (managed weights leave
                    // memory only through their manager), and when it was
                    // queued.
                    const bool evict_copy = offloading_task->token != 0 &&
                                            !(obj_metadata.IsGrouped() &&
                                              weight_manager_.IsManagedGroup(
                                                  obj_metadata.group_id));
                    const auto queued_at = offloading_task->start_time;
                    // A tracked copy still going to another store keeps the
                    // task, and with it the source.
                    const bool task_ended = ends_task(*offloading_task);
                    if (task_ended) {
                        accessor.GetState().ClearOffloadingTask();
                    }

                    if (!segment_mounted) {
                        // The offload bookkeeping above still ran; only the
                        // registration is refused.
                        refused_unmounted = true;
                    } else if (auto upserted = UpsertLocalDiskReplicaLocked(
                                   accessor, client_id, replica,
                                   /*persist_for_ha=*/false);
                               !upserted) {
                        batch_error = upserted.error();
                        break;
                    } else if (*upserted) {
                        MasterMetricManager::instance().inc_offload_completed(
                            UuidToString(client_id));
                    }
                    // Under the key's lock, so the release that publishes
                    // the KV delta reports the memory gone.
                    if (offload_async_ && evict_copy && task_ended &&
                        segment_mounted) {
                        MasterMetricManager::instance()
                            .observe_offload_evict_write_latency(
                                MicrosSince(queued_at));
                        freed_on_landing =
                            memory_eviction_->FreeLandedOffloadSource(
                                accessor, queued_at);
                    }
                    handled_existing_object = true;
                }
            }
        }

        if (!handled_existing_object && token != 0 && offload_async_) {
            // A copy the master no longer waits for: its object was removed
            // or replaced, or its task ended (failed, expired, unmounted).
            // Its source may have been freed and reused meanwhile, so its
            // bytes are never registered, nor do they create the key.
            MasterMetricManager::instance().inc_offload_evict_stale_landing();
            continue;
        }
        if (!handled_existing_object) {
            auto normalized_tenant_result =
                ResolveTenantIdForWrite(request_object_id.tenant_id);
            if (!normalized_tenant_result) {
                batch_error = normalized_tenant_result.error();
                break;
            }
            const ObjectIdentity object_id{
                std::move(normalized_tenant_result.value()),
                request_object_id.user_key};

            auto res = AddReplicaForRetainedClient(
                client_id, object_id.user_key, object_id.tenant_id, replica);
            if (!res) {
                if (res.error() == ErrorCode::OBJECT_NOT_FOUND) {
                    continue;
                }
                if (res.error() == ErrorCode::SEGMENT_NOT_FOUND) {
                    // AddReplica's own mounted-segment check refused it (the
                    // segment entry vanished under a deregistration). Finish
                    // the batch so remaining NACK cleanups still run.
                    refused_unmounted = true;
                    continue;
                }
                LOG(ERROR) << "Failed to add replica: error=" << res.error()
                           << ", client_id=" << client_id
                           << ", tenant_id=" << object_id.tenant_id.value()
                           << ", key=" << object_id.user_key;
                batch_error = res.error();
                break;
            }
        }
    }
    if (tracked_ended) {
        memory_eviction_->coordinator.NotifyAsyncProgress();
    }

    // Release both object locks and the client session before persisting NACKs,
    // including those preceding an invalid later entry in the same batch.
    retaining_guard.reset();
    const bool operation_error_persist_failed =
        !weight_manager_.RecordOffloadFailures(
            std::move(failed_weight_operation_ids));

    if (batch_error) {
        return tl::make_unexpected(*batch_error);
    }
    if (refused_unmounted) {
        LOG(WARNING) << "client_id=" << client_id
                     << ", action=notify_offload_success_refused"
                     << ", error=no_local_disk_segment";
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    if (operation_error_persist_failed) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return {};
}

tl::expected<uint64_t, ErrorCode> MasterService::PushOffloadingQueue(
    const ObjectIdentity& object_id, Replica& replica,
    std::vector<UUID>* mirror_clients, const OffloadEnqueueOptions* tracked,
    bool managed_weight) {
    // A memory replica has one backing segment. PutEnd calls once per mirror.
    const auto segment_names = replica.get_segment_names();
    if (segment_names.size() != 1 || !segment_names.front()) {
        return tl::make_unexpected(ErrorCode::UNABLE_OFFLOADING);
    }
    const auto& segment_name = *segment_names.front();
    Replica::Descriptor source_descriptor;
    if (!TryGetReadableReplicaDescriptor(replica, source_descriptor) ||
        !source_descriptor.is_memory_replica()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto source_session = replica.getClientSession();
    if (!source_session) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto client_id =
        segment_pool_.AcquireReadAccess().Catalog().FindOwnerClientId(
            segment_name, RegionMedia::MEMORY);
    if (!client_id) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    // Callers hold the source object's key. Terminal cleanup must acquire the
    // same key before it can remove the source or unregister the destination.
    if (!source_session->IsServing()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    tl::expected<uint64_t, ErrorCode> queued;
    {
        auto read_access = segment_pool_.AcquireReadAccess();
        if (read_access.Catalog().FindOwnerClientId(
                segment_name, RegionMedia::MEMORY) != client_id ||
            !TryGetReadableReplicaDescriptor(replica, source_descriptor)) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        const int64_t size =
            source_descriptor.get_memory_descriptor().buffer_descriptor.size_;
        // Async: tracked in flight, and refused by a destination without
        // room.
        queued = local_ssd_task_dispatcher_.EnqueueOffload(
            std::span<const UUID>(&*client_id, 1),
            OffloadTaskItem{.tenant_id = object_id.tenant_id.value(),
                            .key = object_id.user_key,
                            .size = size,
                            .token = {},
                            .managed_weight = managed_weight},
            tracked != nullptr
                ? *tracked
                : OffloadEnqueueOptions{
                      .pending_limit = offload_config_.offloading_queue_limit});
    }
    if (!queued) {
        const ErrorCode err = queued.error();
        if (err == ErrorCode::SEGMENT_NOT_FOUND) {
            return tl::make_unexpected(ErrorCode::UNABLE_OFFLOADING);
        }
        if (err == ErrorCode::KEYS_ULTRA_LIMIT) {
            if (tracked != nullptr) {
                MasterMetricManager::instance().inc_offload_evict_no_room();
            } else {
                MasterMetricManager::instance().inc_offload_enqueue_rejected(
                    UuidToString(*client_id));
            }
        }
        return tl::make_unexpected(err);
    }
    if (mirror_clients) {
        mirror_clients->push_back(*client_id);
    }
    MasterMetricManager::instance().inc_offload_enqueued(
        UuidToString(*client_id));
    return *queued;
}

OffloadEnqueueOptions MasterService::TrackedOffloadOptions() const {
    return {.pending_limit = offload_config_.offloading_queue_limit,
            .track = true,
            .max_inflight = 0,
            .stall_window = std::chrono::milliseconds(0),
            .expires_at = std::chrono::system_clock::now() +
                          put_start_release_timeout_sec_};
}

bool MasterService::CancelQueuedOffloadTask(route::ObjectState& state,
                                            const ObjectIdentity& object_id) {
    auto* offloading_task = state.offloading_task();
    if (!offloading_task) {
        return true;
    }
    const auto& mirror_clients = offloading_task->mirror_clients;
    if (mirror_clients.empty()) {
        return false;
    }

    if (!local_ssd_task_dispatcher_.CancelOffloadsIfAllPending(
            mirror_clients, object_id.tenant_id, object_id.user_key)) {
        return false;
    }

    MasterMetricManager::instance().inc_offload_cancelled(
        UuidToString(mirror_clients[0]));
    state.ClearOffloadingTask();
    return true;
}

// Promotion-on-hit

// Push a key into the holder client's promotion mailbox. Resolve the holder
// via the LOCAL_DISK replica's embedded client_id rather than via the
// segment-name reverse lookup.
tl::expected<void, ErrorCode> MasterService::PushPromotionQueue(
    const ObjectIdentity& object_id, Replica& source_replica) {
    auto holder_id = source_replica.get_local_disk_client_id();
    if (!holder_id.has_value()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto source_session = source_replica.getClientSession();
    if (!source_session) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    // TryPushPromotionQueue holds the source object's key, which orders a
    // concurrently accepted enqueue before terminal cleanup.
    if (!source_session->IsServing()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto err = local_ssd_task_dispatcher_.EnqueuePromotion(
        *holder_id, PromotionTaskItem{.tenant_id = object_id.tenant_id.value(),
                                      .key = object_id.user_key,
                                      .size = static_cast<int64_t>(
                                          source_replica.get_descriptor()
                                              .get_local_disk_descriptor()
                                              .object_size)});
    if (err == ErrorCode::SEGMENT_NOT_FOUND) {
        // Holder client expired or never registered LocalSSD;
        // the LOCAL_DISK replica will be cleaned up by the offboarding worker
        // on its own schedule.
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    if (err != ErrorCode::OK) {
        return tl::make_unexpected(err);
    }
    return {};
}

// --- Promotion retry candidate helpers ---

void MasterService::EraseCandidate(const ObjectIdentity& object_id) {
    MetadataAccessorRW accessor(this, object_id, MetadataAccessorRW::AsIs{});
    if (!accessor.IsPublished()) {
        promotion_candidates_.ForgetLocked(object_id.tenant_id,
                                           object_id.user_key);
        return;
    }
    promotion_candidates_.EraseLocked(object_id.tenant_id, object_id.user_key,
                                      accessor.GetState());
}

void MasterService::BackoffCandidate(const ObjectIdentity& object_id,
                                     PromotionQueueResult result) {
    MetadataAccessorRW accessor(this, object_id, MetadataAccessorRW::AsIs{});
    if (!accessor.IsPublished()) {
        promotion_candidates_.ForgetLocked(object_id.tenant_id,
                                           object_id.user_key);
        return;
    }
    promotion_candidates_.BackoffLocked(object_id.tenant_id, object_id.user_key,
                                        accessor.GetState(), result);
}

size_t MasterService::RunPromotionCandidateRetry() {
    if (!promotion_on_hit_ || promotion_candidates_.Empty()) {
        return 0;
    }

    const auto now = std::chrono::steady_clock::now();
    std::vector<ObjectIdentity> due_candidates;
    due_candidates.reserve(kPromotionRetryBatchSize);

    // The tracker files every candidate at its retry time, so a round reads
    // only the due ones, the longest overdue first, and the batch size bounds
    // how much one round touches.
    {
        std::shared_lock<std::shared_mutex> snap_lock(master_state_mutex_);
        for (auto& [tenant_id, key] :
             promotion_candidates_.Due(now, kPromotionRetryBatchSize)) {
            ObjectIdentity object_id{.tenant_id = std::move(tenant_id),
                                     .user_key = std::move(key)};
            MetadataAccessorRW accessor(this, object_id,
                                        MetadataAccessorRW::AsIs{});
            if (!accessor.IsPublished()) {
                promotion_candidates_.ForgetLocked(object_id.tenant_id,
                                                   object_id.user_key);
                continue;
            }
            auto& metadata = accessor.Get();
            auto& state = accessor.GetState();
            if (!promotion_candidates_.DueLocked(
                    object_id.tenant_id, object_id.user_key, state, now)) {
                continue;
            }

            // Quick pre-filter under the key's lock to avoid adding
            // candidates that are obviously ineligible.
            if (!metadata.IsValid() || metadata.HasWriteInFlight() ||
                state.promotion_task() || metadata.PartCount() > 1 ||
                metadata.HasReplica(&Replica::fn_is_memory_replica) ||
                !metadata.HasReplica(&Replica::fn_is_local_disk_replica)) {
                promotion_candidates_.EraseLocked(object_id.tenant_id,
                                                  object_id.user_key, state);
                continue;
            }

            due_candidates.push_back(std::move(object_id));
        }
    }

    size_t queued = 0;
    {
        std::shared_lock<std::shared_mutex> snap_lock(master_state_mutex_);
        for (const auto& object_id : due_candidates) {
            const auto result =
                TryPushPromotionQueue(object_id, /*record_candidate=*/false);
            if (result == PromotionQueueResult::kQueued) {
                queued++;
                MasterMetricManager::instance()
                    .inc_promotion_candidate_admitted();
            } else if (PromotionCandidateTracker::IsTransient(result)) {
                MasterMetricManager::instance()
                    .inc_promotion_candidate_admission_rejected();
                BackoffCandidate(object_id, result);
            } else {
                EraseCandidate(object_id);
            }
        }
    }

    return queued;
}

void MasterService::TrySubmitDynamicReplicaProposal(
    const ObjectIdentity& object_id) {
    if (!dynamic_replication_.Enforcing() ||
        !dynamic_replication_.HeatAdmitted(object_id.tenant_id,
                                           object_id.user_key)) {
        return;
    }

    auto lease =
        SubmitReplicaActionProposalLocked(dynamic_replication_.MakeAutoProposal(
            object_id.tenant_id, object_id.user_key));
    if (!lease.has_value()) {
        VLOG(1) << "dynamic_replication_auto_proposal_rejected key="
                << object_id.user_key << ", error_code=" << lease.error();
    }
}

void MasterService::CleanupExpiredDynamicReplicationState() {
    if (!dynamic_replication_.Enabled()) {
        return;
    }
    const int64_t now_ms = DynamicReplicationController::NowMs();
    // Only the keys a pending task was issued for are looked at, not every
    // object. Each is resolved again under its own lock: since it was indexed,
    // its task may have started or been dropped, or its object may be gone.
    for (const auto& [tenant_id, key] : dynamic_replication_.PendingKeys()) {
        MetadataAccessorRW accessor(this, ObjectIdentity{tenant_id, key},
                                    MetadataAccessorRW::AsIs{});
        if (!accessor.IsPublished() ||
            !accessor.GetState().dynamic_replication_pending()) {
            dynamic_replication_.UnindexPendingLocked(tenant_id, key);
            continue;
        }
        auto& state = accessor.GetState();
        if (!dynamic_replication_.PendingExpiredLocked(state, now_ms)) {
            continue;
        }
        task_manager_.get_write_access().fail_task_if_pending(
            state.dynamic_replication_pending()->task_id,
            "dynamic replica lease expired");
        dynamic_replication_.ClearPendingLocked(tenant_id, key, state);
    }
    dynamic_replication_.EraseExpiredLeases(std::chrono::system_clock::now());
}

tl::expected<ReplicaActionLease, ErrorCode>
MasterService::SubmitReplicaActionProposalLocked(
    const ReplicaActionProposal& proposal) {
    const int64_t now_ms = DynamicReplicationController::NowMs();
    if (auto valid = dynamic_replication_.ValidateProposal(proposal, now_ms);
        !valid) {
        return tl::make_unexpected(valid.error());
    }

    auto normalized_tenant_result =
        ResolveTenantIdForWrite(TenantId(proposal.tenant_id));
    if (!normalized_tenant_result) {
        return tl::make_unexpected(normalized_tenant_result.error());
    }
    ObjectIdentity object_id{std::move(normalized_tenant_result.value()),
                             proposal.key};

    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    auto& state = accessor.GetState();
    auto existing_lease = dynamic_replication_.FindReusableLease(
        object_id.tenant_id, object_id.user_key, proposal, now_ms);
    if (!existing_lease) {
        return tl::make_unexpected(existing_lease.error());
    }
    if (existing_lease->has_value()) {
        return **existing_lease;
    }

    if (!dynamic_replication_.HeatAdmitted(object_id.tenant_id,
                                           object_id.user_key)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    if (auto cooled = dynamic_replication_.CheckCooldownLocked(state);
        !cooled) {
        return tl::make_unexpected(cooled.error());
    }

    if (accessor.InProcessing() || accessor.HasReplicationTask() ||
        dynamic_replication_.HasPendingLocked(object_id.tenant_id,
                                              object_id.user_key, state)) {
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_REPLICATION_TASK);
    }

    auto& metadata = accessor.Get();
    // Dynamic replication adds one replica of the object; an object of several
    // parts has one replica set per part and no single set to copy.
    if (const auto refusal = RefusesPartedObject(
            "dynamic_replication", object_id.user_key, metadata)) {
        return tl::make_unexpected(*refusal);
    }
    const uint64_t version_epoch =
        DynamicReplicationController::VersionEpoch(metadata);
    if (proposal.observed_version_epoch != 0 &&
        proposal.observed_version_epoch != version_epoch) {
        return tl::make_unexpected(ErrorCode::INVALID_VERSION);
    }
    if (proposal.object_size_bytes != 0 &&
        proposal.object_size_bytes != metadata.TotalLength()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto recreate_now = std::chrono::steady_clock::now();
    metadata.ReclaimExpiredDynamicReplicaState(recreate_now);
    if (metadata.DynamicReplicationRecreateBlocked(recreate_now)) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    std::optional<DynamicReplicationController::Plan> plan;
    {
        auto segment_access = segment_pool_.AcquireReadAccess();
        plan = dynamic_replication_.SelectPlan(
            segment_access, accessor.View(),
            [this](const Replica& replica) {
                return IsReplicaReadable(replica);
            },
            proposal.preferred_target_segment, proposal.target_domain);
    }
    if (!plan.has_value()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    auto lease = dynamic_replication_.IssueLeaseLocked(
        state, object_id.tenant_id, object_id.user_key, proposal, *plan,
        version_epoch, now_ms);

    auto task = SubmitDynamicReplicaCopyTask(object_id, *plan, lease.lease_id,
                                             version_epoch);
    if (!task.has_value()) {
        dynamic_replication_.ClearPendingLocked(object_id.tenant_id,
                                                object_id.user_key, state);
        return tl::make_unexpected(task.error());
    }

    lease.task_id = task.value();
    dynamic_replication_.CommitLeaseLocked(state, object_id.tenant_id,
                                           object_id.user_key, lease);
    return lease;
}

tl::expected<UUID, ErrorCode> MasterService::SubmitDynamicReplicaCopyTask(
    const ObjectIdentity& object_id,
    const DynamicReplicationController::Plan& plan, const UUID& lease_id,
    uint64_t version_epoch) {
    const auto& source_session = plan.source_session;
    if (!source_session) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    // The proposal caller holds the object's key. Observe serving
    // eligibility without blocking on the Client transition mutex while that
    // key is held; offboarding cleanup is ordered after this key section.
    if (!source_session->IsServing()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const UUID& source_client = source_session->ClientId();
    auto segment_access = segment_pool_.AcquireReadAccess();
    auto current_source_client = segment_access.Catalog().FindOwnerClientId(
        plan.source_segment, RegionMedia::MEMORY);
    if (!current_source_client) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    if (*current_source_client != source_client) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    return task_manager_.get_write_access()
        .submit_task_typed<TaskType::REPLICA_COPY>(
            source_client,
            {.tenant_id = object_id.tenant_id.value(),
             .key = object_id.user_key,
             .source = plan.source_segment,
             .targets = {plan.target_segment},
             .dynamic_replication_lease_id_high = lease_id.first,
             .dynamic_replication_lease_id_low = lease_id.second,
             .dynamic_replication_version_epoch = version_epoch});
}

PromotionQueueResult MasterService::TryPushPromotionQueue(
    const ObjectIdentity& object_id, bool record_candidate, bool force) {
    if (!force && (!promotion_on_hit_ || !promotion_sketch_)) {
        return PromotionQueueResult::kDisabled;
    }
    const auto& key = object_id.user_key;
    const auto admission_key = object_id.tenant_id.MakeScopedKey(key);

    // Frequency gate: bump and compare against the threshold. The sketch
    // returns uint8_t (saturating at 255); promotion_admission_threshold_
    // is clamped into [1, 255] at config parse time (see master.cpp), so
    // direct comparison is well-defined and threshold=0 (which would
    // bypass the gate entirely since freq is uint8_t) cannot reach here.
    const uint8_t freq = force ? std::numeric_limits<uint8_t>::max()
                               : promotion_sketch_->increment(admission_key);
    if (!force && freq < promotion_admission_threshold_) {
        MasterMetricManager::instance().inc_promotion_rejected_frequency();
        return PromotionQueueResult::kFrequencyRejected;
    }

    // Watermark gate: don't promote if DRAM is already under eviction
    // pressure. The check is best-effort (state can change between this
    // sample and the actual allocation in PromotionAllocStart).
    const auto mem_usage = segment_pool_.GetMemoryUsage();
    if (mem_usage.capacity_bytes == 0 ||
        mem_usage.used_ratio() >= eviction_high_watermark_ratio_) {
        MasterMetricManager::instance().inc_promotion_rejected_watermark();
        if (record_candidate && !force) {
            MetadataAccessorRW accessor(this, object_id);
            if (accessor.Exists()) {
                promotion_candidates_.RecordLocked(
                    object_id.tenant_id, key, accessor.GetState(), freq,
                    PromotionCandidateReason::kWatermark, ErrorCode::OK);
            }
        }
        return PromotionQueueResult::kWatermarkRejected;
    }

    // Acquire a fresh RW accessor for dedup, refcnt-pin, and task
    // record. Safe to call here because GetReplicaList has already released
    // its RO accessor.
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        VLOG(1) << "promotion_rejected key=" << key
                << " reason=not_found force=" << force;
        return PromotionQueueResult::kNotFound;
    }
    auto& metadata = accessor.Get();
    auto& state = accessor.GetState();

    // A primary Put/Upsert owns all PROCESSING replicas while the object is
    // processing. Promotion must not establish a second owner.
    if (accessor.InProcessing()) {
        promotion_candidates_.EraseLocked(object_id.tenant_id, key, state);
        VLOG(1) << "promotion_rejected key=" << key
                << " reason=primary_write_in_flight force=" << force;
        return PromotionQueueResult::kAlreadyInFlight;
    }

    // Dedup: don't queue twice if a promotion is already in flight or if a
    // MEMORY replica has appeared since GetReplicaList observed only-disk.
    if (auto* promotion_task = state.promotion_task()) {
        // A read hit an already in-flight promotion: re-mark the queued
        // entry's recency so the next heartbeat delivers it ahead of stale
        // admissions. No-op if the heartbeat already took the entry (the
        // promotion is executing) or the holder's mailbox is gone.
        local_ssd_task_dispatcher_.TouchPromotion(promotion_task->holder_id,
                                                  object_id.tenant_id, key);
        promotion_candidates_.EraseLocked(object_id.tenant_id, key, state);
        VLOG(1) << "promotion_rejected key=" << key
                << " reason=promotion_in_flight force=" << force;
        return PromotionQueueResult::kAlreadyInFlight;
    }
    if (metadata.HasReplica(&Replica::fn_is_memory_replica)) {
        promotion_candidates_.EraseLocked(object_id.tenant_id, key, state);
        return PromotionQueueResult::kMemoryReplicaPresent;
    }

    // Find the LOCAL_DISK source replica.
    Replica* source = nullptr;
    metadata.VisitReplicas(
        [this](const Replica& r) {
            return r.is_local_disk_replica() && IsReplicaReadable(r);
        },
        [&source](Replica& r) {
            if (source == nullptr) source = &r;
        });
    if (source == nullptr) {
        promotion_candidates_.EraseLocked(object_id.tenant_id, key, state);
        return PromotionQueueResult::kNoLocalDiskSource;
    }

    // Cap gate: read the cluster-wide in-flight count. Soft cap — a
    // benign TOCTOU race between this load and the emplace below can let
    // a few extra tasks slip in, but the key's lock already
    // serializes inserts on one key and the dedup gate above prevents
    // duplicate work, so the worst case is N concurrent inserters across
    // distinct keys each admitting one extra task. Atomic load is
    // relaxed because the value is purely advisory.
    if (promotion_in_flight_.load(std::memory_order_relaxed) >=
        promotion_queue_limit_) {
        MasterMetricManager::instance().inc_promotion_rejected_cap();
        if (record_candidate && !force) {
            promotion_candidates_.RecordLocked(
                object_id.tenant_id, key, state, freq,
                PromotionCandidateReason::kQueueCap, ErrorCode::OK);
        }
        return PromotionQueueResult::kQueueCapRejected;
    }

    // Pin the source replica; auto-unpins on early return if enqueue fails.
    ReplicaPin source_pin = source->Pin();
    const uint64_t object_size =
        source->get_descriptor().get_local_disk_descriptor().object_size;

    // Try to enqueue on the holder client. On failure, source_pin releases on
    // scope exit.
    auto push_result = PushPromotionQueue(object_id, *source);
    if (!push_result) {
        VLOG(1) << "promotion_push_failed key=" << key
                << " error=" << push_result.error();
        if (push_result.error() == ErrorCode::OBJECT_ALREADY_EXISTS) {
            promotion_candidates_.EraseLocked(object_id.tenant_id, key, state);
            return PromotionQueueResult::kAlreadyInFlight;
        }
        if (push_result.error() == ErrorCode::SEGMENT_NOT_FOUND ||
            push_result.error() == ErrorCode::INVALID_PARAMS) {
            promotion_candidates_.EraseLocked(object_id.tenant_id, key, state);
            return PromotionQueueResult::kNoLocalDiskSource;
        }
        if (record_candidate && !force) {
            promotion_candidates_.RecordLocked(
                object_id.tenant_id, key, state, freq,
                PromotionCandidateReason::kPushFailed, push_result.error());
        }
        return PromotionQueueResult::kPushFailed;
    }

    // Capture the holder client_id so NotifyPromotionSuccess can reject
    // calls from other clients. PushPromotionQueue already validated
    // get_local_disk_client_id() returns a value, so .value() is safe.
    const UUID holder_id = source->get_local_disk_client_id().value();

    // Record the in-flight task. alloc_id is filled in by
    // PromotionAllocStart once the new MEMORY replica is staged.
    // Propagate the execution-failure count across the candidate's
    // consumption so NotifyPromotionFailure can bound self-sustaining
    // execution-failure cycles; an absent candidate means a fresh chain (0).
    const uint32_t execution_failures =
        promotion_candidates_.ConsumeLocked(object_id.tenant_id, key, state);
    state.EmplacePromotionTask({
        .source_id = source->id(),
        .alloc_id = 0,
        .object_size = object_size,
        .start_time = std::chrono::system_clock::now(),
        .holder_id = holder_id,
        .execution_failures = execution_failures,
        .source_pin = std::move(source_pin),
    });
    promotion_in_flight_.fetch_add(1, std::memory_order_relaxed);
    MasterMetricManager::instance().inc_promotion_in_flight();
    MasterMetricManager::instance().inc_promotion_admitted();
    VLOG(1) << "promotion_queued key=" << key << " size=" << object_size;
    return PromotionQueueResult::kQueued;
}

auto MasterService::RegisterPrefetchTask(const UUID& client_id,
                                         const std::string& key,
                                         const TenantId& tenant_id)
    -> tl::expected<void, ErrorCode> {
    auto serving_guard = client_sessions_.TryAcquireServingSession(client_id);
    if (!serving_guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }
    auto& metadata = accessor.Get();

    // A primary Put/Upsert owns all PROCESSING replicas while the object is
    // processing. Prefetch promotion must not establish a second owner.
    if (accessor.InProcessing()) {
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }

    // Already resident or already in flight (either a prefetch task or a
    // promotion-on-hit task): a normal outcome for best-effort prefetch,
    // reported distinctly so the caller can skip silently instead of
    // running the promotion chain into a guaranteed failure.
    if (metadata.HasReplica(&Replica::fn_is_memory_replica) ||
        accessor.GetState().promotion_task()) {
        return tl::make_unexpected(ErrorCode::PROMOTION_ALREADY_EXISTS);
    }

    // Find a COMPLETE LOCAL_DISK source replica. A still-PROCESSING disk
    // replica (offload in flight) is not readable yet.
    Replica* source = nullptr;
    metadata.VisitReplicas(
        [this](const Replica& r) {
            return r.is_local_disk_replica() && IsReplicaReadable(r);
        },
        [&source](Replica& r) {
            if (source == nullptr) source = &r;
        });
    if (source == nullptr) {
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }

    // Holder-only gate, mirroring PromotionAllocStart: the client executing
    // the promotion must own the source LOCAL_DISK replica.
    auto holder_id = source->get_local_disk_client_id();
    if (!holder_id.has_value() || holder_id.value() != client_id) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Shared cap with promotion-on-hit (advisory TOCTOU, same as the
    // admission path's soft cap).
    if (promotion_in_flight_.load(std::memory_order_relaxed) >=
        promotion_queue_limit_) {
        return tl::make_unexpected(ErrorCode::KEYS_ULTRA_LIMIT);
    }

    // Pin the source replica, then record the in-flight task. alloc_id is
    // filled in by PromotionAllocStart once the new MEMORY replica is
    // staged. No promotion mailbox push: the prefetch caller drives the
    // execution chain directly.
    //
    // Propagate the execution-failure count across the candidate's
    // consumption, same contract as TryPushPromotionQueue: without it a
    // persistently failing hot key would cycle prefetch -> fail -> on-hit
    // retry -> re-record -> prefetch with the breaker reset to zero every
    // time a probe re-triggers.
    const uint64_t object_size =
        source->get_descriptor().get_local_disk_descriptor().object_size;
    const uint32_t execution_failures = promotion_candidates_.ConsumeLocked(
        object_id.tenant_id, object_id.user_key, accessor.GetState());
    accessor.GetState().EmplacePromotionTask({
        .source_id = source->id(),
        .alloc_id = 0,
        .object_size = object_size,
        .start_time = std::chrono::system_clock::now(),
        .holder_id = holder_id.value(),
        .execution_failures = execution_failures,
        .from_prefetch = true,
        .source_pin = source->Pin(),
    });
    promotion_in_flight_.fetch_add(1, std::memory_order_relaxed);
    MasterMetricManager::instance().inc_promotion_in_flight();
    VLOG(1) << "prefetch_task_registered key=" << object_id.user_key
            << " size=" << object_size;
    return {};
}

auto MasterService::PromotionObjectHeartbeat(const UUID& client_id)
    -> tl::expected<std::vector<PromotionTaskItem>, ErrorCode> {
    auto serving_guard = client_sessions_.TryAcquireServingSession(client_id);
    if (!serving_guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    // Return at most promotion_max_per_heartbeat_ tasks. Each task does
    // a synchronous SSD read + RDMA write on the client side; allowing
    // more than one per heartbeat risks blocking past the client-
    // liveness window and the master marking the client dead. The rest
    // stay queued in the mailbox for subsequent heartbeats. The
    // cap must live here (server side) rather than on the client so
    // leftover work isn't silently dropped.
    return local_ssd_task_dispatcher_.TakePromotions(
        client_id, promotion_max_per_heartbeat_);
}

auto MasterService::PromotionAllocStart(
    const UUID& client_id, const std::string& key, const TenantId& tenant_id,
    uint64_t size, const std::vector<std::string>& preferred_segments)
    -> tl::expected<PromotionAllocStartResponse, ErrorCode> {
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    auto serving_guard = client_sessions_.TryAcquireServingSession(client_id);
    if (!serving_guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }
    auto& metadata = accessor.Get();
    if (const auto refusal = RefusesPartedObject("promotion", key, metadata)) {
        return tl::make_unexpected(*refusal);
    }

    if (accessor.InProcessing()) {
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }

    // Verify the in-flight task still exists before allocating. The
    // reaper can sweep it between the holder's heartbeat and this
    // AllocStart call (a hung client, GC pause, or HA failover can
    // stall AllocStart past put_start_release_timeout_sec_). If we
    // allocated and AddReplicas'd anyway, the staged PROCESSING MEMORY
    // replica would have no PromotionTask pointing at it: the generic
    // PROCESSING reaper only reclaims objects marked processing (which
    // promotion never sets) and the promotion-task reaper would have
    // nothing left to reclaim, leaking the buffer until the object is
    // removed or evicted. The key's lock is held for the rest of this
    // function, so the task stays in place across the allocation step.
    auto* promotion_task = accessor.GetState().promotion_task();
    if (!promotion_task) {
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }

    // Holder-only gate (see PromotionTask::holder_id doc).
    if (promotion_task->holder_id != client_id) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Defensive size check: must match the source LOCAL_DISK
    // descriptor's object_size captured at admission. A mismatch would
    // let a buggy caller request a wrong-sized allocation — smaller
    // risks RDMA overflow, larger wastes DRAM pinned until reaper TTL.
    if (promotion_task->object_size != size) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (metadata.HasReplica(&Replica::fn_is_memory_replica)) {
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }
    if (promotion_task->alloc_id != 0) {
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }

    if (auto grown = accessor.Grow(size); !grown) {
        return tl::make_unexpected(grown.error());
    }

    // Allocate a single MEMORY replica via SegmentPool, biased to
    // the holder's mem segment when possible.
    std::vector<Replica> staged_replicas;
    // Allocation is guarded by the selected memory Segment owner. Release the
    // holder guard first so a co-located holder cannot self-deadlock and two
    // Clients cannot form a source/target lock cycle. The holder operation was
    // already admitted and its key stays locked until the staged
    // replica and task state are committed or rolled back.
    serving_guard.reset();
    ReplicaAllocationRequest request;
    request.replicas.size = size;
    request.replicas.count = 1;
    request.replicas.type = ReplicaType::MEMORY;
    request.replicas.candidate_kind = AllocationCandidateKind::NATIVE;
    if (!preferred_segments.empty()) {
        request.placement.preferred_segment_names = preferred_segments;
    }
    PlacementDiagnostics diagnostics;
    auto allocation_result = AllocateMemoryReplicas(request, &diagnostics);
    auto request_memory_eviction_if_helpful = [&]() {
        if (diagnostics.has_sufficient_active_entry_count &&
            diagnostics.has_serving_capacity_for_size) {
            need_mem_eviction_ = true;
            if (eviction_ratio_ > 0.0) {
                memory_eviction_->coordinator.NotifyMemoryAllocFailure();
            }
        }
    };
    if (!allocation_result) {
        if (allocation_result.error() == ErrorCode::NO_AVAILABLE_HANDLE) {
            request_memory_eviction_if_helpful();
        }
        return tl::make_unexpected(allocation_result.error());
    }
    staged_replicas = std::move(allocation_result.value());
    if (staged_replicas.empty()) {
        request_memory_eviction_if_helpful();
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }

    // Append the new PROCESSING MEMORY replica to the existing object's
    // metadata. Visible only after NotifyPromotionSuccess flips it COMPLETE.
    Replica::Descriptor desc;
    if (!staged_replicas[0].getDescriptorIfAvailable(desc)) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const ReplicaID new_id = staged_replicas[0].id();
    std::vector<Replica> to_add;
    to_add.push_back(std::move(staged_replicas[0]));
    metadata.AddReplicas(std::move(to_add));

    // Record the new replica's ID on the in-flight PromotionTask so
    // NotifyPromotionSuccess knows exactly which replica to commit. A
    // concurrent Put on this key may stage other PROCESSING MEMORY
    // replicas; using alloc_id avoids the "first PROCESSING memory"
    // ambiguity.
    //
    // Also reset start_time so the reaper TTL covers the active-
    // transfer phase (AllocStart -> SSD read -> RDMA write -> Notify)
    // measured from when a master-allocated buffer becomes vulnerable,
    // rather than being consumed by queue-waiting. Without the reset,
    // a backlogged task could enter active transfer with little TTL
    // remaining and the reaper could erase the staged replica by its
    // allocation id mid-RDMA-write. The queue-waiting phase
    // (alloc_id == 0) is bounded by its own original start_time window
    // during which the reaper's erase-by-allocation branch is a no-op.
    promotion_task->alloc_id = new_id;
    promotion_task->start_time = std::chrono::system_clock::now();
    if (segment_pool_.GetMemoryUsage().used_ratio() >
        eviction_high_watermark_ratio_) {
        memory_eviction_->coordinator.NotifyMemoryHighWatermark();
    }
    return PromotionAllocStartResponse{std::move(desc)};
}

auto MasterService::NotifyPromotionSuccess(const UUID& client_id,
                                           const std::string& key,
                                           const TenantId& tenant_id)
    -> tl::expected<void, ErrorCode> {
    auto retaining_guard =
        client_sessions_.TryAcquireRetainingSession(client_id);
    if (!retaining_guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }
    auto& metadata = accessor.Get();

    // Look up the in-flight task to find the exact replica we staged. A
    // concurrent Put on this key may have created other PROCESSING MEMORY
    // replicas, so we must not just "mark first PROCESSING memory
    // complete" — that would risk committing someone else's half-written
    // replica.
    auto* promotion_task = accessor.GetState().promotion_task();
    if (!promotion_task || promotion_task->alloc_id == 0) {
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }

    // Holder-only gate (see PromotionTask::holder_id doc).
    if (promotion_task->holder_id != client_id) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const bool from_prefetch = promotion_task->from_prefetch;

    bool committed = false;
    Replica* staged = metadata.GetReplicaByID(promotion_task->alloc_id);
    if (staged != nullptr && staged->is_memory_replica() &&
        staged->is_processing()) {
        std::optional<HaJournal::Reservation> batch_reservation;
        if (enable_ha_ && enable_oplog_) {
            auto reservation = ReserveBatchOpLogSlot();
            if (!reservation) {
                return tl::make_unexpected(reservation.error());
            }
            batch_reservation = std::move(reservation.value());
        }
        staged->mark_complete();
        committed = true;
        if (ha_journal_.IsActive()) {
            std::vector<Replica::Descriptor> post;
            metadata.VisitReplicas(&Replica::fn_is_completed,
                                   [&post](const Replica& replica) {
                                       post.push_back(replica.get_descriptor());
                                   });

            const auto payload =
                SerializeMetadataForOpLogFromReplicaDescriptors(metadata, post);
            if (batch_reservation) {
                auto persist_result = AppendReservedOpLogWithDurableFinalize(
                    std::move(*batch_reservation), OpType::PUT_END,
                    tenant_id.value(), key, payload, nullptr);
                if (!persist_result) {
                    LOG(WARNING)
                        << "NotifyPromotionSuccess: PUT_END persist failed "
                        << "for key=" << key
                        << ", err=" << static_cast<int>(persist_result.error());
                }
            } else {
                auto persist_result = AppendOpLogVisibleBeforeDurable(
                    OpType::PUT_END, tenant_id.value(), key, payload);
                if (!persist_result) {
                    LOG(WARNING)
                        << "NotifyPromotionSuccess: PUT_END persist failed "
                        << "for key=" << key
                        << ", err=" << static_cast<int>(persist_result.error());
                }
            }
        }
    }

    // Erase the task (automatically releasing source_pin).
    const uint64_t completed_bytes = promotion_task->object_size;
    accessor.GetState().ClearPromotionTask();
    promotion_in_flight_.fetch_sub(1, std::memory_order_relaxed);
    MasterMetricManager::instance().dec_promotion_in_flight();
    if (committed) {
        SyncCacheTotalAccounting(metadata);
        MasterMetricManager::instance().inc_promotion_completed();
        MasterMetricManager::instance().inc_promotion_completed_bytes(
            static_cast<int64_t>(completed_bytes));
    } else {
        MasterMetricManager::instance().inc_promotion_cancelled();
    }

    // Erase the per-client promotion mailbox entry (best-effort; the
    // heartbeat may have already drained it).
    local_ssd_task_dispatcher_.RemovePromotion(client_id, object_id.tenant_id,
                                               object_id.user_key);

    if (!committed) {
        return tl::make_unexpected(ErrorCode::REPLICA_IS_NOT_READY);
    }
    if (from_prefetch) {
        // Prefetch-promoted keys get the same read lease as exist/get so the
        // DRAM replica survives until the follow-up get() arrives.
        metadata.GrantReadLease(
            std::chrono::milliseconds(default_kv_lease_ttl_));
    }
    return {};
}

auto MasterService::NotifyPromotionFailure(const UUID& client_id,
                                           const std::string& key,
                                           const TenantId& tenant_id)
    -> tl::expected<void, ErrorCode> {
    auto retaining_guard =
        client_sessions_.TryAcquireRetainingSession(client_id);
    if (!retaining_guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    const auto object_id = MakeObjectIdentityForRequest(key, tenant_id);
    MetadataAccessorRW accessor(this, object_id);
    if (!accessor.Exists()) {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }
    auto& metadata = accessor.Get();

    auto* promotion_task = accessor.GetState().promotion_task();
    if (!promotion_task) {
        // No task to release. Either the reaper already swept it, or the
        // client never had a task here. Return OK to keep this RPC
        // idempotent — repeated failure notifications on the same key
        // should be safe.
        return {};
    }

    // Holder-only gate (see PromotionTask::holder_id doc).
    if (promotion_task->holder_id != client_id) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Mirror the reaper's expiry path; see DiscardExpiredProcessingReplicas
    // Part 4 for the full rationale on each step.
    if (promotion_task->alloc_id != 0) {
        const ReplicaID alloc_id = promotion_task->alloc_id;
        EraseReplicasWithCacheTotalAccounting(
            accessor, [alloc_id](const Replica& replica) {
                return replica.id() == alloc_id;
            });
    }
    // Capture the chain's execution-failure count BEFORE erasing the task
    // (the iterator is invalidated by the erase).
    const uint32_t prior_failures = promotion_task->execution_failures;
    const bool from_prefetch = promotion_task->from_prefetch;
    accessor.GetState().ClearPromotionTask();
    promotion_in_flight_.fetch_sub(1, std::memory_order_relaxed);
    MasterMetricManager::instance().dec_promotion_in_flight();
    MasterMetricManager::instance().inc_promotion_failed();

    // A transient execution failure (DRAM pressure at AllocStart, a TE write
    // flake, SSD throttling) must not silently kill the promotion: re-record
    // a retry candidate so the eviction-thread retry loop re-queues it with
    // backoff. Bounded by PromotionCandidateTracker::kMaxRetries /
    // kTtl, and the retry path erases the candidate on
    // permanent conditions (not-found, memory-present, no-local-disk-source),
    // so this cannot spin. Record the current estimate via count()
    // (read-only), NOT increment(): an executor-side failure is not demand
    // signal, and bumping the sketch here would pollute the frequency signal
    // the admission gate relies on.
    //
    // The self-sustaining cycle is additionally bounded by
    // kMaxPromotionExecutionFailures: without it, a persistently-failing key
    // (e.g. a broken SSD file that still has a LOCAL_DISK replica) would
    // re-record -> re-admit -> fail -> re-record forever, monopolizing
    // delivery slots with no read demand. Once the bound is hit we stop
    // re-recording — a genuine read can still re-admit the key (fresh chain).
    // from_prefetch tasks skip this re-record: prefetch retries are driven
    // by the client-side throttle (probe re-trigger after its backoff), not
    // by the on-hit retry pipeline. With promotion_on_hit off the sweeper
    // never runs, so a recorded candidate would leak (and pin the tenant
    // state) permanently.
    if (!from_prefetch &&
        !metadata.HasReplica(&Replica::fn_is_memory_replica) &&
        metadata.HasReplica(&Replica::fn_is_local_disk_replica)) {
        if (prior_failures >= kMaxPromotionExecutionFailures) {
            LOG(WARNING) << "promotion_execution_gave_up key="
                         << object_id.user_key
                         << " failures=" << prior_failures;
            MasterMetricManager::instance().inc_promotion_execution_gave_up();
        } else {
            const auto admission_key =
                object_id.tenant_id.MakeScopedKey(object_id.user_key);
            const uint8_t freq =
                promotion_sketch_ ? promotion_sketch_->count(admission_key) : 0;
            promotion_candidates_.RecordLocked(
                object_id.tenant_id, object_id.user_key, accessor.GetState(),
                freq, PromotionCandidateReason::kExecutionFailed, ErrorCode::OK,
                prior_failures + 1);
        }
    }

    // Clear the holder's per-client promotion mailbox entry. Same
    // best-effort cleanup pattern as NotifyPromotionSuccess — the
    // heartbeat may have already drained it.
    local_ssd_task_dispatcher_.RemovePromotion(client_id, object_id.tenant_id,
                                               object_id.user_key);

    return {};
}

void MasterService::EvictionThreadFunc() {
    VLOG(1) << "action=eviction_thread_started";

    auto& coordinator = memory_eviction_->coordinator;
    auto needs_mem_eviction = [this, &coordinator](double ratio) {
        return ratio > eviction_high_watermark_ratio_ ||
               (need_mem_eviction_.load(std::memory_order_relaxed) &&
                eviction_ratio_ > 0.0 &&
                !coordinator.IsInMemoryAllocCooldown());
    };
    auto last_discard_time = std::chrono::system_clock::now();
    AsyncSweeps async_sweeps{.all = last_discard_time,
                             .offloads = last_discard_time};
#ifdef USE_NOF
    auto next_nof_eviction_time = std::chrono::steady_clock::now();
#endif
    while (eviction_running_) {
        // RFC #4700 slice 1: eviction, tenant watermark eviction, NoF
        // eviction, expired-processing discard and promotion retry all
        // mutate business metadata, so none of them runs while a promotion
        // restore is in flight.
        if (!IsStarted()) {
            coordinator.WaitForNextCycle(/*keep_draining_memory=*/false);
            continue;
        }

        const auto now = std::chrono::system_clock::now();
        double used_ratio = segment_pool_.GetMemoryUsage().used_ratio();
        bool mem_freed = false;
        if (offload_async_) {
            // Async offload-on-evict: judged on usage less what is in flight
            // to disk, and paced by the coordinator (RunAsyncMemoryEviction).
            // Its memory goes as copies land, not in the round, so it does
            // not keep draining.
            RunAsyncEvictionTick(now, async_sweeps);
        } else if (!coordinator.IsInMemoryNoProgressBackoff() &&
                   needs_mem_eviction(used_ratio)) {
            const bool above_hwm_before =
                used_ratio > eviction_high_watermark_ratio_;
            LOG(INFO) << "[EVICT-TRIGGER] memory_ratio=" << used_ratio
                      << " high_watermark=" << eviction_high_watermark_ratio_
                      << " need_mem_eviction=" << need_mem_eviction_
                      << " eviction_ratio=" << eviction_ratio_;
            double evict_ratio_target = std::max(
                eviction_ratio_,
                used_ratio - eviction_high_watermark_ratio_ + eviction_ratio_);
            double evict_ratio_lowerbound =
                std::max(evict_ratio_target * 0.5,
                         used_ratio - eviction_high_watermark_ratio_);
            mem_freed = BatchEvict(evict_ratio_target, evict_ratio_lowerbound)
                            .freed_memory;
            const bool above_hwm_after =
                segment_pool_.GetMemoryUsage().used_ratio() >
                eviction_high_watermark_ratio_;
            coordinator.RecordMemoryRound(
                mem_freed,
                /*pace_alloc_failures=*/!above_hwm_before && !above_hwm_after);
            LOG(INFO) << "[EVICT-DONE] BatchEvict execution completed.";
            last_discard_time = now;
        } else if (now - last_discard_time > put_start_release_timeout_sec_) {
            // Try discarding expired processing keys and ongoing replication
            // tasks if we have not done this for a long time.
            DiscardExpired(now);
            last_discard_time = now;
        }

        // The namespace policy's own round, such as a tenant over its OWN
        // watermark while the pool is still under the pool-wide one, so it is
        // not gated on the pool-level condition having fired.
        RunTenantEviction();

#ifdef USE_NOF
        if (std::chrono::steady_clock::now() >= next_nof_eviction_time) {
            double nof_used_ratio = segment_pool_.GetNoFUsage().used_ratio();
            if (nof_used_ratio > nof_eviction_high_watermark_ratio_ ||
                (need_nof_eviction_ && nof_eviction_ratio_ > 0.0)) {
                double nof_evict_ratio_target = std::max(
                    nof_eviction_ratio_,
                    nof_used_ratio - nof_eviction_high_watermark_ratio_ +
                        nof_eviction_ratio_);
                double nof_evict_ratio_lowerbound = std::max(
                    nof_evict_ratio_target * 0.5,
                    nof_used_ratio - nof_eviction_high_watermark_ratio_);
                NoFBatchEvict(nof_evict_ratio_target,
                              nof_evict_ratio_lowerbound);
            }
            next_nof_eviction_time =
                std::chrono::steady_clock::now() +
                std::chrono::milliseconds(kEvictionThreadSleepMs);
        }
#endif

        if (!promotion_candidates_.Empty()) {
            RunPromotionCandidateRetry();
        }

        const bool keep_draining =
            mem_freed && segment_pool_.GetMemoryUsage().used_ratio() >
                             eviction_high_watermark_ratio_;
        coordinator.WaitForNextCycle(keep_draining);
    }

    VLOG(1) << "action=eviction_thread_stopped";
}

uint64_t MasterService::DiscardExpiredProcessingReplicas(
    const metadata::Namespace& ns,
    const std::chrono::system_clock::time_point& now) {
    std::list<DiscardedReplicas> discarded_replicas;
    uint64_t freed_memory_bytes = 0;
    const TenantId& tenant_id = ns.id();

    // Each pass below holds one candidate key at a time and resolves it again:
    // the work may have finished, or the object been torn down or replaced,
    // since the list was taken.
    const auto keys = DiscardSweepKeys(ns);

    for (const auto& key : keys) {
        MetadataAccessorRW accessor(this, ObjectIdentity{tenant_id, key},
                                    MetadataAccessorRW::AsIs{});
        if (!accessor.InProcessing()) {
            continue;
        }

        auto& metadata = accessor.Get();
        const auto* piece_write = accessor.GetPieceWrite();
        if (piece_write != nullptr &&
            !piece_write->AreTargetsValid(PieceWriteReplicas(metadata))) {
            AbortPieceWriteLocked(accessor,
                                  now + put_start_release_timeout_sec_,
                                  ErrorCode::INVALID_VERSION);
            continue;
        }
        if (!metadata.IsValid() ||
            metadata.AllReplicas(&Replica::fn_is_completed)) {
            metadata.ClearPendingSoftPinIfNoViableReplica();
            if (!metadata.IsValid()) {
                accessor.Erase();
            }
            continue;
        }

        if (piece_write != nullptr) {
            const auto ttl =
                piece_write->ReleaseAnchor() + put_start_release_timeout_sec_;
            if (piece_write->IsExpired(now, put_start_release_timeout_sec_)) {
                const route::ObjectRef object = accessor.GetRef();
                const bool had_complete_replica =
                    metadata.HasReplica(&Replica::fn_is_completed);
                auto post_descriptors = BuildRemainingReplicaDescriptors(
                    metadata, &Replica::fn_is_processing);
                const bool would_invalidate = post_descriptors.empty();
                if (had_complete_replica && ha_journal_.IsActive()) {
                    auto persist_result = AppendOpLogWithDurableFinalize(
                        would_invalidate ? OpType::REMOVE : OpType::PUT_END,
                        tenant_id.value(), key,
                        would_invalidate
                            ? std::string{}
                            : SerializeMetadataForOpLogFromReplicaDescriptors(
                                  metadata, post_descriptors),
                        [this, object, ttl](const OpLogEntry& durable_entry) {
                            FinalizeExpiredProcessingReplicasAfterDurable(
                                object, durable_entry, ttl);
                        });
                    if (!persist_result) {
                        LOG(WARNING) << "DiscardExpiredProcessingReplicas: "
                                        "OpLog persist failed for key="
                                     << key << ", err="
                                     << static_cast<int>(persist_result.error())
                                     << ", deferring discard";
                    }
                    continue;
                }
                RecordAbortedPieceWriteLocked(accessor,
                                              ErrorCode::LEASE_EXPIRED, now);
                auto replicas =
                    metadata.PopReplicas(&Replica::fn_is_processing);
                metadata.ClearPendingSoftPinIfNoViableReplica();
                if (!replicas.empty()) {
                    ReleaseLocalDiskUsage(replicas);
                    dfs_manager_.FreeReplicas(key, replicas);
                    discarded_replicas.emplace_back(std::move(replicas), ttl);
                }
                if (!metadata.IsValid()) {
                    accessor.Erase();
                } else {
                    accessor.EraseFromProcessing();
                }
            }
            continue;
        }

        // Each part is judged on when its own write started, so one part that
        // went silent is reclaimed while the parts still being written keep
        // the object as it is.
        std::unordered_set<ReplicaID> discard_ids;
        std::optional<std::chrono::system_clock::time_point> newest_ttl;
        metadata.ForEachPart([&](size_t index, const ObjectPart& part) {
            const auto* attempt = metadata.GetAttempt(index);
            if (attempt == nullptr) {
                return;
            }
            const auto ttl = attempt->started + put_start_release_timeout_sec_;
            if (ttl >= now) {
                return;
            }
            bool discarding = false;
            for (const auto& replica : part.replicas()) {
                if (!replica.is_processing()) {
                    continue;
                }
                if (std::find(attempt->replica_ids.begin(),
                              attempt->replica_ids.end(),
                              replica.id()) == attempt->replica_ids.end()) {
                    continue;
                }
                discarding = true;
                discard_ids.insert(replica.id());
            }
            if (!discarding) {
                return;
            }
            if (!newest_ttl.has_value() || *newest_ttl < ttl) {
                newest_ttl = ttl;
            }
        });
        if (!newest_ttl.has_value()) {
            continue;
        }
        const auto ttl = *newest_ttl;
        const route::ObjectRef object = accessor.GetRef();
        const bool had_complete_replica =
            metadata.HasReplica(&Replica::fn_is_completed);
        // Predict post-discard descriptors WITHOUT mutating: drop PROCESSING
        // replicas; keep COMPLETE replicas.
        auto post_descriptors = BuildRemainingReplicaDescriptors(
            metadata, [&discard_ids](const Replica& replica) {
                return discard_ids.contains(replica.id());
            });
        const bool would_invalidate = post_descriptors.empty();

        if (had_complete_replica && ha_journal_.IsActive()) {
            // The discard is applied once it is durable.
            auto persist_result = AppendOpLogWithDurableFinalize(
                would_invalidate ? OpType::REMOVE : OpType::PUT_END,
                tenant_id.value(), key,
                would_invalidate
                    ? std::string{}
                    : SerializeMetadataForOpLogFromReplicaDescriptors(
                          metadata, post_descriptors),
                [this, object, ttl](const OpLogEntry& durable_entry) {
                    FinalizeExpiredProcessingReplicasAfterDurable(
                        object, durable_entry, ttl);
                });
            if (!persist_result) {
                LOG(WARNING)
                    << "DiscardExpiredProcessingReplicas: OpLog persist "
                       "failed for key="
                    << key
                    << ", err=" << static_cast<int>(persist_result.error())
                    << ", deferring discard";
            }
            continue;
        }

        // Persist OK (or HA disabled / never published) — apply.
        auto replicas =
            metadata.PopReplicas([&discard_ids](const Replica& replica) {
                return discard_ids.contains(replica.id());
            });
        metadata.ClearPendingSoftPinIfNoViableReplica();
        if (!replicas.empty()) {
            ReleaseLocalDiskUsage(replicas);
            dfs_manager_.FreeReplicas(key, replicas);
            discarded_replicas.emplace_back(std::move(replicas), ttl);
        }
        if (!metadata.IsValid()) {
            accessor.Erase();
        }
    }

    // An object that never became whole and has had no writer for a release
    // timeout is reclaimed whole: the parts already written hold space no
    // reader can use, and no write is coming to finish it. The same safety
    // checks as eviction apply, so a lease a reader still holds, a buffer in
    // use, a hard pin, or every part being there keeps it.
    for (const auto& key : keys) {
        MetadataAccessorRW accessor(this, ObjectIdentity{tenant_id, key},
                                    MetadataAccessorRW::AsIs{});
        if (!accessor.IsPublished()) {
            continue;
        }

        auto& metadata = accessor.Get();
        const auto newest_write = metadata.GetLastPutStartTime();
        auto lease_instant = now;
        if (!newest_write.has_value() || metadata.HasEveryPart() ||
            *newest_write + put_start_release_timeout_sec_ >= now ||
            metadata.IsHardPinned() ||
            !metadata.IsLeaseExpired(lease_instant) ||
            metadata.HasReplica(&Replica::fn_is_busy)) {
            continue;
        }
        const auto deadline = *newest_write + put_start_release_timeout_sec_;
        const route::ObjectRef object = accessor.GetRef();
        if (ha_journal_.IsActive()) {
            auto persist_result = AppendOpLogWithDurableFinalize(
                OpType::REMOVE, tenant_id.value(), key, {},
                [this, object, tenant = tenant_id](const OpLogEntry&) {
                    FinalizeMetadataEraseAfterDurable(object, tenant);
                });
            if (!persist_result) {
                LOG(WARNING)
                    << "DiscardExpiredProcessingReplicas: OpLog persist failed "
                       "for the incomplete key="
                    << key
                    << ", err=" << static_cast<int>(persist_result.error())
                    << ", deferring reclaim";
            }
            continue;
        }
        // What a writer may still be streaming into goes to the quarantine; the
        // rest is released with the object.
        auto processing = metadata.PopReplicas(&Replica::fn_is_processing);
        if (!processing.empty()) {
            ReleaseLocalDiskUsage(processing);
            dfs_manager_.FreeReplicas(key, processing);
            discarded_replicas.emplace_back(std::move(processing), deadline);
        }
        accessor.Erase();
    }

    for (const auto& key : keys) {
        MetadataAccessorRW accessor(this, ObjectIdentity{tenant_id, key},
                                    MetadataAccessorRW::AsIs{});
        if (!accessor.HasReplicationTask()) {
            continue;
        }
        auto* task = accessor.GetState().replication_task();

        const auto ttl = task->start_time + put_start_release_timeout_sec_;
        if (ttl > now || task->durable_cleanup_pending) {
            continue;
        }

        auto& metadata = accessor.Get();

        const bool had_complete_replica =
            metadata.HasReplica(&Replica::fn_is_completed);
        auto& replica_ids = task->replica_ids;

        const auto target_pred = [&replica_ids](const Replica& r) {
            return std::find(replica_ids.begin(), replica_ids.end(), r.id()) !=
                   replica_ids.end();
        };
        // Predict post-discard descriptor list WITHOUT mutating: drop
        // task target replicas; keep the rest of the live COMPLETE replicas.
        auto post_descriptors =
            BuildRemainingReplicaDescriptors(metadata, target_pred);
        const bool would_invalidate = post_descriptors.empty();

        if (had_complete_replica && ha_journal_.IsActive()) {
            // The discard is applied once it is durable.
            task->durable_cleanup_pending = true;
            auto persist_result = AppendOpLogWithDurableFinalize(
                would_invalidate ? OpType::REMOVE : OpType::PUT_END,
                tenant_id.value(), key,
                would_invalidate
                    ? std::string{}
                    : SerializeMetadataForOpLogFromReplicaDescriptors(
                          metadata, post_descriptors),
                [this, source_id = task->source_id, target_ids = replica_ids,
                 dynamic_lease_id = task->dynamic_replication_lease_id,
                 dynamic_version_epoch =
                     task->dynamic_replication_version_epoch,
                 ttl](const OpLogEntry& durable_entry) {
                    FinalizeExpiredReplicationTaskAfterDurable(
                        durable_entry, source_id, target_ids, dynamic_lease_id,
                        dynamic_version_epoch, ttl);
                });
            if (!persist_result) {
                LOG(WARNING)
                    << "DiscardExpiredProcessingReplicas: OpLog persist "
                       "failed for replication task key="
                    << key
                    << ", err=" << static_cast<int>(persist_result.error())
                    << ", deferring discard";
                task->durable_cleanup_pending = false;
            }
            continue;
        }

        auto replicas =
            PopReplicasWithCacheTotalAccounting(metadata, target_pred);
        std::vector<ReplicaID> erased_replica_ids;
        erased_replica_ids.reserve(replicas.size());
        for (const auto& replica : replicas) {
            erased_replica_ids.push_back(replica.id());
        }
        const bool dynamic_task =
            task->dynamic_replication_lease_id != UUID{} ||
            task->dynamic_replication_version_epoch != 0;
        dynamic_replication_.RecordReplicaRemoval(metadata, erased_replica_ids);
        if (!replicas.empty()) {
            dfs_manager_.FreeReplicas(key, replicas);
            discarded_replicas.emplace_back(std::move(replicas), ttl);
        }
        if (dynamic_task) {
            dynamic_replication_.ClearPendingLocked(tenant_id, key,
                                                    accessor.GetState());
        }
        if (!metadata.IsValid()) {
            accessor.Erase();
        } else {
            accessor.GetState().ClearReplicationTask();
        }
    }

    for (const auto& key : keys) {
        MetadataAccessorRW accessor(this, ObjectIdentity{tenant_id, key},
                                    MetadataAccessorRW::AsIs{});
        if (!accessor.IsPublished()) {
            continue;
        }
        auto* task = accessor.GetState().offloading_task();
        // Async: a tracked copy ends by its entry's deadline, the entry with
        // it (EndExpiredOffloads). Ending the task alone here would leave
        // the entry holding its owner's room and refusing the key's next
        // copy.
        if (!task || (offload_async_ && task->token != 0)) {
            continue;
        }
        const auto ttl = task->start_time + put_start_release_timeout_sec_;
        if (ttl > now) {
            continue;
        }
        LOG(WARNING) << "Offloading task expired for key: " << key
                     << " tenant=" << tenant_id;
        accessor.GetState().ClearOffloadingTask();
    }

    for (const auto& key : keys) {
        MetadataAccessorRW accessor(this, ObjectIdentity{tenant_id, key},
                                    MetadataAccessorRW::AsIs{});
        if (!accessor.IsPublished()) {
            continue;
        }
        auto& metadata = accessor.Get();
        auto* task = accessor.GetState().promotion_task();
        if (!task) {
            continue;
        }
        const auto ttl = task->start_time + put_start_release_timeout_sec_;
        if (ttl > now) {
            continue;
        }
        if (task->alloc_id != 0) {
            const ReplicaID alloc_id = task->alloc_id;
            const uint64_t alloc_memory_bytes =
                metadata.SumReplicaBytes([alloc_id](const Replica& replica) {
                    return replica.id() == alloc_id &&
                           replica.is_memory_replica();
                });
            const size_t erased = EraseReplicasWithCacheTotalAccounting(
                accessor, [alloc_id](const Replica& replica) {
                    return replica.id() == alloc_id;
                });
            if (erased > 0) {
                freed_memory_bytes += alloc_memory_bytes;
            }
        }
        LOG(WARNING) << "Promotion task expired for key: " << key;
        accessor.GetState().ClearPromotionTask();
        promotion_in_flight_.fetch_sub(1, std::memory_order_relaxed);
        MasterMetricManager::instance().dec_promotion_in_flight();
        MasterMetricManager::instance().inc_promotion_expired();
    }

    if (!discarded_replicas.empty()) {
        std::lock_guard lock(discarded_replicas_mutex_);
        discarded_replicas_.splice(discarded_replicas_.end(),
                                   std::move(discarded_replicas));
    }
    return freed_memory_bytes;
}

uint64_t MasterService::ReleaseExpiredDiscardedReplicas(
    const std::chrono::system_clock::time_point& now) {
    uint64_t released_cnt = 0;
    std::lock_guard lock(discarded_replicas_mutex_);
    discarded_replicas_.remove_if(
        [&now, &released_cnt](const DiscardedReplicas& item) {
            const bool expired = item.isExpired(now);
            if (expired && item.memSize() > 0) {
                released_cnt++;
            }
            return expired;
        });
    return released_cnt;
}

MasterService::NamespaceEvictionResult MasterService::EvictNamespaceMemory(
    const TenantId& tenant_id, uint64_t target_bytes) {
    if (target_bytes == 0) {
        return {};
    }
    eviction::ByteGoal goal{.target_bytes = target_bytes};
    if (offload_async_) {
        // What the tenant has in flight to owners that are not stalled goes
        // once it lands, and what this run queues counts; with no pressure
        // set it never drops.
        const uint64_t in_flight =
            memory_eviction_->Survey(&tenant_id).live_bytes;
        if (in_flight >= target_bytes) {
            return {};
        }
        goal.target_bytes = target_bytes - in_flight;
        goal.count_queued = true;
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    const eviction::Report report =
        memory_eviction_->evictor.Run(tenant_id, goal);
    return {.freed_bytes = report.released_bytes,
            .evicted_objects = report.evicted_objects};
}

eviction::Evictor& MasterService::memory_evictor() {
    return memory_eviction_->evictor;
}

eviction::EvictionCoordinator& MasterService::memory_coordinator() {
    return memory_eviction_->coordinator;
}

size_t MasterService::offload_owner_room() const {
    return memory_eviction_->async.owner_room;
}

void MasterService::PublishOffloadEvictGauges() {
    MemoryEviction::PublishGauges(memory_eviction_->Survey());
}

MasterService::AsyncEvictionTick MasterService::RunAsyncMemoryEviction() {
    auto& coordinator = memory_eviction_->coordinator;
    if (coordinator.IsInMemoryNoProgressBackoff()) {
        return AsyncEvictionTick::kBackoff;
    }
    const MemoryEviction::AsyncRound round = memory_eviction_->RunAsyncRound();
    if (round.tick != AsyncEvictionTick::kIdle) {
        // A round that got nothing done backs off until a copy ends
        // (NotifyAsyncProgress) or the backoff passes. One that did paces
        // the next to idle_sleep, and the puts over the watermark meanwhile
        // do not each run one (coalesce_high_watermark).
        coordinator.RecordMemoryRound(round.made_progress,
                                      /*pace_alloc_failures=*/true);
    }
    return round.tick;
}

MasterService::AsyncEvictionTick MasterService::RunAsyncEvictionTick(
    std::chrono::system_clock::time_point now, AsyncSweeps& swept) {
    const AsyncEvictionTick tick = RunAsyncMemoryEviction();
    if (tick == AsyncEvictionTick::kRan ||
        tick == AsyncEvictionTick::kWaitForLandings) {
        swept.all = now;
        swept.offloads = now;
    } else if (now - swept.all > put_start_release_timeout_sec_) {
        DiscardExpired(now);
        swept.all = now;
        swept.offloads = now;
    } else if (now - swept.offloads >= kOffloadReapInterval) {
        // A store whose heartbeat reply was lost never reports the copies
        // it took: they hold its room, and once it stalls it gets none, so
        // every tick finds no room and runs no round to sweep them.
        std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
        EndExpiredOffloads(now);
        swept.offloads = now;
    }
    return tick;
}

void MasterService::DiscardExpired(std::chrono::system_clock::time_point now) {
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    VisitNamespaces(
        [&](const TenantId& /*tenant_id*/, metadata::Namespace& ns) {
            DiscardExpiredProcessingReplicas(ns, now);
        });
    ReleaseExpiredDiscardedReplicas(now);
    aborted_piece_writes_.Prune(now);
    EndExpiredOffloads(now);
}

void MasterService::DetachOrCancelOffload(ObjectMetadata& metadata,
                                          route::ObjectState& state,
                                          const ObjectIdentity& object_id) {
    OffloadingTask& task = *state.offloading_task();
    // Still queued everywhere: no store reads the source.
    if (task.mirror_clients.empty() ||
        local_ssd_task_dispatcher_.CancelOffloadsIfAllPending(
            task.mirror_clients, object_id.tenant_id, object_id.user_key)) {
        if (!task.mirror_clients.empty()) {
            MasterMetricManager::instance().inc_offload_cancelled(
                UuidToString(task.mirror_clients[0]));
        }
        state.ClearOffloadingTask();
        return;
    }
    if (task.token == 0) {
        // An untracked copy: as without async.
        state.ClearOffloadingTask();
        local_ssd_task_dispatcher_.RemoveOffloadFromAll(object_id.tenant_id,
                                                        object_id.user_key);
        return;
    }
    // A store took the copy and may be reading the source: the source
    // leaves the object, and the copies in flight hold it until each ends.
    const ReplicaID source_id = task.source_id;
    const uint64_t token = task.token;
    const std::vector<UUID> clients = std::move(task.mirror_clients);
    const auto expires_at = task.start_time + put_start_release_timeout_sec_;
    auto source = std::make_shared<std::vector<Replica>>(
        PopReplicasWithCacheTotalAccounting(
            metadata, [source_id](const Replica& replica) {
                return replica.id() == source_id;
            }));
    // Out of the object as any removed replica: a dynamic replica it was is
    // forgotten (BatchReplicaClear may keep the rest of the object).
    dynamic_replication_.RecordReplicaRemoval(metadata, {source_id});
    // Out of the object nothing evicts or moves the source, so its
    // ReplicaPin goes with the task.
    state.ClearOffloadingTask();
    // A copy that ended meanwhile holds nothing; with none left the source
    // goes here, under the key, as the rest of a torn-down object does.
    const auto detached = local_ssd_task_dispatcher_.DetachOffloadSource(
        clients, object_id.tenant_id, object_id.user_key, token,
        std::move(source), expires_at);
    if (detached.held_by > 0) {
        MasterMetricManager::instance().inc_offload_evict_detached();
    }
}

void MasterService::EndOffloads(
    const std::vector<LocalSsdTaskDispatcher::EndedOffload>& ended) {
    if (ended.empty()) {
        return;
    }
    for (const auto& offload : ended) {
        MetadataAccessorRW accessor(
            this, ObjectIdentity{offload.tenant_id, offload.key},
            MetadataAccessorRW::AsIs{});
        if (!accessor.IsPublished()) {
            continue;
        }
        auto* task = accessor.GetState().offloading_task();
        if (!task || task->token != offload.token) {
            continue;
        }
        // Unpins the source (its ReplicaPin) with the last copy.
        std::erase(task->mirror_clients, offload.client_id);
        if (task->mirror_clients.empty()) {
            accessor.GetState().ClearOffloadingTask();
        }
    }
    VLOG(1) << "action=end_tracked_offloads, count=" << ended.size();
    // Their owners have room again.
    memory_eviction_->coordinator.NotifyAsyncProgress();
}

size_t MasterService::EndExpiredOffloads(
    std::chrono::system_clock::time_point now) {
    if (!offload_async_) {
        return 0;
    }
    // A source detached for one goes with it.
    const auto expired = local_ssd_task_dispatcher_.ReapExpiredOffloads(now);
    if (!expired.empty()) {
        LOG(WARNING) << "action=offloads_expired_unreported, count="
                     << expired.size();
    }
    EndOffloads(expired);
    return expired.size();
}

MasterService::BatchEvictResult MasterService::BatchEvict(
    double evict_ratio_target, double evict_ratio_lowerbound,
    bool watermark_pressure, bool queue_offloads) {
    // Consume the allocation-pressure signal before this round. A new failure
    // during the round remains visible to the next iteration.
    const bool allocation_pressure =
        need_mem_eviction_.exchange(false, std::memory_order_relaxed);

    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    // Writes that expired before they finished, and replicas whose release
    // was deferred, go first, so the round judges what is left.
    const auto now = std::chrono::system_clock::now();
    uint64_t freed_expired_bytes = 0;
    VisitNamespaces(
        [&](const TenantId& /*tenant_id*/, metadata::Namespace& ns) {
            freed_expired_bytes += DiscardExpiredProcessingReplicas(ns, now);
        });
    const uint64_t released_discarded = ReleaseExpiredDiscardedReplicas(now);
    aborted_piece_writes_.Prune(now);
    const size_t expired_offloads = EndExpiredOffloads(now);
    eviction::ObjectGoal goal{.target_ratio = evict_ratio_target,
                              .min_ratio = evict_ratio_lowerbound};
    std::optional<eviction::OffloadingReclaimer::RunScope> offload_scope;
    if (offload_async_) {
        // Queued offloads count toward the goal, except when force_evict
        // may drop: under pressure the round must release memory now.
        const bool pressure = allocation_pressure || watermark_pressure;
        goal.count_queued = !(pressure && memory_eviction_->async.force_evict);
        offload_scope.emplace(memory_eviction_->offloading, pressure,
                              queue_offloads);
    }
    const eviction::Report report =
        memory_eviction_->evictor.Run(eviction::Scope::All(), goal);
    if (offload_async_) {
        offload_scope.reset();
        PublishOffloadEvictGauges();
    }
    const bool made_progress =
        report.MadeProgress() || released_discarded > 0 || expired_offloads > 0;
    const bool has_pending_async_reclaim =
        (enable_oplog_ && report.released_bytes > 0) ||
        (offload_config_.ShouldOffloadOnEvict() && report.offload_bytes > 0);
    const bool freed_memory =
        !has_pending_async_reclaim &&
        (report.released_bytes > 0 || released_discarded > 0 ||
         freed_expired_bytes > 0);
    if (allocation_pressure && !report.stopped && !made_progress &&
        report.filed > 0) {
        need_mem_eviction_.store(true, std::memory_order_relaxed);
    }

    // Counted here, not by the evictor's observers: releasing discarded
    // replicas is progress too, and only the round sees it. A round with
    // nothing filed and nothing released had nothing to succeed or fail at.
    auto& metrics = MasterMetricManager::instance();
    if (made_progress) {
        const auto objects = static_cast<int64_t>(report.evicted_objects);
        const auto bytes = static_cast<int64_t>(report.released_bytes);
        metrics.inc_eviction_success(objects, bytes);
        metrics.inc_mem_eviction_success(objects, bytes);
    } else if (report.filed > 0) {
        metrics.inc_eviction_fail();
        metrics.inc_mem_eviction_fail();
    }
    return {.freed_memory = freed_memory, .made_progress = made_progress};
}

void MasterService::NoFBatchEvict(double evict_ratio_target,
                                  double evict_ratio_lowerbound) {
    if (evict_ratio_target < evict_ratio_lowerbound) {
        LOG(ERROR) << "nof_evict_ratio_target=" << evict_ratio_target
                   << ", nof_evict_ratio_lowerbound=" << evict_ratio_lowerbound
                   << ", error=invalid_params";
        evict_ratio_lowerbound = evict_ratio_target;
    }

    auto now = std::chrono::system_clock::now();
    long evicted_count = 0;
    long object_count = 0;
    uint64_t total_freed_size = 0;
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);

    auto is_evictable_nof_replica = [](const Replica& replica) {
        return replica.is_nof_replica() && replica.is_completed() &&
               replica.get_refcnt() == 0;
    };
    auto may_evict = [&](const metadata::ObjectView& object) {
        const auto& metadata = object.metadata();
        return !weight_manager_.IsManagedGroup(metadata.group_id) &&
               !metadata.IsHardPinned() && metadata.IsLeaseExpired(now) &&
               !IsSoftPinActive(object, now) &&
               metadata.HasReplica(is_evictable_nof_replica);
    };

    // The target is a share of the whole population, so every tenant is
    // counted before any object is evicted. The walk only names the objects
    // to consider; each is checked again under its own lock below. The list
    // is rotated to a random start, so that the objects a walk reaches first
    // are not the ones every round prefers.
    std::vector<std::pair<TenantId, route::ObjectRef>> candidates;
    std::vector<std::pair<TenantId, route::ObjectRef>> deferred;
    VisitNamespaces([&](const TenantId& tenant_id, metadata::Namespace& ns) {
        DiscardExpiredProcessingReplicas(ns, now);
        for (auto object : ns.objects.ReadCursor()) {
            object_count++;
            if (may_evict(ns.View(object))) {
                const auto control = KindEvictControl(object.metadata());
                if (control != KVCacheEvictControl::PROTECT) {
                    auto& list = control == KVCacheEvictControl::DEFER
                                     ? deferred
                                     : candidates;
                    list.emplace_back(tenant_id, object.ref());
                }
            }
        }
    });
    const long ideal_evict_num =
        static_cast<long>(std::ceil(object_count * evict_ratio_target));
    const long minimum_evict_num =
        static_cast<long>(std::ceil(object_count * evict_ratio_lowerbound));
    for (auto* list : {&candidates, &deferred}) {
        if (!list->empty()) {
            std::rotate(list->begin(),
                        list->begin() + randomIndex(list->size()), list->end());
        }
    }
    const size_t normal_count = candidates.size();
    candidates.insert(candidates.end(),
                      std::make_move_iterator(deferred.begin()),
                      std::make_move_iterator(deferred.end()));

    for (size_t i = 0; i < candidates.size(); ++i) {
        const bool fallback = i >= normal_count;
        if (evicted_count >= (fallback ? minimum_evict_num : ideal_evict_num)) {
            break;
        }
        const auto& [tenant_id, object] = candidates[i];
        const std::string& key = object.key;
        MetadataAccessorRW accessor(this, tenant_id, object);
        if (!accessor.IsPublished()) {
            continue;
        }
        auto& metadata = accessor.Get();
        const auto control = KindEvictControl(metadata);
        if (!may_evict(accessor.View()) ||
            control == KVCacheEvictControl::PROTECT ||
            (control == KVCacheEvictControl::DEFER && !fallback)) {
            continue;
        }

        // HA strong consistency: persist BEFORE erasing NoF replicas.
        // Skip the key on persist failure.
        if (ha_journal_.IsActive()) {
            auto remaining = BuildRemainingReplicaDescriptors(
                metadata, is_evictable_nof_replica);
            auto reservation = ReserveBatchOpLogSlot();
            if (!reservation) {
                LOG(WARNING)
                    << "NoFBatchEvict: OpLog reservation failed "
                       "for key="
                    << key << ", err=" << static_cast<int>(reservation.error())
                    << ", skipping eviction";
                continue;
            }
            const uint64_t released_bytes =
                metadata.SumReplicaBytes(is_evictable_nof_replica);
            std::vector<ReplicaID> removed_ids;
            metadata.VisitReplicas(is_evictable_nof_replica,
                                   [&removed_ids](Replica& replica) {
                                       removed_ids.push_back(replica.id());
                                       replica.mark_removed();
                                   });
            tl::expected<uint64_t, ErrorCode> persist_result;
            if (remaining.empty()) {
                persist_result = AppendReservedOpLogWithDurableFinalize(
                    std::move(reservation.value()), OpType::REMOVE,
                    tenant_id.value(), key, {},
                    [this, removed_ids = std::move(removed_ids)](
                        const OpLogEntry& durable_entry) {
                        FinalizeRemovedReplicasAfterDurable(durable_entry,
                                                            removed_ids);
                    });
            } else {
                persist_result = AppendReservedOpLogWithDurableFinalize(
                    std::move(reservation.value()), OpType::PUT_END,
                    tenant_id.value(), key,
                    SerializeMetadataForOpLogFromReplicaDescriptors(metadata,
                                                                    remaining),
                    [this, removed_ids = std::move(removed_ids)](
                        const OpLogEntry& durable_entry) {
                        FinalizeRemovedReplicasAfterDurable(durable_entry,
                                                            removed_ids);
                    });
            }
            if (!persist_result) {
                LOG(WARNING)
                    << "NoFBatchEvict: OpLog persist failed for key=" << key
                    << ", err=" << static_cast<int>(persist_result.error())
                    << ", skipping eviction";
                continue;
            }
            total_freed_size += released_bytes;
            evicted_count++;
            continue;
        }

        // Sum per part before the replicas go: a part leaves the object with
        // the last of its replicas, so its length is gone with them.
        const uint64_t released_bytes =
            metadata.SumReplicaBytes(is_evictable_nof_replica);
        const size_t erased = metadata.EraseReplicas(is_evictable_nof_replica);
        if (erased == 0) {
            continue;
        }

        total_freed_size += released_bytes;
        evicted_count++;
        if (!metadata.IsValid()) {
            accessor.Erase();
        }
    }

    if (evicted_count > 0) {
        need_nof_eviction_ = false;
        MasterMetricManager::instance().inc_eviction_success(evicted_count,
                                                             total_freed_size);
        MasterMetricManager::instance().inc_nof_eviction_success(
            evicted_count, total_freed_size);
    } else {
        if (object_count == 0) {
            need_nof_eviction_ = false;
        }
        MasterMetricManager::instance().inc_eviction_fail();
        MasterMetricManager::instance().inc_nof_eviction_fail();
    }

    VLOG(1) << "action=evict_nof_replicas"
            << ", evicted_count=" << evicted_count
            << ", total_freed_size=" << total_freed_size;
}

bool MasterService::ProbeNoFSegment(const std::string& te_endpoint,
                                    std::string* error_reason) {
#ifndef USE_NOF
    if (error_reason) {
        *error_reason = "nof_pool_disabled";
    }
    return false;
#else
    NoFProbeFn probe_fn;
    {
        std::lock_guard<std::mutex> lock(nof_probe_fn_mutex_);
        probe_fn = nof_probe_fn_;
    }
    if (!probe_fn) {
        if (error_reason) {
            *error_reason = "probe_not_configured";
        }
        return false;
    }
    return probe_fn(
        te_endpoint,
        static_cast<uint32_t>(nof_heartbeat_probe_timeout_ms_.count()),
        error_reason);
#endif
}

bool MasterService::TryUnmountNoFSegmentByHeartbeat(
    const MountedNoFSegmentSnapshot& snapshot,
    const std::string& error_reason) {
    std::shared_lock<std::shared_mutex> snapshot_lock(master_state_mutex_);
    std::optional<RegionUnmountTxn> unmount_txn;
    {
        auto nof_segment_access = segment_pool_.AcquireWriteAccess();
        auto txn = nof_segment_access.PrepareUnmount(
            snapshot.segment_id, snapshot.client_id, RegionMedia::NOF);
        if (!txn) {
            if (txn.error() == ErrorCode::SEGMENT_NOT_FOUND ||
                txn.error() == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS) {
                std::lock_guard<std::mutex> lock(nof_heartbeat_mutex_);
                nof_heartbeat_states_.erase(snapshot.segment_id);
                VLOG(1) << "segment_id=" << snapshot.segment_id
                        << ", action=skip_nof_heartbeat_unmount"
                        << ", reason=" << toString(txn.error());
                return false;
            }
            LOG(ERROR) << "segment_id=" << snapshot.segment_id
                       << ", segment_name=" << snapshot.segment.name
                       << ", error=prepare_unmount_nof_segment_by_"
                          "heartbeat_failed"
                       << ", reason=" << txn.error();
            return false;
        }
        unmount_txn.emplace(std::move(*txn));
    }

    ClearInvalidHandlesLocked();

    {
        auto nof_segment_access = segment_pool_.AcquireWriteAccess();
        ErrorCode err = unmount_txn->Commit(nof_segment_access);
        if (err != ErrorCode::OK && err != ErrorCode::SEGMENT_NOT_FOUND) {
            LOG(ERROR) << "segment_id=" << snapshot.segment_id
                       << ", segment_name=" << snapshot.segment.name
                       << ", error=commit_unmount_nof_segment_by_"
                          "heartbeat_failed"
                       << ", reason=" << err;
            return false;
        }
    }

    {
        std::lock_guard<std::mutex> lock(nof_heartbeat_mutex_);
        nof_heartbeat_states_.erase(snapshot.segment_id);
    }
    MasterMetricManager::instance()
        .inc_nof_segments_unmounted_by_heartbeat_total();
    LOG(INFO) << "segment_id=" << snapshot.segment_id
              << ", client_id=" << snapshot.client_id
              << ", segment_name=" << snapshot.segment.name
              << ", endpoint=" << snapshot.segment.te_endpoint
              << ", action=unmount_nof_segment_by_heartbeat"
              << ", last_error_reason=" << error_reason;
    return true;
}

TimerScheduler::Duration MasterService::RunNofHeartbeatTick() {
    // RFC #4700 slice 1: heartbeat-driven NoF unmounts mutate segment
    // and replica state.
    if (!IsStarted()) {
        return std::chrono::milliseconds(kNoFHeartbeatThreadSleepMs);
    }

    auto now = std::chrono::steady_clock::now();
    auto mounted_segments =
        segment_pool_.AcquireReadAccess().SnapshotNoFRegions();

    std::vector<MountedNoFSegmentSnapshot> ok_segments;
    ok_segments.reserve(mounted_segments.size());
    for (const auto& snapshot : mounted_segments) {
        if (snapshot.status == SegmentStatus::OK) {
            ok_segments.push_back(snapshot);
        }
    }

    std::optional<MountedNoFSegmentSnapshot> probe_target;
    {
        std::lock_guard<std::mutex> lock(nof_heartbeat_mutex_);
        std::unordered_set<UUID, boost::hash<UUID>> live_segment_ids;
        live_segment_ids.reserve(ok_segments.size());

        const auto interval_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                nof_heartbeat_interval_sec_);
        for (size_t i = 0; i < ok_segments.size(); ++i) {
            const auto& snapshot = ok_segments[i];
            live_segment_ids.insert(snapshot.segment_id);
            auto [it, inserted] =
                nof_heartbeat_states_.try_emplace(snapshot.segment_id);
            auto& state = it->second;
            if (inserted) {
                int64_t spread_ms = 0;
                if (!ok_segments.empty()) {
                    spread_ms = static_cast<int64_t>((interval_ms.count() * i) /
                                                     ok_segments.size());
                }
                state.last_success_at = now;
                state.next_probe_at = now + nof_heartbeat_interval_sec_ +
                                      std::chrono::milliseconds(spread_ms);
            }
        }

        for (auto it = nof_heartbeat_states_.begin();
             it != nof_heartbeat_states_.end();) {
            if (!live_segment_ids.contains(it->first)) {
                it = nof_heartbeat_states_.erase(it);
            } else {
                ++it;
            }
        }

        if (!ok_segments.empty()) {
            nof_next_probe_index_ %= ok_segments.size();
            for (size_t offset = 0; offset < ok_segments.size(); ++offset) {
                const auto& candidate =
                    ok_segments[(nof_next_probe_index_ + offset) %
                                ok_segments.size()];
                auto state_it =
                    nof_heartbeat_states_.find(candidate.segment_id);
                if (state_it == nof_heartbeat_states_.end()) {
                    continue;
                }
                if (state_it->second.next_probe_at <= now) {
                    probe_target = candidate;
                    nof_next_probe_index_ =
                        (nof_next_probe_index_ + offset + 1) %
                        ok_segments.size();
                    break;
                }
            }
        }
    }

    if (!probe_target.has_value()) {
        return std::chrono::milliseconds(kNoFHeartbeatThreadSleepMs);
    }

    auto probe_start = std::chrono::steady_clock::now();
    std::string error_reason;
    bool probe_success =
        ProbeNoFSegment(probe_target->segment.te_endpoint, &error_reason);
    auto latency_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                          std::chrono::steady_clock::now() - probe_start)
                          .count();
    MasterMetricManager::instance().observe_nof_heartbeat_probe_latency_ms(
        latency_ms);

    if (probe_success) {
        MasterMetricManager::instance().inc_nof_heartbeat_success_total();
        auto success_time = std::chrono::steady_clock::now();
        {
            std::lock_guard<std::mutex> lock(nof_heartbeat_mutex_);
            auto it = nof_heartbeat_states_.find(probe_target->segment_id);
            if (it != nof_heartbeat_states_.end()) {
                it->second.consecutive_failures = 0;
                it->second.last_success_at = success_time;
                it->second.next_probe_at =
                    success_time + nof_heartbeat_interval_sec_;
            }
        }
        VLOG(1) << "segment_id=" << probe_target->segment_id
                << ", segment_name=" << probe_target->segment.name
                << ", endpoint=" << probe_target->segment.te_endpoint
                << ", action=nof_heartbeat_success"
                << ", latency_ms=" << latency_ms;
        return TimerScheduler::Duration::zero();
    }

    MasterMetricManager::instance().inc_nof_heartbeat_failure_total();
    if (error_reason == "completion_timeout") {
        MasterMetricManager::instance().inc_nof_heartbeat_timeout_total();
    }

    bool should_unmount = false;
    uint32_t failure_count = 0;
    auto failure_time = std::chrono::steady_clock::now();
    auto alive_timeout =
        nof_heartbeat_interval_sec_ *
        static_cast<int64_t>(nof_heartbeat_failures_threshold_);
    {
        std::lock_guard<std::mutex> lock(nof_heartbeat_mutex_);
        auto it = nof_heartbeat_states_.find(probe_target->segment_id);
        if (it != nof_heartbeat_states_.end()) {
            it->second.consecutive_failures++;
            failure_count = it->second.consecutive_failures;
            it->second.next_probe_at =
                failure_time + nof_heartbeat_interval_sec_;
            should_unmount =
                failure_time - it->second.last_success_at >= alive_timeout;
        }
    }

    LOG(WARNING) << "segment_id=" << probe_target->segment_id
                 << ", segment_name=" << probe_target->segment.name
                 << ", endpoint=" << probe_target->segment.te_endpoint
                 << ", action=nof_heartbeat_failure"
                 << ", failure_count=" << failure_count
                 << ", latency_ms=" << latency_ms
                 << ", reason=" << error_reason;

    if (should_unmount) {
        TryUnmountNoFSegmentByHeartbeat(*probe_target, error_reason);
    }
    return TimerScheduler::Duration::zero();
}

tl::expected<void, ErrorCode>
MasterService::ValidateDynamicReplicaPendingForCopyStart(
    route::ObjectState& state, const TenantId& tenant_id,
    const std::string& key, const UUID& dynamic_replication_lease_id,
    const UUID& client_id, const std::string& source_segment,
    uint64_t current_version_epoch, uint64_t dynamic_replication_version_epoch,
    const std::vector<std::string>& target_segments) {
    auto valid = dynamic_replication_.ValidateCopyStartLocked(
        state, tenant_id, key, dynamic_replication_lease_id, source_segment,
        current_version_epoch, dynamic_replication_version_epoch,
        target_segments);
    if (!valid || dynamic_replication_lease_id == UUID{}) {
        return valid;
    }
    // The pending task names this source segment; only its owner may copy.
    auto segment_access = segment_pool_.AcquireReadAccess();
    auto source_client = segment_access.Catalog().FindOwnerClientId(
        source_segment, RegionMedia::MEMORY);
    if (!source_client) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    if (*source_client != client_id) {
        return tl::make_unexpected(ErrorCode::ILLEGAL_CLIENT);
    }
    return {};
}

tl::expected<UUID, ErrorCode> MasterService::CreateCopyTask(
    const std::string& key, const TenantId& tenant_id,
    const std::vector<std::string>& targets) {
    auto normalized_tenant_result = ResolveTenantIdForWrite(tenant_id);
    if (!normalized_tenant_result) {
        return tl::make_unexpected(normalized_tenant_result.error());
    }
    const ObjectIdentity object_id{std::move(normalized_tenant_result.value()),
                                   key};
    if (targets.empty()) {
        LOG(ERROR) << "key=" << key << ", error=empty_targets";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::vector<std::tuple<std::string, UUID, ClientSessionSharedPtr>>
        serving_sources;
    {
        std::shared_lock<std::shared_mutex> snapshot_lock(master_state_mutex_);
        MetadataAccessorRO accessor(this, object_id);
        if (!accessor.Exists()) {
            VLOG(1) << "key=" << key << ", info=object_not_found";
            return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }

        const auto& metadata = accessor.Get();
        auto segment_accessor = segment_pool_.AcquireReadAccess();
        for (const auto& target : targets) {
            if (!segment_accessor.ExistsMemorySegmentName(target)) {
                LOG(ERROR) << "key=" << key << ", target_segment=" << target
                           << ", error=target_segment_not_mounted";
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            if (!segment_accessor.IsMemorySegmentAllocatable(target)) {
                LOG(ERROR) << "key=" << key << ", target_segment=" << target
                           << ", error=target_segment_not_allocatable";
                return tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
        }

        metadata.VisitReplicas(
            [](const Replica& replica) { return replica.is_readable(); },
            [&](const Replica& replica) {
                for (const auto& segment_name : replica.get_segment_names()) {
                    if (!segment_name) {
                        continue;
                    }
                    auto owner = segment_accessor.Catalog().FindOwnerClientId(
                        *segment_name, RegionMedia::MEMORY);
                    if (owner) {
                        const auto source_session = replica.getClientSession();
                        if (source_session) {
                            serving_sources.emplace_back(
                                *segment_name, *owner,
                                std::move(source_session));
                        }
                    }
                }
            });
    }
    if (serving_sources.empty()) {
        LOG(ERROR) << "key=" << key << ", error=no_valid_source_replicas";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    const auto& [selected_source_segment, select_client, source_session] =
        serving_sources[randomIndex(serving_sources.size())];
    auto serving_guard =
        client_sessions_.TryAcquireServingSession(select_client);
    if (!serving_guard || serving_guard->Session() != source_session) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    // Completion paths acquire the Client guard before the object's key.
    // Reacquire and validate in that same order after discovery.
    std::shared_lock<std::shared_mutex> snapshot_lock(master_state_mutex_);
    MetadataAccessorRO submission_metadata(this, object_id);
    if (!submission_metadata.Exists()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto& metadata = submission_metadata.Get();
    auto submission_access = segment_pool_.AcquireReadAccess();
    auto current_source_client = submission_access.Catalog().FindOwnerClientId(
        selected_source_segment, RegionMedia::MEMORY);
    if (!current_source_client || *current_source_client != select_client ||
        !metadata.HasReplica(
            [&selected_source_segment](const Replica& replica) {
                if (!replica.is_readable()) {
                    return false;
                }
                const auto names = replica.get_segment_names();
                return std::any_of(
                    names.begin(), names.end(),
                    [&selected_source_segment](const auto& name) {
                        return name && *name == selected_source_segment;
                    });
            })) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    for (const auto& target : targets) {
        if (!submission_access.IsMemorySegmentAllocatable(target)) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
    }
    return task_manager_.get_write_access()
        .submit_task_typed<TaskType::REPLICA_COPY>(
            select_client, {.tenant_id = object_id.tenant_id.value(),
                            .key = object_id.user_key,
                            .source = selected_source_segment,
                            .targets = targets});
}

tl::expected<UUID, ErrorCode> MasterService::CreateMoveTask(
    const std::string& key, const TenantId& tenant_id,
    const std::string& source, const std::string& target) {
    return CreateMoveTaskInternal(key, tenant_id, source, target, false);
}

tl::expected<UUID, ErrorCode> MasterService::CreateMoveTaskInternal(
    const std::string& key, const TenantId& tenant_id,
    const std::string& source, const std::string& target,
    bool retained_by_drain) {
    auto normalized_tenant_result = ResolveTenantIdForWrite(tenant_id);
    if (!normalized_tenant_result) {
        return tl::make_unexpected(normalized_tenant_result.error());
    }
    const ObjectIdentity object_id{std::move(normalized_tenant_result.value()),
                                   key};
    if (source == target) {
        LOG(ERROR) << "key=" << key << ", source_segment=" << source
                   << ", target_segment=" << target
                   << ", error=source_target_segments_are_same";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    bool source_exists = false;
    bool source_is_serving = false;
    UUID select_client;
    ClientSessionSharedPtr source_session;
    {
        std::shared_lock<std::shared_mutex> snapshot_lock(master_state_mutex_);
        MetadataAccessorRO accessor(this, object_id);
        if (!accessor.Exists()) {
            VLOG(1) << "key=" << key << ", info=object_not_found";
            return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }

        const auto& metadata = accessor.Get();
        auto segment_accessor = segment_pool_.AcquireReadAccess();
        if (!segment_accessor.ExistsMemorySegmentName(target)) {
            LOG(ERROR) << "key=" << key << ", target_segment=" << target
                       << ", error=target_segment_not_mounted";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (!segment_accessor.IsMemorySegmentAllocatable(target)) {
            LOG(ERROR) << "key=" << key << ", target_segment=" << target
                       << ", error=target_segment_not_allocatable";
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }

        metadata.VisitReplicas(
            [](const Replica&) { return true; },
            [this, &source, &source_exists, &source_is_serving, &source_session,
             retained_by_drain](const Replica& replica) {
                const auto names = replica.get_segment_names();
                const bool matches = std::any_of(
                    names.begin(), names.end(), [&source](const auto& name) {
                        return name && *name == source;
                    });
                if (matches) {
                    source_exists = true;
                    if ((!retained_by_drain || !source_is_serving) &&
                        IsReplicaReadable(replica)) {
                        source_is_serving = true;
                        source_session = replica.getClientSession();
                    }
                }
            });
        if (!source_exists) {
            LOG(ERROR) << "key=" << key << ", source_segment=" << source
                       << ", error=source_replica_not_found";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (!source_is_serving) {
            LOG(ERROR) << "key=" << key << ", source_segment=" << source
                       << ", error=source_segment_not_serving";
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        if (retained_by_drain && source_session) {
            // A new registration can take over the name index while existing
            // replicas still belong to earlier registrations.
            select_client = source_session->ClientId();
        } else {
            const auto owner = segment_accessor.Catalog().FindOwnerClientId(
                source, RegionMedia::MEMORY);
            if (!owner) {
                LOG(ERROR) << "key=" << key << ", segment_name=" << source
                           << ", error=client_id_not_found";
                return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            select_client = *owner;
        }
    }

    if (!source_session) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto serving_guard =
        client_sessions_.TryAcquireServingSession(select_client);
    if (!serving_guard || serving_guard->Session() != source_session) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    // Do not hold a key while acquiring the Client guard: MoveEnd
    // takes those locks in the opposite order.
    std::shared_lock<std::shared_mutex> snapshot_lock(master_state_mutex_);
    MetadataAccessorRO submission_metadata(this, object_id);
    if (!submission_metadata.Exists()) {
        return tl::make_unexpected(
            retained_by_drain ? ErrorCode::OBJECT_NOT_FOUND
                              : ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    const auto& metadata = submission_metadata.Get();
    auto submission_access = segment_pool_.AcquireReadAccess();
    std::optional<UUID> current_source_client;
    if (!retained_by_drain) {
        current_source_client = submission_access.Catalog().FindOwnerClientId(
            source, RegionMedia::MEMORY);
    }
    if ((!retained_by_drain &&
         (!current_source_client || *current_source_client != select_client)) ||
        !submission_access.IsMemorySegmentAllocatable(target) ||
        !metadata.HasReplica([this, &source, &source_session,
                              retained_by_drain](const Replica& replica) {
            if (!IsReplicaReadable(replica) ||
                (retained_by_drain &&
                 replica.getClientSession() != source_session)) {
                return false;
            }
            const auto names = replica.get_segment_names();
            return std::any_of(names.begin(), names.end(),
                               [&source](const auto& name) {
                                   return name && *name == source;
                               });
        })) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    return task_manager_.get_write_access()
        .submit_task_typed<TaskType::REPLICA_MOVE>(
            select_client,
            {.tenant_id = object_id.tenant_id.value(),
             .key = object_id.user_key,
             .source = source,
             .target = target},
            retained_by_drain);
}

tl::expected<QueryTaskResponse, ErrorCode> MasterService::QueryTask(
    const UUID& task_id) {
    const auto& task_option =
        task_manager_.get_read_access().find_task_by_id(task_id);
    if (!task_option.has_value()) {
        LOG(ERROR) << "task_id=" << task_id << ", error=task_not_found";
        return tl::make_unexpected(ErrorCode::TASK_NOT_FOUND);
    }
    return QueryTaskResponse(task_option.value());
}

tl::expected<ListTasksResponse, ErrorCode> MasterService::ListTasks(
    const TaskListRequest& request) {
    auto page = task_manager_.get_read_access().list_tasks(request);
    if (!page) {
        return tl::make_unexpected(page.error());
    }
    ListTasksResponse response;
    response.tasks.reserve(page->tasks.size());
    for (const auto& task : page->tasks) {
        response.tasks.emplace_back(task);
    }
    response.next_page_token = std::move(page->next_page_token);
    return response;
}

tl::expected<void, ErrorCode> MasterService::CancelTask(
    const UUID& task_id, const TenantId& tenant_id) {
    std::shared_lock<std::shared_mutex> lock(master_state_mutex_);
    auto result =
        task_manager_.get_write_access().cancel_task(task_id, tenant_id);
    if (result != ErrorCode::OK) {
        return tl::make_unexpected(result);
    }
    return {};
}

tl::expected<bool, ErrorCode> MasterService::IsTaskCancellationRequested(
    const UUID& client_id, const UUID& task_id) {
    return task_manager_.get_read_access().is_cancellation_requested(client_id,
                                                                     task_id);
}

tl::expected<std::vector<TaskAssignment>, ErrorCode> MasterService::FetchTasks(
    const UUID& client_id, size_t batch_size) {
    auto serving_guard = client_sessions_.TryAcquireServingSession(client_id);
    if (!serving_guard) {
        return std::vector<TaskAssignment>{};
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    const auto& tasks =
        task_manager_.get_write_access().pop_tasks(client_id, batch_size);
    std::vector<TaskAssignment> assignments;
    for (const auto& task : tasks) {
        assignments.emplace_back(task);
    }
    return assignments;
}

tl::expected<void, ErrorCode> MasterService::MarkTaskToComplete(
    const UUID& client_id, const TaskCompleteRequest& request) {
    auto retaining_guard =
        client_sessions_.TryAcquireRetainingSession(client_id);
    if (!retaining_guard) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::shared_lock<std::shared_mutex> shared_lock(master_state_mutex_);
    auto write_access = task_manager_.get_write_access();
    ErrorCode err = write_access.complete_task(
        client_id, request.id, request.status, request.message,
        request.target_allocation_failed.value_or(false));
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "task_id=" << request.id
                   << ", error=complete_task_failed";
        return tl::make_unexpected(err);
    }
    return {};
}

bool MasterService::IsDrainJobTerminal(JobStatus status) {
    return status == JobStatus::SUCCEEDED || status == JobStatus::FAILED ||
           status == JobStatus::CANCELED || status == JobStatus::TIMED_OUT;
}

bool MasterService::DrainJobStopRequested(const DrainJob& job) {
    return job.stop_reason.load(std::memory_order_relaxed) !=
           DrainStopReason::NONE;
}

tl::expected<void, ErrorCode> MasterService::ValidateDrainRequestLocked(
    const SegmentPool::WriteAccess& segment_access,
    const CreateDrainJobRequest& request) {
    if (request.segments.empty() || request.max_concurrency == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::unordered_set<std::string> unique_segments(request.segments.begin(),
                                                    request.segments.end());
    if (unique_segments.size() != request.segments.size()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    for (const auto& segment_name : request.segments) {
        if (segment_name.empty()) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (segment_access.IsDrainSourceFenced(segment_name)) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        const auto* mounted = segment_access.Catalog().FindPreferredByName(
            segment_name, RegionMedia::MEMORY);
        if (!mounted) {
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        }
        if (mounted->status != SegmentStatus::OK &&
            mounted->status != SegmentStatus::DRAINING &&
            mounted->status != SegmentStatus::DRAINED) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
    }

    for (const auto& target_segment : request.target_segments) {
        if (target_segment.empty() ||
            unique_segments.contains(target_segment)) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (!segment_access.ExistsMemorySegmentName(target_segment)) {
            return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
        }
        if (!segment_access.IsMemorySegmentAllocatable(target_segment)) {
            return tl::make_unexpected(
                ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
    }
    return {};
}

tl::expected<UUID, ErrorCode> MasterService::CreateDrainJob(
    const CreateDrainJobRequest& request) {
    return CreateTimedDrainJob(request, 0);
}

tl::expected<UUID, ErrorCode> MasterService::CreateTimedDrainJob(
    const CreateDrainJobRequest& request, uint64_t timeout_ms) {
    std::lock_guard<std::mutex> lock(job_mutex_);
    const auto now = std::chrono::steady_clock::now();
    const auto max_timeout =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::time_point::max() - now)
            .count();
    if (timeout_ms > static_cast<uint64_t>(max_timeout)) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::optional<std::chrono::steady_clock::time_point> deadline;
    if (timeout_ms != 0) {
        deadline =
            now + std::chrono::milliseconds(static_cast<int64_t>(timeout_ms));
    }
    {
        auto segment_access = segment_pool_.AcquireWriteAccess();
        auto valid = ValidateDrainRequestLocked(segment_access, request);
        if (!valid.has_value()) {
            return tl::make_unexpected(valid.error());
        }

        for (const auto& segment_name : request.segments) {
            segment_access.FenceDrainSource(segment_name);
        }
    }

    auto job = std::make_shared<DrainJob>();
    do {
        job->id = generate_uuid();
    } while (drain_jobs_.contains(job->id));
    job->request = request;
    job->deadline = deadline;
    job->created_at = std::chrono::system_clock::now();
    job->last_updated_at = job->created_at;
    job->status = JobStatus::CREATED;
    job->message = "Drain job created";
    drain_jobs_.emplace(job->id, job);
    if (deadline) {
        drain_job_deadlines_.Schedule(job, *deadline);
    }
    return job->id;
}

tl::expected<QueryJobResponse, ErrorCode> MasterService::QueryDrainJob(
    const UUID& job_id) {
    std::shared_ptr<DrainJob> job;
    {
        std::lock_guard<std::mutex> lock(job_mutex_);
        auto it = drain_jobs_.find(job_id);
        if (it == drain_jobs_.end()) {
            return tl::make_unexpected(ErrorCode::JOB_NOT_FOUND);
        }
        job = it->second;
    }

    std::lock_guard<std::mutex> job_lock(job->mutex);
    return job->ToResponse();
}

QueryJobResponse MasterService::DrainJob::ToResponse() const {
    QueryJobResponse response;
    response.id = id;
    response.type = type;
    response.status = status;
    response.created_at_ms_epoch = static_cast<int64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            created_at.time_since_epoch())
            .count());
    response.last_updated_at_ms_epoch = static_cast<int64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            last_updated_at.time_since_epoch())
            .count());
    response.segments = request.segments;
    response.succeeded_units = succeeded_units;
    response.failed_units = failed_units;
    response.blocked_units = plan ? plan->blocked_units : 0;
    response.active_units = static_cast<uint64_t>(active_tasks.size());
    response.migrated_bytes = migrated_bytes;
    response.message = message;
    return response;
}

tl::expected<ListDrainJobsResponse, ErrorCode> MasterService::ListDrainJobs(
    const DrainJobListRequest& request) {
    constexpr std::string_view prefix = "drain-v1:";
    UUID after{};
    if (request.limit == 0 || request.limit > 1000 ||
        (request.status && (*request.status < JobStatus::CREATED ||
                            *request.status > JobStatus::TIMED_OUT)) ||
        (request.segment && request.segment->empty())) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!request.page_token.empty()) {
        const auto token = std::string_view(request.page_token);
        if (!token.starts_with(prefix) ||
            !StringToUuid(std::string(token.substr(prefix.size())), after) ||
            token.substr(prefix.size()) != UuidToString(after)) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }

    ListDrainJobsResponse response;
    std::lock_guard<std::mutex> lock(job_mutex_);
    auto it = request.page_token.empty() ? drain_jobs_.begin()
                                         : drain_jobs_.upper_bound(after);
    for (; it != drain_jobs_.end(); ++it) {
        const auto& job = *it->second;
        std::lock_guard<std::mutex> job_lock(job.mutex);
        const auto& segments = job.request.segments;
        if ((request.status && job.status != *request.status) ||
            (request.segment &&
             std::find(segments.begin(), segments.end(), *request.segment) ==
                 segments.end())) {
            continue;
        }
        if (response.jobs.size() == request.limit) {
            response.next_page_token =
                std::string(prefix) + UuidToString(response.jobs.back().id);
            break;
        }
        response.jobs.push_back(job.ToResponse());
    }
    return response;
}

tl::expected<void, ErrorCode> MasterService::CancelDrainJob(
    const UUID& job_id) {
    std::shared_ptr<DrainJob> job;
    {
        std::lock_guard<std::mutex> lock(job_mutex_);
        auto it = drain_jobs_.find(job_id);
        if (it == drain_jobs_.end()) {
            return tl::make_unexpected(ErrorCode::JOB_NOT_FOUND);
        }
        job = it->second;
    }

    // The first stop request wins. If the deadline has already passed, retain
    // the timeout reason even if its scheduler callback has not run yet.
    auto expected = DrainStopReason::NONE;
    if (job->deadline && std::chrono::steady_clock::now() >= *job->deadline) {
        job->stop_reason.compare_exchange_strong(
            expected, DrainStopReason::TIMEOUT, std::memory_order_relaxed);
    }
    expected = DrainStopReason::NONE;
    job->stop_reason.compare_exchange_strong(expected, DrainStopReason::USER,
                                             std::memory_order_relaxed);
    std::lock_guard<std::mutex> job_lock(job->mutex);
    if (job->status == JobStatus::SUCCEEDED ||
        job->status == JobStatus::FAILED ||
        job->status == JobStatus::TIMED_OUT) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (job->status == JobStatus::CANCELED) {
        return {};
    }

    ProcessDrainJobStop(*job);
    return {};
}

void MasterService::ProcessDrainJobStop(DrainJob& job) {
    if (IsDrainJobTerminal(job.status) || !DrainJobStopRequested(job)) {
        return;
    }
    if (job.status != JobStatus::CANCELING) {
        job.status = JobStatus::CANCELING;
        job.plan.reset();
        job.last_updated_at = std::chrono::system_clock::now();
        job.message = job.stop_reason.load(std::memory_order_relaxed) ==
                              DrainStopReason::TIMEOUT
                          ? "Drain job deadline exceeded; canceling tasks"
                          : "Drain job cancellation requested";
    }
    RequestDrainTaskCancellation(job);
    RefreshDrainJobTasks(job);
    FinishDrainJobCancellation(job);
}

bool MasterService::ApplyDrainJobTimeout(DrainJob& job) {
    auto expected = DrainStopReason::NONE;
    job.stop_reason.compare_exchange_strong(expected, DrainStopReason::TIMEOUT,
                                            std::memory_order_relaxed);
    if (job.stop_reason.load(std::memory_order_relaxed) !=
        DrainStopReason::TIMEOUT) {
        return false;
    }

    // Never block the deadline scheduler on a long planning walk. The stop
    // flag makes that walk exit; retry until the job can be processed.
    bool retry = true;
    if (IsStarted()) {
        std::unique_lock<std::mutex> lock(job.mutex, std::try_to_lock);
        if (lock) {
            ProcessDrainJobStop(job);
            retry = !IsDrainJobTerminal(job.status);
        }
    }
    return retry;
}

void MasterService::HandleDrainJobTimeout(
    const std::weak_ptr<DrainJob>& weak_job) {
    auto job = weak_job.lock();
    if (!job || !IsStarted()) {
        return;
    }
    if (ApplyDrainJobTimeout(*job) && IsStarted()) {
        drain_job_deadlines_.Schedule(
            weak_job, std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(kJobDispatchThreadSleepMs));
    }
}

void MasterService::RequestDrainTaskCancellation(DrainJob& job) {
    auto write_access = task_manager_.get_write_access();
    for (const auto& [task_id, active_task] : job.active_tasks) {
        const auto result =
            write_access.cancel_task(task_id, active_task.candidate.tenant_id);
        // A task may finish between scheduling and cancellation. Its result
        // is accounted for by RefreshDrainJobTasks.
        if (result != ErrorCode::OK &&
            result != ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS) {
            LOG(ERROR) << "Failed to cancel drain task " << task_id << ": "
                       << result;
        }
    }
}

void MasterService::FinishDrainJobCancellation(DrainJob& job) {
    if (!job.active_tasks.empty()) {
        return;
    }

    const bool timed_out = job.stop_reason.load(std::memory_order_relaxed) ==
                           DrainStopReason::TIMEOUT;
    auto segments = segment_pool_.AcquireWriteAccess();
    for (const auto& name : job.request.segments) {
        // Timed-out sources keep their status so a new job can resume.
        if (!timed_out) {
            segments.SetDrainSourceStatus(name, SegmentStatus::OK);
        }
        segments.ReleaseDrainSourceFence(name);
    }
    job.status = timed_out ? JobStatus::TIMED_OUT : JobStatus::CANCELED;
    job.last_updated_at = std::chrono::system_clock::now();
    job.message = timed_out ? "Drain job timed out" : "Drain job canceled";
}

std::optional<std::string> MasterService::SelectDrainTargetForKey(
    const std::vector<std::string>& existing_segments, size_t object_size,
    const std::string& source_segment, const CreateDrainJobRequest& request,
    const std::unordered_set<std::string>* failed_targets) {
    auto segment_access = segment_pool_.AcquireReadAccess();
    std::vector<std::string> candidate_segments = request.target_segments;
    if (candidate_segments.empty()) {
        for (const auto& mounted : segment_access.Catalog().Regions()) {
            if (IsMemoryRegionKind(mounted.kind) &&
                mounted.status == SegmentStatus::OK) {
                candidate_segments.push_back(mounted.segment.name);
            }
        }
    }

    double best_util = std::numeric_limits<double>::max();
    std::optional<std::string> best_target;
    for (const auto& candidate : candidate_segments) {
        if (failed_targets && failed_targets->contains(candidate)) {
            continue;
        }
        if (std::find(request.segments.begin(), request.segments.end(),
                      candidate) != request.segments.end()) {
            continue;
        }
        if (std::find(existing_segments.begin(), existing_segments.end(),
                      candidate) != existing_segments.end()) {
            continue;
        }
        if (!segment_access.IsMemorySegmentAllocatable(candidate) ||
            !segment_access.CanCopyWithinFabric(source_segment, candidate)) {
            continue;
        }
        size_t used = 0, capacity = 0;
        if (segment_access.QueryMemorySegmentUsage(candidate, used, capacity) !=
                ErrorCode::OK ||
            capacity == 0 || used > capacity || object_size > capacity - used) {
            continue;
        }
        const double util =
            static_cast<double>(used) / static_cast<double>(capacity);
        if (util < best_util) {
            best_util = util;
            best_target = candidate;
        }
    }
    return best_target;
}

void MasterService::RefreshDrainJobTasks(DrainJob& job) {
    struct FinishedTask {
        UUID id;
        TaskStatus status;
        bool target_allocation_failed;
    };
    std::vector<FinishedTask> finished_tasks;
    {
        auto read_access = task_manager_.get_read_access();
        for (const auto& [task_id, _] : job.active_tasks) {
            bool target_allocation_failed = false;
            const auto status = read_access.find_task_status_by_id(
                task_id, &target_allocation_failed);
            if (!status) {
                // Drain tasks are retained until observed. A missing task
                // gives no evidence that its worker has stopped.
                LOG(ERROR) << "Drain task disappeared: " << task_id;
            } else if (is_finished_status(*status)) {
                finished_tasks.push_back(
                    {task_id, *status, target_allocation_failed});
            }
        }
    }
    std::vector<UUID> finished_task_ids;
    finished_task_ids.reserve(finished_tasks.size());

    for (const auto& [task_id, status, target_allocation_failed] :
         finished_tasks) {
        auto& active_task = job.active_tasks.at(task_id);
        auto& candidate = active_task.candidate;
        if (status != TaskStatus::SUCCESS) {
            // A failed revoke can leave an allocation and a replication task
            // behind. The worker has stopped, but wait for its cleanup before
            // retrying the unit or restoring the source segment.
            std::shared_lock<std::shared_mutex> lock(master_state_mutex_);
            MetadataAccessorRO accessor(this, candidate.tenant_id,
                                        candidate.object.key);
            if (accessor.IsPublished() &&
                accessor.GetState().replication_task()) {
                continue;
            }
        }

        finished_task_ids.push_back(task_id);
        if (status == TaskStatus::SUCCESS) {
            job.succeeded_units++;
            job.migrated_bytes += active_task.bytes;
        }
        if (target_allocation_failed && job.plan &&
            !DrainJobStopRequested(job)) {
            if (!candidate.failed_targets) {
                candidate.failed_targets =
                    std::make_unique<std::unordered_set<std::string>>();
            }
            candidate.failed_targets->insert(std::move(active_task.target));
            job.plan->ready.push_back(std::move(candidate));
            continue;
        }
        const bool failed =
            (status == TaskStatus::FAILED && !target_allocation_failed) ||
            (status == TaskStatus::CANCELED && !DrainJobStopRequested(job));
        if (failed && RecordDrainFailure(job, candidate)) {
            job.plan->ready.push_back(std::move(candidate));
        } else if (job.plan) {
            --job.plan->sources[candidate.source_index].outstanding;
        }
    }

    if (!finished_task_ids.empty()) {
        auto write_access = task_manager_.get_write_access();
        for (const auto& task_id : finished_task_ids) {
            write_access.release_drain_task(task_id);
            job.active_tasks.erase(task_id);
        }
    }
}

bool MasterService::RecordDrainFailure(DrainJob& job,
                                       DrainCandidate& candidate) {
    ++job.failed_units;
    if (!job.plan) {
        return false;
    }
    if (++candidate.failed_attempts < kMaxDrainUnitRetries) {
        return true;
    }
    auto& source = job.plan->sources[candidate.source_index];
    source.exhausted_attempts.insert_or_assign(
        candidate.tenant_id.MakeScopedKey(candidate.object.key),
        candidate.object.generation);
    return false;
}

void MasterService::DelayDrainCandidate(DrainPlan& plan,
                                        DrainCandidate candidate,
                                        bool blocked) {
    candidate.retry_at = std::chrono::steady_clock::now() +
                         std::chrono::milliseconds(kJobDispatchThreadSleepMs);
    candidate.blocked = blocked;
    plan.blocked_units += blocked;
    plan.delayed.push_back(std::move(candidate));
}

tl::expected<MasterService::DrainMove, ErrorCode> MasterService::PlanDrainMove(
    DrainCandidate& candidate, const CreateDrainJobRequest& request) {
    const auto& source = request.segments[candidate.source_index];
    std::shared_lock<std::shared_mutex> lock(master_state_mutex_);
    MetadataAccessorRO accessor(this, candidate.tenant_id,
                                candidate.object.key);
    if (!accessor.IsPublished()) {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    const auto& metadata = accessor.Get();
    const auto segments = metadata.GetReplicaSegmentNames();
    if (std::find(segments.begin(), segments.end(), source) == segments.end()) {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }
    if (candidate.object.generation != accessor.Generation()) {
        candidate.object.generation = accessor.Generation();
        candidate.failed_attempts = 0;
        candidate.failed_targets.reset();
    }

    const auto& state = accessor.GetState();
    const bool can_move_with_read_lease =
        !enable_ha_ && metadata.AllReplicas(&Replica::fn_is_memory_replica);
    if ((!can_move_with_read_lease && !metadata.IsLeaseExpired()) ||
        !metadata.AllReplicas(&Replica::fn_is_completed) ||
        metadata.HasWriteInFlight() || state.replication_task() ||
        state.offloading_task()) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    const bool source_is_serving =
        metadata.HasReplica([this, &source](const Replica& replica) {
            if (!IsReplicaReadable(replica) || replica.is_busy()) {
                return false;
            }
            const auto names = replica.get_segment_names();
            return std::find(names.begin(), names.end(), source) != names.end();
        });
    if (!source_is_serving) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    const size_t object_size = metadata.TotalLength();
    auto target = SelectDrainTargetForKey(
        segments, object_size, source, request, candidate.failed_targets.get());
    if (!target) {
        // The delayed queue gives targets time to recover before retrying.
        candidate.failed_targets.reset();
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    return DrainMove{std::move(*target), object_size};
}

void MasterService::ScheduleDrainJobTasks(DrainJob& job) {
    if (DrainJobStopRequested(job) ||
        job.active_tasks.size() >= job.request.max_concurrency) {
        return;
    }
    auto& plan = *job.plan;
    const auto now = std::chrono::steady_clock::now();
    size_t slots = job.request.max_concurrency - job.active_tasks.size();
    while (slots != 0 && !DrainJobStopRequested(job)) {
        if (plan.ready.empty() &&
            (plan.delayed.empty() || plan.delayed.front().retry_at > now)) {
            break;
        }
        auto& queue = plan.ready.empty() ? plan.delayed : plan.ready;
        auto candidate = std::move(queue.front());
        queue.pop_front();
        plan.blocked_units -= candidate.blocked;
        candidate.blocked = false;

        auto& source = plan.sources[candidate.source_index];
        auto move = PlanDrainMove(candidate, job.request);
        if (!move) {
            if (move.error() == ErrorCode::OBJECT_NOT_FOUND) {
                --source.outstanding;
            } else {
                DelayDrainCandidate(plan, std::move(candidate), true);
            }
            continue;
        }
        if (DrainJobStopRequested(job)) {
            return;
        }

        const auto& source_segment =
            job.request.segments[candidate.source_index];
        --slots;
        auto task_id =
            CreateMoveTaskInternal(candidate.object.key, candidate.tenant_id,
                                   source_segment, move->target, true);
        if (task_id) {
            job.active_tasks.emplace(
                *task_id, ActiveDrainTask{std::move(candidate), move->bytes,
                                          std::move(move->target)});
            continue;
        }

        const auto error = task_id.error();
        if (error == ErrorCode::OBJECT_NOT_FOUND) {
            // The key changed after planning. Revalidate it on the ready queue.
            plan.ready.push_back(std::move(candidate));
            continue;
        }
        const bool blocked =
            error == ErrorCode::NO_AVAILABLE_HANDLE ||
            error == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS ||
            error == ErrorCode::OBJECT_HAS_REPLICATION_TASK;
        if (blocked || RecordDrainFailure(job, candidate)) {
            DelayDrainCandidate(plan, std::move(candidate), blocked);
        } else {
            --source.outstanding;
        }
    }

    job.status = JobStatus::RUNNING;
    job.last_updated_at = std::chrono::system_clock::now();
    job.message = "Drain job running";
}

std::vector<bool> MasterService::ScanDrainSources(
    DrainJob& job, const std::vector<size_t>& source_indices) {
    auto& plan = *job.plan;
    std::unordered_map<std::string_view, size_t> sources_by_name;
    sources_by_name.reserve(source_indices.size());
    for (size_t index : source_indices) {
        sources_by_name.emplace(job.request.segments[index], index);
    }
    std::vector<bool> has_exhausted(plan.sources.size(), false);

    std::shared_lock<std::shared_mutex> lock(master_state_mutex_);
    // Include first writes whose namespace has no published objects yet.
    namespaces_.Visit([&](const TenantId& tenant_id, metadata::Namespace& ns) {
        if (DrainJobStopRequested(job)) {
            return;
        }
        for (auto object : ns.objects.ReadCursor()) {
            if (DrainJobStopRequested(job)) {
                return;
            }
            const auto names = object.metadata().GetReplicaSegmentNames();
            for (auto it = names.begin(); it != names.end(); ++it) {
                const auto match = sources_by_name.find(*it);
                if (match == sources_by_name.end() ||
                    std::find(names.begin(), it, *it) != it) {
                    continue;
                }

                const auto index = match->second;
                auto& source = plan.sources[index];
                if (!source.exhausted_attempts.empty()) {
                    const auto failed = source.exhausted_attempts.find(
                        tenant_id.MakeScopedKey(object.key()));
                    if (failed != source.exhausted_attempts.end()) {
                        if (failed->second == object.generation()) {
                            has_exhausted[index] = true;
                            continue;
                        }
                        source.exhausted_attempts.erase(failed);
                    }
                }
                plan.ready.push_back({tenant_id, object.ref(), index});
                ++source.outstanding;
            }
        }
    });
    return has_exhausted;
}

bool MasterService::MaybeCompleteDrainJob(DrainJob& job) {
    if (DrainJobStopRequested(job)) {
        return false;
    }
    if (!job.plan) {
        job.status = JobStatus::PLANNING;
        job.plan.emplace();
        job.plan->sources.resize(job.request.segments.size());
    }

    auto& plan = *job.plan;
    const auto needs_scan = [](const DrainSourceProgress& source) {
        return source.outstanding == 0 &&
               (source.state == DrainSourceState::kPendingScan ||
                source.state == DrainSourceState::kAwaitingReclamation);
    };
    if (std::none_of(plan.sources.begin(), plan.sources.end(), needs_scan)) {
        return false;
    }

    const auto now = std::chrono::steady_clock::now();
    std::vector<size_t> sources_to_scan;
    bool all_idle = true;
    {
        auto segments = segment_pool_.AcquireReadAccess();
        for (size_t i = 0; i < plan.sources.size(); ++i) {
            const auto& source = plan.sources[i];
            all_idle &= source.outstanding == 0;
            if (needs_scan(source) &&
                (source.state == DrainSourceState::kPendingScan ||
                 source.verify_after <= now ||
                 !segments.HasAllocatedMemory(job.request.segments[i]))) {
                sources_to_scan.push_back(i);
            }
        }
    }
    if (sources_to_scan.empty()) {
        return false;
    }
    if (all_idle) {
        // Recheck exhausted objects in the walk that can finish the job.
        for (size_t i = 0; i < plan.sources.size(); ++i) {
            if (plan.sources[i].state == DrainSourceState::kExhausted) {
                sources_to_scan.push_back(i);
            }
        }
    }

    const auto has_exhausted = ScanDrainSources(job, sources_to_scan);
    if (DrainJobStopRequested(job)) {
        return false;
    }

    bool all_drained;
    {
        auto segments = segment_pool_.AcquireWriteAccess();
        const auto verify_after =
            std::chrono::steady_clock::now() + kDrainSourceVerificationInterval;
        for (size_t index : sources_to_scan) {
            auto& source = plan.sources[index];
            const auto& name = job.request.segments[index];
            if (source.outstanding != 0) {
                source.state = DrainSourceState::kPendingScan;
            } else if (has_exhausted[index]) {
                source.state = DrainSourceState::kExhausted;
            } else if (segments.HasAllocatedMemory(name)) {
                source.state = DrainSourceState::kAwaitingReclamation;
                source.verify_after = verify_after;
            } else {
                segments.SetDrainSourceStatus(name, SegmentStatus::DRAINED);
                source.state = DrainSourceState::kDrained;
                source.exhausted_attempts.clear();
            }
        }
        if (DrainJobStopRequested(job) ||
            std::any_of(plan.sources.begin(), plan.sources.end(),
                        [](const DrainSourceProgress& source) {
                            return source.state != DrainSourceState::kDrained &&
                                   source.state != DrainSourceState::kExhausted;
                        })) {
            return false;
        }

        all_drained =
            std::all_of(plan.sources.begin(), plan.sources.end(),
                        [](const DrainSourceProgress& source) {
                            return source.state == DrainSourceState::kDrained;
                        });
        for (const auto& name : job.request.segments) {
            if (!all_drained) {
                segments.SetDrainSourceStatus(name, SegmentStatus::OK);
            }
            segments.ReleaseDrainSourceFence(name);
        }
        job.status = all_drained ? JobStatus::SUCCEEDED : JobStatus::FAILED;
    }
    job.plan.reset();
    job.last_updated_at = std::chrono::system_clock::now();
    job.message = all_drained ? "Drain job finished successfully"
                              : "Drain job failed: unrecoverable units remain";
    return true;
}

void MasterService::ProcessDrainJobs() {
    std::vector<std::shared_ptr<DrainJob>> jobs;
    {
        std::lock_guard<std::mutex> lock(job_mutex_);
        jobs.reserve(drain_jobs_.size());
        for (const auto& [_, job] : drain_jobs_) {
            jobs.push_back(job);
        }
    }

    bool swept_discarded_replicas = false;
    for (const auto& job : jobs) {
        std::lock_guard<std::mutex> job_lock(job->mutex);
        if (IsDrainJobTerminal(job->status)) {
            continue;
        }
        if (!swept_discarded_replicas) {
            std::shared_lock<std::shared_mutex> snapshot_lock(
                master_state_mutex_);
            ReleaseExpiredDiscardedReplicas(std::chrono::system_clock::now());
            swept_discarded_replicas = true;
        }
        if (DrainJobStopRequested(*job)) {
            ProcessDrainJobStop(*job);
            continue;
        }
        RefreshDrainJobTasks(*job);
        if (MaybeCompleteDrainJob(*job)) {
            continue;
        }
        ScheduleDrainJobTasks(*job);
    }
}

void MasterService::RunJobDispatchTick() {
    if (!IsStarted()) {
        return;
    }

    ProcessDrainJobs();
}

KvEventConfig MasterService::BuildKvEventConfig(
    const MasterServiceConfig& config) {
    KvEventConfig kv_config;
    kv_config.enabled = config.enable_kv_events;
    kv_config.bind_endpoint = config.kv_events_bind_endpoint;
    kv_config.model_name = config.kv_events_model_name;
    kv_config.backend_id = config.kv_events_backend_id;
    kv_config.tenant_id = config.kv_events_tenant_id;
    kv_config.additional_salt = config.kv_events_additional_salt;
    kv_config.lora_name = config.kv_events_lora_name;
    kv_config.block_size = config.kv_events_block_size;
    kv_config.dp_rank = config.kv_events_dp_rank;
    kv_config.emit_legacy_compat_fields = config.kv_events_emit_legacy_compat;
    kv_config.emit_object_key = config.kv_events_emit_object_key;
    kv_config.queue_capacity = config.kv_events_queue_capacity;
    return kv_config;
}

bool MasterService::KvEventsEnabled() const {
    return kv_event_publisher_.enabled();
}
KvEventPublisher::Stats MasterService::GetKvEventStats() const {
    return kv_event_publisher_.GetStats();
}

void MasterService::setHttpMetadataServer(HttpMetadataServer* server) {
    http_metadata_server_ = server;
    if (server) {
        LOG(INFO) << "HTTP metadata cleanup on client timeout: enabled "
                     "(co-located metadata server)";
    }
}

void MasterService::setHttpMetadataRemoteUrl(
    const std::string& metadata_connstring) {
    // The HTTP client is built without TLS, so only plain http:// metadata
    // servers support remote cleanup.
    if (metadata_connstring.rfind("http://", 0) != 0) {
        LOG(WARNING) << "enable_metadata_cleanup_on_timeout is set but the "
                        "configured metadata server '"
                     << metadata_connstring
                     << "' is not an http:// endpoint; remote cleanup "
                        "currently supports only plain HTTP. Metadata cleanup "
                        "on timeout disabled.";
        return;
    }
    std::lock_guard<std::mutex> lock(lifecycle_control_mutex_);
    http_metadata_remote_url_ = metadata_connstring;
    LOG(INFO) << "HTTP metadata cleanup on client timeout: enabled "
                 "(remote metadata server "
              << metadata_connstring << ")";
}

void MasterService::StopHttpMetadataCleanupLocked() {
    if (http_metadata_cleanup_thread_.joinable()) {
        http_metadata_cleanup_thread_.join();
    }
}

void MasterService::cleanupHttpMetadata(const std::string& segment_name) {
    // Co-located: remove in-process, safe to run inline (no network I/O).
    if (http_metadata_server_) {
        const std::string ram_key =
            http_metadata_prefix_ + "ram/" + segment_name;
        const std::string rpc_key =
            http_metadata_prefix_ + "rpc_meta/" + segment_name;
        bool ram_removed = http_metadata_server_->removeKey(ram_key);
        bool rpc_removed = http_metadata_server_->removeKey(rpc_key);
        LOG(INFO) << "Cleaned up HTTP metadata for segment: " << segment_name
                  << ", ram_key_removed=" << ram_removed
                  << ", rpc_key_removed=" << rpc_removed;
        return;
    }

    // Separately-deployed: enqueue for async cleanup so a slow/unreachable
    // server never blocks the client monitor thread.
    if (!http_metadata_remote_url_.empty()) {
        {
            std::lock_guard<std::mutex> lk(http_metadata_cleanup_mutex_);
            // A stopped worker never drains the queue, and a late DELETE
            // could land after the lease is released.
            if (!http_metadata_cleanup_running_) {
                return;
            }
            http_metadata_cleanup_queue_.push_back(segment_name);
        }
        http_metadata_cleanup_cv_.notify_one();
        return;
    }

    // Neither configured: cleanup is disabled, nothing to do.
}

bool MasterService::removeRemoteHttpMetadataKey(const std::string& key) const {
    // Matches the timeout the Transfer Engine HTTP metadata plugin used.
    constexpr std::chrono::milliseconds kTimeout{3000};
    auto result = httpDelete(
        http_metadata_remote_url_ + "?key=" + code_utils::url_encode(key),
        kTimeout);
    if (!result) {
        LOG(WARNING) << "Remote HTTP metadata cleanup failed for key: " << key
                     << ": " << result.error();
        return false;
    }
    return true;
}

void MasterService::HttpMetadataCleanupThreadFunc() {
    LOG(INFO) << "HTTP metadata cleanup worker started";
    while (http_metadata_cleanup_running_) {
        std::vector<std::string> batch;
        {
            std::unique_lock<std::mutex> lk(http_metadata_cleanup_mutex_);
            http_metadata_cleanup_cv_.wait(lk, [&] {
                return !http_metadata_cleanup_queue_.empty() ||
                       !http_metadata_cleanup_running_.load();
            });
            if (!http_metadata_cleanup_running_ &&
                http_metadata_cleanup_queue_.empty()) {
                break;
            }
            batch.swap(http_metadata_cleanup_queue_);
        }

        for (const auto& segment_name : batch) {
            // Stopping skips the rest of the batch.
            if (!http_metadata_cleanup_running_) {
                break;
            }
            const std::string ram_key =
                http_metadata_prefix_ + "ram/" + segment_name;
            const std::string rpc_key =
                http_metadata_prefix_ + "rpc_meta/" + segment_name;

            // Each key attempted independently so one failure does not
            // prevent cleanup of the other.
            const bool ram_removed = removeRemoteHttpMetadataKey(ram_key);
            // Stopping also skips the second key, so at most one DELETE is
            // in flight when the stop request arrives.
            const bool rpc_removed = http_metadata_cleanup_running_ &&
                                     removeRemoteHttpMetadataKey(rpc_key);
            LOG(INFO) << "Cleaned up remote HTTP metadata for segment: "
                      << segment_name << ", ram_key_removed=" << ram_removed
                      << ", rpc_key_removed=" << rpc_removed;
        }
    }
    LOG(INFO) << "HTTP metadata cleanup worker stopped";
}

MetadataPayload MasterService::BuildMetadataPayload(
    const ObjectMetadata& metadata,
    const std::function<bool(const Replica&)>& keep) const {
    MetadataPayload payload;
    const auto* attempt = metadata.GetAttempt(0);
    payload.client_id = attempt != nullptr ? attempt->writer : UUID{0, 0};
    payload.size = metadata.TotalLength();
    payload.group_id = metadata.group_id;
    payload.session_id = metadata.WriteSessionId();
    payload.data_type = metadata.data_type;
    payload.hard_pinned = metadata.IsHardPinned();
    payload.residency_affinity_id = metadata.residency_affinity_id;
    // The checksum belongs to the part's content, so a part that is no longer
    // there has none to record.
    const ObjectPart* first_part = metadata.GetPart(0);
    payload.object_checksum =
        first_part != nullptr ? first_part->checksum() : std::nullopt;

    if (metadata.PartCount() != 1) {
        // A deployment that replicates metadata refuses to create an object of
        // several parts, so nothing reaches here with one. Recording its parts
        // as one flat replica list would say the object is one part with many
        // replicas, which is the misreading this record must never produce.
        LOG(FATAL) << "part_count=" << metadata.PartCount()
                   << ", error=parted_object_in_a_replicated_record";
    }
    metadata.VisitReplicas([&payload, &keep](const Replica& replica) {
        if (keep(replica)) {
            payload.replicas.push_back(replica.get_descriptor());
        }
    });
    return payload;
}

std::string MasterService::SerializeMetadataForOpLog(
    const ObjectMetadata& metadata) const {
    // NOTE: Lease information is NOT serialized because:
    // 1. Standby does not perform eviction, so lease info is not used
    // 2. After promotion, new Primary should grant fresh leases, not restore
    // old ones
    //
    // Serialize using struct_pack (msgpack binary format)
    auto result = struct_pack::serialize(
        BuildMetadataPayload(metadata, [](const Replica&) { return true; }));
    return std::string(result.begin(), result.end());
}

std::string MasterService::SerializeMetadataForOpLogFromReplicaDescriptors(
    const ObjectMetadata& metadata,
    const std::vector<Replica::Descriptor>& replicas) const {
    // The caller hands in exactly the descriptors the record should hold, so
    // the payload keeps those and nothing else.
    const std::unordered_set<ReplicaID> kept_ids = [&replicas] {
        std::unordered_set<ReplicaID> ids;
        ids.reserve(replicas.size());
        for (const auto& descriptor : replicas) {
            ids.insert(descriptor.id);
        }
        return ids;
    }();
    auto payload =
        BuildMetadataPayload(metadata, [&kept_ids](const Replica& replica) {
            return kept_ids.contains(replica.id());
        });
    payload.replicas = replicas;
    payload.group_id = metadata.group_id;
    payload.session_id = metadata.WriteSessionId();
    payload.data_type = metadata.data_type;
    payload.hard_pinned = metadata.IsHardPinned();
    const ObjectPart* part0 = metadata.GetPart(0);
    payload.object_checksum = part0 ? part0->checksum() : std::nullopt;
    payload.residency_affinity_id = metadata.residency_affinity_id;
    payload.kv_cache_kind = metadata.kv_cache_kind;
    auto result = struct_pack::serialize(payload);
    return std::string(result.begin(), result.end());
}

tl::expected<uint64_t, ErrorCode>
MasterService::AppendOpLogVisibleBeforeDurable(OpType type,
                                               const std::string& tenant_id,
                                               const std::string& key,
                                               const std::string& payload) {
    OpLogEntry entry;
    entry.op_type = type;
    entry.tenant_id = tenant_id;
    entry.object_key = key;
    entry.payload = payload;
    return ha_journal_.Append(std::move(entry), nullptr);
}

tl::expected<uint64_t, ErrorCode> MasterService::AppendOpLogWithDurableFinalize(
    OpType type, const std::string& tenant_id, const std::string& key,
    const std::string& payload, DurableFinalizeCallback callback) {
    OpLogEntry entry;
    entry.op_type = type;
    entry.tenant_id = tenant_id;
    entry.object_key = key;
    entry.payload = payload;
    return ha_journal_.Append(std::move(entry), std::move(callback));
}

tl::expected<HaJournal::Reservation, ErrorCode>
MasterService::ReserveBatchOpLogSlot() {
    return ha_journal_.Reserve();
}

tl::expected<uint64_t, ErrorCode>
MasterService::AppendReservedOpLogWithDurableFinalize(
    HaJournal::Reservation&& reservation, OpType type,
    const std::string& tenant_id, const std::string& key,
    const std::string& payload, DurableFinalizeCallback callback) {
    OpLogEntry entry;
    entry.op_type = type;
    entry.tenant_id = tenant_id;
    entry.object_key = key;
    entry.payload = payload;
    return reservation.Commit(std::move(entry), std::move(callback));
}

tl::expected<void, ErrorCode> MasterService::PersistRemoveForHA(
    const char* why, const TenantId& tenant_id, const std::string& key) {
    auto result = AppendOpLogWithDurableFinalize(
        OpType::REMOVE, tenant_id.value(), key, {}, nullptr);
    if (!result) {
        LOG(WARNING) << why << ": REMOVE persist failed for key=" << key
                     << ", err=" << static_cast<int>(result.error());
        return tl::unexpected(result.error());
    }
    return {};
}

tl::expected<void, ErrorCode> MasterService::PersistSegmentOpForHA(
    const char* why, HaJournal::Reservation&& reservation,
    const OpLogEntry& entry, DurableFinalizeCallback callback) {
    auto result = AppendReservedOpLogWithDurableFinalize(
        std::move(reservation), entry.op_type, entry.tenant_id,
        entry.object_key, entry.payload, std::move(callback));
    if (!result) {
        LOG(WARNING) << why << ": segment OpLog queue failed for key="
                     << entry.object_key
                     << ", type=" << static_cast<int>(entry.op_type)
                     << ", err=" << static_cast<int>(result.error());
        return tl::make_unexpected(result.error());
    }
    return {};
}

std::vector<Replica::Descriptor>
MasterService::BuildRemainingReplicaDescriptors(
    const ObjectMetadata& metadata,
    const std::function<bool(const Replica&)>& should_remove) const {
    std::vector<Replica::Descriptor> remaining;
    metadata.VisitReplicas([&](const Replica& replica) {
        // Dead-allocator replicas stay out of the payload, so an object whose
        // only complete replicas are dead is logged as REMOVE, not PUT_END([]).
        if (!should_remove(replica) &&
            replica.status() == ReplicaStatus::COMPLETE &&
            !IsDeadAllocatorReplica(replica)) {
            remaining.push_back(replica.get_descriptor());
        }
    });
    return remaining;
}

}  // namespace mooncake
