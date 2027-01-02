#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "allocator.h"
#include "metadata/object_route.h"
#include "metadata_store.h"
#include "replica.h"
#include "tenant_id.h"
#include "types.h"

namespace mooncake {

// A replica an HA restore put on an orphaned segment, named by the object that
// holds it so a remount finds it without walking the store. The replica can be
// gone by the time the segment is re-adopted; the lookup notices.
struct OrphanedReplica {
    route::ObjectRef object;
    ReplicaID replica_id = 0;
};

// A memory segment an HA restore brought back without its client. Every
// restored buffer on this segment points at `keepalive` and shares `lifetime`
// (valid while orphaned; serving only if already mounted when restored), and
// `charged_bytes` of them are counted as allocated on the segment until a
// client re-adopts it.
struct OrphanedSegment {
    StandbySegmentInfo info;
    std::shared_ptr<BufferAllocatorBase> keepalive;
    SegmentLifetime lifetime;
    uint64_t charged_bytes = 0;
    // Live memory replicas restored onto the segment, grouped by tenant so
    // TenantId is not repeated per replica and remount looks up each namespace
    // once.
    std::unordered_map<TenantId, std::vector<OrphanedReplica>, TenantIdHash>
        replicas_by_tenant;
};

// The segments an HA restore left orphaned, from the restore that installs them
// to the remount that ends each one.
//
// Callers hold the master's state lock: shared to read, exclusive to change.
class OrphanedSegments {
   public:
    // Versioned mounts retain the client's segment ID across failover.
    // Legacy snapshots only have the endpoint and name aliases.
    void Reset(std::vector<OrphanedSegment> orphans) {
        by_id_.clear();
        by_name_.clear();
        name_by_endpoint_.clear();
        for (auto& orphan : orphans) {
            if (orphan.info.segment_id) {
                by_id_.emplace(*orphan.info.segment_id, std::move(orphan));
                continue;
            }
            const std::string name = orphan.info.segment_name;
            name_by_endpoint_[orphan.info.transport_endpoint] = name;
            by_name_[name] = std::move(orphan);
        }
    }

    bool empty() const { return by_name_.empty() && by_id_.empty(); }

    bool ContainsId(const UUID& id) const { return by_id_.contains(id); }

    // Visits each orphaned segment that still accounts for non-zero memory.
    template <typename Func>
    void ForEachChargedSegment(Func&& fn) const {
        for (const auto& [id, orphan] : by_id_) {
            if (orphan.charged_bytes > 0) {
                fn(orphan.info.segment_name, orphan.charged_bytes);
            }
        }
        for (const auto& [name, orphan] : by_name_) {
            if (orphan.charged_bytes > 0) {
                fn(name, orphan.charged_bytes);
            }
        }
    }

    // Legacy snapshots have only the endpoint to identify a previous mount.
    const OrphanedSegment* FindAtEndpoint(const std::string& endpoint) const {
        auto it = name_by_endpoint_.find(endpoint);
        return it == name_by_endpoint_.end() ? nullptr : FindByName(it->second);
    }

    // Only an unchanged mount can keep an earlier restore's allocator and
    // replica index. A reused address may refer to entirely different bytes.
    const OrphanedSegment* FindPrevious(const StandbySegmentInfo& info) const {
        const auto* previous = info.segment_id
                                   ? FindById(*info.segment_id)
                                   : FindAtEndpoint(info.transport_endpoint);
        if (!previous) return nullptr;
        const auto& prior = previous->info;
        if (prior.transport_endpoint != info.transport_endpoint ||
            prior.segment_generation.value_or(0) !=
                info.segment_generation.value_or(0) ||
            (info.segment_id &&
             (prior.base != info.base || prior.capacity != info.capacity ||
              prior.segment_name != info.segment_name))) {
            return nullptr;
        }
        return previous;
    }

    // Validates that a client presenting `segment` does not contradict an
    // orphan it names, or name two different ones.
    ErrorCode Validate(const Segment& segment) const {
        if (const auto* chunk = FindById(segment.id)) {
            return CheckMatch(*chunk, segment);
        }
        const OrphanedSegment* by_endpoint =
            FindAtEndpoint(segment.te_endpoint);
        const OrphanedSegment* by_name = FindByName(segment.name);
        if (by_endpoint != nullptr && by_name != nullptr &&
            by_endpoint != by_name) {
            return ErrorCode::INVALID_PARAMS;
        }
        const OrphanedSegment* orphan =
            by_endpoint != nullptr ? by_endpoint : by_name;
        return orphan == nullptr ? ErrorCode::OK : CheckMatch(*orphan, segment);
    }

    // The orphan matching `segment`, or nullptr when none matches.
    const OrphanedSegment* Find(const Segment& segment) const {
        const OrphanedSegment* orphan = FindById(segment.id);
        if (!orphan) orphan = FindByName(segment.name);
        return orphan != nullptr &&
                       CheckMatch(*orphan, segment) == ErrorCode::OK
                   ? orphan
                   : nullptr;
    }

    // Ends the orphan `segment` re-adopts, releasing its placeholder allocator
    // and standby charge now that the mounted allocator owns usage accounting.
    void Adopt(const Segment& segment) {
        if (Find(segment) == nullptr) {
            return;
        }
        if (by_id_.erase(segment.id)) return;
        OrphanedSegment orphan = std::move(by_name_.at(segment.name));
        name_by_endpoint_.erase(orphan.info.transport_endpoint);
        by_name_.erase(segment.name);
    }

   private:
    static ErrorCode CheckMatch(const OrphanedSegment& orphan,
                                const Segment& segment) {
        if (segment.protocol == "cxl") {
            return ErrorCode::UNAVAILABLE_IN_CURRENT_MODE;
        }
        if (orphan.info.segment_name != segment.name ||
            orphan.info.transport_endpoint != segment.te_endpoint ||
            orphan.info.capacity != segment.size ||
            (orphan.info.base && *orphan.info.base != segment.base)) {
            return ErrorCode::INVALID_PARAMS;
        }
        return ErrorCode::OK;
    }

    const OrphanedSegment* FindByName(const std::string& name) const {
        auto it = by_name_.find(name);
        return it == by_name_.end() ? nullptr : &it->second;
    }

    const OrphanedSegment* FindById(const UUID& id) const {
        auto it = by_id_.find(id);
        return it == by_id_.end() ? nullptr : &it->second;
    }

    std::map<UUID, OrphanedSegment> by_id_;
    std::unordered_map<std::string, OrphanedSegment> by_name_;
    std::unordered_map<std::string, std::string> name_by_endpoint_;
};

}  // namespace mooncake
