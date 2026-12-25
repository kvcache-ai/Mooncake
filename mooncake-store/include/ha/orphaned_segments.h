#pragma once

#include <cstdint>
#include <memory>
#include <optional>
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
    std::optional<StorageLevel> storage_level;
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
    // Replaces every orphan with `orphans`, whose names and endpoints are
    // unique.
    void Reset(std::vector<OrphanedSegment> orphans) {
        by_name_.clear();
        name_by_endpoint_.clear();
        for (auto& orphan : orphans) {
            const std::string name = orphan.info.segment_name;
            name_by_endpoint_[orphan.info.transport_endpoint] = name;
            by_name_[name] = std::move(orphan);
        }
    }

    bool empty() const { return by_name_.empty(); }

    StorageLevel StorageLevelAtName(const std::string& name) const {
        const auto* orphan = FindByName(name);
        return orphan ? orphan->storage_level.value_or(StorageLevel::RAM)
                      : StorageLevel::RAM;
    }

    // Visits each orphaned segment that still accounts for non-zero memory.
    template <typename Func>
    void ForEachChargedSegment(Func&& fn) const {
        for (const auto& [name, orphan] : by_name_) {
            if (orphan.charged_bytes > 0) {
                fn(name, orphan.charged_bytes);
            }
        }
    }

    // The orphan at exactly `endpoint`, or nullptr. A later restore onto the
    // same endpoint takes over its allocator, lifetime, charge, and replicas,
    // so the buffers restored before stay alive and are still re-adopted.
    const OrphanedSegment* FindAtEndpoint(const std::string& endpoint) const {
        auto it = name_by_endpoint_.find(endpoint);
        return it == name_by_endpoint_.end() ? nullptr : FindByName(it->second);
    }

    // Validates that a client presenting `segment` does not contradict an
    // orphan it names, or name two different ones.
    ErrorCode Validate(const Segment& segment) const {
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
        const OrphanedSegment* orphan = FindByName(segment.name);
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
            orphan.info.capacity != segment.size) {
            return ErrorCode::INVALID_PARAMS;
        }
        return ErrorCode::OK;
    }

    const OrphanedSegment* FindByName(const std::string& name) const {
        auto it = by_name_.find(name);
        return it == by_name_.end() ? nullptr : &it->second;
    }

    std::unordered_map<std::string, OrphanedSegment> by_name_;
    std::unordered_map<std::string, std::string> name_by_endpoint_;
};

}  // namespace mooncake
