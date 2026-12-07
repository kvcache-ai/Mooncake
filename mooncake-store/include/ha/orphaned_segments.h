#pragma once

#include <algorithm>
#include <cstdint>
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
    // Replaces every orphan with `orphans`, whose endpoints are unique. Names
    // may repeat, so the endpoint is the identity and a name resolves only
    // when exactly one orphan carries it.
    void Reset(std::vector<OrphanedSegment> orphans) {
        by_endpoint_.clear();
        endpoints_by_name_.clear();
        for (auto& orphan : orphans) {
            const std::string name = orphan.info.segment_name;
            const std::string endpoint = orphan.info.transport_endpoint;
            endpoints_by_name_[name].push_back(endpoint);
            by_endpoint_.emplace(endpoint, std::move(orphan));
        }
    }

    bool empty() const { return by_endpoint_.empty(); }

    // Visits each orphaned segment that still accounts for non-zero memory.
    template <typename Func>
    void ForEachChargedSegment(Func&& fn) const {
        for (const auto& [endpoint, orphan] : by_endpoint_) {
            if (orphan.charged_bytes > 0) {
                fn(orphan.info.segment_name, orphan.charged_bytes);
            }
        }
    }

    // The orphan at exactly `endpoint`, or nullptr. A later restore onto the
    // same endpoint takes over its allocator, lifetime, charge, and replicas,
    // so the buffers restored before stay alive and are still re-adopted.
    const OrphanedSegment* FindAtEndpoint(const std::string& endpoint) const {
        auto it = by_endpoint_.find(endpoint);
        return it == by_endpoint_.end() ? nullptr : &it->second;
    }

    // Validates that a client presenting `segment` does not contradict the
    // orphan at its exact endpoint. A name is only a fallback, and an
    // ambiguous repeated name is rejected when no endpoint disambiguates it.
    ErrorCode Validate(const Segment& segment) const {
        if (const auto* by_endpoint = FindAtEndpoint(segment.te_endpoint)) {
            return CheckMatch(*by_endpoint, segment);
        }
        const auto* endpoints = FindEndpointsByName(segment.name);
        if (endpoints == nullptr) {
            return ErrorCode::OK;
        }
        if (endpoints->size() != 1) {
            return ErrorCode::INVALID_PARAMS;
        }
        const auto* by_name = FindAtEndpoint(endpoints->front());
        return by_name == nullptr ? ErrorCode::INVALID_PARAMS
                                  : CheckMatch(*by_name, segment);
    }

    // The orphan matching `segment`, or nullptr when none matches.
    const OrphanedSegment* Find(const Segment& segment) const {
        const OrphanedSegment* by_endpoint =
            FindAtEndpoint(segment.te_endpoint);
        if (by_endpoint != nullptr) {
            return CheckMatch(*by_endpoint, segment) == ErrorCode::OK
                       ? by_endpoint
                       : nullptr;
        }
        const auto* endpoints = FindEndpointsByName(segment.name);
        if (endpoints == nullptr || endpoints->size() != 1) {
            return nullptr;
        }
        const auto* by_name = FindAtEndpoint(endpoints->front());
        return by_name != nullptr &&
                       CheckMatch(*by_name, segment) == ErrorCode::OK
                   ? by_name
                   : nullptr;
    }

    // Ends the orphan `segment` re-adopts, releasing its placeholder allocator
    // and standby charge now that the mounted allocator owns usage accounting.
    void Adopt(const Segment& segment) {
        const auto* orphan = Find(segment);
        if (orphan == nullptr) {
            return;
        }
        const std::string endpoint = orphan->info.transport_endpoint;
        const std::string name = orphan->info.segment_name;
        by_endpoint_.erase(endpoint);
        auto names = endpoints_by_name_.find(name);
        if (names != endpoints_by_name_.end()) {
            auto& endpoints = names->second;
            endpoints.erase(
                std::remove(endpoints.begin(), endpoints.end(), endpoint),
                endpoints.end());
            if (endpoints.empty()) {
                endpoints_by_name_.erase(names);
            }
        }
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

    const std::vector<std::string>* FindEndpointsByName(
        const std::string& name) const {
        auto it = endpoints_by_name_.find(name);
        return it == endpoints_by_name_.end() ? nullptr : &it->second;
    }

    std::unordered_map<std::string, OrphanedSegment> by_endpoint_;
    std::unordered_map<std::string, std::vector<std::string>>
        endpoints_by_name_;
};

}  // namespace mooncake
