#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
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
// (valid while orphaned; serving only if already mounted when restored).
// SegmentPool accounts for the memory while the orphan index tracks replicas.
struct OrphanedSegment {
    StandbySegmentInfo info;
    std::shared_ptr<BufferAllocatorBase> keepalive;
    SegmentLifetime lifetime;
    // Live memory replicas restored onto the segment, grouped by tenant so
    // TenantId is not repeated per replica and remount looks up each namespace
    // once.
    std::unordered_map<TenantId, std::vector<OrphanedReplica>, TenantIdHash>
        replicas_by_tenant;
};

// The index protects admission to adoption. A claim keeps its records and
// their allocators alive after releasing the table lock.
class OrphanedSegments {
    struct ClaimKey {
        explicit ClaimKey() = default;
    };
    struct Entry {
        std::shared_ptr<const OrphanedSegment> orphan;
        bool claimed = false;
    };
    using Records = std::vector<std::shared_ptr<const OrphanedSegment>>;

   public:
    class Claim {
       public:
        Claim(ClaimKey, OrphanedSegments& owner, Records records)
            : owner_(&owner), records_(std::move(records)) {}
        Claim(Claim&& other) noexcept
            : owner_(std::exchange(other.owner_, nullptr)),
              records_(std::move(other.records_)),
              adopted_(other.adopted_) {}
        Claim& operator=(Claim&&) = delete;
        ~Claim() {
            if (owner_ && !records_.empty()) {
                owner_->Release(records_, adopted_);
            }
        }

        const OrphanedSegment* At(size_t i) const noexcept {
            return i < records_.size() ? records_[i].get() : nullptr;
        }
        void Complete() noexcept { adopted_ = true; }

       private:
        OrphanedSegments* owner_;
        Records records_;
        bool adopted_ = false;
    };

    void Reset(std::vector<OrphanedSegment> orphans) {
        std::lock_guard lock(mutex_);
        by_name_.clear();
        name_by_endpoint_.clear();
        for (auto& orphan : orphans) {
            const std::string name = orphan.info.segment_name;
            name_by_endpoint_[orphan.info.transport_endpoint] = name;
            by_name_[name].orphan =
                std::make_shared<OrphanedSegment>(std::move(orphan));
        }
    }

    // Only used by a replacement restore before Start().
    std::shared_ptr<const OrphanedSegment> FindAtEndpoint(
        const std::string& endpoint) const {
        std::lock_guard lock(mutex_);
        auto it = name_by_endpoint_.find(endpoint);
        return it == name_by_endpoint_.end() ? nullptr
                                             : by_name_.at(it->second).orphan;
    }

    tl::expected<Claim, ErrorCode> TryClaim(
        const std::vector<Segment>& segments) {
        Records records;
        std::lock_guard lock(mutex_);
        for (size_t i = 0; i < segments.size(); ++i) {
            const auto& segment = segments[i];
            const auto end = name_by_endpoint_.find(segment.te_endpoint);
            auto entry = by_name_.find(segment.name);
            if (end != name_by_endpoint_.end() && end->second != segment.name) {
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            if (entry == by_name_.end()) {
                continue;
            }
            const auto match = CheckMatch(*entry->second.orphan, segment);
            if (match != ErrorCode::OK) {
                return tl::make_unexpected(match);
            }
            if (entry->second.claimed) {
                return tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            }
            if (records.empty()) {
                records.resize(segments.size());
            }
            records[i] = entry->second.orphan;
        }
        for (const auto& record : records) {
            if (record) {
                by_name_.at(record->info.segment_name).claimed = true;
            }
        }
        return Claim(ClaimKey{}, *this, std::move(records));
    }

   private:
    void Release(const Records& records, bool adopted) {
        std::lock_guard lock(mutex_);
        for (const auto& record : records) {
            if (!record) {
                continue;
            }
            auto entry = by_name_.find(record->info.segment_name);
            if (entry == by_name_.end() || entry->second.orphan != record) {
                continue;
            }
            if (adopted) {
                name_by_endpoint_.erase(record->info.transport_endpoint);
                by_name_.erase(entry);
            } else {
                entry->second.claimed = false;
            }
        }
    }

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

    mutable std::mutex mutex_;
    std::unordered_map<std::string, Entry> by_name_;
    std::unordered_map<std::string, std::string> name_by_endpoint_;
};

}  // namespace mooncake
