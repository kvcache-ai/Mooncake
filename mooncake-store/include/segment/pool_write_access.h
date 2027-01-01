#pragma once

#include <memory>
#include <shared_mutex>
#include <string_view>
#include <utility>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "segment/catalog.h"
#include "segment/pool.h"

namespace mooncake {

class SegmentPool::WriteAccess final {
    struct TransactionKey {
        explicit TransactionKey() = default;
    };

   public:
    class RegionUnmountTxn;

    struct RemountSegmentSpec {
        const Segment* segment = nullptr;
        std::shared_ptr<BufferAllocatorBase> prebuilt_allocator;
        std::vector<std::unique_ptr<AllocatedBuffer>>* buffers = nullptr;
        uint64_t inherited_mount_generation{0};
    };

    WriteAccess(AccessKey, SegmentPool& segment_pool);

    ErrorCode MountSegment(const Segment& segment,
                           ClientSessionSharedPtr owner_session);
    ErrorCode AdoptSegment(MountedRegion mounted,
                           std::shared_ptr<BufferAllocatorBase> allocator,
                           bool account_capacity_metrics);

    ErrorCode ValidateRemountSegment(const Segment& segment,
                                     const UUID& client_id) const;
    ErrorCode ApplyRemountSegments(const std::vector<RemountSegmentSpec>& specs,
                                   const ClientSessionSharedPtr& owner_session);
    void BindClientSession(const ClientSessionSharedPtr& owner_session);
    void AdvanceMinMountGeneration(uint64_t min_next) {
        catalog_.AdvanceMinMountGeneration(min_next);
    }

    ErrorCode MountNoFSegment(const NoFSegment& segment, const UUID& client_id);
    ErrorCode ReMountNoFSegments(const std::vector<NoFSegment>& segments,
                                 const UUID& client_id);

    void Clear() noexcept;

    tl::expected<RegionUnmountTxn, ErrorCode> PrepareUnmount(
        const UUID& segment_id, const UUID& client_id,
        RegionMedia expected_media = RegionMedia::ANY);
    tl::expected<RegionUnmountTxn, ErrorCode> PrepareGracefulUnmountCompletion(
        const UUID& segment_id, const UUID& client_id, uint64_t generation,
        RegionMedia expected_media = RegionMedia::MEMORY);
    tl::expected<uint64_t, ErrorCode> BeginGracefulUnmount(
        const UUID& segment_id, const UUID& client_id,
        RegionMedia expected_media = RegionMedia::ANY);
    void ReleaseUnmountedSegmentName(const UUID& segment_id,
                                     std::string_view segment_name);

    const RegionCatalog& Catalog() const;
    std::shared_ptr<BufferAllocatorBase> GetAllocator(
        const UUID& region_id) const;

    bool ExistsMemorySegmentName(std::string_view name) const;
    bool IsMemorySegmentAllocatable(std::string_view name) const;
    bool HasAllocatedMemory(std::string_view name) const;

    ErrorCode SetSegmentStatusByName(std::string_view segment_name,
                                     SegmentStatus status);

    bool IsDrainSourceFenced(std::string_view segment_name) const;
    void FenceDrainSource(std::string_view segment_name);
    void ReleaseDrainSourceFence(std::string_view segment_name);
    void SetDrainSourceStatus(std::string_view segment_name,
                              SegmentStatus status);

   private:
    ErrorCode ValidateNewMemorySegment(const Segment& segment) const;
    ErrorCode ValidateExistingMemorySegment(const MountedRegion& existing,
                                            const Segment& incoming,
                                            const UUID& client_id,
                                            RegionKind kind,
                                            bool allow_non_ok_status) const;
    void EnrichLocalityIfMissing(const MountedRegion& existing,
                                 const Segment& incoming);
    void BindBufferToSegment(const UUID& segment_id, AllocatedBuffer& buffer);

    ErrorCode PublishNewRegion(const MountedRegion& mounted,
                               RegionResource& resource,
                               bool account_capacity_metrics) noexcept;
    ErrorCode EraseUnmountedRegion(const UUID& segment_id,
                                   const UUID& client_id, uint64_t generation,
                                   bool retain_name_registration);

    ErrorCode TransitionRegion(const MountedRegion& mounted,
                               RegionResource& resource, SegmentStatus status);

    SegmentPool& segment_pool_;
    std::unique_lock<std::shared_mutex> lock_;
    RegionCatalog& catalog_;
};

using RegionUnmountTxn = SegmentPool::WriteAccess::RegionUnmountTxn;

}  // namespace mooncake

#include "segment/transaction.h"
