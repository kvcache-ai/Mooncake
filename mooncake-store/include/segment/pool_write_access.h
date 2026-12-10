#pragma once

#include <memory>
#include <shared_mutex>
#include <span>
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
    class RegionMountTxn;
    class RegionUnmountTxn;
    class RegionGracefulUnmountTxn;

    struct RemountSegmentSpec {
        const Segment* segment = nullptr;
        std::shared_ptr<BufferAllocatorBase> prebuilt_allocator;
        std::vector<std::unique_ptr<AllocatedBuffer>>* buffers = nullptr;
    };

    WriteAccess(AccessKey, SegmentPool& segment_pool);

    ErrorCode MountSegment(const Segment& segment,
                           ClientSessionSharedPtr owner_session);
    tl::expected<RegionMountTxn, ErrorCode> PrepareMount(
        const Segment& segment, ClientSessionSharedPtr owner_session);
    // Descriptors must use the canonical transport endpoint. The recovery
    // caller resolves segment-name aliases before entering the Pool.
    tl::expected<RegionMountTxn, ErrorCode> PrepareRestore(
        const Segment& segment, ClientSessionSharedPtr owner_session,
        std::span<const AllocatedBuffer::Descriptor> descriptors);
    tl::expected<RegionMountTxn, ErrorCode> PrepareAdopt(
        MountedRegion mounted, std::shared_ptr<BufferAllocatorBase> allocator,
        bool account_capacity_metrics);

    ErrorCode ValidateRemountSegment(const Segment& segment,
                                     const UUID& client_id) const;
    ErrorCode ApplyRemountSegments(const std::vector<RemountSegmentSpec>& specs,
                                   const ClientSessionSharedPtr& owner_session);
    void BindClientSession(const ClientSessionSharedPtr& owner_session);
    void BindBufferToSegment(const UUID& segment_id, AllocatedBuffer& buffer);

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
    tl::expected<RegionGracefulUnmountTxn, ErrorCode> PrepareGracefulUnmount(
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

    ErrorCode PublishMount(
        const MountedRegion& mounted, bool existed,
        bool account_capacity_metrics, PreparedRegionResource& prepared,
        const std::weak_ptr<BufferAllocatorBase>& previous_allocator) noexcept;
    ErrorCode RestoreUnmountedRegion(const UUID& segment_id,
                                     const UUID& client_id,
                                     SegmentStatus previous_status,
                                     uint64_t generation);
    tl::expected<RegionMountTxn, ErrorCode> PrepareWithLiveAllocations(
        const Segment& segment, ClientSessionSharedPtr owner_session,
        const std::vector<LiveAllocation>& live_allocations,
        uint64_t imported_requested_bytes);
    ErrorCode EraseUnmountedRegion(const UUID& segment_id,
                                   const UUID& client_id,
                                   SegmentStatus expected_status,
                                   uint64_t generation,
                                   bool retain_name_registration);

    ErrorCode TransitionRegion(const MountedRegion& mounted,
                               RegionResource& resource, SegmentStatus status);

    SegmentPool& segment_pool_;
    std::unique_lock<std::shared_mutex> lock_;
    RegionCatalog& catalog_;
};

using RegionMountTxn = SegmentPool::WriteAccess::RegionMountTxn;
using RegionUnmountTxn = SegmentPool::WriteAccess::RegionUnmountTxn;
using RegionGracefulUnmountTxn =
    SegmentPool::WriteAccess::RegionGracefulUnmountTxn;

}  // namespace mooncake

#include "segment/transaction.h"
