#pragma once

#include <cstdint>

#include "segment/mounted_region.h"
#include "segment/pool_write_access.h"

namespace mooncake {

// Immediate unmount spans metadata cleanup while the Pool lock is released.
class SegmentPool::WriteAccess::RegionUnmountTxn final {
   public:
    RegionUnmountTxn(RegionUnmountTxn&& other) noexcept;
    RegionUnmountTxn& operator=(RegionUnmountTxn&& other) noexcept;
    RegionUnmountTxn(const RegionUnmountTxn&) = delete;
    RegionUnmountTxn& operator=(const RegionUnmountTxn&) = delete;

    // Requires write access to the originating Pool; it may be reacquired
    // after metadata cleanup. Commit consumes the transaction on terminal
    // outcomes (`OK` or `SEGMENT_NOT_FOUND`) and leaves it retryable on
    // non-terminal failures.
    ErrorCode Commit(SegmentPool::WriteAccess& access,
                     bool retain_name_registration = false);

    const Segment& segment() const noexcept { return segment_; }
    uint64_t mount_generation() const noexcept { return mount_generation_; }

    RegionUnmountTxn(TransactionKey, SegmentPool::WriteAccess& access,
                     const MountedRegion& mounted, RegionResource& resource);

   private:
    Segment segment_;
    UUID client_id_;
    uint64_t generation_;
    uint64_t mount_generation_{0};
    bool finished_{false};
};

}  // namespace mooncake
