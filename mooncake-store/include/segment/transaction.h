#pragma once

#include <cstdint>
#include <optional>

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

    RegionUnmountTxn(TransactionKey, SegmentPool::WriteAccess& access,
                     const MountedRegion& mounted, RegionResource& resource);

   private:
    Segment segment_;
    UUID client_id_;
    uint64_t generation_;
    bool finished_{false};
};

// Until Commit, keep the topology write guard and undo only mounts made by
// this operation. After admission only the affected ranges remain fenced.
class SegmentPool::WriteAccess::RemountTxn final {
   public:
    RemountTxn(TransactionKey, WriteAccess&& access,
               ClientSessionSharedPtr session)
        : pool_(access.segment_pool_),
          access_(std::move(access)),
          session_(std::move(session)) {}
    RemountTxn(const RemountTxn&) = delete;
    RemountTxn& operator=(const RemountTxn&) = delete;
    ~RemountTxn();

    ErrorCode Prepare(const std::vector<RemountSegmentSpec>& specs);
    void Commit(bool rebind);
    void FinishRebind();

   private:
    enum class Phase { kOpen, kRebinding, kDone };
    Phase phase_ = Phase::kOpen;
    SegmentPool& pool_;
    std::optional<WriteAccess> access_;
    ClientSessionSharedPtr session_;
    std::vector<UUID> mounted_;
};

}  // namespace mooncake
