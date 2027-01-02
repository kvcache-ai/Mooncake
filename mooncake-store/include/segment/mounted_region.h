#pragma once

#include <cstdint>
#include <ostream>

#include "client_liveness.h"
#include "segment/region.h"
#include "segment/status.h"

namespace mooncake {

struct MountedRegion {
    Segment segment;
    UUID client_id{0, 0};
    SegmentStatus status{SegmentStatus::UNDEFINED};
    RegionKind kind{RegionKind::HOST_MEMORY};
    // Assigned by Catalog on registration and each lifecycle transition.
    uint64_t generation{0};
    ClientSessionSharedPtr owner_session;
    uint64_t mount_generation{0};
};

struct MountedNoFSegmentSnapshot {
    UUID segment_id;
    UUID client_id;
    NoFSegment segment;
    SegmentStatus status;
};

struct NoFRegionOwner {
    UUID segment_id;
    UUID client_id;
};

inline std::ostream& operator<<(
    std::ostream& os, const MountedNoFSegmentSnapshot& snapshot) noexcept {
    os << "{segment_id=" << snapshot.segment_id
       << ", client_id=" << snapshot.client_id
       << ", segment.id=" << snapshot.segment.id
       << ", segment.name=" << snapshot.segment.name
       << ", segment.base=" << snapshot.segment.base
       << ", segment.size=" << snapshot.segment.size
       << ", segment.te_endpoint=" << snapshot.segment.te_endpoint
       << ", status=" << snapshot.status << "}";
    return os;
}

}  // namespace mooncake
