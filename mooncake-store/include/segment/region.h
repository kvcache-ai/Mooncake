#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "client_liveness.h"
#include "types.h"

namespace mooncake {

enum class RegionKind {
    HOST_MEMORY = 0,
    CXL,
    NOF,
};

constexpr bool IsMemoryRegionKind(RegionKind kind) noexcept {
    return kind != RegionKind::NOF;
}

enum class RegionMedia {
    ANY = 0,
    MEMORY,  // HOST_MEMORY or CXL
    NOF,
};

constexpr bool MatchesRegionMedia(RegionKind kind, RegionMedia media) noexcept {
    switch (media) {
        case RegionMedia::ANY:
            return true;
        case RegionMedia::MEMORY:
            return IsMemoryRegionKind(kind);
        case RegionMedia::NOF:
            return kind == RegionKind::NOF;
    }
    return false;
}

struct RegionResourceSpec {
    UUID id{0, 0};
    std::string name;
    uintptr_t base{0};
    size_t size{0};
    std::string transport_endpoint;
    std::string transport_protocol;
    ClientSessionSharedPtr owner_session;
    std::optional<SegmentLocality> locality;
    uint64_t mount_generation{0};
};

inline bool IsFabricEligible(const Segment& segment,
                             std::string_view domain) noexcept {
    const bool mnnvl = segment.protocol == "mnnvl";
    return domain.empty()
               ? !mnnvl
               : mnnvl && segment.physical_placement &&
                     segment.physical_placement->Valid() &&
                     segment.physical_placement->fabric_domain == domain;
}

inline bool CanCopyWithinFabric(const Segment& source,
                                const Segment& target) noexcept {
    const bool source_mnnvl = source.protocol == "mnnvl";
    const bool target_mnnvl = target.protocol == "mnnvl";
    if (!source_mnnvl || !target_mnnvl) {
        return !source_mnnvl && !target_mnnvl;
    }
    return source.physical_placement && source.physical_placement->Valid() &&
           target.physical_placement && target.physical_placement->Valid() &&
           source.physical_placement->fabric_domain ==
               target.physical_placement->fabric_domain;
}

inline Segment MakeNoFRegionSegment(const NoFSegment& nof) {
    Segment segment;
    segment.id = nof.id;
    segment.name = nof.name;
    segment.base = nof.base;
    segment.size = nof.size;
    segment.te_endpoint = nof.te_endpoint;
    segment.protocol = "nvmeof";
    return segment;
}

inline NoFSegment ToNoFSegment(const Segment& segment) {
    NoFSegment nof;
    nof.id = segment.id;
    nof.name = segment.name;
    nof.base = segment.base;
    nof.size = segment.size;
    nof.te_endpoint = segment.te_endpoint;
    return nof;
}

}  // namespace mooncake
