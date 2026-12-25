#include "client/data_manager_types.h"

namespace mooncake {

// The segment identity is also the per-tier metric label.
std::string MakeTierSegmentName(const UUID& id) {
    return "tier_" + std::to_string(id.first) + "_" + std::to_string(id.second);
}

std::string TierView::get_name() const { return MakeTierSegmentName(id); }

}  // namespace mooncake
