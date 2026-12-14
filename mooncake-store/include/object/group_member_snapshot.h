#pragma once

#include "types.h"
#include "weight_management.h"

namespace mooncake {

struct WeightGroupMemberSnapshot {
    std::string key;
    std::string residency_affinity_id;
    uint64_t size{0};
    ObjectDataType data_type{ObjectDataType::UNKNOWN};
    bool readable{false};
    bool has_memory{false};
    bool has_cold{false};
    std::vector<WeightColdReplicaToken> cold_replicas;
};

}  // namespace mooncake
