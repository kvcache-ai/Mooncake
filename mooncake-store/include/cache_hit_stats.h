#pragma once

#include <unordered_map>

namespace mooncake {

enum class CacheHitStat {
    MEMORY_HITS,
    SSD_HITS,
    MEMORY_TOTAL,
    SSD_TOTAL,
    MEMORY_HIT_RATE,
    SSD_HIT_RATE,
    OVERALL_HIT_RATE,
    VALID_GET_RATE,
    // Clearer aliases for Store-observed counters. The legacy names above
    // are kept to preserve RPC/API enum values.
    MEMORY_CURRENT_CACHED_OBJECTS = MEMORY_TOTAL,
    SSD_CURRENT_CACHED_OBJECTS = SSD_TOTAL,
    // These values may exceed 1.0 because the numerator is cumulative
    // while the denominator is the current cached object count.
    MEMORY_HITS_PER_CURRENT_CACHED_OBJECT = MEMORY_HIT_RATE,
    SSD_HITS_PER_CURRENT_CACHED_OBJECT = SSD_HIT_RATE,
    OVERALL_HITS_PER_CURRENT_CACHED_OBJECT = OVERALL_HIT_RATE
};

using CacheHitStatDict = std::unordered_map<CacheHitStat, double>;

}  // namespace mooncake
