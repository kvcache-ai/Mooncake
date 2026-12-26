#pragma once

#include <string>
#include <vector>

#include "ylt/metric/histogram.hpp"

namespace mooncake {

// Bounded tier labels and real observations only. This exporter is independent
// of the Store's singleton so serialization can be tested without a cluster.
class CacheEntryMetricExporter {
   public:
    void ObserveEviction(double age_seconds) {
        eviction_age_.observe({"store"}, age_seconds);
    }

    void serialize(std::string& text) { eviction_age_.serialize(text); }

   private:
    static std::vector<double> TimeBuckets() {
        // All boundaries are seconds.
        return {5, 30, 60, 300, 600, 1800, 3600, 7200, 21600, 86400};
    }
    // Floating-point observations preserve sub-second durations.
    ylt::metric::dynamic_histogram_1d eviction_age_{
        "master_cache_entry_eviction_age_seconds",
        "Sampled age since the latest write start at final cache entry "
        "eviction",
        TimeBuckets(),
        {"tier"}};
};

}  // namespace mooncake
