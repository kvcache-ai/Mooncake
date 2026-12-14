#pragma once

#include <string>
#include <vector>

#include "cache_entry_metrics.h"
#include "ylt/metric/histogram.hpp"

namespace mooncake {

// Bounded tier labels and real observations only. This exporter is independent
// of the Store's singleton so serialization can be tested without a cluster.
class CacheEntryMetricExporter {
   public:
    void ObserveEviction(double lifetime_seconds) {
        lifetime_.observe({"store"}, lifetime_seconds);
    }

    void serialize(std::string& text) { lifetime_.serialize(text); }

   private:
    static std::vector<double> TimeBuckets() {
        // All boundaries are seconds.
        return {5, 30, 60, 300, 600, 1800, 3600, 7200, 21600, 86400};
    }
    // Floating-point observations preserve sub-second durations.
    ylt::metric::dynamic_histogram_1d lifetime_{
        "master_cache_entry_lifetime_seconds",
        "Sampled cache entry lifetime until its last valid replica is evicted",
        TimeBuckets(),
        {"tier"}};
};

}  // namespace mooncake
