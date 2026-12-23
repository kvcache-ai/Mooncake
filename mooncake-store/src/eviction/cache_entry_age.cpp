#include "eviction/cache_entry_age.h"

#include <chrono>

#include "master_metric_manager.h"
#include "object_metadata.h"
#include "random.h"

namespace mooncake {
namespace eviction {

CacheEntryAge::CacheEntryAge(const ObjectMetadata& metadata, double sample_rate)
    : resident_(sample_rate != 0 && !metadata.restored_without_write_time &&
                        metadata.HasCacheStoreReplica()
                    ? &metadata
                    : nullptr),
      sample_rate_(sample_rate) {}

void CacheEntryAge::ObserveIfEvicted() const {
    if (resident_ == nullptr || resident_->HasCacheStoreReplica() ||
        (sample_rate_ != 1 && !randomBernoulli(sample_rate_))) {
        return;
    }
    // A backward wall clock adjustment can put the write in the future.
    const auto now = std::chrono::system_clock::now();
    if (now < resident_->put_start_time) {
        return;
    }
    const double age_seconds =
        std::chrono::duration<double>(now - resident_->put_start_time).count();
    MasterMetricManager::instance().observe_cache_entry_eviction_age(
        age_seconds);
}

}  // namespace eviction
}  // namespace mooncake
