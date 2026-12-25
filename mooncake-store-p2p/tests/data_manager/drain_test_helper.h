#pragma once

#include <chrono>
#include <cstddef>
#include <mutex>
#include <stdexcept>
#include <thread>

#include <glog/logging.h>

#include "data_manager_test_helper.h"

namespace mooncake {

// Wait for background events and the migrations they trigger to settle.
inline void DrainDataManagerForTest(DataManager& dm) {
    if (dm.leases_) dm.leases_->scan_expired_now();
    if (!dm.event_center_) return;

    // Apply every published fact, then wait for the commands it produced to
    // settle. Without the second half a test could compare state while a
    // migration was still running.
    for (int attempt = 0; attempt < 1000; ++attempt) {
        std::lock_guard<std::mutex> lock(dm.maintenance_mu_);
        if (!dm.maintenance_stopped_) dm.maintain_tiers_();
        dm.event_center_->drain_for_test();
        const EventCenterMetrics metrics = dm.event_center_->metrics();
        const size_t queued = dm.migration_engine_
                                  ? dm.migration_engine_->outstanding_count()
                                  : 0;
        if (queued == 0 && metrics.event_queue_depth == 0) {
            if (!dm.maintenance_stopped_) dm.maintain_tiers_();
            dm.event_center_->drain_for_test();
            if (!dm.migration_engine_ ||
                dm.migration_engine_->outstanding_count() == 0)
                return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    LOG(ERROR) << "DrainDataManagerForTest timed out";
    throw std::runtime_error("DrainDataManagerForTest timed out");
}

}  // namespace mooncake
