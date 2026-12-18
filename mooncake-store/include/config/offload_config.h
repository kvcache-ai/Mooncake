#pragma once

#include <glog/logging.h>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <stdexcept>

namespace mooncake {

struct OffloadConfig {
    static constexpr size_t kMaxOffloadingQueueLimit = 100'000'000ULL;

    bool enable_offload = false;
    bool offload_on_evict = false;
    bool offload_force_evict = false;
    size_t offloading_queue_limit = 50000;
    double offload_cap_ratio = 0.5;
    // Async offload-on-evict (docs/source/deployment/ssd/ssd-offload.md):
    // needs offload_on_evict and no OpLog.
    bool offload_on_evict_async = false;
    // A store that has reported none of its copies in flight for this long
    // is stalled.
    uint64_t offload_on_evict_stall_ms = 30000;
    // How long a round that made no progress holds the next one back.
    uint64_t offload_on_evict_backoff_ms = 200;
    // Hand each client its offload tasks in enqueue order instead of hash
    // order; clients pack buckets in the order they get them, so objects
    // queued together share a bucket. Only takes effect with enable_offload.
    bool offload_ordered_buckets = false;

    uint32_t offload_admission_threshold = 1;

    static uint32_t ClampAdmissionThreshold(uint32_t value) {
        const auto threshold = std::clamp<uint32_t>(value, 1, UINT8_MAX);
        if (value != threshold) {
            LOG(WARNING) << "offload_admission_threshold=" << value
                         << " outside [1, 255], clamping to " << threshold;
        }
        return threshold;
    }

    void Validate() const {
        if (std::isnan(offload_cap_ratio) || offload_cap_ratio < 0.0 ||
            offload_cap_ratio > 1.0) {
            LOG(ERROR) << "offload_cap_ratio must be between 0.0 and 1.0, "
                       << "current value: " << offload_cap_ratio;
            throw std::invalid_argument("Invalid offload_cap_ratio");
        }
        if (offloading_queue_limit == 0) {
            LOG(ERROR) << "offloading_queue_limit must be greater than 0";
            throw std::invalid_argument("Invalid offloading_queue_limit");
        }
        if (offloading_queue_limit > kMaxOffloadingQueueLimit) {
            LOG(ERROR) << "offloading_queue_limit must be <= "
                       << kMaxOffloadingQueueLimit
                       << " to avoid overflow when computing offload_cap, "
                       << "current value: " << offloading_queue_limit;
            throw std::invalid_argument("Invalid offloading_queue_limit");
        }
    }

    bool ShouldOffloadOnEvict() const {
        return enable_offload && offload_on_evict;
    }

    bool ShouldOffloadOnPutEnd() const {
        return enable_offload && !offload_on_evict;
    }

    long OffloadCap() const {
        return static_cast<long>(offloading_queue_limit * offload_cap_ratio);
    }
};

}  // namespace mooncake
