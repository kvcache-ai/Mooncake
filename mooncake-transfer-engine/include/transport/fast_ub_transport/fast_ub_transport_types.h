#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "transport/fast_ub_transport/status.h"
#include "transport/fast_ub_transport/urma_late_completion_observer.h"

namespace mooncake::fast_ub_transport {

inline constexpr uint8_t INVALID_CHIP_ID = UINT8_MAX;

struct FastUbTransportConfig {
    std::string host;
    int32_t port = 0;
    std::string device_name = "bonding_dev_0";
    std::string connection_id;
    int32_t eid_index = 0;
    uint32_t urma_send_jetty_lane_pool_size = 200;
    uint32_t urma_send_lane_count_per_peer = 8;
    bool urma_register_whole_arena = true;
    bool urma_event_mode = false;
    bool numa_affinity = true;
    uint32_t ub_numa_rr_type = 1;
    uint32_t ub_numa_src_chip_policy = 1;
    uint32_t numa_inflight_threshold = 15;
    bool enable_urma_perf = false;
    uint32_t urma_perf_interval_ms = 600000;
    uint32_t urma_log_threshold_us = 500;
};

struct LocalSgeInfo {
    uint64_t segAddr;
    uint64_t segSize;
    uint64_t sgeAddr;
    uint64_t writeSize;
    uint8_t srcChipId = INVALID_CHIP_ID;
};

struct RemoteSegInfo {
    uint64_t segAddr;
    uint64_t segOffset;
    std::string host;
    int32_t port;
    uint8_t dstChipId = INVALID_CHIP_ID;
};

struct UrmaWriteFailure {
    std::optional<int> providerStatus;
    std::optional<int> cqeStatus;
};

class UrmaSendLaneLease;
class UrmaConnection;
class UbPortHealthMonitor;

using RemainingTime = std::function<int64_t()>;
using ErrorHandler = std::function<Status(Status &)>;

}  // namespace mooncake::fast_ub_transport
