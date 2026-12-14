#include "config/device_relay_config.h"

#include <limits>

#include <glog/logging.h>

#include "environ.h"
#include "environment_variables.h"

namespace mooncake {

DeviceRelayConfig DeviceRelayConfig::FromEnvironment() {
    using Variables = DeviceRelayEnvironmentVariables;
    constexpr uint64_t kMiB = 1ull << 20;
    DeviceRelayConfig config;
    const uint64_t size_mb =
        Environ::ReadOr(Variables::MC_STORE_DEVICE_RELAY_SIZE_MB, uint64_t{0});
    if (size_mb == 0) return config;

    const uint64_t slot_mb = Environ::ReadOr(
        Variables::MC_STORE_DEVICE_RELAY_SLOT_MB, config.slot_bytes / kMiB);
    // One slot for each role is the least the relay can run with.
    if (slot_mb == 0 || size_mb / slot_mb < 2 ||
        size_mb > std::numeric_limits<size_t>::max() / kMiB) {
        LOG(WARNING) << "MC_STORE_DEVICE_RELAY_SIZE_MB=" << size_mb
                     << " does not hold two slots of " << slot_mb
                     << " MiB, device relay stays off";
        return config;
    }
    config.staging_bytes = size_mb * kMiB;
    config.slot_bytes = slot_mb * kMiB;

    const int64_t device =
        Environ::ReadOr(Variables::MC_STORE_DEVICE_RELAY_DEVICE, int64_t{-1});
    if (device >= 0 && device <= std::numeric_limits<int32_t>::max())
        config.device_id = static_cast<int32_t>(device);
    config.same_host =
        Environ::ReadOr(Variables::MC_STORE_DEVICE_RELAY_SAME_HOST, false);
    config.min_bytes = Environ::ReadOr(
        Variables::MC_STORE_DEVICE_RELAY_MIN_BYTES, uint64_t{0});
    return config;
}

}  // namespace mooncake
