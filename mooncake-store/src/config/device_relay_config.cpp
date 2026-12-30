#include "config/device_relay_config.h"

#include <algorithm>
#include <limits>
#include <string>

#include <glog/logging.h>

#include "ascii_string.h"
#include "environ.h"
#include "environment_variables.h"
#include "integer_parser.h"

namespace mooncake {

std::optional<std::vector<int32_t>> ParseDeviceRelayDevices(
    std::string_view text) {
    std::vector<int32_t> devices;
    while (true) {
        const size_t comma = text.find(',');
        const auto id = TryParseInteger<int32_t>(
            text.substr(0, comma), {.trim_ascii_whitespace = true});
        if (!id || *id < 0) return std::nullopt;
        if (std::find(devices.begin(), devices.end(), *id) == devices.end())
            devices.push_back(*id);
        if (comma == std::string_view::npos) return devices;
        text.remove_prefix(comma + 1);
    }
}

DeviceRelayConfig DeviceRelayConfig::FromEnvironment() {
    using Variables = DeviceRelayEnvironmentVariables;
    constexpr uint64_t kMiB = 1ull << 20;
    DeviceRelayConfig config;
    const uint64_t size_mb =
        Environ::ReadOr(Variables::MC_STORE_DEVICE_RELAY_SIZE_MB, uint64_t{0});
    if (size_mb == 0) return config;

    const uint64_t slot_mb = Environ::ReadOr(
        Variables::MC_STORE_DEVICE_RELAY_SLOT_MB, config.slot_bytes / kMiB);
    // One slot for each role is the least a device can run with.
    if (slot_mb == 0 || size_mb / slot_mb < 2 ||
        size_mb > std::numeric_limits<size_t>::max() / kMiB) {
        LOG(WARNING) << "MC_STORE_DEVICE_RELAY_SIZE_MB=" << size_mb
                     << " does not hold two slots of " << slot_mb
                     << " MiB, device relay stays off";
        return config;
    }
    config.staging_bytes = size_mb * kMiB;
    config.slot_bytes = slot_mb * kMiB;

    const std::string devices = Environ::ReadOr(
        Variables::MC_STORE_DEVICE_RELAY_DEVICES, std::string());
    if (!TrimAsciiWhitespace(devices).empty()) {
        auto parsed = ParseDeviceRelayDevices(devices);
        if (!parsed) {
            LOG(WARNING) << "MC_STORE_DEVICE_RELAY_DEVICES=" << devices
                         << " is not a list of device ids, device relay "
                            "stays off";
            return DeviceRelayConfig();
        }
        config.devices = std::move(*parsed);
    }
    config.same_host =
        Environ::ReadOr(Variables::MC_STORE_DEVICE_RELAY_SAME_HOST, false);
    config.min_bytes = Environ::ReadOr(
        Variables::MC_STORE_DEVICE_RELAY_MIN_BYTES, uint64_t{0});
    return config;
}

}  // namespace mooncake
