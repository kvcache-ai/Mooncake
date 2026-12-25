#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>
#include <vector>

namespace mooncake {

struct DeviceRelayConfig {
    // Device memory to reserve for staging on each device; 0 leaves the
    // relay off.
    size_t staging_bytes = 0;
    // Largest piece moved in one round. Half of a device's slots stage this
    // client's own transfers, the other half serve its peers.
    size_t slot_bytes = 16ull << 20;
    // Devices holding staging memory; empty means every visible device.
    std::vector<int32_t> devices;
    // Also relay to other processes on this host.
    bool same_host = false;
    // Smaller transfers stay on the transfer engine.
    size_t min_bytes = 0;

    static DeviceRelayConfig FromEnvironment();
};

// "0,2,3" as device ids, each once and in the order given. Nullopt for
// anything that is not a list of non-negative integers.
std::optional<std::vector<int32_t>> ParseDeviceRelayDevices(
    std::string_view text);

}  // namespace mooncake
