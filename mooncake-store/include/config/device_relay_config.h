#pragma once

#include <cstddef>
#include <cstdint>

namespace mooncake {

struct DeviceRelayConfig {
    // Device memory to reserve for staging; 0 leaves the relay off.
    size_t staging_bytes = 0;
    // Largest piece moved in one round. Half of the slots stage this
    // client's own transfers, the other half serve its peers.
    size_t slot_bytes = 16ull << 20;
    // Device holding the staging memory; negative keeps the current one.
    int32_t device_id = -1;
    // Also relay to other processes on this host.
    bool same_host = false;
    // Smaller transfers stay on the transfer engine.
    size_t min_bytes = 0;

    static DeviceRelayConfig FromEnvironment();
};

}  // namespace mooncake
