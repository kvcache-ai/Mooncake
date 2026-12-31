#pragma once

#include <chrono>
#include <optional>

namespace mooncake {

struct RpcTimeoutConfig {
    // An absent override leaves the caller's connection policy unchanged.
    std::optional<std::chrono::milliseconds> request_timeout;
    std::optional<std::chrono::milliseconds> connect_timeout;

    static RpcTimeoutConfig FromEnvironment();
};

namespace detail {
// Applies the RPC timeout overrides to any mooncake-store RPC client config.
// Shared by the client->master pool and the store->store offload pool so the
// two cannot drift. Absent overrides leave the caller's defaults in place.
// A negative request timeout disables the per-request timer.
template <typename ClientConfig>
inline void ApplyRpcTimeoutOverrides(ClientConfig& client_config,
                                     const RpcTimeoutConfig& config) {
    if (config.request_timeout.has_value()) {
        client_config.request_timeout_duration = *config.request_timeout;
    }
    if (config.connect_timeout.has_value()) {
        client_config.connect_timeout_duration = *config.connect_timeout;
    }
}
}  // namespace detail

}  // namespace mooncake
