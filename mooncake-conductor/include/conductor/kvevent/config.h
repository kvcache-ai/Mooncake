#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <vector>

#include "conductor/common/types.h"

namespace mooncake::conductor::kvevent {

// Startup-only configuration. Do not add these fields to the RPC ServiceConfig.
struct StaticServiceConfig {
    common::ServiceConfig service;
    // nullopt means a legacy config; an empty value is a configured but
    // invalid address. Neither case prevents subscribing to KV events.
    std::optional<std::string> engine_http_base_url;
};

struct ConductorRuntimeOptions {
    bool require_vllm_metrics_for_mamba = false;
    bool require_sglang_server_info = false;
};

// Loads the static service list from CONDUCTOR_CONFIG_PATH (default
// ~/.mooncake/conductor_config.json).
//  - .yaml and .yml use YAML, other paths use JSON/JSONC;
//  - file missing/unreadable: warn, return empty list (do not exit);
//  - config parse failure: log error and exit(1);
//  - unknown service type: log error, skip the entry;
//  - *http_server_port is set from the file's http_server_port field;
//    an absent field leaves the port as 0.
//  - *rpc_server_port is set from the file's rpc_server_port field;
//    an absent field keeps the caller's incoming value (an explicit 0
//    disables the RPC channel).
//  - *max_blocks_per_context (when non-null) is set from the file's
//    max_blocks_per_context field; an absent field keeps the caller's
//    incoming value, 0 disables capacity eviction, and a negative or
//    non-integer value logs an error and exits(1).
//  - *runtime_options (when non-null) is updated from optional boolean fields
//    require_vllm_metrics_for_mamba and require_sglang_server_info; absent
//    fields keep the caller's incoming values, while non-boolean values log
//    an error and exit(1).
std::vector<StaticServiceConfig> ParseConfig(
    int* http_server_port, int* rpc_server_port,
    size_t* max_blocks_per_context = nullptr,
    ConductorRuntimeOptions* runtime_options = nullptr);

}  // namespace mooncake::conductor::kvevent
