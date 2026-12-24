#include "client/p2p_client_config_builder.h"

#include "environ.h"

namespace mooncake {

std::string P2PClientConfigBuilder::resolve_runtime_config_source_(
    const std::string& runtime_config) {
    if (!runtime_config.empty()) {
        return runtime_config;
    }
    return Environ::Process().get("MC_RUNTIME_CONFIG").value_or("");
}

}  // namespace mooncake
