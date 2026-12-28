#include "transfer_submitter_config.h"

#include <glog/logging.h>

#include <algorithm>
#include <cctype>

#include "bool_parser.h"
#include "environ.h"
#include "environment_value_parser.h"
#include "environment_variables.h"

namespace mooncake {

TransferSubmitterConfig TransferSubmitterConfig::FromEnvironment() {
    TransferSubmitterConfig config;
    auto value =
        Environ::Read(TransferSubmitterEnvironmentVariables::MC_STORE_MEMCPY);
    if (value.has_value()) {
        std::transform(value->begin(), value->end(), value->begin(),
                       [](unsigned char c) { return std::tolower(c); });
        const auto parsed =
            TryParseBool(*value, {.trim_ascii_whitespace = false});
        // Reject enable/disable, which only the shared parser accepts.
        if (parsed.has_value() && *value != "enable" && *value != "disable") {
            config.memcpy_enabled_override = *parsed;
        } else {
            LOG(WARNING) << "Invalid value for MC_STORE_MEMCPY: " << *value
                         << ", defaulting to enabled";
            config.memcpy_enabled_override = true;
        }
    }

    if (const auto raw = Environ::Read(
            TransferSubmitterEnvironmentVariables::MC_STORE_BATCH_CHUNK_SLICES);
        raw && !raw->empty()) {
        if (const auto parsed = TryParseEnvironmentValue<size_t>(*raw)) {
            config.batch_chunk_slices = *parsed;
        } else {
            LOG(WARNING) << "Invalid value for MC_STORE_BATCH_CHUNK_SLICES: "
                         << *raw << ", defaulting to "
                         << kDefaultBatchChunkSlices;
        }
    }
    return config;
}

}  // namespace mooncake
