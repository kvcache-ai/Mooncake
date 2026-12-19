#include "config/offload_read_chunk_config.h"

#include <glog/logging.h>

#include <algorithm>

#include "environ.h"
#include "environment_value_parser.h"
#include "environment_variables.h"

namespace mooncake {

namespace {

// Parses a boolean switch (1/0, true/false, yes/no, on/off); an unset or
// empty variable keeps `value`, an invalid one keeps it with a warning.
void ReadSwitch(const EnvironmentVariable<std::string> &variable, bool &value) {
    const auto raw = Environ::Read(variable);
    if (!raw || raw->empty()) return;
    if (const auto parsed = TryParseEnvironmentValue<bool>(*raw)) {
        value = *parsed;
    } else {
        LOG(WARNING) << "Invalid value for " << variable.name << ": " << *raw
                     << ", using default " << (value ? "1" : "0");
    }
}

}  // namespace

OffloadReadChunkConfig OffloadReadChunkConfig::FromEnvironment() {
    using Variables = OffloadReadChunkEnvironmentVariables;
    OffloadReadChunkConfig config;

    if (const auto raw =
            Environ::Read(Variables::MOONCAKE_OFFLOAD_READ_CHUNK_BYTES);
        raw && !raw->empty()) {
        if (const auto value = TryParseEnvironmentValue<uint64_t>(*raw)) {
            config.chunk_bytes = *value;
        } else {
            LOG(WARNING)
                << "Invalid value for MOONCAKE_OFFLOAD_READ_CHUNK_BYTES: "
                << *raw << ", using default " << config.chunk_bytes;
        }
    }

    if (const auto raw =
            Environ::Read(Variables::MOONCAKE_OFFLOAD_READ_CHUNK_CONCURRENCY);
        raw && !raw->empty()) {
        if (const auto value = TryParseEnvironmentValue<size_t>(*raw)) {
            config.chunk_concurrency =
                std::clamp<size_t>(*value, 1, kMaxChunkConcurrency);
            if (config.chunk_concurrency != *value) {
                LOG(WARNING)
                    << "MOONCAKE_OFFLOAD_READ_CHUNK_CONCURRENCY=" << *raw
                    << " is outside 1.." << kMaxChunkConcurrency << ", using "
                    << config.chunk_concurrency;
            }
        } else {
            LOG(WARNING)
                << "Invalid value for MOONCAKE_OFFLOAD_READ_CHUNK_CONCURRENCY: "
                << *raw << ", using default " << config.chunk_concurrency;
        }
    }

    ReadSwitch(Variables::MOONCAKE_OFFLOAD_READ_POOL, config.pool);
    ReadSwitch(Variables::MOONCAKE_OFFLOAD_READ_OVERLAP_DRAM,
               config.overlap_dram);

    if (const auto raw =
            Environ::Read(Variables::MOONCAKE_OFFLOAD_READ_CHUNK_RETRIES);
        raw && !raw->empty()) {
        if (const auto value = TryParseEnvironmentValue<size_t>(*raw)) {
            config.chunk_retries = std::min<size_t>(*value, kMaxChunkRetries);
            if (config.chunk_retries != *value) {
                LOG(WARNING) << "MOONCAKE_OFFLOAD_READ_CHUNK_RETRIES=" << *raw
                             << " is outside 0.." << kMaxChunkRetries
                             << ", using " << config.chunk_retries;
            }
        } else {
            LOG(WARNING)
                << "Invalid value for MOONCAKE_OFFLOAD_READ_CHUNK_RETRIES: "
                << *raw << ", using default " << config.chunk_retries;
        }
    }
    return config;
}

}  // namespace mooncake
