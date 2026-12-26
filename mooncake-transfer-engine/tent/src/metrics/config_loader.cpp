// Copyright 2025 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "tent/metrics/config_loader.h"

#include <glog/logging.h>

#include <cstdlib>
#include <limits>
#include <type_traits>

namespace mooncake {
namespace tent {
namespace {

uint16_t loadHttpSetting(const json& value, const std::string& key) {
    if (value.is_number_integer() &&
        (value.is_number_unsigned() || value.get<int64_t>() > 0)) {
        const auto number = value.get<uint64_t>();
        if (number > 0 && number <= std::numeric_limits<uint16_t>::max()) {
            return static_cast<uint16_t>(number);
        }
    }
    LOG(ERROR) << key << " must be an integer in [1, 65535]";
    // Zero is rejected by validateConfig(). Preserve the invalid setting
    // instead of narrowing it into a different, valid port or thread count.
    return 0;
}

// A config-only load omits the environment. All entry points use the same
// JSON types and HTTP validation.
MetricsConfig loadSettings(const Config& config, ConfigResolver* resolver) {
    using namespace config_keys;
    const auto& keys = TentConfigKeys::all();
    MetricsConfig result;
    auto read = [&]<typename T>(const TentConfigKeys::ReportedKey<T>& key,
                                const char* name, T fallback, auto parse) {
        // HTTP settings must be validated before narrowing to uint16_t.
        std::optional<T> value;
        if constexpr (std::is_same_v<T, uint16_t>) {
            const auto raw = resolver ? resolver->raw(config, key)
                                      : config.get<json>(key.path, nullptr);
            if (!raw.is_null()) value = loadHttpSetting(raw, key.path);
        } else {
            value = resolver ? resolver->tryGet(config, key)
                             : config.tryGet<T>(key.path);
        }
        if (!resolver) return value.value_or(fallback);

        // JSON wins. Preserve the environment text even when it is shadowed
        // or the parser falls back to the module default.
        if (const char* raw = resolver->env.get(name)) {
            resolver->observe(key, name, raw);
            const std::optional<T> parsed = parse(raw);
            if (!parsed) {
                LOG(WARNING) << "Ignoring invalid value for " << name;
            } else if (!value) {
                value = parsed;
                resolver->select(key, name);
            }
        }
        if (!value) resolver->select(key, "native_default");
        T resolved = value.value_or(fallback);
        resolver->resolve(key, resolved, fallback);
        return resolved;
    };

    result.enabled = read(keys.metrics_enabled, ENV_METRICS_ENABLED,
                          result.enabled, ConfigHelper::tryParseBool);
    result.http_host =
        read(keys.metrics_http_host, ENV_METRICS_HTTP_HOST, result.http_host,
             [](const char* raw) { return raw; });
    result.report_interval_seconds =
        read(keys.metrics_report_interval, ENV_METRICS_REPORT_INTERVAL,
             result.report_interval_seconds, ConfigHelper::tryParseInt);
    result.http_port = read(keys.metrics_http_port, ENV_METRICS_HTTP_PORT,
                            result.http_port, ConfigHelper::tryParsePort);
    result.http_server_threads =
        read(keys.metrics_http_server_threads, ENV_METRICS_HTTP_SERVER_THREADS,
             result.http_server_threads,
             [](const char* raw) -> std::optional<uint16_t> {
                 auto n = ConfigHelper::tryParseInt(raw);
                 if (!n || *n <= 0 || *n > std::numeric_limits<uint16_t>::max())
                     return std::nullopt;
                 return static_cast<uint16_t>(*n);
             });
    return result;
}

}  // namespace

MetricsConfig MetricsConfigLoader::loadFromConfig(const Config& config) {
    auto metrics_config = loadSettings(config, nullptr);
    LOG(INFO) << "Loaded metrics config from Config object: enabled="
              << metrics_config.enabled
              << ", port=" << metrics_config.http_port;

    return metrics_config;
}

MetricsConfig MetricsConfigLoader::loadFromEnvironment() {
    auto metrics_config = loadWithDefaults();
    LOG(INFO) << "Loaded metrics config from environment: enabled="
              << metrics_config.enabled
              << ", port=" << metrics_config.http_port;

    return metrics_config;
}

MetricsConfig MetricsConfigLoader::loadWithDefaults(const Config* config) {
    ConfigResolver resolver;
    return loadWithDefaults(config, resolver);
}

MetricsConfig MetricsConfigLoader::loadWithDefaults(const Config* config,
                                                    ConfigResolver& resolver) {
    if (config) return loadSettings(*config, &resolver);
    return loadSettings(Config{}, &resolver);
}

bool MetricsConfigLoader::validateConfig(const MetricsConfig& config,
                                         std::string* error_msg) {
    // Validate port range (http_port is uint16_t, so max is 65535)
    if (config.http_port == 0) {
        if (error_msg) {
            *error_msg = "Invalid HTTP port: 0 (must be 1-65535)";
        }
        return false;
    }

    // Validate HTTP server threads
    if (config.http_server_threads == 0) {
        if (error_msg) {
            *error_msg = "Invalid HTTP server threads: must be > 0";
        }
        return false;
    }

    return true;
}

MetricsConfig MetricsConfigLoader::getDefaultConfig() {
    MetricsConfig config;
    // Default values are already set in the struct definition
    return config;
}

}  // namespace tent
}  // namespace mooncake
