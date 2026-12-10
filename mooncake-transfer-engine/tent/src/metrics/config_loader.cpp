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

namespace mooncake {
namespace tent {
namespace {

uint16_t loadHttpSetting(const Config& config, const char* key,
                         uint16_t default_value) {
    const auto value = config.get<json>(key, default_value);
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

}  // namespace

void MetricsConfigLoader::applyEnvironmentOverrides(MetricsConfig& config) {
    if (const char* env_val = std::getenv(config_keys::ENV_METRICS_ENABLED)) {
        config.enabled = ConfigHelper::parseBool(env_val, config.enabled);
    }

    if (const char* env_val = std::getenv(config_keys::ENV_METRICS_HTTP_PORT)) {
        config.http_port = ConfigHelper::parsePort(env_val, config.http_port);
    }

    if (const char* env_val = std::getenv(config_keys::ENV_METRICS_HTTP_HOST)) {
        config.http_host = env_val;
    }

    if (const char* env_val =
            std::getenv(config_keys::ENV_METRICS_REPORT_INTERVAL)) {
        config.report_interval_seconds =
            ConfigHelper::parseInt(env_val, config.report_interval_seconds);
    }

    if (const char* env_val =
            std::getenv(config_keys::ENV_METRICS_HTTP_SERVER_THREADS)) {
        int threads =
            ConfigHelper::parseInt(env_val, config.http_server_threads);
        if (threads > 0 && threads <= 65535) {
            config.http_server_threads = static_cast<uint16_t>(threads);
        }
    }
}

MetricsConfig MetricsConfigLoader::loadFromConfig(const Config& config) {
    MetricsConfig metrics_config = getDefaultConfig();

    // Load basic settings from Config object
    metrics_config.enabled =
        config.get(config_keys::METRICS_ENABLED, metrics_config.enabled);
    metrics_config.http_port = loadHttpSetting(
        config, config_keys::METRICS_HTTP_PORT, metrics_config.http_port);
    metrics_config.http_host =
        config.get(config_keys::METRICS_HTTP_HOST, metrics_config.http_host);
    metrics_config.http_server_threads =
        loadHttpSetting(config, config_keys::METRICS_HTTP_SERVER_THREADS,
                        metrics_config.http_server_threads);
    metrics_config.report_interval_seconds =
        config.get(config_keys::METRICS_REPORT_INTERVAL,
                   metrics_config.report_interval_seconds);

    LOG(INFO) << "Loaded metrics config from Config object: enabled="
              << metrics_config.enabled
              << ", port=" << metrics_config.http_port;

    return metrics_config;
}

MetricsConfig MetricsConfigLoader::loadFromEnvironment() {
    MetricsConfig metrics_config = getDefaultConfig();
    applyEnvironmentOverrides(metrics_config);

    LOG(INFO) << "Loaded metrics config from environment: enabled="
              << metrics_config.enabled
              << ", port=" << metrics_config.http_port;

    return metrics_config;
}

MetricsConfig MetricsConfigLoader::loadWithDefaults(const Config* config) {
    // Priority: Config file > Environment variables > Defaults

    // 1. Start with defaults
    MetricsConfig metrics_config = getDefaultConfig();

    // 2. Override with environment variables
    applyEnvironmentOverrides(metrics_config);

    // 3. Override with file config (highest priority)
    if (config) {
        metrics_config.enabled =
            config->get(config_keys::METRICS_ENABLED, metrics_config.enabled);
        metrics_config.http_port = loadHttpSetting(
            *config, config_keys::METRICS_HTTP_PORT, metrics_config.http_port);
        metrics_config.http_host = config->get(config_keys::METRICS_HTTP_HOST,
                                               metrics_config.http_host);
        metrics_config.http_server_threads =
            loadHttpSetting(*config, config_keys::METRICS_HTTP_SERVER_THREADS,
                            metrics_config.http_server_threads);
        metrics_config.report_interval_seconds =
            config->get(config_keys::METRICS_REPORT_INTERVAL,
                        metrics_config.report_interval_seconds);
    }

    return metrics_config;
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
