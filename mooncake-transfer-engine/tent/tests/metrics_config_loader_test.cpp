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

#include <gtest/gtest.h>

#include <cstdlib>
#include <limits>
#include <string>
#include <vector>

#include "tent/metrics/config_loader.h"

namespace mooncake {
namespace tent {
namespace {

//------------------------------------------------------------------------------
// Helper class for managing environment variables in tests
//------------------------------------------------------------------------------

class EnvVarGuard {
   public:
    EnvVarGuard(const char* name, const char* value) : name_(name) {
        const char* old = std::getenv(name);
        if (old) {
            old_value_ = old;
            had_value_ = true;
        }
        setenv(name, value, 1);
    }

    ~EnvVarGuard() {
        if (had_value_) {
            setenv(name_.c_str(), old_value_.c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

   private:
    std::string name_;
    std::string old_value_;
    bool had_value_ = false;
};

//------------------------------------------------------------------------------
// MetricsConfig Default Values Tests
//------------------------------------------------------------------------------

TEST(MetricsConfigLoaderTest, GetDefaultConfigReturnsExpectedDefaults) {
    MetricsConfig config = MetricsConfigLoader::getDefaultConfig();

    EXPECT_FALSE(config.enabled);
    EXPECT_EQ(config.http_host, "0.0.0.0");
    EXPECT_EQ(config.http_port, 9100);
    EXPECT_EQ(config.http_server_threads, 2);
    EXPECT_EQ(config.report_interval_seconds, 30);
}

//------------------------------------------------------------------------------
// MetricsConfigLoader::loadFromConfig Tests
//------------------------------------------------------------------------------

TEST(MetricsConfigLoaderTest, LoadFromConfigWithAllValues) {
    Config config;
    std::string json_content = R"({
        "metrics/enabled": true,
        "metrics/http_port": 8080,
        "metrics/http_host": "127.0.0.1",
        "metrics/http_server_threads": 4,
        "metrics/report_interval_seconds": 60
    })";
    ASSERT_TRUE(config.load(json_content).ok());

    MetricsConfig metrics_config = MetricsConfigLoader::loadFromConfig(config);

    EXPECT_TRUE(metrics_config.enabled);
    EXPECT_EQ(metrics_config.http_port, 8080);
    EXPECT_EQ(metrics_config.http_host, "127.0.0.1");
    EXPECT_EQ(metrics_config.http_server_threads, 4);
    EXPECT_EQ(metrics_config.report_interval_seconds, 60);
}

TEST(MetricsConfigLoaderTest, LoadFromConfigWithPartialValues) {
    Config config;
    std::string json_content = R"({
        "metrics/http_port": 9200
    })";
    ASSERT_TRUE(config.load(json_content).ok());

    MetricsConfig metrics_config = MetricsConfigLoader::loadFromConfig(config);

    // Only http_port should be overridden, others should be defaults
    EXPECT_FALSE(metrics_config.enabled);
    EXPECT_EQ(metrics_config.http_port, 9200);
    EXPECT_EQ(metrics_config.http_host, "0.0.0.0");
    EXPECT_EQ(metrics_config.http_server_threads, 2);
}

TEST(MetricsConfigLoaderTest, LoadFromConfigWithEmptyConfig) {
    Config config;
    std::string json_content = "{}";
    ASSERT_TRUE(config.load(json_content).ok());

    MetricsConfig metrics_config = MetricsConfigLoader::loadFromConfig(config);

    // All values should be defaults
    MetricsConfig default_config = MetricsConfigLoader::getDefaultConfig();
    EXPECT_EQ(metrics_config.enabled, default_config.enabled);
    EXPECT_EQ(metrics_config.http_port, default_config.http_port);
    EXPECT_EQ(metrics_config.http_host, default_config.http_host);
}

TEST(MetricsConfigLoaderTest, FileHttpSettingsRejectOutOfRangeValues) {
    EnvVarGuard port(config_keys::ENV_METRICS_HTTP_PORT, "9200");
    EnvVarGuard threads(config_keys::ENV_METRICS_HTTP_SERVER_THREADS, "4");
    const std::vector<json> values = {0,
                                      -1,
                                      65536,
                                      65537,
                                      4294976396ULL,
                                      std::numeric_limits<int64_t>::min(),
                                      std::numeric_limits<int64_t>::max(),
                                      std::numeric_limits<uint64_t>::max()};
    for (const auto* key : {config_keys::METRICS_HTTP_PORT,
                            config_keys::METRICS_HTTP_SERVER_THREADS}) {
        for (const auto& value : values) {
            SCOPED_TRACE(std::string(key) + "=" + value.dump());
            Config config;
            ASSERT_TRUE(config.load(json{{key, value}}.dump()).ok());
            EXPECT_FALSE(MetricsConfigLoader::validateConfig(
                MetricsConfigLoader::loadFromConfig(config)));
            // Invalid file values must not be masked by valid environment
            // settings, or wrap into a different valid port/thread count.
            EXPECT_FALSE(MetricsConfigLoader::validateConfig(
                MetricsConfigLoader::loadWithDefaults(&config)));
        }
    }
}

TEST(MetricsConfigLoaderTest, FileHttpSettingsRejectNonIntegerValues) {
    for (const auto* key : {config_keys::METRICS_HTTP_PORT,
                            config_keys::METRICS_HTTP_SERVER_THREADS}) {
        for (const auto& value : std::vector<json>{2.5, true, "8080"}) {
            SCOPED_TRACE(std::string(key) + "=" + value.dump());
            Config config;
            config.set(key, value);
            EXPECT_FALSE(MetricsConfigLoader::validateConfig(
                MetricsConfigLoader::loadFromConfig(config)));
            EXPECT_FALSE(MetricsConfigLoader::validateConfig(
                MetricsConfigLoader::loadWithDefaults(&config)));
        }
    }
}

TEST(MetricsConfigLoaderTest, FileHttpSettingsAcceptRangeBoundaries) {
    for (const int value : {1, 65535}) {
        SCOPED_TRACE(value);
        Config config;
        const json input = {
            {"metrics",
             {{"http_port", value}, {"http_server_threads", value}}}};
        ASSERT_TRUE(config.load(input.dump()).ok());
        for (const auto& loaded :
             {MetricsConfigLoader::loadFromConfig(config),
              MetricsConfigLoader::loadWithDefaults(&config)}) {
            EXPECT_TRUE(MetricsConfigLoader::validateConfig(loaded));
            EXPECT_EQ(loaded.http_port, value);
            EXPECT_EQ(loaded.http_server_threads, value);
        }
    }
}

TEST(MetricsConfigLoaderTest, FileHttpSettingsPreserveUnsetFallbacks) {
    EnvVarGuard port(config_keys::ENV_METRICS_HTTP_PORT, "9200");
    EnvVarGuard threads(config_keys::ENV_METRICS_HTTP_SERVER_THREADS, "4");
    for (const auto* input :
         {"{}",
          R"({"metrics":{"http_port":null,"http_server_threads":null}})"}) {
        Config config;
        ASSERT_TRUE(config.load(input).ok());
        const auto defaults = MetricsConfigLoader::loadFromConfig(config);
        EXPECT_EQ(defaults.http_port, 9100);
        EXPECT_EQ(defaults.http_server_threads, 2);
        const auto environment = MetricsConfigLoader::loadWithDefaults(&config);
        EXPECT_EQ(environment.http_port, 9200);
        EXPECT_EQ(environment.http_server_threads, 4);
    }
}

//------------------------------------------------------------------------------
// MetricsConfigLoader::loadFromEnvironment Tests
//------------------------------------------------------------------------------

TEST(MetricsConfigLoaderTest, LoadFromEnvironmentWithAllVars) {
    EnvVarGuard g1(config_keys::ENV_METRICS_ENABLED, "true");
    EnvVarGuard g2(config_keys::ENV_METRICS_HTTP_PORT, "9999");
    EnvVarGuard g3(config_keys::ENV_METRICS_HTTP_HOST, "192.168.1.1");
    EnvVarGuard g4(config_keys::ENV_METRICS_HTTP_SERVER_THREADS, "8");
    EnvVarGuard g5(config_keys::ENV_METRICS_REPORT_INTERVAL, "120");

    MetricsConfig config = MetricsConfigLoader::loadFromEnvironment();

    EXPECT_TRUE(config.enabled);
    EXPECT_EQ(config.http_port, 9999);
    EXPECT_EQ(config.http_host, "192.168.1.1");
    EXPECT_EQ(config.http_server_threads, 8);
    EXPECT_EQ(config.report_interval_seconds, 120);
}

TEST(MetricsConfigLoaderTest, LoadFromEnvironmentWithPartialVars) {
    EnvVarGuard g1(config_keys::ENV_METRICS_HTTP_PORT, "8888");

    MetricsConfig config = MetricsConfigLoader::loadFromEnvironment();

    EXPECT_EQ(config.http_port, 8888);
    // Other values should be defaults
    EXPECT_FALSE(config.enabled);
    EXPECT_EQ(config.http_host, "0.0.0.0");
}

TEST(MetricsConfigLoaderTest, InvalidNumericEnvironmentValuesUseDefaults) {
    EnvVarGuard g1(config_keys::ENV_METRICS_HTTP_PORT, "8080junk");
    EnvVarGuard g2(config_keys::ENV_METRICS_HTTP_SERVER_THREADS, "2x");
    EnvVarGuard g3(config_keys::ENV_METRICS_REPORT_INTERVAL, "30s");

    MetricsConfig config = MetricsConfigLoader::loadFromEnvironment();

    EXPECT_EQ(config.http_port, 9100);
    EXPECT_EQ(config.http_server_threads, 2);
    EXPECT_EQ(config.report_interval_seconds, 30);
}

TEST(MetricsConfigLoaderTest,
     ReportDistinguishesInvalidEnvironmentFromExplicitDefaults) {
    const auto* name = config_keys::ENV_METRICS_HTTP_PORT;
    auto check = [name](const char* raw, const std::string& source) {
        EnvVarGuard port(name, raw);
        ConfigResolver resolver;
        const auto config =
            MetricsConfigLoader::loadWithDefaults(nullptr, resolver);
        resolver.record(TentConfigKeys::all().metrics_http_port,
                        config.http_port);
        const auto report = json::parse(resolver.freezeReport());
        const auto& entry =
            report.at("settings").at("mooncake.tent.metrics.http_port");
        EXPECT_EQ(entry.at("resolved"), 9100);
        EXPECT_EQ(entry.at("source"), source);
        const auto& history = entry.at("history");
        ASSERT_EQ(history.size(), source == name ? 2u : 1u);
        EXPECT_EQ(history.back().at("source"), name);
        EXPECT_EQ(history.back().at("value"), raw);
    };
    check("9100", name);
    check("bad", "native_default");
}

//------------------------------------------------------------------------------
// MetricsConfigLoader::loadWithDefaults Tests
//------------------------------------------------------------------------------

TEST(MetricsConfigLoaderTest, LoadWithDefaultsNoConfigNoEnv) {
    MetricsConfig config = MetricsConfigLoader::loadWithDefaults(nullptr);

    MetricsConfig default_config = MetricsConfigLoader::getDefaultConfig();
    EXPECT_EQ(config.enabled, default_config.enabled);
    EXPECT_EQ(config.http_port, default_config.http_port);
}

TEST(MetricsConfigLoaderTest, LoadWithDefaultsConfigOverridesEnv) {
    // Set environment variable
    EnvVarGuard g1(config_keys::ENV_METRICS_HTTP_PORT, "7777");

    // Create config with different value
    Config file_config;
    std::string json_content = R"({
        "metrics/http_port": 6666
    })";
    ASSERT_TRUE(file_config.load(json_content).ok());

    // Config file should take priority over environment
    MetricsConfig config = MetricsConfigLoader::loadWithDefaults(&file_config);

    EXPECT_EQ(config.http_port, 6666);
}

TEST(MetricsConfigLoaderTest, LoadWithDefaultsEnvOverridesDefault) {
    EnvVarGuard g1(config_keys::ENV_METRICS_ENABLED, "true");
    EnvVarGuard g2(config_keys::ENV_METRICS_HTTP_PORT, "5555");

    MetricsConfig config = MetricsConfigLoader::loadWithDefaults(nullptr);

    EXPECT_TRUE(config.enabled);
    EXPECT_EQ(config.http_port, 5555);
}

TEST(MetricsConfigLoaderTest, LoadWithDefaultsConfigDisablesEnvOptIn) {
    EnvVarGuard g1(config_keys::ENV_METRICS_ENABLED, "true");

    Config file_config;
    ASSERT_TRUE(file_config.load(R"({"metrics/enabled": false})").ok());

    MetricsConfig config = MetricsConfigLoader::loadWithDefaults(&file_config);

    EXPECT_FALSE(config.enabled);
}

// Regression guard: the `metrics/latency_buckets` and `metrics/size_buckets`
// keys were removed from the default config (bucket boundaries are now
// compile-time constants in tent_metrics.h). The loader silently ignores
// unknown keys, so a config still carrying these stale keys must (a) not
// break loading and (b) still honor the real keys present alongside them.
// If a future change re-introduces a buckets field on MetricsConfig, this
// test should be extended with an explicit assertion on the loaded value.
TEST(MetricsConfigLoaderTest, StaleBucketKeysAreSilentlyIgnored) {
    Config file_config;
    // Mirror the real transfer-engine.json structure: nested "metrics" object
    // carrying both real keys and the removed stale bucket keys.
    std::string json_content = R"({
        "metrics": {
            "enabled": true,
            "http_port": 7777,
            "http_host": "0.0.0.0",
            "http_server_threads": 2,
            "report_interval_seconds": 15,
            "latency_buckets": [0.001, 0.002, 0.005],
            "size_buckets": [1024, 4096, 16384]
        }
    })";
    ASSERT_TRUE(file_config.load(json_content).ok());

    auto mc = MetricsConfigLoader::loadWithDefaults(&file_config);

    // Real keys must be honored despite the stale keys present above.
    EXPECT_TRUE(mc.enabled);
    EXPECT_EQ(mc.http_port, 7777);
    EXPECT_EQ(mc.http_host, "0.0.0.0");
    EXPECT_EQ(mc.http_server_threads, 2);
    EXPECT_EQ(mc.report_interval_seconds, 15);
    // The stale `latency_buckets` / `size_buckets` keys are silently
    // ignored: MetricsConfig has no corresponding fields (see
    // config_loader.h), so there is nothing to assert about their values.
}

//------------------------------------------------------------------------------
// MetricsConfigLoader::validateConfig Tests
//------------------------------------------------------------------------------

TEST(MetricsConfigLoaderTest, ValidateConfigValidConfig) {
    MetricsConfig config = MetricsConfigLoader::getDefaultConfig();
    std::string error_msg;

    EXPECT_TRUE(MetricsConfigLoader::validateConfig(config, &error_msg));
    EXPECT_TRUE(error_msg.empty());
}

TEST(MetricsConfigLoaderTest, ValidateConfigInvalidPortZero) {
    MetricsConfig config = MetricsConfigLoader::getDefaultConfig();
    config.http_port = 0;
    std::string error_msg;

    EXPECT_FALSE(MetricsConfigLoader::validateConfig(config, &error_msg));
    EXPECT_FALSE(error_msg.empty());
    EXPECT_NE(error_msg.find("port"), std::string::npos);
}

TEST(MetricsConfigLoaderTest, ValidateConfigInvalidThreadsZero) {
    MetricsConfig config = MetricsConfigLoader::getDefaultConfig();
    config.http_server_threads = 0;
    std::string error_msg;

    EXPECT_FALSE(MetricsConfigLoader::validateConfig(config, &error_msg));
    EXPECT_FALSE(error_msg.empty());
    EXPECT_NE(error_msg.find("threads"), std::string::npos);
}

TEST(MetricsConfigLoaderTest, ValidateConfigNullErrorMsg) {
    MetricsConfig config = MetricsConfigLoader::getDefaultConfig();
    config.http_port = 0;

    // Should not crash when error_msg is nullptr
    EXPECT_FALSE(MetricsConfigLoader::validateConfig(config, nullptr));
}

//------------------------------------------------------------------------------
// ConfigHelper Parsing Tests
//------------------------------------------------------------------------------

TEST(ConfigHelperTest, ParseBoolTrue) {
    EXPECT_TRUE(ConfigHelper::parseBool("true", false));
    EXPECT_TRUE(ConfigHelper::parseBool("TRUE", false));
    EXPECT_TRUE(ConfigHelper::parseBool("True", false));
    EXPECT_TRUE(ConfigHelper::parseBool("1", false));
    EXPECT_TRUE(ConfigHelper::parseBool("yes", false));
    EXPECT_TRUE(ConfigHelper::parseBool("YES", false));
}

TEST(ConfigHelperTest, ParseBoolFalse) {
    EXPECT_FALSE(ConfigHelper::parseBool("false", true));
    EXPECT_FALSE(ConfigHelper::parseBool("FALSE", true));
    EXPECT_FALSE(ConfigHelper::parseBool("False", true));
    EXPECT_FALSE(ConfigHelper::parseBool("0", true));
    EXPECT_FALSE(ConfigHelper::parseBool("no", true));
    EXPECT_FALSE(ConfigHelper::parseBool("NO", true));
}

TEST(ConfigHelperTest, ParseBoolInvalid) {
    EXPECT_TRUE(ConfigHelper::parseBool("invalid", true));
    EXPECT_FALSE(ConfigHelper::parseBool("invalid", false));
}

TEST(ConfigHelperTest, ParseIntValid) {
    EXPECT_EQ(ConfigHelper::parseInt("42", 0), 42);
    EXPECT_EQ(ConfigHelper::parseInt("-10", 0), -10);
    EXPECT_EQ(ConfigHelper::parseInt("0", 100), 0);
}

TEST(ConfigHelperTest, ParseIntInvalid) {
    EXPECT_EQ(ConfigHelper::parseInt("not-a-number", 99), 99);
    EXPECT_EQ(ConfigHelper::parseInt("", 50), 50);
    EXPECT_EQ(ConfigHelper::parseInt("42x", 99), 99);
}

TEST(ConfigHelperTest, ParsePortValid) {
    EXPECT_EQ(ConfigHelper::parsePort("8080", 0), 8080);
    EXPECT_EQ(ConfigHelper::parsePort("65535", 0), 65535);
    EXPECT_EQ(ConfigHelper::parsePort("1", 0), 1);
}

TEST(ConfigHelperTest, ParsePortInvalid) {
    EXPECT_EQ(ConfigHelper::parsePort("not-a-port", 9100), 9100);
    EXPECT_EQ(ConfigHelper::parsePort("", 9100), 9100);
    EXPECT_EQ(ConfigHelper::parsePort("8080junk", 9100), 9100);
}

TEST(ConfigHelperTest, ParseDoubleArrayValid) {
    auto result = ConfigHelper::parseDoubleArray("1.0,2.5,3.14");
    ASSERT_EQ(result.size(), 3);
    EXPECT_DOUBLE_EQ(result[0], 1.0);
    EXPECT_DOUBLE_EQ(result[1], 2.5);
    EXPECT_DOUBLE_EQ(result[2], 3.14);
}

TEST(ConfigHelperTest, ParseDoubleArrayEmpty) {
    auto result = ConfigHelper::parseDoubleArray("");
    EXPECT_TRUE(result.empty());
}

TEST(ConfigHelperTest, ParseDoubleArraySingleValue) {
    auto result = ConfigHelper::parseDoubleArray("42.0");
    ASSERT_EQ(result.size(), 1);
    EXPECT_DOUBLE_EQ(result[0], 42.0);
}

//------------------------------------------------------------------------------
// Config Keys Constants Tests
//------------------------------------------------------------------------------

TEST(ConfigKeysTest, ConfigKeyConstants) {
    // Verify config key constants are correctly defined
    EXPECT_STREQ(config_keys::METRICS_ENABLED, "metrics/enabled");
    EXPECT_STREQ(config_keys::METRICS_HTTP_PORT, "metrics/http_port");
    EXPECT_STREQ(config_keys::METRICS_HTTP_HOST, "metrics/http_host");
    EXPECT_STREQ(config_keys::METRICS_HTTP_SERVER_THREADS,
                 "metrics/http_server_threads");
    EXPECT_STREQ(config_keys::METRICS_REPORT_INTERVAL,
                 "metrics/report_interval_seconds");
}

TEST(ConfigKeysTest, EnvVarConstants) {
    // Verify environment variable constants are correctly defined
    EXPECT_STREQ(config_keys::ENV_METRICS_ENABLED, "TENT_METRICS_ENABLED");
    EXPECT_STREQ(config_keys::ENV_METRICS_HTTP_PORT, "TENT_METRICS_HTTP_PORT");
    EXPECT_STREQ(config_keys::ENV_METRICS_HTTP_HOST, "TENT_METRICS_HTTP_HOST");
    EXPECT_STREQ(config_keys::ENV_METRICS_HTTP_SERVER_THREADS,
                 "TENT_METRICS_HTTP_SERVER_THREADS");
    EXPECT_STREQ(config_keys::ENV_METRICS_REPORT_INTERVAL,
                 "TENT_METRICS_REPORT_INTERVAL");
}

}  // namespace
}  // namespace tent
}  // namespace mooncake
