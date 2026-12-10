#pragma once

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>  // Ubuntu
#else
#include <json/json.h>  // CentOS
#endif
#include <yaml-cpp/yaml.h>

#include <cstdint>
#include <mutex>
#include <string>
#include <unordered_map>
#include <ylt/easylog.hpp>

#include "ascii_string.h"

namespace mooncake {
class DefaultConfig {
   public:
    struct Node {
        YAML::Node yaml_node_;
        Json::Value json_value_;
    };

    enum ConfigType {
        YAML = 1,
        JSON = 2,
        UNKNOWN = 3,
    };

   public:
    void Load();
    /**
     * @brief GetInt32 retrieves an integer value from the configuration
     * @param key The key to look up in the configuration
     * @param val Pointer to store the retrieved value
     * @param default_value Default value to return if the key is not found
     * @note If the key is not found, default_value will be assigned to val
     */
    void GetInt32(const std::string& key, int32_t* val,
                  int32_t default_value = 0) const;

    /**
     * @brief GetInt32 retrieves an unsigned integer value from the
     * configuration
     * @param key The key to look up in the configuration
     * @param val Pointer to store the retrieved value
     * @param default_value Default value to return if the key is not found
     * @note If the key is not found, default_value will be assigned to val
     */
    void GetUInt32(const std::string& key, uint32_t* val,
                   uint32_t default_value = 0) const;

    /**
     * @brief GetInt64 retrieves a 64-bit integer value from the configuration
     * @param key The key to look up in the configuration
     * @param val Pointer to store the retrieved value
     * @param default_value Default value to return if the key is not found
     * @note If the key is not found, default_value will be assigned to val
     */
    void GetInt64(const std::string& key, int64_t* val,
                  int64_t default_value = 0) const;

    /**
     * @brief GetInt64 retrieves a 64-bit unsigned integer value from the
     * configuration
     * @param key The key to look up in the configuration
     * @param val Pointer to store the retrieved value
     * @param default_value Default value to return if the key is not found
     * @note If the key is not found, default_value will be assigned to val
     */
    void GetUInt64(const std::string& key, uint64_t* val,
                   uint64_t default_value = 0) const;

    /**
     * @brief GetDurationMs retrieves a duration value from the configuration
     * and converts it to milliseconds.
     * @param key The key to look up in the configuration
     * @param val Pointer to store the retrieved value in milliseconds
     * @param default_value Default value to return if the key is not found
     * @note Duration strings may use ms, s, m, or h as suffixes. Bare numbers
     * are interpreted as milliseconds.
     */
    void GetDurationMs(const std::string& key, uint64_t* val,
                       uint64_t default_value = 0) const;

    /**
     * @brief GetDouble retrieves a double value from the configuration
     * @param key The key to look up in the configuration
     * @param val Pointer to store the retrieved value
     * @param default_value Default value to return if the key is not found
     * @note If the key is not found, default_value will be assigned to val
     */
    void GetDouble(const std::string& key, double* val,
                   double default_value = 0.0) const;

    /**
     * @brief GetFloat retrieves a float value from the configuration
     * @param key The key to look up in the configuration
     * @param val Pointer to store the retrieved value
     * @param default_value Default value to return if the key is not found
     * @note If the key is not found, default_value will be assigned to val
     */
    void GetFloat(const std::string& key, float* val,
                  float default_value = 0.0f) const;

    /**
     * @brief GetBool retrieves a boolean value from the configuration
     * @param key The key to look up in the configuration
     * @param val Pointer to store the retrieved value
     * @param default_value Default value to return if the key is not found
     * @note If the key is not found, default_value will be assigned to val
     */
    void GetBool(const std::string& key, bool* val,
                 bool default_value = false) const;

    /**
     * @brief GetString retrieves a string value from the configuration
     * @param key The key to look up in the configuration
     * @param val Pointer to store the retrieved value
     * @param default_value Default value to return if the key is not found
     * @note If the key is not found, default_value will be assigned to val
     */
    void GetString(const std::string& key, std::string* val,
                   const std::string& default_value = "") const;

    [[nodiscard]] bool Contains(const std::string& key) const {
        return data_.find(key) != data_.end();
    }

    void SetPath(const std::string& path) { path_ = path; }

   private:
    void processNode(const YAML::Node& node, std::string key);

    void processNode(const Json::Value& node, std::string key);

    void loadFromYAML();

    void loadFromJSON();

    bool getValue(const std::string& key, Node* node) const {
        auto it = data_.find(key);
        if (it != data_.end()) {
            *node = it->second;
            return true;
        }
        return false;
    }

   private:
    std::string path_;
    ConfigType type_;
    std::unordered_map<std::string, Node> data_;
};

// usage: export MC_YLT_LOG_LEVEL=info or export MC_YLT_LOG_LEVEL=debug etc.
inline void init_ylt_log_level() {
    // The default YLT logger queues records on an async appender that does not
    // start a consumer until init_log. That consumer notifies outside its mutex
    // and waits on an approximate queue size, so one record can sit unwritten
    // until a later log wakes it. This console logger has no file to batch, so
    // install a synchronous appender instead. Initialize once: another
    // init_log would replace the appender.
    static std::once_flag logger_initialized;
    std::call_once(logger_initialized, [] {
        easylog::init_log(easylog::Severity::WARN, "", false, true);
    });

    const char* env_level = std::getenv("MC_YLT_LOG_LEVEL");
    if (!env_level || !*env_level) {
        // default is WARN
        easylog::set_min_severity(easylog::Severity::WARN);
        return;
    }
    const std::string level_str = AsciiToLower(env_level);
    easylog::Severity severity;
    if (level_str == "trace") {
        severity = easylog::Severity::TRACE;
    } else if (level_str == "debug") {
        severity = easylog::Severity::DEBUG;
    } else if (level_str == "info") {
        severity = easylog::Severity::INFO;
    } else if (level_str == "warn" || level_str == "warning") {
        severity = easylog::Severity::WARN;
    } else if (level_str == "error") {
        severity = easylog::Severity::ERROR;
    } else if (level_str == "critical") {
        severity = easylog::Severity::CRITICAL;
    } else {
        // rollback to WARN
        severity = easylog::Severity::WARN;
    }

    easylog::set_min_severity(severity);
}

}  // namespace mooncake
