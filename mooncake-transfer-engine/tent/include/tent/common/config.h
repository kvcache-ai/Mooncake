// Copyright 2024 KVCache.AI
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

#ifndef TENT_CONFIG_H
#define TENT_CONFIG_H

#include <glog/logging.h>
#include <tent/thirdparty/nlohmann/json.h>
#include <tent/common/status.h>
#include <tent/common/types.h>

#include <algorithm>
#include <array>
#include <cassert>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

namespace mooncake {
namespace tent {
using json = nlohmann::json;

class Config {
    static const char kDelimiter = '/';

   public:
    template <typename T>
    std::optional<T> tryGet(const std::string& key_path) const {
        std::lock_guard<std::mutex> lock(mutex_);
        if (key_path.empty()) return std::nullopt;
        // Try nested path lookup by splitting on kDelimiter
        const json* node = &config_data_;
        std::string::size_type start = 0;
        bool nested_found = true;
        while (start < key_path.size()) {
            auto pos = key_path.find(kDelimiter, start);
            auto segment = key_path.substr(start, pos - start);
            start = (pos == std::string::npos) ? key_path.size() : pos + 1;
            if (segment.empty()) continue;
            auto it = node->find(segment);
            if (it == node->end()) {
                nested_found = false;
                break;
            }
            node = &(*it);
        }
        if (nested_found && !node->is_null()) {
            try {
                return node->get<T>();
            } catch (...) {
            }
        }
        // Fallback: try flat key lookup at top level
        auto flat_it = config_data_.find(key_path);
        if (flat_it != config_data_.end() && !flat_it->is_null()) {
            try {
                return flat_it->get<T>();
            } catch (...) {
            }
        }
        return std::nullopt;
    }

    template <typename T>
    T get(const std::string& key_path, const T& default_value) const {
        return tryGet<T>(key_path).value_or(default_value);
    }

    std::string get(const std::string& key, const char* def) const {
        return get<std::string>(key, std::string(def));
    }

    bool contains(const std::string& key_path) const {
        std::lock_guard<std::mutex> lock(mutex_);
        if (key_path.empty()) return false;

        const json* node = &config_data_;
        std::string::size_type start = 0;
        bool nested_found = true;
        while (start < key_path.size()) {
            auto pos = key_path.find(kDelimiter, start);
            auto segment = key_path.substr(start, pos - start);
            start = (pos == std::string::npos) ? key_path.size() : pos + 1;
            if (segment.empty()) continue;
            auto it = node->find(segment);
            if (it == node->end()) {
                nested_found = false;
                break;
            }
            node = &(*it);
        }
        if (nested_found && !node->is_null()) {
            return true;
        }

        auto flat_it = config_data_.find(key_path);
        return flat_it != config_data_.end() && !flat_it->is_null();
    }

    template <typename T>
    std::vector<T> getArray(const std::string& key) const {
        return get<std::vector<T>>(key, {});
    }

    template <typename T>
    void set(const std::string& key_path, const T& value) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (key_path.empty()) return;
        // Navigate/create nested path by splitting on kDelimiter
        json* node = &config_data_;
        std::string::size_type start = 0;
        while (start < key_path.size()) {
            auto pos = key_path.find(kDelimiter, start);
            auto segment = key_path.substr(start, pos - start);
            start = (pos == std::string::npos) ? key_path.size() : pos + 1;
            if (segment.empty()) continue;
            node = &(*node)[segment];
        }
        *node = value;
    }

    // Set a config value from a string with automatic type inference.
    // Recognizes "true"/"false" (case-insensitive) as booleans and
    // pure-integer strings as long long, falling back to std::string.
    void setFromString(const std::string& key, const std::string& value) {
        // Boolean detection (case-insensitive)
        {
            std::string lower = value;
            std::transform(lower.begin(), lower.end(), lower.begin(),
                           [](unsigned char c) { return std::tolower(c); });
            if (lower == "true") {
                set(key, true);
                return;
            }
            if (lower == "false") {
                set(key, false);
                return;
            }
        }
        // Integer detection
        if (!value.empty()) {
            try {
                size_t pos = 0;
                long long int_val = std::stoll(value, &pos);
                if (pos == value.size()) {
                    set(key, int_val);
                    return;
                }
            } catch (const std::exception&) {
                // Not an integer, fall through
            }
        }
        // Fallback: store as string
        set(key, value);
    }

    Status load(const std::string& content);

    Status loadFile(const std::string& file_path);

    std::string dump(int indent = 2) const;

    // If key_path resolves to a JSON value, dump it into *out and return true.
    bool dumpSubtree(const std::string& key_path, std::string* out) const;

    // Capture the complete configuration while holding a single lock. The
    // returned object is independently owned and exposed as const so readers
    // can share one coherent, immutable view of the configuration.
    std::shared_ptr<const Config> freeze() const;

    // Return canonical slash-delimited paths for every configured value.
    // Arrays and empty objects are treated as values rather than traversed.
    std::vector<std::string> paths() const;

   private:
    friend class ConfigResolver;
    json config_data_;
    mutable std::mutex mutex_;
};

// Bootstrap-only MNNVL controls. Defaults preserve the existing transport.
struct MnnvlConfig {
    bool require_fabric{false};
    bool completion_event_pool{false};
    size_t completion_event_pool_capacity{256};
    bool gpu_wait{false};
    bool egm_enabled{false};
};

Status parseMnnvlConfig(const Config& config, MnnvlConfig& options);

// A missing variable is cached too. Only used during construction.
class ConfigEnvironment {
   public:
    const char* get(const char* name);

   private:
    std::map<std::string, std::optional<std::string>> values_;
};

// Immutable declarations shared by all engines. Constructing a key also
// registers its path for document normalization and source tracking.
class TentConfigKeys {
   public:
    struct Field {
        std::string path;
        bool reported;
        std::string alias_path;
    };

   private:
    std::vector<Field> fields_;
    TentConfigKeys();
    TentConfigKeys(const TentConfigKeys&) = delete;

   public:
    template <typename T, bool Report = false>
    struct Key {
        const std::string path;
        // Module-owned and dynamic defaults are supplied at resolution.
        const std::optional<T> fallback;

        Key(TentConfigKeys& owner, std::string name,
            std::optional<T> value = std::nullopt, std::string alias_path = {})
            : path(std::move(name)), fallback(std::move(value)) {
            owner.fields_.push_back({path, Report, std::move(alias_path)});
        }
    };
    template <typename T>
    using ReportedKey = Key<T, true>;

    // Output only. There is no corresponding input to normalize or trace.
    template <typename T>
    struct DerivedKey {
        const std::string path;
    };

    static const TentConfigKeys& all();
    const auto& fields() const { return fields_; }
    const ReportedKey<bool>& transportEnable(TransportType type) const {
        assert(type > UNSPEC && type < kNumTransportTypes);
        return transport_enables_[type - 1];
    }

    ReportedKey<std::string> metadata_type{*this, "metadata_type", "p2p"};
    Key<std::string> metadata_servers{*this, "metadata_servers", ""};
    ReportedKey<std::string> local_segment_name{*this, "local_segment_name",
                                                ""};
    ReportedKey<std::string> log_level{*this, "log_level", "info"};
    ReportedKey<std::string> rpc_server_hostname{*this, "rpc_server_hostname",
                                                 ""};
    ReportedKey<uint16_t> rpc_server_port{*this, "rpc_server_port", 0};
    ReportedKey<size_t> rpc_server_threads{*this, "rpc_server_threads"};

    ReportedKey<bool> merge_requests{*this, "merge_requests", true};
    ReportedKey<size_t> submit_segment_size{*this, "submit_segment_size", 1024};
    ReportedKey<bool> enable_runtime_queue{*this, "enable_runtime_queue",
                                           false};
    ReportedKey<bool> enable_progress_worker{*this, "enable_progress_worker",
                                             false};
    ReportedKey<int> max_failover_attempts{*this, "max_failover_attempts"};
    ReportedKey<bool> enable_auto_failover_on_poll{
        *this, "enable_auto_failover_on_poll"};
    ReportedKey<size_t> batch_submit_threads{*this, "batch_submit/threads"};
    ReportedKey<size_t> batch_submit_min_descriptors{
        *this, "batch_submit/min_descriptors"};

    ReportedKey<std::vector<std::string>> rdma_whitelist{
        *this, "topology/rdma_whitelist", std::vector<std::string>{}};
    ReportedKey<std::vector<std::string>> rdma_blacklist{
        *this, "topology/rdma_blacklist", std::vector<std::string>{}};
    ReportedKey<int> rdma_num_lanes{*this, "transports/rdma/num_lanes"};
    ReportedKey<int> rdma_num_cq_list{*this,
                                      "transports/rdma/device/num_cq_list"};
    ReportedKey<int> rdma_qp_mul_factor{
        *this, "transports/rdma/endpoint/qp_mul_factor"};
    ReportedKey<int> rdma_num_workers{*this,
                                      "transports/rdma/workers/num_workers"};
    ReportedKey<uint8_t> rdma_port{*this, "transports/rdma/device/port"};
    ReportedKey<int> rdma_gid_index{*this, "transports/rdma/device/gid_index"};
    ReportedKey<int> rdma_max_cqe{*this, "transports/rdma/device/max_cqe"};
    ReportedKey<int> rdma_max_qp_wr{*this,
                                    "transports/rdma/endpoint/max_qp_wr"};
    ReportedKey<int> rdma_max_sge{*this, "transports/rdma/endpoint/max_sge"};
    ReportedKey<size_t> rdma_path_mtu{*this,
                                      "transports/rdma/endpoint/path_mtu"};
    ReportedKey<int> rdma_signal_interval{
        *this, "transports/rdma/endpoint/signal_interval"};
    ReportedKey<int> rdma_block_size{*this,
                                     "transports/rdma/workers/block_size"};
    Key<std::vector<json>> rdma_qp_pools{
        *this, "transports/rdma/endpoint/qp_pools", std::vector<json>{}};
    DerivedKey<int> rdma_data_qp_count{
        "transports/rdma/endpoint/data_qp_count"};
    ReportedKey<bool> rdma_smart_scheduling{
        *this, "transports/rdma/enable_smart_scheduling", false};
    ReportedKey<bool> rdma_enable_notifications{
        *this, "transports/rdma/endpoint/enable_notifications", true};
    ReportedKey<bool> force_tcp{*this, "transports/force_tcp", false};
    ReportedKey<bool> force_fabric{*this, "transports/force_fabric", false};

    ReportedKey<bool> metrics_enabled{*this, "metrics/enabled"};
    ReportedKey<std::string> metrics_http_host{*this, "metrics/http_host"};
    ReportedKey<uint16_t> metrics_http_port{*this, "metrics/http_port"};
    ReportedKey<uint16_t> metrics_http_server_threads{
        *this, "metrics/http_server_threads"};
    ReportedKey<uint32_t> metrics_report_interval{
        *this, "metrics/report_interval_seconds"};

   private:
    std::vector<ReportedKey<bool>> transport_enables_;
};

// One resolver per engine construction. Only the frozen report survives it.
class ConfigResolver {
   public:
    Status prepare(Config& config);
    ConfigEnvironment env;

    // Preserve presence for optional fields. The consumer calls resolve()
    // after choosing its default or validating a raw JSON value.
    template <typename View, typename T, bool Report>
    std::optional<T> tryGet(const View& config,
                            const TentConfigKeys::Key<T, Report>& key) const {
        return config.template tryGet<T>(key.path);
    }

    template <typename View, typename T, bool Report>
    json raw(const View& config,
             const TentConfigKeys::Key<T, Report>& key) const {
        return config.template get<json>(key.path, nullptr);
    }

    template <typename View, typename T, bool Report>
    T get(const View& config, const TentConfigKeys::Key<T, Report>& key,
          const T& fallback) {
        auto candidate = tryGet(config, key);
        if (!candidate) selectDefault(key);
        auto value = candidate.value_or(fallback);
        if constexpr (Report) resolve(key, value, fallback);
        return value;
    }

    template <typename View, typename T, bool Report>
    T get(const View& config, const TentConfigKeys::Key<T, Report>& key) {
        assert(key.fallback);
        return get(config, key, *key.fallback);
    }

    // Observe each external input once. Restores and derived writes only
    // change the selection, never the list of inputs.
    template <typename T>
    void observe(const TentConfigKeys::ReportedKey<T>& key,
                 const std::string& source, const json& value) {
        traces_[key.path].observe(source, value);
    }

    template <typename T, bool Report>
    void select(const TentConfigKeys::Key<T, Report>& key,
                const std::string& source) {
        if constexpr (Report) traces_[key.path].source = source;
    }

    // Call only when a failed typed read actually falls back. Missing and
    // null inputs already have native_default as their source.
    template <typename T, bool Report>
    void selectDefault(const TentConfigKeys::Key<T, Report>& key) {
        if constexpr (Report) {
            auto& source = traces_[key.path].source;
            if (source == "native_default") return;
            LOG(WARNING) << "Invalid type for TENT setting " << key.path
                         << " from " << source << ", using native_default";
            source = "native_default";
        }
    }

    template <typename T>
    void resolve(const TentConfigKeys::ReportedKey<T>& key, const T& value,
                 const T& fallback) {
        auto& field = traces_[key.path];
        field.fallback = fallback;
        field.resolved = value;
    }

    template <typename T>
    void resolve(const TentConfigKeys::ReportedKey<T>& key, const T& value) {
        assert(key.fallback);
        resolve(key, value, *key.fallback);
    }

    // Inputs without a standalone default are reported only when supplied.
    // Commit JSON null if an observed input produced no usable value.
    template <typename T>
    void resolve(const TentConfigKeys::ReportedKey<T>& key,
                 const std::optional<T>& candidate, std::nullopt_t) {
        assert(!key.fallback);
        if (!configured(key)) return;
        auto& field = traces_[key.path];
        if (!candidate) field.source = "native_default";
        field.fallback.reset();
        field.resolved = candidate ? json(*candidate) : json(nullptr);
    }

    template <typename T>
    bool configured(const TentConfigKeys::ReportedKey<T>& key) const {
        return configuredPath(key.path);
    }

    // Read the typed decision before any runtime limits were applied.
    template <typename T>
    std::optional<T> resolved(const TentConfigKeys::ReportedKey<T>& key) const {
        const auto it = traces_.find(key.path);
        if (it == traces_.end()) return std::nullopt;
        const auto& value = it->second.resolved;
        if (!value || value->is_null()) return std::nullopt;
        return value->template get<T>();
    }

    // Snapshot each device while the transport owns the evidence. Publish
    // these observations only once the engine confirms installation.
    template <typename T>
    void observeDevice(const TentConfigKeys::ReportedKey<T>& key,
                       const std::string& device,
                       std::type_identity_t<std::optional<T>> effective,
                       const char* reason = nullptr,
                       const char* state = nullptr) {
        auto& field = traces_[key.path];
        json item = {
            {"device", device},
            {"effective", effective ? json(*effective) : json(nullptr)}};
        if (!effective)
            item["reason"] = "unavailable";
        else if (reason && field.resolved &&
                 *field.resolved != item["effective"])
            item["reason"] = reason;
        if (state) item["state"] = state;
        field.devices[device] = std::move(item);
    }

    // Only the component applying a setting can attest to its effective value.
    template <typename T>
    void record(const TentConfigKeys::ReportedKey<T>& key,
                const json& effective, const char* reason = nullptr,
                json devices = {}) {
        recordResult(key.path, effective, reason, std::move(devices));
    }
    template <typename T>
    void record(const TentConfigKeys::DerivedKey<T>& key, const T& value) {
        add(reportKey(key.path), "derived", value, value);
    }
    void record(TransportType type, bool installed);
    std::string freezeReport() const;

   private:
    struct Trace {
        json inputs = json::array();
        std::string source = "native_default";
        std::optional<json> fallback;
        std::optional<json> resolved;
        json devices;  // Indexed by device name until installation completes.
        void observe(const std::string& name, const json& value) {
            inputs.push_back({{"source", name}, {"value", value}});
        }
    };
    static std::string reportKey(const std::string& path);
    bool configuredPath(const std::string& path) const;
    void recordDevices(const std::string& path, json devices);
    void recordResult(const std::string& path, const json& effective,
                      const char* reason, json devices);
    void add(const std::string& key, const std::string& source,
             const json& resolved, const json& effective,
             const char* reason = nullptr, json history = {},
             json devices = {});

    std::map<std::string, Trace> traces_;
    json settings_ = json::object();
};

struct TransportConfig {
    enum class ForceMode { None, Tcp, Fabric };
    ForceMode force_mode = ForceMode::None;
    std::array<std::optional<bool>, kSupportedTransportTypes> enabled{};
    bool enable_mnnvl = false;

    static void applyForce(Config& config, const Config& caller,
                           ConfigResolver& resolver);
    static TransportConfig fromConfig(const Config& config, bool hp_tcp,
                                      bool enable_mnnvl,
                                      ConfigResolver& resolver);
    static bool defaultEnabled(TransportType type);
    bool isEnabled(TransportType type) const {
        return enabled[type].value_or(defaultEnabled(type));
    }
};

struct ConfigHelper {
    static Status loadDocument(Config& config, const char* setting);
    static Status applyEnvironment(Config& config, ConfigResolver& resolver);
    Status loadFromEnv(Config& config);

    static void forceTcp(Config& config);
    static void forceFabric(Config& config, const std::string& provider);

    // Use tryParse* when the caller needs to distinguish an explicit value
    // from a fallback, even when they compare equal.
    static std::optional<bool> tryParseBool(const std::string& str);
    static std::optional<int> tryParseInt(const std::string& str);
    static std::optional<uint16_t> tryParsePort(const std::string& str);

    // Strict Store policy: Fabric EGM is the only memory transport.
    static void forceMnnvlEgm(Config& config);

    // These helpers log a warning and return the supplied default on failure.
    static bool parseBool(const std::string& str, bool default_value = false);
    static int parseInt(const std::string& str, int default_value = 0);
    static uint16_t parsePort(const std::string& str,
                              uint16_t default_value = 0);
    static std::vector<double> parseDoubleArray(const std::string& str);
};

}  // namespace tent
}  // namespace mooncake

#endif  // TENT_CONFIG_H
