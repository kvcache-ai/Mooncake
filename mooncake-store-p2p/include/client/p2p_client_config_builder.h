#pragma once

#include <algorithm>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <map>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <unordered_map>
#include <glog/logging.h>
#include <json/json.h>
#include <ylt/util/tl/expected.hpp>

#include "bool_parser.h"
#include "client/p2p_client_config.h"
#include "common/byte_size.h"
#include "common/types.h"
#include "integer_parser.h"

namespace mooncake {

class P2PClientConfigBuilder {
   public:
    static DummyClientConfig build_dummy(
        size_t mem_pool_size, size_t local_buffer_size,
        const std::string& real_client_addr, const std::string& ipc_socket_path,
        uint16_t dummy_heartbeat_rpc_port = 0) {
        DummyClientConfig config;
        config.mem_pool_size = mem_pool_size;
        config.local_buffer_size = local_buffer_size;
        config.real_client_addr = real_client_addr;
        config.ipc_socket_path = ipc_socket_path;
        config.dummy_heartbeat_rpc_port = dummy_heartbeat_rpc_port;
        return config;
    }

    static constexpr const char* DEFAULT_TIERED_BACKEND_CONFIG_PATH =
        "conf/data_manager.json";

    static tl::expected<P2PClientConfig, ErrorCode> build_p2p_real_client(
        const std::string& local_hostname,
        const std::string& metadata_connstring,
        const std::string& protocol = "tcp",
        const std::optional<std::string>& rdma_devices = std::nullopt,
        const std::string& master_server_entry = "127.0.0.1:50051",
        const std::string& tiered_backend_config_json =
            DEFAULT_TIERED_BACKEND_CONFIG_PATH,
        uint64_t local_buffer_size = 0,
        const std::shared_ptr<TransferEngine>& transfer_engine = nullptr,
        const std::string& ipc_socket_path = "",
        uint16_t client_rpc_port = 12345, uint32_t rpc_thread_num = 2,
        size_t route_cache_max_memory_bytes = 0,
        uint64_t route_cache_ttl_ms = 60 * 1000,
        const std::string& local_transfer_mode = "te",
        size_t local_io_worker_num = 32, uint16_t http_port = 9003,
        bool enable_http_server = true,
        const std::map<std::string, std::string>& labels = {},
        size_t async_sender_thread_count = 4,
        size_t async_max_batch_size = 2000, size_t async_route_queue_size = 0,
        uint32_t p2p_key_lease_duration_ms = 0,
        uint32_t p2p_key_lease_scan_interval_ms = 0,
        const std::string& p2p_transfer_direction_mode = "reverse",
        const std::string& runtime_config = "",
        bool enable_metric_collection = true,
        uint64_t metric_report_interval_seconds = 60,
        const std::string& redis_cluster_id = DEFAULT_CLUSTER_ID,
        const std::string& redis_password = "", int redis_db_index = 0,
        int redis_master_view_ttl_sec = 4, int redis_heartbeat_interval_sec = 1,
        const std::string& redis_username = "", uint16_t heartbeat_rpc_port = 0,
        size_t te_async_poll_worker_num = 32, bool start_local_only = false,
        size_t business_coro_worker_num = 32,
        int32_t heartbeat_rpc_timeout_ms = 1000) {
        if (heartbeat_rpc_timeout_ms <= 0) {
            LOG(ERROR) << "heartbeat_rpc_timeout_ms must be positive, got "
                       << heartbeat_rpc_timeout_ms
                       << ", error=" << ErrorCode::INVALID_PARAMS;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (!IsP2PDataProtocol(protocol)) {
            LOG(ERROR) << "unsupported_protocol protocol=" << protocol
                       << ", error=" << ErrorCode::INVALID_PARAMS;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        P2PClientConfig config;
        config.local_hostname = local_hostname;
        config.metadata_connstring = metadata_connstring;
        config.protocol = protocol;
        config.rdma_devices = rdma_devices;
        config.master_server_entry = master_server_entry;
        config.local_buffer_size = local_buffer_size;
        config.transfer_engine = transfer_engine;
        config.ipc_socket_path = ipc_socket_path;
        config.labels = labels;
        config.http_port = http_port;
        config.enable_http_server = enable_http_server;
        config.enable_metric_collection = enable_metric_collection;
        config.metric_report_interval_seconds = metric_report_interval_seconds;
        const std::string rc_source =
            resolve_runtime_config_source_(runtime_config);
        if (!rc_source.empty()) {
            config.runtime_config_json = load_json_config_(rc_source);
            if (config.runtime_config_json.isNull() ||
                !config.runtime_config_json.isObject()) {
                LOG(ERROR)
                    << "P2P runtime configuration must be a JSON object, error="
                    << ErrorCode::INVALID_PARAMS;
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
            }
        }
        fill_redis_discovery_config_(config, redis_cluster_id, redis_password,
                                     redis_db_index, redis_master_view_ttl_sec,
                                     redis_heartbeat_interval_sec,
                                     redis_username);
        config.client_rpc_port = client_rpc_port;
        config.rpc_thread_num = rpc_thread_num;
        config.route_cache_max_memory_bytes = route_cache_max_memory_bytes;
        config.route_cache_ttl_ms = route_cache_ttl_ms;
        auto parsed_local_mode =
            parse_p2p_local_transfer_mode_(local_transfer_mode);
        if (!parsed_local_mode) {
            LOG(ERROR) << "Invalid P2P local_transfer_mode, error="
                       << ErrorCode::INVALID_PARAMS;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        config.local_transfer_mode = *parsed_local_mode;
        config.local_io_worker_num = local_io_worker_num;
        config.te_async_poll_worker_num = te_async_poll_worker_num;
        config.business_coro_worker_num = business_coro_worker_num;
        config.start_local_only = start_local_only;
        config.async_sender_thread_count = async_sender_thread_count;
        config.async_max_batch_size = async_max_batch_size;
        config.async_route_queue_size = async_route_queue_size;

        Json::Value tiered_config =
            load_json_config_(tiered_backend_config_json);

        if (!tiered_config.isObject() || !tiered_config["tiers"].isArray() ||
            tiered_config["tiers"].empty()) {
            LOG(ERROR) << "P2P tier configuration requires a non-empty tiers "
                          "array, error="
                       << ErrorCode::INVALID_PARAMS;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        config.tiered_backend_config = tiered_config;

        if (p2p_key_lease_duration_ms > 0) {
            config.p2p_key_lease_duration_ms = p2p_key_lease_duration_ms;
        }
        if (p2p_key_lease_scan_interval_ms > 0) {
            config.p2p_key_lease_scan_interval_ms =
                p2p_key_lease_scan_interval_ms;
        }
        auto parsed_direction =
            parse_p2p_transfer_direction_mode_(p2p_transfer_direction_mode);
        if (!parsed_direction) {
            LOG(ERROR) << "Invalid p2p_transfer_direction_mode, error="
                       << ErrorCode::INVALID_PARAMS;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        config.transfer_direction_mode = *parsed_direction;

        config.heartbeat_rpc_port = heartbeat_rpc_port;
        config.heartbeat_rpc_timeout_ms = heartbeat_rpc_timeout_ms;
        return config;
    }

    static tl::expected<P2PClientConfig, ErrorCode> build_p2p_real_client(
        const std::unordered_map<std::string, std::string>& config) {
        std::string local_hostname =
            get_config_str_(config, DictP2P::LOCAL_HOSTNAME);
        std::string metadata_server =
            get_config_str_(config, DictP2P::METADATA_SERVER);
        std::string protocol = get_config_str_(config, DictP2P::PROTOCOL,
                                               DictP2P::DEFAULT_PROTOCOL);
        std::string rdma_devices_str =
            get_config_str_(config, DictP2P::RDMA_DEVICES);
        std::optional<std::string> rdma_devices =
            rdma_devices_str.empty()
                ? std::nullopt
                : std::optional<std::string>(rdma_devices_str);
        std::string master_server_addr =
            get_config_str_(config, DictP2P::MASTER_SERVER_ADDR,
                            DictP2P::DEFAULT_MASTER_SERVER_ADDR);
        std::string tiered_backend_config =
            get_config_str_(config, DictP2P::TIERED_BACKEND_CONFIG,
                            DEFAULT_TIERED_BACKEND_CONFIG_PATH);
        auto local_buffer_size =
            get_config_size_(config, DictP2P::LOCAL_BUFFER_SIZE,
                             DictP2P::DEFAULT_LOCAL_BUFFER_SIZE);
        std::string ipc_socket_path =
            get_config_str_(config, DictP2P::IPC_SOCKET_PATH);
        auto client_rpc_port = get_config_integer_<uint16_t>(
            config, DictP2P::CLIENT_RPC_PORT, DictP2P::DEFAULT_CLIENT_RPC_PORT);
        auto rpc_thread_num = get_config_integer_<uint32_t>(
            config, DictP2P::RPC_THREAD_NUM, DictP2P::DEFAULT_RPC_THREAD_NUM);
        auto route_cache_max_memory =
            get_config_size_(config, DictP2P::ROUTE_CACHE_MAX_MEMORY_BYTES,
                             DictP2P::DEFAULT_ROUTE_CACHE_MAX_MEMORY_BYTES);
        auto route_cache_ttl_ms =
            get_config_integer_<uint64_t>(config, DictP2P::ROUTE_CACHE_TTL_MS,
                                          DictP2P::DEFAULT_ROUTE_CACHE_TTL_MS);
        std::string local_transfer_mode =
            get_config_str_(config, DictP2P::LOCAL_TRANSFER_MODE,
                            DictP2P::DEFAULT_LOCAL_TRANSFER_MODE);
        auto local_io_worker_num =
            get_config_integer_<size_t>(config, DictP2P::LOCAL_IO_WORKER_NUM,
                                        DictP2P::DEFAULT_LOCAL_IO_WORKER_NUM);
        auto te_async_poll_worker_num = get_config_integer_<size_t>(
            config, DictP2P::TE_ASYNC_POLL_WORKER_NUM,
            DictP2P::DEFAULT_TE_ASYNC_POLL_WORKER_NUM);
        auto business_coro_worker_num = get_config_integer_<size_t>(
            config, DictP2P::BUSINESS_CORO_WORKER_NUM,
            DictP2P::DEFAULT_BUSINESS_CORO_WORKER_NUM);
        auto async_sender_thread_count = get_config_integer_<size_t>(
            config, DictP2P::ASYNC_SENDER_THREAD_COUNT,
            DictP2P::DEFAULT_ASYNC_SENDER_THREAD_COUNT);
        auto async_max_batch_size =
            get_config_integer_<size_t>(config, DictP2P::ASYNC_MAX_BATCH_SIZE,
                                        DictP2P::DEFAULT_ASYNC_MAX_BATCH_SIZE);
        auto async_route_queue_size = get_config_integer_<size_t>(
            config, DictP2P::ASYNC_ROUTE_QUEUE_SIZE,
            DictP2P::DEFAULT_ASYNC_ROUTE_QUEUE_SIZE);
        std::string runtime_config =
            get_config_str_(config, DictP2P::RUNTIME_CONFIG);
        bool enable_metric_collection =
            get_config_bool_(config, DictP2P::ENABLE_METRIC_COLLECTION,
                             DictP2P::DEFAULT_ENABLE_METRIC_COLLECTION);
        auto metric_report_interval_seconds = get_config_integer_<uint64_t>(
            config, DictP2P::METRIC_REPORT_INTERVAL_SECONDS,
            DictP2P::DEFAULT_METRIC_REPORT_INTERVAL_SECONDS);
        auto redis_config = get_redis_discovery_config_(config);
        auto heartbeat_rpc_port =
            get_config_integer_<uint16_t>(config, DictP2P::HEARTBEAT_RPC_PORT,
                                          DictP2P::DEFAULT_HEARTBEAT_RPC_PORT);
        auto heartbeat_rpc_timeout_ms = get_config_integer_<int32_t>(
            config, DictP2P::HEARTBEAT_RPC_TIMEOUT_MS, 1000);
        auto http_port =
            get_config_integer_<uint16_t>(config, "http_port", 9003);
        bool enable_http_server =
            get_config_bool_(config, "enable_http_server", true);
        auto key_lease_duration_ms = get_config_integer_<uint32_t>(
            config, "p2p_key_lease_duration_ms", 0);
        auto key_lease_scan_interval_ms = get_config_integer_<uint32_t>(
            config, "p2p_key_lease_scan_interval_ms", 0);
        auto transfer_direction_mode =
            get_config_str_(config, "p2p_transfer_direction_mode", "reverse");

        if (!local_buffer_size || !client_rpc_port || !rpc_thread_num ||
            !route_cache_max_memory || !route_cache_ttl_ms ||
            !local_io_worker_num || !te_async_poll_worker_num ||
            !business_coro_worker_num || !async_sender_thread_count ||
            !async_max_batch_size || !async_route_queue_size ||
            !metric_report_interval_seconds || !heartbeat_rpc_port ||
            !heartbeat_rpc_timeout_ms || !http_port || !key_lease_duration_ms ||
            !key_lease_scan_interval_ms || !redis_config) {
            LOG(ERROR) << "Failed to parse P2P numeric configuration, error="
                       << ErrorCode::INVALID_PARAMS;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }

        auto result = build_p2p_real_client(
            local_hostname, metadata_server, protocol, rdma_devices,
            master_server_addr, tiered_backend_config, *local_buffer_size,
            nullptr, ipc_socket_path, *client_rpc_port, *rpc_thread_num,
            *route_cache_max_memory, *route_cache_ttl_ms, local_transfer_mode,
            *local_io_worker_num, *http_port, enable_http_server, {},
            *async_sender_thread_count, *async_max_batch_size,
            *async_route_queue_size, *key_lease_duration_ms,
            *key_lease_scan_interval_ms, transfer_direction_mode,
            runtime_config, enable_metric_collection,
            *metric_report_interval_seconds, redis_config->cluster_id,
            redis_config->password, redis_config->db_index,
            redis_config->master_view_ttl_sec,
            redis_config->heartbeat_interval_sec, redis_config->username,
            *heartbeat_rpc_port, *te_async_poll_worker_num,
            get_config_bool_(config, DictP2P::START_LOCAL_ONLY, false),
            *business_coro_worker_num, *heartbeat_rpc_timeout_ms);
        if (!result) {
            LOG(ERROR) << "P2P dict configuration is invalid: "
                       << result.error();
        }
        return result;
    }

   private:
    static std::string resolve_runtime_config_source_(
        const std::string& runtime_config);

    struct RedisDiscoveryConfig {
        std::string cluster_id = DEFAULT_CLUSTER_ID;
        std::string username;
        std::string password;
        int db_index = 0;
        int master_view_ttl_sec = 4;
        int heartbeat_interval_sec = 1;
    };

    struct DictP2P {
        // Keys
        static constexpr const char* LOCAL_HOSTNAME = "local_hostname";
        static constexpr const char* METADATA_SERVER = "metadata_server";
        static constexpr const char* LOCAL_BUFFER_SIZE = "local_buffer_size";
        static constexpr const char* PROTOCOL = "protocol";
        static constexpr const char* RDMA_DEVICES = "rdma_devices";
        static constexpr const char* MASTER_SERVER_ADDR = "master_server_addr";
        static constexpr const char* IPC_SOCKET_PATH = "ipc_socket_path";
        static constexpr const char* START_LOCAL_ONLY = "start_local_only";
        static constexpr const char* TIERED_BACKEND_CONFIG =
            "tiered_backend_config";
        static constexpr const char* CLIENT_RPC_PORT = "client_rpc_port";
        static constexpr const char* RPC_THREAD_NUM = "rpc_thread_num";
        static constexpr const char* ROUTE_CACHE_MAX_MEMORY_BYTES =
            "route_cache_max_memory_bytes";
        static constexpr const char* ROUTE_CACHE_TTL_MS = "route_cache_ttl_ms";
        static constexpr const char* LOCAL_TRANSFER_MODE =
            "local_transfer_mode";
        static constexpr const char* LOCAL_IO_WORKER_NUM =
            "local_io_worker_num";
        static constexpr const char* TE_ASYNC_POLL_WORKER_NUM =
            "te_async_poll_worker_num";
        static constexpr const char* BUSINESS_CORO_WORKER_NUM =
            "business_coro_worker_num";
        static constexpr const char* ASYNC_SENDER_THREAD_COUNT =
            "async_sender_thread_count";
        static constexpr const char* ASYNC_MAX_BATCH_SIZE =
            "async_max_batch_size";
        static constexpr const char* ASYNC_ROUTE_QUEUE_SIZE =
            "async_route_queue_size";
        // Defaults
        static constexpr size_t DEFAULT_LOCAL_BUFFER_SIZE = 1024 * 1024 * 16;
        static constexpr const char* DEFAULT_PROTOCOL = "tcp";
        static constexpr const char* DEFAULT_MASTER_SERVER_ADDR =
            "127.0.0.1:50051";
        static constexpr uint16_t DEFAULT_CLIENT_RPC_PORT = 12345;
        static constexpr uint32_t DEFAULT_RPC_THREAD_NUM = 2;
        static constexpr size_t DEFAULT_ROUTE_CACHE_MAX_MEMORY_BYTES = 0;
        static constexpr uint64_t DEFAULT_ROUTE_CACHE_TTL_MS = 1ULL * 60 * 1000;
        static constexpr const char* DEFAULT_LOCAL_TRANSFER_MODE = "te";
        static constexpr size_t DEFAULT_LOCAL_IO_WORKER_NUM = 32;
        static constexpr size_t DEFAULT_TE_ASYNC_POLL_WORKER_NUM = 32;
        static constexpr size_t DEFAULT_BUSINESS_CORO_WORKER_NUM = 32;
        static constexpr size_t DEFAULT_ASYNC_SENDER_THREAD_COUNT = 4;
        static constexpr size_t DEFAULT_ASYNC_MAX_BATCH_SIZE = 2000;
        static constexpr size_t DEFAULT_ASYNC_ROUTE_QUEUE_SIZE = 0;

        static constexpr const char* RUNTIME_CONFIG = "runtime_config";
        static constexpr const char* REDIS_CLUSTER_ID = "redis_cluster_id";
        static constexpr const char* REDIS_USERNAME = "redis_username";
        static constexpr const char* REDIS_PASSWORD = "redis_password";
        static constexpr const char* REDIS_DB_INDEX = "redis_db_index";
        static constexpr const char* REDIS_MASTER_VIEW_TTL_SEC =
            "redis_master_view_ttl_sec";
        static constexpr const char* REDIS_HEARTBEAT_INTERVAL_SEC =
            "redis_heartbeat_interval_sec";
        static constexpr const char* METRIC_REPORT_INTERVAL_SECONDS =
            "metric_report_interval_seconds";
        static constexpr const char* ENABLE_METRIC_COLLECTION =
            "enable_metric_collection";
        static constexpr const char* HEARTBEAT_RPC_PORT = "heartbeat_rpc_port";
        static constexpr const char* HEARTBEAT_RPC_TIMEOUT_MS =
            "heartbeat_rpc_timeout_ms";
        static constexpr uint64_t DEFAULT_METRIC_REPORT_INTERVAL_SECONDS = 60;
        static constexpr bool DEFAULT_ENABLE_METRIC_COLLECTION = true;
        static constexpr uint16_t DEFAULT_HEARTBEAT_RPC_PORT = 0;
    };

    static std::string get_config_str_(
        const std::unordered_map<std::string, std::string>& config,
        const std::string& key, const std::string& default_value = "") {
        auto it = config.find(key);
        return (it != config.end()) ? it->second : default_value;
    }

    // Byte capacities only; counts, ports and durations use
    // get_config_integer_.
    static std::optional<size_t> get_config_size_(
        const std::unordered_map<std::string, std::string>& config,
        const std::string& key, size_t default_value) {
        auto it = config.find(key);
        if (it == config.end()) {
            return default_value;
        }
        auto parsed = TryStringToByteSize(it->second);
        if (!parsed) {
            LOG(ERROR) << "Invalid size value for config key '" << key
                       << "': " << it->second;
            return std::nullopt;
        }
        return static_cast<size_t>(*parsed);
    }

    template <typename Integer>
    static std::optional<Integer> get_config_integer_(
        const std::unordered_map<std::string, std::string>& config,
        const std::string& key, Integer default_value) {
        auto it = config.find(key);
        if (it == config.end()) {
            return default_value;
        }
        auto parsed = TryParseInteger<Integer>(
            it->second,
            {.trim_ascii_whitespace = true, .allow_leading_plus = true});
        if (!parsed) {
            LOG(ERROR) << "Invalid integer value for config key '" << key
                       << "': " << it->second;
        }
        return parsed;
    }

    static bool get_config_bool_(
        const std::unordered_map<std::string, std::string>& config,
        const std::string& key, bool default_value) {
        auto it = config.find(key);
        if (it == config.end()) {
            return default_value;
        }
        const auto parsed = TryParseBool(it->second);
        if (parsed) {
            return *parsed;
        }
        LOG(WARNING) << "Invalid boolean value for config key '" << key
                     << "': " << it->second
                     << ", using default: " << default_value;
        return default_value;
    }

    static tl::expected<RedisDiscoveryConfig, ErrorCode>
    get_redis_discovery_config_(
        const std::unordered_map<std::string, std::string>& config) {
        RedisDiscoveryConfig redis_config;
        redis_config.cluster_id = get_config_str_(
            config, DictP2P::REDIS_CLUSTER_ID, DEFAULT_CLUSTER_ID);
        redis_config.username =
            get_config_str_(config, DictP2P::REDIS_USERNAME);
        redis_config.password =
            get_config_str_(config, DictP2P::REDIS_PASSWORD);
        auto db_index = get_config_integer_<int>(
            config, DictP2P::REDIS_DB_INDEX, redis_config.db_index);
        auto view_ttl =
            get_config_integer_<int>(config, DictP2P::REDIS_MASTER_VIEW_TTL_SEC,
                                     redis_config.master_view_ttl_sec);
        auto heartbeat_interval = get_config_integer_<int>(
            config, DictP2P::REDIS_HEARTBEAT_INTERVAL_SEC,
            redis_config.heartbeat_interval_sec);
        if (!db_index || !view_ttl || !heartbeat_interval) {
            LOG(ERROR)
                << "Failed to parse Redis discovery integer configuration";
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        redis_config.db_index = *db_index;
        redis_config.master_view_ttl_sec = *view_ttl;
        redis_config.heartbeat_interval_sec = *heartbeat_interval;
        return redis_config;
    }

    static void fill_redis_discovery_config_(
        P2PClientConfig& config, const std::string& redis_cluster_id,
        const std::string& redis_password, int redis_db_index,
        int redis_master_view_ttl_sec, int redis_heartbeat_interval_sec,
        const std::string& redis_username) {
        config.redis_cluster_id = redis_cluster_id;
        config.redis_username = redis_username;
        config.redis_password = redis_password;
        config.redis_db_index = redis_db_index;
        config.redis_master_view_ttl_sec = redis_master_view_ttl_sec;
        config.redis_heartbeat_interval_sec = redis_heartbeat_interval_sec;
    }

    static Json::Value load_json_config_(const std::string& json_or_path) {
        Json::Value config;
        std::string json_content;

        // Determine if input is a JSON string or a file path
        std::string trimmed = json_or_path;
        size_t start = trimmed.find_first_not_of(" \t\n\r");
        if (start != std::string::npos) {
            trimmed = trimmed.substr(start);
        }

        if (!trimmed.empty() && trimmed[0] == '{') {
            // Treat as JSON string
            json_content = json_or_path;
        } else {
            // Treat as file path
            std::ifstream file(json_or_path);
            if (!file.is_open()) {
                LOG(ERROR) << "Failed to open P2P config file: "
                           << json_or_path;
                return Json::Value{};
            }
            std::ostringstream ss;
            ss << file.rdbuf();
            json_content = ss.str();
        }

        // Parse JSON
        Json::CharReaderBuilder builder;
        auto reader =
            std::unique_ptr<Json::CharReader>(builder.newCharReader());
        std::string errors;
        if (!reader->parse(json_content.data(),
                           json_content.data() + json_content.length(), &config,
                           &errors)) {
            LOG(ERROR) << "Failed to parse JSON config: " << errors;
            return Json::Value{};
        }
        return config;
    }

    static std::optional<LocalTransferMode> parse_p2p_local_transfer_mode_(
        std::string mode) {
        std::transform(
            mode.begin(), mode.end(), mode.begin(),
            [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        if (mode == "memcpy") {
            return LocalTransferMode::MEMCPY;
        }
        if (mode == "te") {
            return LocalTransferMode::TE;
        }
        LOG(ERROR) << "Invalid p2p local transfer mode: " << mode
                   << ". Expected 'memcpy' or 'te'.";
        return std::nullopt;
    }

    static std::optional<TransferDirectionMode>
    parse_p2p_transfer_direction_mode_(std::string mode) {
        std::transform(
            mode.begin(), mode.end(), mode.begin(),
            [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        if (mode == "reverse") {
            return TransferDirectionMode::REVERSE;
        }
        if (mode == "forward") {
            return TransferDirectionMode::FORWARD;
        }
        LOG(ERROR) << "Invalid p2p transfer direction mode: " << mode;
        return std::nullopt;
    }
};

}  // namespace mooncake
