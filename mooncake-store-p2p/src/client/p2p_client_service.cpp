#include "client/p2p_client_service.h"
#include "client/data_manager.h"
#include "util/metric_util.h"

#include <glog/logging.h>

#include <csignal>
#include <algorithm>
#include <charconv>
#include <chrono>
#include <limits>
#include <coroutine>
#include <cstring>
#include <cstdlib>
#include <exception>
#include <memory>
#include <optional>
#include <regex>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include <async_simple/Try.h>
#include <async_simple/coro/Collect.h>
#include <async_simple/coro/Lazy.h>
#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_io/coro_io.hpp>

#include "ascii_string.h"
#include "client/p2p_kvcs_peer.h"
#include "client_auto_port_config.h"
#include "common.h"
#include "common/network.h"
#include "common/scoped_vlog_timer.h"
#include "common/utils.h"
#include "config.h"
#include "config/hugepage_config.h"
#include "environ.h"
#include "environment_variables.h"
#include "http_body_limit.h"
#include "transfer_engine.h"
#include "util/transfer_engine_utils.h"

namespace mooncake {

namespace {

constexpr const char* kEtcdPrefix = "etcd://";
constexpr const char* kRedisPrefix = "redis://";
constexpr int kDefaultHeartbeatFailureThreshold = 10;
constexpr int kMinHAHeartbeatFailureThreshold = 2;
constexpr int kHeartbeatIntervalMs = 1000;

// Max retries when AsyncWriteRevoke or AsyncUnPinKey fails on the forward path
// (e.g. after TE write failure, or read cleanup). LEASE_EXPIRED is treated as
// success; a missing owner record is already OK (idempotent).
constexpr int kRevokeRetryMaxCnt = 3;

}  // namespace

// ============================================================================
// Construction / Destruction
// ============================================================================

P2PClientService::P2PClientService(
    const std::string& metadata_connstring, uint16_t http_port,
    bool enable_http_server, const std::map<std::string, std::string>& labels,
    bool enable_metric_collection)
    : client_id_(generate_uuid()),
      metadata_connstring_(metadata_connstring),
      http_port_(http_port),
      metrics_(enable_metric_collection ? P2PClientMetric::Create(labels)
                                        : nullptr),
      master_client_(client_id_,
                     metrics_ ? &metrics_->master_client_metric : nullptr) {
    LOG(INFO) << "client_id=" << client_id_;
    if (enable_http_server) {
        try {
            http_server_ =
                std::make_unique<coro_http::coro_http_server>(1, http_port_);
            // Copied onto each connection at accept time.
            http_server_->set_max_http_body_size(kMaxHttpBodyBytes);
            LOG(INFO) << "Client HTTP server created on port " << http_port_;
        } catch (const std::exception& e) {
            LOG(ERROR) << "Failed to create client HTTP server: " << e.what();
            http_server_.reset();
            http_port_ = 0;
        }
    } else {
        LOG(INFO) << "Client HTTP server disabled";
        http_port_ = 0;
    }
    runtime_config_store_ = std::make_unique<RuntimeConfigStore>();
    kvcs_peer_ = std::make_unique<P2PKvcsPeer>(
        [this] { return !IsLocalService(); }, enable_metric_collection);
}

std::optional<std::shared_ptr<P2PClientService>> P2PClientService::Create(
    const P2PClientConfig& config) {
    const auto& resolved_metadata =
        config.transfer_engine && config.metadata_connstring.empty()
            ? config.transfer_engine->getMetadataConnectionString()
            : config.metadata_connstring;
    auto client = std::make_shared<P2PClientService>(
        resolved_metadata, config.http_port, config.enable_http_server,
        config.labels, config.enable_metric_collection);

    auto err = client->Init(config);
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "Failed to initialize P2P client service"
                   << ", ret = " << err;
        return std::nullopt;
    }

    return client;
}

tl::expected<std::string, ErrorCode> P2PClientService::GetSummaryMetrics() {
    if (!metrics_) {
        LOG(ERROR) << "Cannot get P2P client metrics summary: metrics disabled";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return metrics_->summary_metrics();
}

tl::expected<std::string, ErrorCode> P2PClientService::SerializeMetrics() {
    if (!metrics_) {
        LOG(ERROR) << "Cannot serialize P2P client metrics: metrics disabled";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::string str;
    metrics_->serialize(str);
    if (kvcs_peer_) {
        if (!str.empty() && str.back() != '\n') str.push_back('\n');
        str += kvcs_peer_->Metrics();
    }
    return str;
}

bool P2PClientService::IsHAMode(const std::string& master_server_entry) const {
    return master_server_entry.rfind(kEtcdPrefix, 0) == 0 ||
           master_server_entry.rfind(kRedisPrefix, 0) == 0;
}

void P2PClientService::SetMasterDiscoveryConfig(const P2PClientConfig& config) {
    master_view_.reset();
    master_view_entry_.clear();
    master_discovery_config_.cluster_id = config.redis_cluster_id.empty()
                                              ? DEFAULT_CLUSTER_ID
                                              : config.redis_cluster_id;
    master_discovery_config_.redis_username = config.redis_username;
    master_discovery_config_.redis_password = config.redis_password;
    master_discovery_config_.redis_db_index = config.redis_db_index;
    master_discovery_config_.redis_master_view_ttl_sec =
        config.redis_master_view_ttl_sec;
    master_discovery_config_.redis_heartbeat_interval_sec =
        config.redis_heartbeat_interval_sec;
}

ErrorCode P2PClientService::ResolveMasterAddress(
    const std::string& master_server_entry, std::string& master_address) {
    try {
        if (!master_view_ || master_view_entry_ != master_server_entry) {
            std::unique_ptr<P2PMasterView> view;
            ErrorCode connect_result = ErrorCode::INVALID_PARAMS;
            if (master_server_entry.rfind(kEtcdPrefix, 0) == 0) {
                auto etcd_view = std::make_unique<P2PEtcdMasterView>(
                    master_discovery_config_.cluster_id);
                connect_result = etcd_view->Connect(
                    master_server_entry.substr(std::strlen(kEtcdPrefix)));
                view = std::move(etcd_view);
            } else if (master_server_entry.rfind(kRedisPrefix, 0) == 0) {
                if (master_discovery_config_.redis_db_index < 0 ||
                    master_discovery_config_.redis_master_view_ttl_sec <= 0 ||
                    master_discovery_config_.redis_heartbeat_interval_sec <=
                        0 ||
                    master_discovery_config_.redis_heartbeat_interval_sec >=
                        master_discovery_config_.redis_master_view_ttl_sec) {
                    LOG(ERROR) << "Invalid Redis master discovery config";
                    return ErrorCode::INVALID_PARAMS;
                }
#ifdef STORE_USE_REDIS
                auto redis_view = std::make_unique<P2PRedisMasterView>(
                    master_discovery_config_.cluster_id,
                    master_server_entry.substr(std::strlen(kRedisPrefix)),
                    master_discovery_config_.redis_password,
                    master_discovery_config_.redis_db_index,
                    master_discovery_config_.redis_master_view_ttl_sec,
                    master_discovery_config_.redis_heartbeat_interval_sec,
                    master_discovery_config_.redis_username);
                connect_result = redis_view->Connect();
                view = std::move(redis_view);
#else
                LOG(ERROR) << "Redis discovery requires STORE_USE_REDIS";
                return ErrorCode::INVALID_PARAMS;
#endif
            }
            if (connect_result != ErrorCode::OK) {
                LOG(ERROR) << "Failed to create P2P master view for "
                           << master_server_entry << ": "
                           << toString(connect_result);
                return connect_result;
            }
            master_view_ = std::move(view);
            master_view_entry_ = master_server_entry;
        }

        ViewVersionId version = 0;
        auto result = master_view_->GetMasterView(master_address, version);
        if (result != ErrorCode::OK) {
            LOG(ERROR) << "Failed to resolve Master view, entry="
                       << master_server_entry << ", error=" << result;
            master_view_.reset();
            master_view_entry_.clear();
        }
        return result;
    } catch (const std::exception& e) {
        LOG(ERROR) << "P2P master discovery threw, entry="
                   << master_server_entry << ", what=" << e.what();
    } catch (...) {
        LOG(ERROR) << "P2P master discovery threw unknown, entry="
                   << master_server_entry;
    }
    return ErrorCode::INTERNAL_ERROR;
}

ErrorCode P2PClientService::ConnectToMaster(
    const std::string& master_server_entry) {
    if (IsHAMode(master_server_entry)) {
        std::string master_address;
        auto err = ResolveMasterAddress(master_server_entry, master_address);
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "Failed to resolve P2P master address";
            return err;
        }
        err = master_client_.Connect(master_address);
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "Failed to connect to P2P master";
        }
        return err;
    }
    auto error = master_client_.Connect(master_server_entry);
    if (error != ErrorCode::OK) {
        LOG(ERROR) << "Failed to connect to P2P master, entry="
                   << master_server_entry << ", error=" << error;
    }
    return error;
}

ErrorCode P2PClientService::StartHeartbeat() {
    if (heartbeat_thread_.joinable()) {
        LOG(WARNING) << "Heartbeat thread already running, skip starting";
        return ErrorCode::OK;
    }
    try {
        heartbeat_thread_ = std::thread([this] { HeartbeatThreadMain(); });
        return ErrorCode::OK;
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to start P2P heartbeat thread: " << e.what();
    } catch (...) {
        LOG(ERROR) << "Failed to start P2P heartbeat thread: unknown exception";
    }
    return ErrorCode::INTERNAL_ERROR;
}

void P2PClientService::HeartbeatThreadMain() {
    const int max_heartbeat_fail_count = GetHeartbeatFailureThreshold();
    const auto kHeartbeatInterval =
        std::chrono::milliseconds(kHeartbeatIntervalMs);
    LOG(INFO) << "P2P heartbeat thread start"
              << ", max_heartbeat_fail_count=" << max_heartbeat_fail_count
              << ", master_entry=" << master_server_entry_;
    int heartbeat_fail_count = 0;

    while (true) {
        MutexLocker lk(&lifecycle_mutex_);
        lifecycle_cv_.wait(lk, [this, &heartbeat_fail_count] {
            const auto state = GetServiceState();
            if (state == P2PClientServiceState::INITIALIZING ||
                state == P2PClientServiceState::LOCAL_ONLY) {
                heartbeat_fail_count = 0;
                return false;
            }
            return true;
        });
        const auto state = GetServiceState();
        if (state == P2PClientServiceState::STOPPING ||
            state == P2PClientServiceState::STOPPED) {
            return;
        }
        try {
            auto result = master_client_.Heartbeat(build_heartbeat_request());
            if (result) {
                heartbeat_fail_count = 0;
                auto event = HandleHeartbeatResponse(*result);
                if (event) {
                    (void)HandleEventLocked(*event);
                }
            } else {
                LOG(ERROR) << "Failed to send heartbeat to P2P master"
                           << ", client_id=" << client_id_
                           << ", error=" << result.error();
                if (metrics_) {
                    metrics_->heartbeat_send_failures.inc();
                }
                if (heartbeat_fail_count < max_heartbeat_fail_count) {
                    ++heartbeat_fail_count;
                }
                if (heartbeat_fail_count == max_heartbeat_fail_count &&
                    HandleEventLocked(ClientEvent::MASTER_UNREACHABLE) ==
                        ErrorCode::OK) {
                    heartbeat_fail_count = 0;
                    continue;
                }
            }
        } catch (const std::exception& e) {
            LOG(ERROR) << "Heartbeat processing threw, client_id=" << client_id_
                       << ", what=" << e.what();
        } catch (...) {
            LOG(ERROR) << "Heartbeat processing threw unknown, client_id="
                       << client_id_;
        }
        lifecycle_cv_.wait_for(lk, kHeartbeatInterval);
    }
}

std::optional<P2PClientService::ClientEvent>
P2PClientService::HandleHeartbeatResponse(
    const P2PHeartbeatResponse& response) {
    const auto previous_view_version = view_version_.load();
    if (response.view_version != previous_view_version) {
        LOG(WARNING) << "P2P master view_version changed"
                     << ", client status in master: "
                     << static_cast<int>(response.status)
                     << ", master entry: " << master_server_entry_
                     << ", master version: " << response.view_version
                     << ", client version: " << previous_view_version;
    }
    bool registration_required = false;
    for (const auto& task_result : response.task_results) {
        if (HandleHeartbeatTaskResult(task_result)) {
            registration_required = true;
        }
    }
    switch (response.status) {
        case P2PClientStatus::UNDEFINED:
            return ClientEvent::REGISTRATION_REQUIRED;
        case P2PClientStatus::HEALTH:
            if (registration_required) {
                return ClientEvent::REGISTRATION_REQUIRED;
            }
            // A promoted master may already have our registration. Only
            // EnterOnline can reset the view to an earlier epoch.
            if (response.view_version > previous_view_version &&
                GetServiceState() == P2PClientServiceState::ONLINE) {
                view_version_.store(response.view_version);
            }
            return ClientEvent::HEARTBEAT_HEALTHY;
        default:
            LOG(ERROR) << "P2P heartbeat did not report HEALTH or UNDEFINED: "
                       << static_cast<int>(response.status)
                       << ", client_id=" << client_id_;
            return std::nullopt;
    }
}

bool P2PClientService::HandleHeartbeatTaskResult(
    const HeartbeatTaskResult& task_result) {
    if (task_result.error != ErrorCode::OK) {
        LOG(ERROR) << "Failed to process heartbeat task"
                   << ", task_type=" << static_cast<int>(task_result.type)
                   << ", error=" << toString(task_result.error);
    }

    bool registration_required = false;
    if (task_result.type == HeartbeatTaskType::SYNC_SEGMENT_META &&
        std::holds_alternative<SyncSegmentMetaResult>(task_result.detail)) {
        const auto& sync_res =
            std::get<SyncSegmentMetaResult>(task_result.detail);
        for (const auto& sub : sync_res.sub_results) {
            if (sub.error == ErrorCode::SEGMENT_NOT_FOUND) {
                registration_required = true;
            }
            if (sub.error != ErrorCode::OK) {
                LOG(WARNING) << "Failed to sync segment usage"
                             << ", segment_id=" << sub.segment_id
                             << ", error=" << toString(sub.error);
            }
        }
    }
    return registration_required;
}

ErrorCode P2PClientService::ReconnectToMaster() {
    auto error = ConnectToMaster(master_server_entry_);
    if (error != ErrorCode::OK) {
        LOG(ERROR) << "Reconnect failed for " << master_server_entry_ << ": "
                   << toString(error);
        return error;
    }
    LOG(INFO) << "Reconnected to P2P master via " << master_server_entry_;
    return ErrorCode::OK;
}

int P2PClientService::GetHeartbeatFailureThreshold() const {
    if (!IsHAMode(master_server_entry_) ||
        master_server_entry_.rfind(kRedisPrefix, 0) != 0) {
        return kDefaultHeartbeatFailureThreshold;
    }

    const int ttl_sec = master_discovery_config_.redis_master_view_ttl_sec;
    if (ttl_sec <= 0) {
        return kDefaultHeartbeatFailureThreshold;
    }

    const int64_t threshold =
        static_cast<int64_t>(ttl_sec) * 1000 + kHeartbeatIntervalMs - 1;
    return static_cast<int>(std::max<int>(kMinHAHeartbeatFailureThreshold,
                                          threshold / kHeartbeatIntervalMs));
}

namespace {

// Compress comma runs only for manual RDMA. Both lists preserve entries
// that become empty after ASCII trimming.
std::vector<std::string> ParseDeviceList(const std::string& value,
                                         bool keep_empty) {
    auto devices = splitString(value, ',', /*trim_spaces=*/false, keep_empty);
    for (auto& device : devices) {
        device = std::string(TrimAsciiWhitespace(device));
    }
    return devices;
}

bool ConfigureDiscovery(TransferEngine& engine, const P2PClientConfig& config) {
    using DiscoveryEnv = ClientAutoDiscoveryEnvironmentVariables;
    bool enabled = config.protocol == "rdma" && !config.rdma_devices;
    const auto raw = Environ::Read(DiscoveryEnv::MC_MS_AUTO_DISC);
    if (raw) {
        // Match Store's MC_MS_AUTO_DISC syntax, including numeric prefixes.
        try {
            const int value = std::stoi(*raw);
            if (value == 0 || value == 1) {
                enabled = value == 1;
                LOG(INFO) << "MC_MS_AUTO_DISC set to " << value;
            } else {
                LOG(WARNING) << "Invalid MC_MS_AUTO_DISC=" << *raw
                             << ", expected 0 or 1, using protocol default";
            }
        } catch (const std::exception& e) {
            LOG(ERROR) << "Invalid MC_MS_AUTO_DISC=" << *raw << ": " << e.what()
                       << ", using protocol default";
        }
    }
    engine.setAutoDiscover({.enabled = enabled, .protocol = config.protocol});

    const auto filters = Environ::Read(DiscoveryEnv::MC_MS_FILTERS);
    if (enabled) {
        LOG(INFO) << "Transfer engine auto discovery is enabled for protocol: "
                  << config.protocol;
        if (filters) {
            LOG(INFO) << "whitelist filters: " << *filters;
            engine.setWhitelistFilters(
                ParseDeviceList(*filters, /*keep_empty=*/true));
        }
    } else if (filters && !filters->empty()) {
        LOG(WARNING) << "MC_MS_FILTERS is set but auto discovery is disabled; "
                        "ignoring whitelist: "
                     << *filters;
    }
    return enabled;
}

}  // namespace

// ============================================================================
// Service lifecycle
// ============================================================================

P2PClientService::~P2PClientService() {
    Stop();
    Destroy();
}

void P2PClientService::Stop() {
    (void)HandleEvent(ClientEvent::STOP_REQUESTED);
}

void P2PClientService::Destroy() {
    LOG(INFO) << "P2PClientService::Destroy() — begin";

    {
        std::lock_guard<std::mutex> lock(peer_clients_mutex_);
        peer_clients_.clear();
    }

    // Destroy the stopped listener before the handler objects it references.
    client_rpc_server_.reset();
    client_rpc_service_.reset();
    recovery_worker_.reset();
    async_route_notifier_.reset();
    if (data_manager_ != nullptr) {
        kvcs_peer_->SetDataManager(nullptr);
        data_manager_->Destroy();
    }
    data_manager_.reset();

    const auto error = ReleaseLocalBuffer();
    if (error != ErrorCode::OK) {
        LOG(ERROR) << "Destroy: local buffer release failed, error=" << error;
    }

    LOG(INFO) << "P2PClientService::Destroy() — complete";
}

ErrorCode P2PClientService::ReleaseLocalBuffer() {
    if (!local_buffer_allocator_) {
        return ErrorCode::OK;
    }
    try {
        auto result = unregisterLocalMemory(local_buffer_allocator_->getBase(),
                                            /*update_metadata=*/true);
        local_buffer_allocator_.reset();
        if (!result) {
            LOG(ERROR) << "ReleaseLocalBuffer: unregister memory failed, error="
                       << result.error();
            return result.error();
        }
        return ErrorCode::OK;
    } catch (const std::exception& e) {
        LOG(ERROR) << "ReleaseLocalBuffer failed: " << e.what();
    } catch (...) {
        LOG(ERROR) << "ReleaseLocalBuffer failed with unknown exception";
    }
    return ErrorCode::INTERNAL_ERROR;
}

ErrorCode P2PClientService::Init(const P2PClientConfig& config) {
    MutexLocker lk(&lifecycle_mutex_);
    if (GetServiceState() != P2PClientServiceState::INITIALIZING ||
        heartbeat_thread_.joinable()) {
        LOG(ERROR) << "Cannot initialize an active or stopped P2P service";
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    const auto heartbeat_config_result =
        master_client_.SetHeartbeatRpcTimeoutMs(
            config.heartbeat_rpc_timeout_ms);
    if (heartbeat_config_result != ErrorCode::OK) {
        // SetHeartbeatRpcTimeoutMs already logs the configuration error.
        return heartbeat_config_result;
    }
    // Native callers can pass a config directly, including a borrowed engine.
    if (!IsP2PDataProtocol(config.protocol)) {
        LOG(ERROR) << "unsupported_protocol protocol=" << config.protocol;
        return ErrorCode::INVALID_PARAMS;
    }
    transfer_direction_mode_ = config.transfer_direction_mode;
    master_client_.SetHeartbeatRpcPort(config.heartbeat_rpc_port);
    // Reuse this entry when a LOCAL_ONLY service rejoins the cluster.
    master_server_entry_ = config.master_server_entry;
    SetMasterDiscoveryConfig(config);

    // Validate runtime settings before starting any background service.
    if (!runtime_config_store_->loadFromJson(config.runtime_config_json)) {
        LOG(ERROR) << "runtime config validation failed during startup, "
                   << "init aborted";
        return ErrorCode::INTERNAL_ERROR;
    }

    const auto& runtime_config = config.runtime_config_json;
    const bool has_kvcs_config =
        runtime_config.isObject() && runtime_config.isMember("kvcs_enabled");
    if (has_kvcs_config && !runtime_config["kvcs_enabled"].isBool()) {
        LOG(ERROR) << "kvcs_enabled must be a boolean";
        return ErrorCode::INVALID_PARAMS;
    }
    const bool enable_kvcs =
        has_kvcs_config && runtime_config["kvcs_enabled"].asBool();

    // 1. Initialize transfer engine (local operation, no master dependency)
    auto err = InitTransferEngine(config);
    if (err != ErrorCode::OK) return err;

    // 2. Initialize the DataManager.
    //    Callbacks stay local until registration is published below.
    err = InitStorage(config);
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "Failed to initialize storage";
        return err;
    }

    // 3. Initialize shared buffer allocator
    constexpr size_t kDefaultHttpPoolSize = 64ULL * 1024 * 1024;
    size_t pool_size = config.local_buffer_size > 0 ? config.local_buffer_size
                                                    : kDefaultHttpPoolSize;
    err = InitLocalBufferAllocator(pool_size, config.protocol,
                                   HugepageConfig::IsEnabledFromEnvironment() &&
                                       config.protocol != "ascend");
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "Failed to allocate/register the P2P local buffer"
                   << ", error=" << err;
        return err;
    }

    // 4. Construct metadata components; activation belongs to cluster join.
    if (config.async_sender_thread_count > 0) {
        // When async ADD is rejected by Master, delete the local replica
        // since Master won't track it.
        SyncFailureCallback failure_cb = [this](std::string_view key,
                                                const UUID& segment_id,
                                                ErrorCode error) {
            LOG(WARNING) << "Async ADD rejected by Master, deleting local"
                         << ", key=" << key << ", error=" << error;
            if (data_manager_ != nullptr) {
                auto r = data_manager_->Delete(key, segment_id,
                                               /*notify_master=*/false);
                if (!r) {
                    LOG(ERROR) << "Failed to delete local replica"
                               << ", key=" << key << ", error=" << r.error();
                }
            }
        };
        async_route_notifier_ = std::make_unique<AsyncMetadataNotifier>(
            master_client_, client_id_, config.async_sender_thread_count,
            config.async_max_batch_size, config.async_route_queue_size,
            std::move(failure_cb));
        LOG(INFO) << "Async route notifier configured, thread_count="
                  << config.async_sender_thread_count
                  << ", queue_size=" << config.async_route_queue_size;
    }

    const auto recovery_mode =
        config.master_server_entry.rfind(kRedisPrefix, 0) == 0
            ? MetadataRecoveryWorker::RecoveryMode::RegisterOnly
            : MetadataRecoveryWorker::RecoveryMode::FullMetadataSync;
    recovery_worker_ = std::make_unique<MetadataRecoveryWorker>(
        *data_manager_, async_route_notifier_.get(),
        [this](std::string_view key, const UUID& tier_id, size_t size) {
            return SyncAddReplica(key, tier_id, size);
        },
        recovery_mode);

    // 5. Start P2P client RPC service
    // Bind the peer listener before publishing its port to Master.
    client_rpc_service_.emplace(*data_manager_, client_id_, metrics_);
    const auto rpc_bind_host =
        isValidIpV6(local_ip_) ? local_ip_ : std::string("0.0.0.0");
    client_rpc_server_ = std::make_unique<coro_rpc::coro_rpc_server>(
        config.rpc_thread_num,
        buildHostNameWithPort(rpc_bind_host, config.client_rpc_port));
    RegisterClientRpcService(*client_rpc_server_, *client_rpc_service_);
    // async_start binds synchronously;
    // its future completes when the server exits.
    auto server_exit = client_rpc_server_->async_start();
    if (server_exit.hasResult()) {
        LOG(ERROR) << "P2P RPC server failed to start on port "
                   << config.client_rpc_port << ": "
                   << server_exit.result().value().message();
        return ErrorCode::INTERNAL_ERROR;
    }
    client_rpc_port_ = client_rpc_server_->port();
    if (client_rpc_port_ == 0) {
        LOG(ERROR) << "P2P RPC server did not publish a bound port";
        return ErrorCode::INTERNAL_ERROR;
    }
    LOG(INFO) << "P2P RPC server started on port " << client_rpc_port_;

    if (enable_kvcs) {
        const auto kvcs_status = kvcs_peer_->SetEnabled(true);
        if (kvcs_status != ErrorCode::OK) {
            LOG(WARNING)
                << "KVCS startup failed; ordinary P2P remains available, error="
                << kvcs_status;
        }
    }

    // Enable local serving before joining the cluster.
    client_rpc_service_->SetReady();
    if (metrics_) {
        metrics_->StartMetricReporting(config.metric_report_interval_seconds);
    }
    StartHttpServer();

    return HandleEventLocked(config.start_local_only
                                 ? ClientEvent::INITIALIZE_LOCAL
                                 : ClientEvent::INITIALIZE_ONLINE);
}

ErrorCode P2PClientService::InitTransferEngine(const P2PClientConfig& config) {
    auto [host, port, device_suffix] =
        ParseTransferEngineAddress(config.local_hostname);
    std::unique_ptr<AutoPortBinder> binder;
    auto engine = config.transfer_engine;
    if (engine) {
        if (!IsTransferEngineReady(*engine)) {
            LOG(ERROR) << "Borrowed transfer engine is not initialized";
            return ErrorCode::INVALID_PARAMS;
        }
        LOG(INFO) << "Using the existing transfer engine and its listener";
    } else {
        const bool auto_port = port == 0;
        const auto ports = auto_port ? ClientAutoPortConfig::FromEnvironment()
                                     : ClientAutoPortConfig{};
        const int attempts = auto_port ? ports.max_retries : 1;
        ErrorCode last_error = ErrorCode::INTERNAL_ERROR;
        for (int attempt = 0; attempt < attempts; ++attempt) {
            if (attempt > 0) {
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            }

            // Destroy the candidate before releasing its port and waiting.
            std::unique_ptr<AutoPortBinder> reservation;
            ErrorCode error;
            engine = CreateTransferEngine(config, host, device_suffix,
                                          auto_port ? &ports : nullptr,
                                          reservation, error);
            if (engine) {
                binder = std::move(reservation);
                break;
            }
            // Only retry attempts that reached automatic port selection.
            if (!reservation) return error;
            // A later bind failure must not mask the last engine error.
            if (reservation->getPort() < 0) continue;
            last_error = error;
            LOG(ERROR) << "TE init failed on port " << reservation->getPort()
                       << ", attempt " << (attempt + 1) << "/" << attempts
                       << ", err=" << error;
        }
        if (!engine) {
            LOG(ERROR) << "Failed to initialize transfer engine, attempts="
                       << attempts << ", err=" << last_error;
            return last_error;
        }
        if (binder) port = static_cast<uint16_t>(binder->getPort());
    }

    // Publish the resolved endpoint and resources together after success.
    te_endpoint_ = metadata_connstring_ == P2PHANDSHAKE
                       ? engine->getLocalIpAndPort()
                       : buildHostNameWithPort(host, port);
    local_ip_ = std::move(host);
    te_port_ = port;
    transfer_engine_ = std::move(engine);
    port_binder_ = std::move(binder);
    return ErrorCode::OK;
}

std::shared_ptr<TransferEngine> P2PClientService::CreateTransferEngine(
    const P2PClientConfig& config, const std::string& host,
    const std::string& device_suffix, const ClientAutoPortConfig* auto_ports,
    std::unique_ptr<AutoPortBinder>& reservation, ErrorCode& error) const {
    error = ErrorCode::OK;
    auto engine = std::make_shared<TransferEngine>();
    // The Store never sends or reads TE notifications. Ordinary RDMA would
    // register 32 MiB per endpoint for the unused notification channel.
    engine->setRdmaNotifyEnabled(false);
    const auto& protocol = config.protocol;
    const bool use_tent = engine->isUsingTent();

    auto server_name = config.local_hostname;
    if (auto_ports) {
        reservation = std::make_unique<AutoPortBinder>(auto_ports->min_port,
                                                       auto_ports->max_port);
        const int bound_port = reservation->getPort();
        if (bound_port < 0) {
            LOG(ERROR) << "Failed to reserve an automatic TE port";
            error = ErrorCode::INTERNAL_ERROR;
            return nullptr;
        }
        server_name =
            buildHostNameWithPort(host, static_cast<uint16_t>(bound_port)) +
            device_suffix;
    }

    const auto& devices = config.rdma_devices;
    const bool auto_discover = !use_tent && ConfigureDiscovery(*engine, config);

    // Ascend reads the process-wide Store role during init and installation.
    // As in the TE, this assumes serialized initialization within the process.
    struct StoreRoleGuard {
        bool active;
        ~StoreRoleGuard() {
            if (active) globalConfig().ascend_store_te_init = false;
        }
    } store_role{protocol == "ascend"};
    if (store_role.active) {
        globalConfig().ascend_store_te_init = true;
        const char* raw = getEnvWithFallback("MC_ASCEND_ENABLE_USE_FABRIC_MEM",
                                             "ASCEND_ENABLE_USE_FABRIC_MEM");
        if (raw) {
            const auto value = AsciiToLower(raw);
            if (value != "0" && value != "false" && value != "off" &&
                value != "no") {
                globalConfig().ascend_use_fabric_mem = true;
            }
        }
    }

    const int rc = engine->init(metadata_connstring_, server_name);
    if (rc != 0) {
        LOG(ERROR) << "Failed to initialize transfer engine, rc=" << rc;
        error = ErrorCode::INTERNAL_ERROR;
        return nullptr;
    }
    if (use_tent) {
        if (devices) {
            LOG(INFO) << "TENT ignores device_names. Configure devices via "
                         "the TENT config file or environment.";
        }
        return engine;
    }
    if (auto_discover) return engine;

    // Manual RDMA selects devices before installation. TCP and Ascend share
    // the same installation and exception handling.
    Transport* transport = nullptr;
    if (protocol == "rdma") {
        if (!devices || devices->empty()) {
            LOG(ERROR) << "RDMA protocol requires device names when auto "
                          "discovery is disabled";
            error = ErrorCode::INVALID_PARAMS;
            return nullptr;
        }
        if (auto topology = engine->getLocalTopology()) {
            const auto names = ParseDeviceList(*devices, /*keep_empty=*/false);
            const int discovery_rc = topology->discover(names);
            if (discovery_rc != 0) {
                LOG(ERROR) << "RDMA topology discovery failed, rc="
                           << discovery_rc << ", devices=" << *devices;
            }
        }
        transport = engine->installTransport("rdma", nullptr);
    } else {
        if (devices) {
            LOG(WARNING) << protocol << " ignores device names";
        }
        try {
            transport = engine->installTransport(protocol, nullptr);
        } catch (const std::exception& e) {
            LOG(ERROR) << protocol
                       << "_transport_install_failed error_message=\""
                       << e.what() << "\"";
            error = ErrorCode::INTERNAL_ERROR;
            return nullptr;
        }
    }
    if (!transport) {
        LOG(ERROR) << "Failed to install " << protocol << " transport";
        error = ErrorCode::INTERNAL_ERROR;
        return nullptr;
    }
    return engine;
}

std::tuple<std::string, uint16_t, std::string>
P2PClientService::ParseTransferEngineAddress(const std::string& hostname) {
    auto [is_ipv6, host, suffix] = extractIPv6HostAndPort(hostname);
    if (!is_ipv6) {
        const auto colon = hostname.find(':');
        host = hostname.substr(0, colon);
        if (colon != std::string::npos) {
            suffix = std::string_view(hostname).substr(colon + 1);
        }
    }
    const auto device_pos = suffix.find(':');
    const uint16_t port =
        suffix.empty() ? 0 : getPortFromString(suffix.substr(0, device_pos), 0);
    std::string device_suffix;
    if (device_pos != std::string_view::npos) {
        device_suffix = suffix.substr(device_pos);
    }
    return {std::move(host), port, std::move(device_suffix)};
}

std::string P2PClientService::local_endpoint() const {
    return buildHostNameWithPort(local_ip_, te_port_);
}

ErrorCode P2PClientService::InitStorage(const P2PClientConfig& config) {
    auto options = ParseDataManagerOptions(config.tiered_backend_config);
    if (!options) {
        LOG(ERROR) << "Invalid DataManager configuration: " << options.error();
        return options.error();
    }
    auto& dm_config = *options;
    local_transfer_mode_ = config.local_transfer_mode;
    dm_config.local_transfer.mode = config.local_transfer_mode;
    dm_config.local_transfer.te_endpoint = te_endpoint_;
    dm_config.local_transfer.te_async_poll_worker_num =
        config.te_async_poll_worker_num;
    dm_config.local_transfer.business_coro_worker_num =
        config.business_coro_worker_num;
    dm_config.local_transfer.local_io_worker_num = config.local_io_worker_num;
    dm_config.key_lease.duration_ms = config.p2p_key_lease_duration_ms;
    dm_config.key_lease.scan_interval_ms =
        config.p2p_key_lease_scan_interval_ms;

    MetadataCallbacks callbacks;
    callbacks.add_replica = BuildAddReplicaCallback();
    callbacks.remove_replica = BuildRemoveReplicaCallback();
    callbacks.segment_sync = BuildSegmentSyncCallback();
    // Remove stale replicas from master when a read misses locally.
    callbacks.rectify_route = [this](std::string_view key,
                                     std::optional<UUID> tier_id) {
        if (GetServiceState() != P2PClientServiceState::ONLINE) {
            return;
        }
        if (async_route_notifier_) {
            if (!tier_id.has_value()) {
                auto tier_views = data_manager_->GetTierViews();
                for (const auto& tv : tier_views) {
                    auto r = async_route_notifier_->EnqueueRemove(key, tv.id);
                    if (!r) {
                        LOG(WARNING) << "Failed to enqueue rectify remove"
                                     << ", key=" << key;
                    }
                }
            } else {
                auto r = async_route_notifier_->EnqueueRemove(key, *tier_id);
                if (!r) {
                    LOG(WARNING) << "Failed to enqueue rectify remove"
                                 << ", key=" << key;
                }
            }
        } else {
            if (!tier_id.has_value()) {
                auto tier_views = data_manager_->GetTierViews();
                std::vector<UUID> segment_ids;
                segment_ids.reserve(tier_views.size());
                for (const auto& tv : tier_views) {
                    segment_ids.push_back(tv.id);
                }
                SyncBatchRemoveReplica(key, std::move(segment_ids));
            } else {
                SyncRemoveReplica(key, *tier_id);
            }
        }
    };

    DataManagerMetrics dm_metrics;
    if (metrics_) {
        dm_metrics.tier_metric = metrics_->tier_metric;
        dm_metrics.key_retention = metrics_->key_retention;
    }

    auto data_manager =
        DataManager::Create(dm_config, transfer_engine_, std::move(callbacks),
                            dm_metrics, kvcs_peer_->CommitConsumer());
    if (!data_manager) {
        LOG(ERROR) << "Failed to create DataManager: "
                   << toString(data_manager.error());
        return data_manager.error();
    }
    data_manager_ = std::move(data_manager.value());
    kvcs_peer_->SetDataManager(data_manager_.get());

    // Initialize route cache
    if (config.route_cache_max_memory_bytes > 0 &&
        config.route_cache_ttl_ms > 0) {
        route_cache_.emplace(config.route_cache_max_memory_bytes,
                             config.route_cache_ttl_ms);
    }

    return ErrorCode::OK;
}

ErrorCode P2PClientService::InitLocalBufferAllocator(
    size_t pool_size, const std::string& protocol, bool use_hugepage) {
    if (pool_size == 0) {
        LOG(INFO) << "Local buffer size is 0, skip registering local memory";
        return ErrorCode::OK;
    }
    try {
        local_buffer_allocator_ =
            ClientBufferAllocator::create(pool_size, protocol, use_hugepage);
    } catch (const std::exception& e) {
        LOG(ERROR) << "Failed to allocate local buffer, size=" << pool_size
                   << ", protocol=" << protocol << ": " << e.what();
        return ErrorCode::INTERNAL_ERROR;
    }
    if (local_buffer_allocator_) {
        auto result = RegisterTransferBuffer(local_buffer_allocator_->getBase(),
                                             local_buffer_allocator_->size(),
                                             "*", /*update_metadata=*/true);
        if (!result) {
            LOG(ERROR) << "Failed to register buffer allocator memory: "
                       << toString(result.error());
            local_buffer_allocator_.reset();
            return result.error();
        }
        LOG(INFO) << "Buffer allocator initialized: " << pool_size << " bytes";
        return ErrorCode::OK;
    }
    LOG(ERROR) << "Failed to create local buffer allocator, size=" << pool_size
               << ", protocol=" << protocol;
    return ErrorCode::INTERNAL_ERROR;
}

// ============================================================================
// Memory registration
// ============================================================================

bool P2PClientService::TransferBufferNeedsRemoteAccess() const {
    // REVERSE uses the request buffer on the peer. Local TE copies also use
    // it as a target on the local segment, which can require an RDMA rkey.
    return transfer_direction_mode_ == TransferDirectionMode::REVERSE ||
           local_transfer_mode_ == LocalTransferMode::TE;
}

tl::expected<void, ErrorCode> P2PClientService::RegisterTransferBuffer(
    void* addr, size_t length, const std::string& location,
    bool update_metadata) {
    return RegisterLocalMemory(addr, length, location,
                               TransferBufferNeedsRemoteAccess(),
                               update_metadata);
}

tl::expected<void, ErrorCode> P2PClientService::RegisterLocalMemory(
    void* addr, size_t length, const std::string& location,
    bool remote_accessible, bool update_metadata) {
    auto guard = AcquireInflightGuard();
    if (!guard.is_valid()) {
        LOG(ERROR) << "Cannot register memory during shutdown";
        return tl::unexpected(ErrorCode::SHUTTING_DOWN);
    }
    // RDMA can split one buffer across multiple MRs in the transfer engine.
    if (!addr || length == 0 ||
        length > UINTPTR_MAX - reinterpret_cast<uintptr_t>(addr)) {
        LOG(ERROR) << "Invalid registration address range, addr=" << addr
                   << ", length=" << length;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!transfer_engine_) {
        LOG(ERROR) << "Memory registration requires a transfer engine";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    const int rc = transfer_engine_->registerLocalMemory(
        addr, length, location, remote_accessible, update_metadata);
    if (rc != 0) {
        LOG(ERROR) << "transfer_engine registerLocalMemory failed, addr="
                   << addr << ", length=" << length << ", location=" << location
                   << ", remote_accessible=" << remote_accessible
                   << ", rc=" << rc;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return {};
}

tl::expected<void, ErrorCode> P2PClientService::unregisterLocalMemory(
    void* addr, bool update_metadata) {
    // Cleanup (including SHM rollback) must still work after admission closes.
    if (!addr || !transfer_engine_) {
        LOG(ERROR) << "Cannot unregister memory, addr=" << addr
                   << ", engine=" << transfer_engine_.get();
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    const int rc =
        transfer_engine_->unregisterLocalMemory(addr, update_metadata);
    if (rc != 0) {
        LOG(ERROR) << "transfer_engine unregisterLocalMemory failed, addr="
                   << addr << ", rc=" << rc;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return {};
}

AddReplicaCallback P2PClientService::BuildAddReplicaCallback() {
    return [this](std::string_view key, const UUID& tier_id,
                  size_t size) -> tl::expected<void, ErrorCode> {
        if (GetServiceState() != P2PClientServiceState::ONLINE) {
            return {};
        }
        if (async_route_notifier_) {
            return async_route_notifier_->EnqueueAdd(key, tier_id, size);
        }
        return SyncAddReplica(key, tier_id, size);
    };
}

RemoveReplicaCallback P2PClientService::BuildRemoveReplicaCallback() {
    return [this](std::string_view key,
                  const UUID& tier_id) -> tl::expected<void, ErrorCode> {
        if (GetServiceState() != P2PClientServiceState::ONLINE) {
            return {};
        }
        if (async_route_notifier_) {
            return async_route_notifier_->EnqueueRemove(key, tier_id);
        }
        return SyncRemoveReplica(key, tier_id);
    };
}

tl::expected<void, ErrorCode> P2PClientService::SyncAddReplica(
    std::string_view key, const UUID& tier_id, size_t size) {
    P2PPublishRouteRequest req;
    req.key = key;
    req.object_size = size;
    req.client_id = client_id_;
    req.segment_id = tier_id;
    auto result = master_client_.PublishRoute(req);
    if (!result) {
        LOG(ERROR) << "Failed to add replica for key: " << key
                   << " error: " << result.error();
        return tl::unexpected(result.error());
    }
    return {};
}

tl::expected<void, ErrorCode> P2PClientService::SyncRemoveReplica(
    std::string_view key, const UUID& tier_id) {
    P2PWithdrawRouteRequest req;
    req.key = key;
    req.client_id = client_id_;
    req.segment_id = tier_id;
    auto result = master_client_.WithdrawRoute(req);
    if (!result) {
        LOG(ERROR) << "Failed to remove replica for key: " << key
                   << " error: " << result.error();
        return tl::unexpected(result.error());
    }
    return {};
}

std::vector<tl::expected<void, ErrorCode>>
P2PClientService::SyncBatchRemoveReplica(std::string_view key,
                                         std::vector<UUID> segment_ids) {
    P2PBatchWithdrawRouteRequest req;
    req.key = key;
    req.client_id = client_id_;
    req.segment_ids = std::move(segment_ids);
    auto results = master_client_.BatchWithdrawRoute(req);
    for (size_t i = 0; i < results.size(); i++) {
        if (!results[i]) {
            LOG(ERROR) << "Failed to remove replica for key: " << key
                       << ", segment_id: " << req.segment_ids[i]
                       << ", error: " << results[i].error();
        }
    }
    return results;
}

SegmentSyncCallback P2PClientService::BuildSegmentSyncCallback() {
    return [this](const P2PSegment& segment,
                  bool mount) -> tl::expected<void, ErrorCode> {
        // Initial registration includes all segments. Later re-registration
        // reports the current set after a degraded/local-only interval.
        if (GetServiceState() != P2PClientServiceState::ONLINE) {
            LOG(INFO) << "Skipping segment sync while local-only: id="
                      << segment.id << ", name=" << segment.name;
            return {};
        }
        if (mount) {
            // TODO: Coordinate segment publication with lifecycle transitions;
            // ONLINE may change before this RPC completes.
            LOG(INFO) << "Mounting segment with Master: id=" << segment.id
                      << ", name=" << segment.name << ", size=" << segment.size;
            auto result = master_client_.MountSegment(segment);
            if (!result) {
                LOG(ERROR) << "Failed to mount segment with Master: id="
                           << segment.id << ", error=" << result.error();
                return tl::unexpected(result.error());
            }
            return {};
        } else {
            LOG(INFO) << "Unmounting segment from Master: id=" << segment.id
                      << ", name=" << segment.name;
            auto result = master_client_.UnmountSegment(segment.id);
            if (!result) {
                LOG(ERROR) << "Failed to unmount segment from Master: id="
                           << segment.id << ", error=" << result.error();
                return tl::unexpected(result.error());
            }
            return {};
        }
    };
}

// ============================================================================
// Heartbeat & Registration
// ============================================================================

P2PHeartbeatRequest P2PClientService::build_heartbeat_request() {
    P2PHeartbeatRequest req;
    req.client_id = client_id_;
    req.service_state = GetServiceState();

    if (data_manager_ != nullptr) {
        SyncSegmentMetaParam param;
        auto tier_views = data_manager_->GetTierViews();
        for (const auto& view : tier_views) {
            TierUsageInfo info;
            info.segment_id = view.id;
            info.usage = view.usage;
            param.tier_usages.push_back(info);
        }
        req.tasks.emplace_back(HeartbeatTaskType::SYNC_SEGMENT_META,
                               std::move(param));
    }

    if (metrics_ && ++metric_sync_heartbeat_count_ >= METRIC_SYNC_FREQ) {
        metric_sync_heartbeat_count_ = 0;
        SyncClientMetricParam param;
        param.snapshot = metrics_->BuildSyncSnapshot();
        req.tasks.emplace_back(HeartbeatTaskType::SYNC_CLIENT_METRIC,
                               std::move(param));
    }

    return req;
}

std::vector<P2PSegment> P2PClientService::CollectTierSegments() const {
    std::vector<P2PSegment> segments;
    if (data_manager_ == nullptr) {
        return segments;
    }

    auto tier_views = data_manager_->GetTierViews();
    segments.reserve(tier_views.size());
    for (const auto& view : tier_views) {
        P2PSegment seg;
        seg.id = view.id;
        seg.name = view.GetName();
        seg.size = view.capacity;
        seg.priority = view.priority;
        seg.tags = view.tags;
        seg.memory_type = view.type;
        seg.usage = view.usage;
        segments.push_back(std::move(seg));
    }
    return segments;
}

tl::expected<ViewVersionId, ErrorCode> P2PClientService::RegisterClient() {
    MutexLocker lk(&lifecycle_mutex_);
    auto error = HandleEventLocked(ClientEvent::REGISTER_REQUESTED);
    if (error != ErrorCode::OK) {
        LOG(ERROR) << "RegisterClient failed, client_id=" << client_id_
                   << ", state=" << GetHealthStatus() << ", error=" << error;
        return tl::make_unexpected(error);
    }
    return view_version_.load();
}

tl::expected<void, ErrorCode> P2PClientService::UnregisterClient() {
    MutexLocker lk(&lifecycle_mutex_);
    auto error = HandleEventLocked(ClientEvent::UNREGISTER_REQUESTED);
    if (error != ErrorCode::OK) {
        LOG(ERROR) << "UnregisterClient failed, client_id=" << client_id_
                   << ", state=" << GetHealthStatus() << ", error=" << error;
        return tl::make_unexpected(error);
    }
    return {};
}

tl::expected<ViewVersionId, ErrorCode> P2PClientService::InnerRegisterClient() {
    P2PRegisterClientRequest req;
    req.client_id = client_id_;
    req.segments = CollectTierSegments();
    req.ip_address = local_ip_;
    req.rpc_port = client_rpc_port_;
    auto result = master_client_.RegisterClient(req);
    if (!result) {
        LOG(ERROR) << "Failed to register P2P client: " << result.error()
                   << ", client_id=" << client_id_;
    }
    return result;
}

tl::expected<
    std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
    ErrorCode>
P2PClientService::BatchQueryIp(const std::vector<UUID>& client_ids) {
    auto guard = AcquireInflightGuard();
    if (!guard.is_valid()) {
        LOG(ERROR) << "client is shutting down";
        return tl::make_unexpected(ErrorCode::SHUTTING_DOWN);
    }
    if (IsLocalService()) {
        LOG(ERROR) << "Master query unavailable in " << GetHealthStatus();
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto result = master_client_.BatchQueryIp(client_ids);
    if (!result) {
        LOG(ERROR) << "BatchQueryIp RPC failed: " << toString(result.error());
    }
    return result;
}

tl::expected<std::unordered_map<std::string, std::vector<P2PRouteDescriptor>>,
             ErrorCode>
P2PClientService::QueryByRegex(const std::string& regex) {
    auto guard = AcquireInflightGuard();
    if (!guard.is_valid()) {
        LOG(ERROR) << "client is shutting down";
        return tl::make_unexpected(ErrorCode::SHUTTING_DOWN);
    }
    if (IsLocalService()) {
        LOG(ERROR) << "Master query unavailable in " << GetHealthStatus();
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto result = master_client_.GetReadRouteByRegex(regex);
    if (!result.has_value()) {
        LOG(ERROR) << "GetReadRouteByRegex RPC failed"
                   << ", regex=" << regex
                   << ", error=" << toString(result.error());
        return tl::make_unexpected(result.error());
    }

    return result;
}

// ============================================================================
// Service state and metadata recovery orchestration
// ============================================================================

void P2PClientService::PublishServiceState(P2PClientServiceState state,
                                           const char* reason) {
    const auto old = GetServiceState();
    if (old == state) {
        return;
    }
    LOG(INFO) << "P2P service state: " << toString(old) << " -> "
              << toString(state) << ", reason=" << reason;
    service_state_.store(state, std::memory_order_release);
    lifecycle_cv_.notify_all();
}

bool P2PClientService::IsLocalService() const {
    return GetServiceState() != P2PClientServiceState::ONLINE;
}

ErrorCode P2PClientService::StopClusterResources(bool unregister) {
    if (recovery_worker_) {
        recovery_worker_->Stop();
    }
    if (async_route_notifier_) {
        async_route_notifier_->Stop(/*drop_pending=*/true);
    }
    if (unregister) {
        auto result = master_client_.UnregisterClient(client_id_);
        if (!result) {
            LOG(ERROR) << "UnregisterClient RPC failed: " << result.error()
                       << ", client_id=" << client_id_;
            return result.error();
        }
    }
    return ErrorCode::OK;
}

ErrorCode P2PClientService::EnterOnline(P2PClientServiceState rollback_state) {
    // TODO: Reconcile Master's routes with local
    // replicas after metadata loss, even if the client entry survives.
    // Non-Redis rejoin already replays replicas, but pre-registration writes
    // and Redis-mode DEGRADED/LOCAL_ONLY writes remain uncovered. Also repair
    // routes removed by delayed cleanup callbacks after re-registration.
    const auto origin = GetServiceState();
    auto error = ConnectToMaster(master_server_entry_);
    if (error != ErrorCode::OK) {
        LOG(ERROR) << "Cluster join could not connect to Master: " << error;
        if (origin == P2PClientServiceState::INITIALIZING) {
            const auto degrade_error =
                EnterDegraded("initial Master connection failed");
            if (degrade_error != ErrorCode::OK) {
                LOG(ERROR) << "EnterOnline: failed to enter DEGRADED, error="
                           << degrade_error;
                return degrade_error;
            }
        }
        return error;
    }
    auto registration = InnerRegisterClient();
    if (!registration) {
        LOG(ERROR) << "EnterOnline: registration failed, client_id="
                   << client_id_ << ", error=" << registration.error();
        if (origin == P2PClientServiceState::INITIALIZING) {
            const auto degrade_error =
                EnterDegraded("initial registration failed");
            if (degrade_error != ErrorCode::OK) {
                LOG(ERROR) << "EnterOnline: failed to enter DEGRADED, error="
                           << degrade_error;
                return degrade_error;
            }
        }
        return registration.error();
    }
    if (async_route_notifier_) {
        error = async_route_notifier_->Start();
        if (error != ErrorCode::OK) {
            LOG(ERROR) << "EnterOnline: notifier startup failed, error="
                       << error;
            PublishServiceState(rollback_state, "notifier startup failed");
            auto cleanup_error = StopClusterResources(/*unregister=*/true);
            if (cleanup_error != ErrorCode::OK) {
                LOG(ERROR)
                    << "EnterOnline: notifier startup rollback failed, error="
                    << cleanup_error;
            }
            return error;
        }
    }
    view_version_ = *registration;
    PublishServiceState(P2PClientServiceState::ONLINE,
                        "registration confirmed");
    if (origin != P2PClientServiceState::INITIALIZING) {
        error = recovery_worker_->Start();
        if (error != ErrorCode::OK) {
            LOG(ERROR) << "EnterOnline: recovery startup failed, error="
                       << error;
            PublishServiceState(rollback_state, "recovery startup failed");
            auto cleanup_error = StopClusterResources(/*unregister=*/true);
            if (cleanup_error != ErrorCode::OK) {
                LOG(ERROR)
                    << "EnterOnline: recovery startup rollback failed, error="
                    << cleanup_error;
            }
            return error;
        }
    }
    return ErrorCode::OK;
}

ErrorCode P2PClientService::EnterLocalOnly() {
    const bool was_online = GetServiceState() == P2PClientServiceState::ONLINE;
    PublishServiceState(P2PClientServiceState::LOCAL_ONLY, "manual unregister");
    auto error = StopClusterResources(/*unregister=*/was_online);
    if (error != ErrorCode::OK) {
        LOG(ERROR) << "EnterLocalOnly: cluster cleanup failed, error=" << error;
    }
    return error;
}

ErrorCode P2PClientService::EnterDegraded(const char* reason) {
    if (GetServiceState() == P2PClientServiceState::DEGRADED) {
        return ErrorCode::OK;
    }
    PublishServiceState(P2PClientServiceState::DEGRADED, reason);
    auto error = StopClusterResources(/*unregister=*/false);
    if (error != ErrorCode::OK) {
        LOG(ERROR) << "EnterDegraded: cluster cleanup failed, error=" << error;
    }
    return error;
}

ErrorCode P2PClientService::HandleEvent(ClientEvent event) {
    if (event != ClientEvent::STOP_REQUESTED) {
        MutexLocker lk(&lifecycle_mutex_);
        return HandleEventLocked(event);
    }

    // Shutdown joins threads and drains handlers outside lifecycle_mutex_.
    auto error = HandleStopEvent();
    if (error != ErrorCode::OK) {
        LOG(ERROR) << "Client stop event failed, client_id=" << client_id_
                   << ", state=" << GetHealthStatus() << ", error=" << error;
    }
    return error;
}

ErrorCode P2PClientService::HandleEventLocked(ClientEvent event) {
    const auto state = GetServiceState();
    ErrorCode error = ErrorCode::INTERNAL_ERROR;
    switch (event) {
        case ClientEvent::INITIALIZE_LOCAL:
        case ClientEvent::INITIALIZE_ONLINE:
            error = HandleInitializeEventLocked(event);
            break;
        case ClientEvent::REGISTER_REQUESTED:
            error = HandleRegisterEventLocked();
            break;
        case ClientEvent::UNREGISTER_REQUESTED:
            error = HandleUnregisterEventLocked();
            break;
        case ClientEvent::HEARTBEAT_HEALTHY:
        case ClientEvent::REGISTRATION_REQUIRED:
        case ClientEvent::MASTER_UNREACHABLE:
            error = HandleHeartbeatEventLocked(event);
            break;
        case ClientEvent::STOP_REQUESTED:
            LOG(ERROR) << "Stop requires the unlocked event entry";
            error = ErrorCode::INVALID_PARAMS;
            break;
        default:
            error = ErrorCode::INVALID_PARAMS;
            break;
    }
    if (error != ErrorCode::OK) {
        LOG(ERROR) << "Client event failed, client_id=" << client_id_
                   << ", event=" << static_cast<int>(event)
                   << ", state=" << toString(state)
                   << ", current_state=" << GetHealthStatus()
                   << ", error=" << error;
    }
    return error;
}

ErrorCode P2PClientService::HandleInitializeEventLocked(ClientEvent event) {
    if (GetServiceState() != P2PClientServiceState::INITIALIZING) {
        LOG(ERROR) << "Cannot initialize in state " << GetHealthStatus();
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    auto error = StartHeartbeat();
    if (error != ErrorCode::OK) {
        LOG(ERROR) << "Initialization: heartbeat startup failed, error="
                   << error;
        return error;
    }
    if (event == ClientEvent::INITIALIZE_LOCAL) {
        PublishServiceState(P2PClientServiceState::LOCAL_ONLY,
                            "local initialization completed");
        return ErrorCode::OK;
    } else {
        error = EnterOnline(P2PClientServiceState::INITIALIZING);
        if (error == ErrorCode::OK) {
            return ErrorCode::OK;
        } else {
            LOG(ERROR) << "Initialization: cluster join failed, state="
                       << GetHealthStatus() << ", error=" << error;
            if (GetServiceState() == P2PClientServiceState::DEGRADED) {
                return ErrorCode::OK;
            } else {
                return error;
            }
        }
    }
}

ErrorCode P2PClientService::HandleRegisterEventLocked() {
    const auto state = GetServiceState();
    if (state == P2PClientServiceState::ONLINE) {
        return ErrorCode::OK;
    } else if (state == P2PClientServiceState::INITIALIZING) {
        LOG(ERROR) << "Cannot register before initialization completes";
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    } else if (state == P2PClientServiceState::STOPPING ||
               state == P2PClientServiceState::STOPPED) {
        LOG(ERROR) << "Cannot register in state " << toString(state);
        return ErrorCode::SHUTTING_DOWN;
    } else if (state == P2PClientServiceState::LOCAL_ONLY ||
               state == P2PClientServiceState::DEGRADED) {
        auto error = EnterOnline(P2PClientServiceState::LOCAL_ONLY);
        if (error != ErrorCode::OK) {
            LOG(ERROR) << "Register event: cluster join failed, error="
                       << error;
        }
        return error;
    } else {
        LOG(ERROR) << "Invalid registration state: " << static_cast<int>(state);
        return ErrorCode::INTERNAL_ERROR;
    }
}

ErrorCode P2PClientService::HandleUnregisterEventLocked() {
    const auto state = GetServiceState();
    if (state == P2PClientServiceState::LOCAL_ONLY) {
        return ErrorCode::OK;
    } else if (state == P2PClientServiceState::INITIALIZING) {
        LOG(ERROR) << "Cannot unregister before initialization completes";
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    } else if (state == P2PClientServiceState::STOPPING ||
               state == P2PClientServiceState::STOPPED) {
        LOG(ERROR) << "Cannot unregister in state " << toString(state);
        return ErrorCode::SHUTTING_DOWN;
    } else if (state == P2PClientServiceState::ONLINE ||
               state == P2PClientServiceState::DEGRADED) {
        auto error = EnterLocalOnly();
        if (error != ErrorCode::OK) {
            LOG(ERROR) << "Unregister event: cluster leave failed, error="
                       << error;
        }
        return error;
    } else {
        LOG(ERROR) << "Invalid unregistration state: "
                   << static_cast<int>(state);
        return ErrorCode::INTERNAL_ERROR;
    }
}

ErrorCode P2PClientService::HandleHeartbeatEventLocked(ClientEvent event) {
    const auto state = GetServiceState();
    if (state == P2PClientServiceState::LOCAL_ONLY ||
        state == P2PClientServiceState::STOPPING ||
        state == P2PClientServiceState::STOPPED) {
        return ErrorCode::OK;
    }
    if (state != P2PClientServiceState::ONLINE &&
        state != P2PClientServiceState::DEGRADED) {
        LOG(ERROR) << "Cannot handle heartbeat event in state "
                   << toString(state);
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    ErrorCode error = ErrorCode::OK;
    switch (event) {
        case ClientEvent::MASTER_UNREACHABLE:
            error =
                EnterDegraded("Master heartbeat failure threshold exceeded");
            if (error == ErrorCode::OK) {
                error = ReconnectToMaster();
            }
            break;
        case ClientEvent::REGISTRATION_REQUIRED:
            // Stop publishing metadata until Master confirms registration.
            error =
                EnterDegraded("Master is missing client or segment metadata");
            if (error == ErrorCode::OK) {
                error = EnterOnline(P2PClientServiceState::DEGRADED);
            }
            break;
        case ClientEvent::HEARTBEAT_HEALTHY:
            if (state == P2PClientServiceState::DEGRADED) {
                error = EnterOnline(P2PClientServiceState::DEGRADED);
            }
            break;
        default:
            error = ErrorCode::INVALID_PARAMS;
            break;
    }
    if (error != ErrorCode::OK) {
        LOG(ERROR) << "Heartbeat event failed, event="
                   << static_cast<int>(event) << ", state=" << toString(state)
                   << ", error=" << error;
    }
    return error;
}

ErrorCode P2PClientService::HandleStopEvent() {
    std::thread heartbeat;
    P2PClientServiceState previous_state;
    {
        MutexLocker lk(&lifecycle_mutex_);
        previous_state = GetServiceState();
        if (previous_state == P2PClientServiceState::STOPPING) {
            lifecycle_cv_.wait(lk, [this] {
                return GetServiceState() == P2PClientServiceState::STOPPED;
            });
            return ErrorCode::OK;
        }
        if (previous_state == P2PClientServiceState::STOPPED) {
            return ErrorCode::OK;
        }
        PublishServiceState(P2PClientServiceState::STOPPING, "shutdown");
        local_inflight_tracker_.Close();
        heartbeat = std::move(heartbeat_thread_);
    }

    LOG(INFO) << "P2PClientService::Stop() — begin";
    (void)kvcs_peer_->SetEnabled(false);
    if (heartbeat.joinable()) {
        heartbeat.join();
    }
    // HTTP handlers may need lifecycle_mutex_ to reject a late registration.
    local_inflight_tracker_.Wait();
    StopHttpServer();
    ErrorCode error = ErrorCode::OK;
    {
        MutexLocker lk(&lifecycle_mutex_);
        error = StopClusterResources(previous_state ==
                                     P2PClientServiceState::ONLINE);
        if (error != ErrorCode::OK) {
            LOG(ERROR) << "Stop event: cluster cleanup failed, error=" << error;
        }
    }
    if (client_rpc_service_) {
        client_rpc_service_->Stop();
    }
    if (client_rpc_server_) {
        client_rpc_server_->stop();
    }
    // Cancel recovery and drain RPCs first. Then join the periodic tier reader
    // before Stop/Destroy can release the data plane; metrics_ outlives it.
    if (metrics_) {
        metrics_->StopMetricReporting();
    }
    if (data_manager_) {
        data_manager_->Stop();
    }
    {
        MutexLocker lk(&lifecycle_mutex_);
        PublishServiceState(P2PClientServiceState::STOPPED,
                            "shutdown completed");
    }
    LOG(INFO) << "P2PClientService::Stop() — complete";
    return error;
}

void P2PClientService::RecordLocalInflight(bool entering) {
    if (!metrics_) return;
    if (entering) {
        metrics_->total_request.inflight.inc();
    } else {
        metrics_->total_request.inflight.dec();
    }
}

std::string P2PClientService::GetHealthStatus() const {
    const auto state = GetServiceState();
    return state == P2PClientServiceState::INITIALIZING ? "INITIALIZING"
                                                        : toString(state);
}

DummyClientStatus P2PClientService::GetServiceStatus() const {
    switch (GetServiceState()) {
        case P2PClientServiceState::ONLINE:
        case P2PClientServiceState::DEGRADED:
        case P2PClientServiceState::LOCAL_ONLY:
        case P2PClientServiceState::STOPPING:
            return DummyClientStatus::HEALTH;
        case P2PClientServiceState::INITIALIZING:
        case P2PClientServiceState::STOPPED:
            return DummyClientStatus::DISCONNECTION;
    }
    LOG(ERROR) << "Unknown P2P service state";
    return DummyClientStatus::DISCONNECTION;
}

// ============================================================================
// Put Operations
// ============================================================================

namespace {

// Copy the byte ranges in `parts` in order into one registered buffer from
// `allocator`. Replace `slices` with non-owning views into that buffer and
// append its handle to `buffers` to keep the views valid until the write
// completes.
ErrorCode CopyPutValue(std::span<const std::span<const char>> parts,
                       ClientBufferAllocator& allocator,
                       std::vector<BufferHandle>& buffers,
                       std::vector<Slice>& slices) {
    size_t size = 0;
    for (const auto part : parts) {
        if (part.size() > std::numeric_limits<size_t>::max() - size) {
            LOG(ERROR) << "Put size overflow, size=" << part.size();
            return ErrorCode::INVALID_PARAMS;
        }
        size += part.size();
    }
    if (size == 0 || size > allocator.size()) {
        LOG(ERROR) << "Invalid put allocation, size=" << size;
        return ErrorCode::NO_AVAILABLE_HANDLE;
    }
    auto buffer = allocator.allocate(size);
    if (!buffer) {
        LOG(ERROR) << "Failed to allocate put buffer size=" << size;
        return ErrorCode::NO_AVAILABLE_HANDLE;
    }
    char* dst = static_cast<char*>(buffer->ptr());
    for (const auto part : parts) {
        if (part.empty()) continue;
        std::memcpy(dst, part.data(), part.size());
        dst += part.size();
    }
    slices = split_into_slices(*buffer);
    buffers.emplace_back(std::move(*buffer));
    return ErrorCode::OK;
}

}  // namespace

tl::expected<void, ErrorCode> P2PClientService::Put(
    const ObjectKey& key, std::vector<Slice>& slices,
    const std::optional<P2PWriteRouteConfig>& config) {
    std::vector<std::vector<Slice>> batched_slices{std::move(slices)};
    auto result = BatchPut({key}, batched_slices, config);
    if (result.empty()) {
        LOG(ERROR) << "BatchPut returned empty result for key: " << key;
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    slices = std::move(batched_slices[0]);  // restore original slices
    return result[0];
}

tl::expected<void, ErrorCode> P2PClientService::Put(
    const ObjectKey& key, std::span<const std::span<const char>> parts,
    const std::optional<P2PWriteRouteConfig>& config,
    std::shared_ptr<ClientBufferAllocator> allocator) {
    std::vector<std::vector<Slice>> slices(1);
    auto prepare = [&](std::vector<BufferHandle>& buffers) {
        const auto& pool = allocator ? allocator : local_buffer_allocator_;
        if (!pool) {
            LOG(ERROR) << "Client buffer allocator is not provided";
            return ErrorCode::INVALID_PARAMS;
        }
        const auto error = CopyPutValue(parts, *pool, buffers, slices.front());
        return error == ErrorCode::NO_AVAILABLE_HANDLE
                   ? ErrorCode::INVALID_PARAMS
                   : error;
    };
    return BatchPutImpl({key}, slices, config, prepare).front();
}

std::vector<tl::expected<void, ErrorCode>> P2PClientService::BatchPut(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const std::optional<P2PWriteRouteConfig>& config_opt) {
    // The caller already owns registered slices. No allocation or copy.
    return BatchPutImpl(keys, batched_slices, config_opt,
                        [](auto&) { return ErrorCode::OK; });
}

std::vector<tl::expected<void, ErrorCode>> P2PClientService::BatchPut(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::span<const char>>& values,
    const std::optional<P2PWriteRouteConfig>& config,
    std::shared_ptr<ClientBufferAllocator> allocator) {
    std::vector<std::vector<Slice>> slices(values.size());
    auto prepare = [&](std::vector<BufferHandle>& buffers) {
        const auto& pool = allocator ? allocator : local_buffer_allocator_;
        if (!pool) {
            LOG(ERROR) << "Client buffer allocator is not provided";
            return ErrorCode::INVALID_PARAMS;
        }
        buffers.reserve(keys.size());
        // Preserve the existing first-value behavior for duplicate keys.
        std::unordered_map<std::string_view, size_t> first;
        first.reserve(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            const auto error =
                CopyPutValue({&values[i], 1}, *pool, buffers, slices[i]);
            if (error != ErrorCode::OK) return ErrorCode::INVALID_PARAMS;
            auto [it, inserted] = first.emplace(keys[i], i);
            if (!inserted) slices[i] = slices[it->second];
        }
        return ErrorCode::OK;
    };
    return BatchPutImpl(keys, slices, config, prepare);
}

std::vector<tl::expected<void, ErrorCode>> P2PClientService::BatchPut(
    const std::vector<ObjectKey>& keys, std::span<const ValueParts> values,
    const std::optional<P2PWriteRouteConfig>& config) {
    std::vector<std::vector<Slice>> slices(values.size());
    auto prepare = [&](std::vector<BufferHandle>& buffers) {
        if (!local_buffer_allocator_) {
            LOG(ERROR) << "Client buffer allocator is not provided";
            return ErrorCode::INVALID_PARAMS;
        }
        buffers.reserve(keys.size());
        // Preserve the last value for duplicate keys in segmented batches.
        std::unordered_map<std::string_view, size_t> last;
        last.reserve(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            const auto error = CopyPutValue(values[i], *local_buffer_allocator_,
                                            buffers, slices[i]);
            if (error != ErrorCode::OK) {
                LOG(ERROR) << "BatchPut preparation failed, key=" << keys[i]
                           << ", error=" << error;
                return ErrorCode::INVALID_PARAMS;
            }
            last[keys[i]] = i;
        }
        if (last.size() != keys.size()) {
            for (size_t i = 0; i < keys.size(); ++i) {
                const size_t source = last.at(keys[i]);
                if (source != i) slices[i] = slices[source];
            }
        }
        return ErrorCode::OK;
    };
    return BatchPutImpl(keys, slices, config, prepare);
}

template <typename Prepare>
std::vector<tl::expected<void, ErrorCode>> P2PClientService::BatchPutImpl(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const std::optional<P2PWriteRouteConfig>& config_opt, Prepare&& prepare) {
    auto guard = AcquireInflightGuard();
    // Release the temporary buffers before retiring the request.
    std::vector<BufferHandle> buffers;
    P2PWriteRouteConfig default_config;
    if (!config_opt) {
        default_config = runtime_config_store_->getDefaultWriteConfig();
    }
    const auto& config = config_opt ? *config_opt : default_config;

    std::vector<tl::expected<void, ErrorCode>> results(
        keys.size(), tl::unexpected(ErrorCode::INTERNAL_ERROR));
    ScopedVLogTimer timer(1, "P2PClientService::BatchPut");
    timer.LogRequest("batch_size=", keys.size());

    auto batch_start = std::chrono::steady_clock::now();

    // Compute sizes once after validation; reused by routing and metric
    // recording. Empty on invalid-input paths.
    std::vector<size_t> sizes;

    if (!guard.is_valid()) {
        LOG(ERROR) << "client is shutting down";
        std::fill(results.begin(), results.end(),
                  tl::unexpected(ErrorCode::SHUTTING_DOWN));
    } else if (keys.size() != batched_slices.size()) {
        LOG(ERROR) << "BatchPut input size mismatch";
        std::fill(results.begin(), results.end(),
                  tl::unexpected(ErrorCode::INVALID_PARAMS));
    } else if (!config.IsValid()) {
        LOG(ERROR) << "invalid P2PWriteRouteConfig: " << config;
        std::fill(results.begin(), results.end(),
                  tl::unexpected(ErrorCode::INVALID_PARAMS));
    } else if (GetServiceState() == P2PClientServiceState::INITIALIZING) {
        LOG(ERROR) << "Client is not initialized";
        std::fill(results.begin(), results.end(),
                  tl::unexpected(ErrorCode::INVALID_PARAMS));
    } else if (auto error = prepare(buffers); error != ErrorCode::OK) {
        LOG(ERROR) << "BatchPut preparation failed, batch_size=" << keys.size()
                   << ", error=" << error;
        std::fill(results.begin(), results.end(), tl::unexpected(error));
    } else {
        sizes.resize(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            sizes[i] = CalculateSliceSize(batched_slices[i]);
        }
        if (IsLocalWrite(config)) {
            results = InnerBatchPutLocalOnly(keys, batched_slices, sizes);
        } else {
            results = InnerBatchPutNormal(keys, batched_slices, sizes, config);
        }
    }

    // Record each key's result using the elapsed time of the whole batch.
    auto batch_elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
                             std::chrono::steady_clock::now() - batch_start)
                             .count();
    size_t success_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (metrics_) {
            ErrorCode err =
                results[i].has_value() ? ErrorCode::OK : results[i].error();
            // sizes is only populated on the valid-input path; bytes are
            // counted for successful puts only anyway.
            uint64_t bytes = i < sizes.size() ? sizes[i] : 0;
            metrics_->total_request.RecordPut(batch_elapsed, err, bytes);
        }
        // An idempotent rewrite (already exists) surfaces as success to the
        // caller but is ignored in all metric layers.
        if (!results[i].has_value() &&
            IsAlreadyExistsError(results[i].error())) {
            results[i] = {};
        }
        if (results[i].has_value()) {
            success_count++;
        }
    }

    timer.LogResponse("success=", success_count,
                      " fail=", keys.size() - success_count);
    return results;
}

bool P2PClientService::IsLocalWrite(const P2PWriteRouteConfig& cfg) const {
    if (IsLocalService()) return true;
    if (cfg.remote_weight <= 0.0) return true;   // force local
    if (cfg.remote_weight >= 1.0) return false;  // force remote
    return IsBelowLocalWaterline(cfg);
}

bool P2PClientService::IsBelowLocalWaterline(
    const P2PWriteRouteConfig& cfg) const {
    if (cfg.local_write_waterline <= 0.0 || !data_manager_) return false;

    auto tiers = data_manager_->GetTierViews();
    auto eligible = [&](const TierView& t) {
        if (t.priority < cfg.priority_limit) return false;
        for (const auto& tag : cfg.tag_filters)
            if (std::find(t.tags.begin(), t.tags.end(), tag) != t.tags.end())
                return false;
        return true;
    };

    // Single pass: accumulate all-tier and top-tier stats.
    size_t all_free = 0, all_total = 0, top_free = 0, top_total = 0;
    int max_priority = std::numeric_limits<int>::min();
    for (const auto& t : tiers) {
        if (!eligible(t)) continue;
        all_total += t.capacity;
        all_free += t.free_space;
        if (t.priority > max_priority) {
            max_priority = t.priority;
            top_free = t.free_space;
            top_total = t.capacity;
        } else if (t.priority == max_priority) {
            top_total += t.capacity;
            top_free += t.free_space;
        }
    }

    const size_t total = cfg.top_tier_only ? top_total : all_total;
    const size_t free = cfg.top_tier_only ? top_free : all_free;
    if (total == 0) return false;
    const double utilization = 1.0 - static_cast<double>(free) / total;
    return utilization < cfg.local_write_waterline;
}

std::vector<tl::expected<void, ErrorCode>>
P2PClientService::InnerBatchPutLocalOnly(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const std::vector<size_t>& sizes) {
    if (data_manager_ == nullptr) {
        LOG(ERROR) << "Data manager not initialized";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INTERNAL_ERROR));
    }

    // Phase 1: dispatch all local writes in parallel.
    std::vector<tl::expected<std::unique_ptr<TaskHandle<void>>, ErrorCode>>
        handles;
    handles.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        handles.push_back(CreatePutHandleFromLocal(keys[i], batched_slices[i]));
    }

    // Phase 2: wait each handle and collect results.
    return CollectResults(handles, keys, metrics_.get(), &sizes);
}

tl::expected<std::unique_ptr<TaskHandle<void>>, ErrorCode>
P2PClientService::CreatePutHandleFromLocal(std::string_view key,
                                           std::vector<Slice>& slices) {
    if (data_manager_ == nullptr) {
        LOG(ERROR) << "Data manager not initialized";
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    auto local_handle = data_manager_->Put(key, slices);

    if (local_handle) {
        return std::move(local_handle.value());
    } else if (!IsAlreadyExistsError(local_handle.error())) {
        LOG(ERROR) << "Local write failed for key: " << key
                   << ", error: " << local_handle.error();
    }

    return tl::unexpected(local_handle.error());
}

std::vector<tl::expected<void, ErrorCode>> P2PClientService::CollectResults(
    std::vector<tl::expected<std::unique_ptr<TaskHandle<void>>, ErrorCode>>&
        handles,
    const std::vector<ObjectKey>& keys, P2PClientMetric* metrics,
    const std::vector<size_t>* sizes) {
    std::vector<tl::expected<void, ErrorCode>> results(
        keys.size(), tl::unexpected(ErrorCode::INTERNAL_ERROR));
    for (size_t i = 0; i < handles.size(); ++i) {
        auto io_start = std::chrono::steady_clock::now();
        if (!handles[i]) {
            if (IsAlreadyExistsError(handles[i].error())) {
                LOG(WARNING) << "Put skipped (already exists), key: " << keys[i]
                             << ", error: " << handles[i].error();
            } else {
                LOG(ERROR) << "Failed to put key: " << keys[i]
                           << ", error: " << handles[i].error();
            }
            results[i] = tl::unexpected(handles[i].error());
        } else if (!handles[i].value()) {
            LOG(ERROR) << "put task handle is null for key: " << keys[i];
            results[i] = tl::unexpected(ErrorCode::INTERNAL_ERROR);
        } else {
            auto wait_result = handles[i].value()->Wait();
            if (!wait_result) {
                if (IsAlreadyExistsError(wait_result.error())) {
                    LOG(WARNING)
                        << "Put skipped (already exists), key: " << keys[i]
                        << ", error: " << wait_result.error();
                } else {
                    LOG(ERROR) << "Failed to put key: " << keys[i]
                               << ", error: " << wait_result.error();
                }
            }
            // Keep the raw error (including already-exists); BatchPut
            // normalizes it for the caller after metric recording.
            results[i] = wait_result;
        }
        if (metrics && sizes) {
            // TODO: local write per-op latency is timed around Wait().
            // This is not fully accurate: for TE mode the transfer is submitted
            // at Dispatch() and Wait() only polls, so elapsed may undercount;
            // in a serial wait loop later keys may also undercount because
            // their I/O makes progress while earlier keys are being waited on.
            // Will be fixed once TE supports a completion callback.
            auto elapsed =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - io_start)
                    .count();
            ErrorCode err =
                results[i].has_value() ? ErrorCode::OK : results[i].error();
            metrics->local_request.RecordPut(elapsed, err, (*sizes)[i]);
        }
    }
    return results;
}

std::vector<tl::expected<void, ErrorCode>>
P2PClientService::InnerBatchPutNormal(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const std::vector<size_t>& sizes, const P2PWriteRouteConfig& route_config) {
    // Phase 1: fetch write routes from master.
    auto batch_routes = BatchFetchWriteRoutes(keys, sizes, route_config);
    if (!batch_routes) {
        LOG(ERROR) << "BatchGetWriteRoute RPC failed: " << batch_routes.error();
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(batch_routes.error()));
    }

    // Phase 2:
    // 2.1: async dispatch first-candidate writes for each key
    // 2.2: wrap each key in a retry chain based on rotute
    auto handles = CreatePutHandlesFromRoute(
        keys, batched_slices, sizes, route_config, batch_routes.value());

    // Phase 3: wait every retry chain and collect results.
    return CollectResults(handles, keys);
}

tl::expected<P2PBatchGetWriteRouteResponse, ErrorCode>
P2PClientService::BatchFetchWriteRoutes(const std::vector<ObjectKey>& keys,
                                        const std::vector<size_t>& sizes,
                                        const P2PWriteRouteConfig& config) {
    P2PBatchGetWriteRouteRequest req;
    req.client_id = client_id_;
    req.config = config;
    req.keys.assign(keys.begin(), keys.end());
    req.object_sizes.assign(sizes.begin(), sizes.end());
    auto batch_route_result = master_client_.BatchGetWriteRoute(req);
    if (!batch_route_result) {
        LOG(ERROR) << "BatchGetWriteRoute RPC failed: "
                   << batch_route_result.error();
        return batch_route_result;
    }
    return batch_route_result;
}

std::vector<tl::expected<std::unique_ptr<TaskHandle<void>>, ErrorCode>>
P2PClientService::CreatePutHandlesFromRoute(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const std::vector<size_t>& sizes, const P2PWriteRouteConfig& route_config,
    P2PBatchGetWriteRouteResponse& batch_resp) {
    struct WriteTask {
        std::unique_ptr<TaskHandle<void>> first_task;
        std::unique_ptr<WriteOp> first_op;
        std::vector<std::unique_ptr<WriteOp>> retry_op_list;
    };

    // Step 1: dispatch first candidate for each key so all writes are
    // in-flight before we build retry chain.
    std::vector<tl::expected<WriteTask, ErrorCode>> tasks;
    tasks.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        if (batch_resp.error_codes[i] != ErrorCode::OK) {
            tasks.push_back(tl::unexpected(batch_resp.error_codes[i]));
            continue;
        }
        auto ops =
            BuildWriteOps(keys[i], batched_slices[i], sizes[i], route_config,
                          std::move(batch_resp.responses[i]));
        if (!ops) {
            LOG(ERROR) << "fail to build write ops"
                       << ", key=" << keys[i] << ", error=" << ops.error();
            tasks.push_back(tl::unexpected(ops.error()));
            continue;
        }
        std::string first_route(ops->front()->route());
        std::unique_ptr<TaskHandle<void>> first_task;
        try {
            // start a async write task and generate a wait handle
            first_task = ops->front()->Dispatch();
        } catch (const std::exception& e) {
            LOG(ERROR) << "First-candidate dispatch threw, key: " << keys[i]
                       << ", route: " << first_route << ", what: " << e.what();
            tasks.push_back(tl::unexpected(ErrorCode::INTERNAL_ERROR));
            continue;
        } catch (...) {
            LOG(ERROR) << "First-candidate dispatch threw unknown, key: "
                       << keys[i] << ", route: " << first_route;
            tasks.push_back(tl::unexpected(ErrorCode::INTERNAL_ERROR));
            continue;
        }
        tasks.push_back(WriteTask{std::move(first_task),
                                  std::move(ops->front()),
                                  {std::make_move_iterator(ops->begin() + 1),
                                   std::make_move_iterator(ops->end())}});
    }

    // Step 2: build a retry chain for each key and wrap it in task_handle
    using Handle = tl::expected<std::unique_ptr<TaskHandle<void>>, ErrorCode>;
    std::vector<Handle> handles;
    handles.reserve(keys.size());
    for (size_t i = 0; i < tasks.size(); ++i) {
        if (!tasks[i]) {
            handles.push_back(tl::unexpected(tasks[i].error()));
            continue;
        }
        auto& task = *tasks[i];
        auto promise = std::make_shared<
            async_simple::Promise<tl::expected<void, ErrorCode>>>();
        auto future = promise->getFuture();
        RunWriteWithRetry(std::move(promise), std::move(task.first_task),
                          std::move(task.first_op),
                          std::move(task.retry_op_list), keys[i], sizes[i])
            .via(GetCoroExecutor())
            .start([](auto&&) {});
        handles.push_back(FutureHandle<void>::Create(std::shared_ptr<void>{},
                                                     std::move(future)));
    }
    return handles;
}

auto P2PClientService::BuildWriteOps(std::string_view key,
                                     std::vector<Slice>& slices,
                                     size_t object_size,
                                     const P2PWriteRouteConfig& config,
                                     std::vector<P2PWriteCandidate> candidates)
    -> tl::expected<std::vector<std::unique_ptr<WriteOp>>, ErrorCode> {
    if (candidates.empty()) {
        LOG(ERROR) << "No write candidates for key: " << key;
        return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }

    auto write_req = std::make_shared<RemoteWriteRequest>();
    write_req->key = key;
    for (const auto& slice : slices) {
        RemoteBufferDesc buf;
        buf.segment_endpoint = te_endpoint_;
        buf.addr = reinterpret_cast<uintptr_t>(slice.ptr);
        buf.size = slice.size;
        write_req->src_buffers.push_back(buf);
    }

    std::vector<std::unique_ptr<WriteOp>> write_ops;
    for (auto& candidate : candidates) {
        if (candidate.client_id == client_id_) {
            // Defensive check: master should not return local candidates when
            // remote_weight>=1 (force remote), but if it does, just skip it.
            if (config.remote_weight >= 1.0) {
                LOG(WARNING) << "Master returned local candidate but "
                                "remote_weight>=1 (force remote), skipping";
                continue;
            } else if (data_manager_ == nullptr) {
                LOG(ERROR) << "Data manager not initialized";
                continue;
            }
            write_ops.push_back(std::make_unique<LocalWriteOp>(
                data_manager_.get(), key, &slices));
        } else {
            std::string endpoint =
                buildHostNameWithPort(candidate.ip_address, candidate.rpc_port);
            auto* peer = &GetOrCreatePeerClient(endpoint);
            if (transfer_direction_mode_ == TransferDirectionMode::FORWARD) {
                if (data_manager_ == nullptr) {
                    LOG(ERROR) << "Data manager not initialized";
                    continue;
                }
                DataManager* dm = data_manager_.get();
                RemoteForwardWriteOp::TeTransferFn te_transfer =
                    [dm](void* local_base, size_t size,
                         const std::vector<RemoteBufferDesc>& dest_buffers) {
                        return dm->TransferDataAsync(
                            local_base, size, dest_buffers,
                            Transport::TransferRequest::WRITE);
                    };
                write_ops.push_back(std::make_unique<RemoteForwardWriteOp>(
                    peer, metrics_, write_req, endpoint, &slices,
                    std::move(te_transfer), dm->GetCoroExecutor()));
            } else {
                // segment_id is intentionally left unset: the write route is
                // client-granular; the remote peer picks the concrete segment.
                P2PRouteDescriptor proxy;
                proxy.client_id = candidate.client_id;
                proxy.ip_address = candidate.ip_address;
                proxy.rpc_port = candidate.rpc_port;
                proxy.object_size = object_size;
                write_ops.push_back(std::make_unique<RemoteReverseWriteOp>(
                    peer, write_req, std::move(proxy),
                    route_cache_ ? &*route_cache_ : nullptr, endpoint));
            }
        }
    }

    if (write_ops.empty()) {
        LOG(ERROR) << "No valid candidates for key: " << key;
        return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }

    return write_ops;
}

// DataManager bridges local TE Put so WaitAsync only awaits TE wait (via
// te_wait_pool_ when configured); copy/commit run after resume on the business
// executor. Wait coroutines poll getTransferStatus and yield with
// coro_io::sleep_for.
std::unique_ptr<TaskHandle<void>> P2PClientService::LocalWriteOp::Dispatch() {
    if (!data_manager) {
        LOG(ERROR) << "Data manager not initialized";
        return CallableTaskHandle<void>::Create(
            []() -> tl::expected<void, ErrorCode> {
                return tl::unexpected(ErrorCode::INTERNAL_ERROR);
            });
    }
    dispatch_start = std::chrono::steady_clock::now();
    auto handle = data_manager->Put(key, *slices);
    if (!handle) {
        if (!IsAlreadyExistsError(handle.error())) {
            LOG(ERROR) << "Local write failed (dispatch), key: " << key
                       << ", error: " << handle.error();
        }
        return CallableTaskHandle<void>::Create(
            [e = handle.error()]() -> tl::expected<void, ErrorCode> {
                return tl::make_unexpected(e);
            });
    }
    return std::move(handle.value());
}

std::unique_ptr<TaskHandle<void>>
P2PClientService::RemoteForwardWriteOp::Dispatch() {
    dispatch_start = std::chrono::steady_clock::now();
    if (!peer_ptr || !te_transfer || !write_req || !slices) {
        LOG(ERROR) << "Forward remote write missing peer, transfer callback, "
                      "request, or slices";
        return CallableTaskHandle<void>::Create(
            []() -> tl::expected<void, ErrorCode> {
                return tl::unexpected(ErrorCode::INTERNAL_ERROR);
            });
    }
    auto promise = std::make_shared<WritePromise>();
    auto future = promise->getFuture();
    RemoteForwardWriteOp::RunForwardRemotePut(
        std::move(promise), peer_ptr, metrics, te_transfer, write_req, slices)
        .via(coro_executor != nullptr ? coro_executor
                                      : coro_io::get_global_executor())
        .start([](auto&&) {});
    return FutureHandle<void>::Create(write_req, std::move(future));
}

std::unique_ptr<TaskHandle<void>>
P2PClientService::RemoteReverseWriteOp::Dispatch() {
    dispatch_start = std::chrono::steady_clock::now();
    if (!peer_ptr || !write_req) {
        LOG(ERROR) << "Reverse remote write missing peer or request";
        return CallableTaskHandle<void>::Create(
            []() -> tl::expected<void, ErrorCode> {
                return tl::unexpected(ErrorCode::INTERNAL_ERROR);
            });
    }
    auto promise = std::make_shared<
        async_simple::Promise<tl::expected<void, ErrorCode>>>();
    auto future = promise->getFuture();

    auto req = write_req;
    auto cached_proxy = proxy;
    auto* cache = route_cache;

    peer_ptr->AsyncWriteRemoteData(*write_req)
        .start([promise, req, cached_proxy,
                cache](async_simple::Try<tl::expected<UUID, ErrorCode>>&&
                           remote_res) mutable {
            tl::expected<void, ErrorCode> out;
            try {
                auto& result = remote_res.value();
                if (result.has_value()) {
                    if (cache) {
                        P2PRouteDescriptor desc = cached_proxy;
                        desc.segment_id = result.value();
                        cache->Upsert(req->key, {desc});
                    }
                } else {
                    if (!IsAlreadyExistsError(result.error())) {
                        LOG(ERROR)
                            << "Failed to write to remote, key: " << req->key
                            << ", error: " << result.error();
                    }
                    out = tl::make_unexpected(result.error());
                }
            } catch (const std::exception& e) {
                LOG(ERROR) << "Remote write threw, key: " << req->key
                           << ", what: " << e.what();
                out = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            } catch (...) {
                LOG(ERROR) << "Remote write threw unknown, key: " << req->key;
                out = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
            promise->setValue(std::move(out));
        });

    return FutureHandle<void>::Create(req, std::move(future));
}

async_simple::coro::Lazy<void> P2PClientService::RunWriteWithRetry(
    std::shared_ptr<async_simple::Promise<tl::expected<void, ErrorCode>>>
        promise,
    std::unique_ptr<TaskHandle<void>> current_task,
    std::unique_ptr<WriteOp> current_op,
    std::vector<std::unique_ptr<WriteOp>> retry_op_list, std::string_view key,
    size_t object_size) {
    size_t retry_cnt = 0;
    tl::expected<void, ErrorCode> result;
    // we assume that current_task non-null implies current_op non-null
    while (current_task) {
        try {
            result = co_await current_task->WaitAsync();
        } catch (const std::exception& e) {
            LOG(ERROR) << "Wait threw, key: " << key
                       << ", route: " << current_op->route()
                       << ", what: " << e.what();
            result = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        } catch (...) {
            LOG(ERROR) << "Wait threw unknown, key: " << key
                       << ", route: " << current_op->route();
            result = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }

        // Per-attempt metric: elapsed from dispatch to completion.
        if (metrics_) {
            auto elapsed =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() -
                    current_op->dispatch_start)
                    .count();
            bool is_local = (current_op->route() == "local");
            ErrorCode err = result.has_value() ? ErrorCode::OK : result.error();
            if (is_local) {
                metrics_->local_request.RecordPut(elapsed, err, object_size);
            } else {
                metrics_->remote_request.RecordPut(elapsed, err, object_size);
            }
        }

        if (result.has_value() || IsAlreadyExistsError(result.error())) {
            promise->setValue(std::move(result));
            co_return;
        }
        LOG(ERROR) << "Write candidate failed, key: " << key
                   << ", route: " << current_op->route()
                   << ", retry_cnt: " << retry_cnt
                   << ", error: " << result.error();
        current_task.reset();
        current_op.reset();
        while (retry_cnt < retry_op_list.size() && !current_task) {
            auto& op = retry_op_list[retry_cnt];
            current_op = std::move(op);
            // Count every retry attempt, including ones whose Dispatch
            // throws below.
            if (metrics_) {
                metrics_->remote_request.write_retries.inc();
            }
            try {
                current_task = current_op->Dispatch();
            } catch (const std::exception& e) {
                LOG(ERROR) << "Dispatch threw, key: " << key
                           << ", route: " << current_op->route()
                           << ", retry_cnt: " << retry_cnt
                           << ", what: " << e.what();
                current_op.reset();
            } catch (...) {
                LOG(ERROR) << "Dispatch threw unknown, key: " << key
                           << ", retry_cnt: " << retry_cnt
                           << ", route: " << current_op->route();
                current_op.reset();
            }
            retry_cnt++;
        }
    }
    if (result.has_value()) {
        result = tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    LOG(ERROR) << "write failed with all retry list"
               << ", key:" << key << ", error: " << result.error();
    promise->setValue(std::move(result));
}

// ============================================================================
// Get Operations
// ============================================================================

tl::expected<std::shared_ptr<BufferHandle>, ErrorCode> P2PClientService::Get(
    const std::string& key, const std::optional<P2PReadRouteConfig>& config,
    std::shared_ptr<ClientBufferAllocator> allocator) {
    return std::move(BatchGet({key}, config, std::move(allocator))[0]);
}

tl::expected<int64_t, ErrorCode> P2PClientService::Get(
    const std::string& key, const std::vector<void*>& buffers,
    const std::vector<size_t>& sizes,
    const std::optional<P2PReadRouteConfig>& config) {
    return std::move(BatchGet({key}, {buffers}, {sizes}, config)[0]);
}

bool P2PClientService::IsKvcsEnabled() const { return kvcs_peer_->IsEnabled(); }

bool P2PClientService::ContainsSlice(const Slice& range, const Slice& slice) {
    const auto base = reinterpret_cast<uintptr_t>(range.ptr);
    const auto addr = reinterpret_cast<uintptr_t>(slice.ptr);
    return base && addr >= base && addr - base <= range.size &&
           slice.size <= range.size - (addr - base);
}

bool P2PClientService::IsLocalBuffer(const Slice& slice) const {
    return local_buffer_allocator_ &&
           ContainsSlice({local_buffer_allocator_->getBase(),
                          local_buffer_allocator_->size()},
                         slice);
}

std::vector<tl::expected<std::shared_ptr<BufferHandle>, ErrorCode>>
P2PClientService::BatchGet(const std::vector<std::string>& keys,
                           const std::optional<P2PReadRouteConfig>& config_opt,
                           std::shared_ptr<ClientBufferAllocator> allocator) {
    return BatchGetAllocated(keys, config_opt, std::move(allocator), false);
}

std::vector<tl::expected<std::shared_ptr<BufferHandle>, ErrorCode>>
P2PClientService::BatchGetAllocated(
    const std::vector<std::string>& keys,
    const std::optional<P2PReadRouteConfig>& config_opt,
    std::shared_ptr<ClientBufferAllocator> allocator, bool dummy_allocator) {
    P2PReadRouteConfig default_config;
    if (!config_opt) {
        default_config = runtime_config_store_->getDefaultReadConfig();
    }
    const auto& config = config_opt ? *config_opt : default_config;

    if (!allocator) {
        allocator = local_buffer_allocator_;
    }
    if (!allocator) {
        LOG(ERROR) << "Client buffer allocator is not provided";
        return std::vector<
            tl::expected<std::shared_ptr<BufferHandle>, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    auto create_handles = [&] {
        return BatchCreateGetHandles(keys, allocator, config);
    };
    auto extract_buf = [](ReadTaskHandle& h) { return h.read_buf; };
    auto prepare_cold = [&](size_t, size_t size, ReadTaskHandle& handle)
        -> tl::expected<std::vector<Slice>, ErrorCode> {
        auto buffer = allocator->allocate(size);
        if (!buffer) return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        if (size > buffer->size()) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        std::vector<Slice> slices{{buffer->ptr(), size}};
        handle.read_buf = std::make_shared<BufferHandle>(std::move(*buffer));
        return slices;
    };
    auto resolve_destination = [&](size_t) -> ColdDestination {
        const auto* trusted =
            dummy_allocator || allocator == local_buffer_allocator_
                ? allocator.get()
                : nullptr;
        return [trusted](std::span<const Slice> slices, const ColdCopy& copy) {
            if (!trusted ||
                !ContainsSlice({trusted->getBase(), trusted->size()},
                               slices.front())) {
                return false;
            }
            copy();
            return true;
        };
    };
    return BatchGetImpl<std::shared_ptr<BufferHandle>>(
        keys, create_handles, extract_buf, resolve_destination, prepare_cold);
}

// TODO:
// The `aggregate_same_segment_task` is currently ignored. Reads of different
// keys on the same remote peer are not aggregated
std::vector<tl::expected<int64_t, ErrorCode>> P2PClientService::BatchGet(
    const std::vector<std::string>& keys,
    const std::vector<std::vector<void*>>& all_buffers,
    const std::vector<std::vector<size_t>>& all_sizes,
    const std::optional<P2PReadRouteConfig>& config_opt,
    bool /*aggregate_same_segment_task*/) {
    return BatchGetInto(keys, all_buffers, all_sizes, config_opt);
}

P2PClientService::ColdDestination P2PClientService::TranslatedColdDestination(
    std::span<const Slice> slices) {
    if (std::none_of(slices.begin(), slices.end(),
                     [](const Slice& slice) { return slice.size != 0; })) {
        return {};
    }
    // The copy uses at most each translated capacity, and the context reader
    // lock is still held, so these ranges cannot be detached or replaced.
    return [](std::span<const Slice>, const ColdCopy& copy) {
        copy();
        return true;
    };
}

std::vector<tl::expected<int64_t, ErrorCode>> P2PClientService::BatchGetInto(
    const std::vector<std::string>& keys,
    const std::vector<std::vector<void*>>& all_buffers,
    const std::vector<std::vector<size_t>>& all_sizes,
    const std::optional<P2PReadRouteConfig>& config_opt,
    const ResolveColdDestination& resolve_destination) {
    P2PReadRouteConfig default_config;
    if (!config_opt) {
        default_config = runtime_config_store_->getDefaultReadConfig();
    }
    const auto& config = config_opt ? *config_opt : default_config;

    if (keys.size() != all_buffers.size() || keys.size() != all_sizes.size()) {
        LOG(ERROR) << "Input vector sizes mismatch";
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    std::vector<std::vector<Slice>> all_slices(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        if (all_buffers[i].size() != all_sizes[i].size()) {
            LOG(ERROR) << "Input buffer sizes mismatch, key=" << keys[i]
                       << ", buffers=" << all_buffers[i].size()
                       << ", sizes=" << all_sizes[i].size();
            return std::vector<tl::expected<int64_t, ErrorCode>>(
                keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
        }
        all_slices[i].reserve(all_buffers[i].size());
        for (size_t j = 0; j < all_buffers[i].size(); ++j) {
            all_slices[i].emplace_back(
                Slice{all_buffers[i][j], all_sizes[i][j]});
        }
    }

    auto create_handles = [&] {
        return BatchCreateGetHandles(keys, all_slices, config);
    };
    auto extract_size = [](ReadTaskHandle& h) { return h.data_size; };
    auto resolve_cold = [&](size_t i) -> ColdDestination {
        if (resolve_destination) return resolve_destination(all_slices[i]);
        // Only actual bytes need to fit the pool, but any nonempty object
        // must touch the first nonempty destination.
        for (const auto& slice : all_slices[i]) {
            if (slice.size == 0) continue;
            if (!IsLocalBuffer({slice.ptr, 1})) return {};
            return [this](std::span<const Slice> slices, const ColdCopy& copy) {
                if (!std::all_of(slices.begin(), slices.end(),
                                 [this](const Slice& slice) {
                                     return IsLocalBuffer(slice);
                                 })) {
                    return false;
                }
                copy();
                return true;
            };
        }
        return {};
    };
    auto prepare_cold =
        [&](size_t i, size_t remaining,
            ReadTaskHandle&) -> tl::expected<std::vector<Slice>, ErrorCode> {
        std::vector<Slice> slices;
        for (const auto& source : all_slices[i]) {
            if (remaining == 0) break;
            const size_t bytes = std::min(source.size, remaining);
            if (!bytes) continue;
            if (!source.ptr)
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            slices.push_back({source.ptr, bytes});
            remaining -= bytes;
        }
        if (remaining) return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        return slices;
    };
    return BatchGetImpl<int64_t>(keys, create_handles, extract_size,
                                 resolve_cold, prepare_cold);
}

template <typename ResultT, typename CreateHandlesFn, typename ExtractFn,
          typename DestinationFn, typename PrepareColdFn>
std::vector<tl::expected<ResultT, ErrorCode>> P2PClientService::BatchGetImpl(
    const std::vector<std::string>& keys, CreateHandlesFn&& create_handles,
    ExtractFn&& extract, DestinationFn&& resolve_destination,
    PrepareColdFn&& prepare_cold) {
    ScopedVLogTimer timer(1, "P2PClientService::BatchGet");
    timer.LogRequest("batch_size=", keys.size());

    auto batch_start = std::chrono::steady_clock::now();

    std::vector<tl::expected<ResultT, ErrorCode>> results(
        keys.size(), tl::unexpected(ErrorCode::INTERNAL_ERROR));
    auto guard = AcquireInflightGuard();
    std::vector<tl::expected<ReadTaskHandle, ErrorCode>> handles;
    if (!guard.is_valid()) {
        LOG(ERROR) << "client is shutting down";
        std::fill(results.begin(), results.end(),
                  tl::unexpected(ErrorCode::SHUTTING_DOWN));
    } else {
        handles = create_handles();
        if (handles.size() != keys.size()) {
            LOG(ERROR) << "handles size mismatch";
            std::fill(results.begin(), results.end(),
                      tl::unexpected(ErrorCode::INTERNAL_ERROR));
        } else {
            for (size_t i = 0; i < handles.size(); ++i) {
                if (!handles[i]) {
                    if (handles[i].error() != ErrorCode::OBJECT_NOT_FOUND) {
                        LOG(ERROR)
                            << "Failed to create get handle for key: "
                            << keys[i] << ", error: " << handles[i].error();
                    }
                    results[i] = tl::unexpected(handles[i].error());
                } else {
                    auto io_start = std::chrono::steady_clock::now();
                    auto wait_result = handles[i]->task_handle->Wait();
                    auto elapsed =
                        std::chrono::duration_cast<std::chrono::microseconds>(
                            std::chrono::steady_clock::now() - io_start)
                            .count();
                    if (!wait_result) {
                        if (wait_result.error() !=
                            ErrorCode::OBJECT_NOT_FOUND) {
                            LOG(ERROR) << "Failed to get key: " << keys[i]
                                       << ", error: " << wait_result.error();
                        } else {
                            VLOG(1) << "key not found: " << keys[i];
                        }
                        results[i] = tl::unexpected(wait_result.error());
                    } else {
                        results[i] = extract(handles[i].value());
                    }
                    // Record per-key local read metric.
                    if (metrics_ && handles[i]->is_local) {
                        // TODO: Measure local read latency through TE
                        // completion; data may arrive before Wait() starts.
                        ErrorCode err = results[i].has_value()
                                            ? ErrorCode::OK
                                            : results[i].error();
                        uint64_t bytes =
                            results[i].has_value() ? handles[i]->data_size : 0;
                        metrics_->local_request.RecordGet(elapsed, err, bytes);
                    }
                }
            }  // end for

            if (!IsLocalService() && IsKvcsEnabled()) {
                std::vector<std::string> miss_keys;
                std::vector<size_t> miss_indices;
                std::vector<ColdDestination> destinations;
                for (size_t i = 0; i < results.size(); ++i) {
                    if (!results[i] &&
                        results[i].error() == ErrorCode::OBJECT_NOT_FOUND) {
                        auto destination = resolve_destination(i);
                        if (!destination) continue;
                        handles[i] =
                            tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
                        miss_keys.push_back(keys[i]);
                        miss_indices.push_back(i);
                        destinations.push_back(std::move(destination));
                    }
                }
                if (!miss_keys.empty()) {
                    auto cold = kvcs_peer_->Read(miss_keys);
                    ErrorCode first_error = ErrorCode::OK;
                    const auto fail = [&](size_t i, ErrorCode error) {
                        results[i] = tl::make_unexpected(error);
                        if (first_error == ErrorCode::OK &&
                            error != ErrorCode::OBJECT_NOT_FOUND) {
                            first_error = error;
                        }
                    };
                    for (size_t j = 0; j < miss_indices.size(); ++j) {
                        const auto i = miss_indices[j];
                        if (!cold[j]) {
                            fail(i, cold[j].error());
                            continue;
                        }
                        if (IsLocalService()) {
                            fail(i, ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
                            continue;
                        }
                        if (!*cold[j] || (**cold[j]).empty() ||
                            (**cold[j]).size() > INT64_MAX) {
                            fail(i, ErrorCode::INVALID_READ);
                            continue;
                        }
                        const auto& bytes = **cold[j];
                        ReadTaskHandle handle;
                        handle.data_size = static_cast<int64_t>(bytes.size());
                        auto slices = prepare_cold(i, bytes.size(), handle);
                        if (!slices) {
                            fail(i, slices.error());
                            continue;
                        }
                        size_t remaining = bytes.size();
                        const bool valid = std::all_of(
                            slices->begin(), slices->end(),
                            [&](const Slice& s) {
                                if (!s.ptr || !s.size || s.size > remaining ||
                                    s.size > UINTPTR_MAX -
                                                 reinterpret_cast<uintptr_t>(
                                                     s.ptr)) {
                                    return false;
                                }
                                remaining -= s.size;
                                return true;
                            });
                        if (!valid || remaining != 0) {
                            fail(i, ErrorCode::INVALID_PARAMS);
                            continue;
                        }
                        using Clock = std::chrono::steady_clock;
                        Clock::duration copy_elapsed{};
                        const auto copy = [&] {
                            const auto copy_start =
                                metrics_ ? Clock::now() : Clock::time_point{};
                            const auto* src = bytes.data();
                            for (const auto& slice : *slices) {
                                std::memcpy(slice.ptr, src, slice.size);
                                src += slice.size;
                            }
                            if (metrics_) {
                                copy_elapsed = Clock::now() - copy_start;
                            }
                        };
                        if (!destinations[j](*slices, std::cref(copy))) {
                            fail(i, ErrorCode::INVALID_PARAMS);
                            continue;
                        }
                        if (metrics_) kvcs_peer_->RecordReadCopy(copy_elapsed);
                        handles[i] = std::move(handle);
                        results[i] = extract(*handles[i]);
                    }
                    if (first_error != ErrorCode::OK) {
                        LOG_EVERY_N(WARNING, 100)
                            << "P2P KVCS BatchGet failed, first_error="
                            << first_error
                            << ", cold_keys=" << miss_keys.size();
                    }
                }
            }
        }
    }

    // Record each key's result using the elapsed time of the whole batch.
    auto batch_elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
                             std::chrono::steady_clock::now() - batch_start)
                             .count();
    size_t success_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (results[i].has_value()) {
            success_count++;
        }
        if (metrics_) {
            ErrorCode err =
                results[i].has_value() ? ErrorCode::OK : results[i].error();
            uint64_t bytes = results[i].has_value()
                                 ? static_cast<uint64_t>(handles[i]->data_size)
                                 : 0;
            metrics_->total_request.RecordGet(batch_elapsed, err, bytes);
        }
    }

    timer.LogResponse("success=", success_count,
                      " fail=", keys.size() - success_count);
    return results;
}

std::vector<tl::expected<ReadTaskHandle, ErrorCode>>
P2PClientService::BatchCreateGetHandles(
    const std::vector<std::string>& keys,
    std::shared_ptr<ClientBufferAllocator> allocator,
    const P2PReadRouteConfig& config) {
    auto local_get = [&](std::string_view key,
                         size_t) -> tl::expected<ReadTaskHandle, ErrorCode> {
        if (data_manager_ == nullptr) {
            LOG(ERROR) << "Data manager is not initialized";
            return tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }
        return data_manager_->Get(key, allocator);
    };
    auto remote_get = [&](std::string_view key, size_t,
                          std::vector<ResolvedRoute> routes) {
        return CreateRemoteGetHandle(key, allocator, config, std::move(routes));
    };
    return BatchCreateGetHandlesImpl(keys, config, local_get, remote_get);
}

std::vector<tl::expected<ReadTaskHandle, ErrorCode>>
P2PClientService::BatchCreateGetHandles(
    const std::vector<std::string>& keys,
    std::vector<std::vector<Slice>>& all_slices,
    const P2PReadRouteConfig& config) {
    auto local_get = [&](std::string_view key,
                         size_t i) -> tl::expected<ReadTaskHandle, ErrorCode> {
        if (data_manager_ == nullptr) {
            LOG(ERROR) << "Data manager is not initialized";
            return tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
        }
        return data_manager_->Get(key, all_slices[i]);
    };
    auto remote_get = [&](std::string_view key, size_t i,
                          std::vector<ResolvedRoute> routes) {
        return CreateRemoteGetHandle(key, all_slices[i], config,
                                     std::move(routes));
    };
    return BatchCreateGetHandlesImpl(keys, config, local_get, remote_get);
}

template <typename LocalGetFn, typename RemoteGetFn>
std::vector<tl::expected<ReadTaskHandle, ErrorCode>>
P2PClientService::BatchCreateGetHandlesImpl(
    const std::vector<std::string>& keys, const P2PReadRouteConfig& config,
    LocalGetFn&& local_get, RemoteGetFn&& remote_get) {
    std::vector<tl::expected<ReadTaskHandle, ErrorCode>> handles;
    handles.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        handles.emplace_back(tl::unexpected(ErrorCode::OBJECT_NOT_FOUND));
    }

    // Phase A: try local for all keys; collect indices that need remote fetch.
    std::vector<size_t> miss_indices;
    for (size_t i = 0; i < keys.size(); ++i) {
        auto start = std::chrono::steady_clock::now();
        auto local = local_get(keys[i], i);
        auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
                           std::chrono::steady_clock::now() - start)
                           .count();
        if (local.has_value()) {
            handles[i] = std::move(local.value());
            handles[i]->is_local = true;
            // Local hit: per-attempt metric recorded after Wait() in
            // BatchGetImpl.
        } else if (local.error() != ErrorCode::OBJECT_NOT_FOUND) {
            LOG(ERROR) << "Failed to get from local, key: " << keys[i]
                       << ", error: " << local.error();
            handles[i] = tl::unexpected(local.error());
            if (metrics_) {
                metrics_->local_request.RecordGet(elapsed, local.error(), 0);
            }
        } else {
            if (metrics_) {
                metrics_->local_request.RecordGet(
                    elapsed, ErrorCode::OBJECT_NOT_FOUND, 0);
            }
            miss_indices.push_back(i);
        }
    }

    if (miss_indices.empty()) {
        // All keys are found locally.
        return handles;
    }

    if (IsLocalService()) {
        // A local miss is final while the master is unreachable.
        for (size_t i : miss_indices) {
            LOG(WARNING) << "degraded service: key not found locally"
                         << ", key=" << keys[i];
        }
        return handles;
    }

    // Phase B: batch-fetch routes for local-miss keys
    std::vector<std::string_view> miss_key_views;
    miss_key_views.reserve(miss_indices.size());
    for (size_t i : miss_indices) {
        miss_key_views.emplace_back(keys[i]);
    }
    auto routes = BatchFetchReadRoutes(miss_key_views, config);

    // Phase C: remote get for each miss
    for (size_t j = 0; j < miss_indices.size(); ++j) {
        const size_t i = miss_indices[j];
        if (!routes[j]) {
            if (routes[j].error() == ErrorCode::OBJECT_NOT_FOUND) {
                // Local miss + master has no route => the key does not exist
                // anywhere in the cluster. This is the authoritative end-to-end
                // read miss for a non-degraded service.
                LOG(WARNING) << "remote read miss: key not found in cluster"
                             << ", key=" << keys[i];
            }
            handles[i] = tl::unexpected(routes[j].error());
        } else {
            handles[i] = remote_get(keys[i], i, std::move(routes[j].value()));
        }
    }
    return handles;
}

std::vector<
    tl::expected<std::vector<P2PClientService::ResolvedRoute>, ErrorCode>>
P2PClientService::BatchFetchReadRoutes(
    const std::vector<std::string_view>& keys,
    const P2PReadRouteConfig& config) {
    std::vector<tl::expected<std::vector<ResolvedRoute>, ErrorCode>> result(
        keys.size(), std::vector<ResolvedRoute>{});

    // check route cache, collect misses
    std::vector<std::string_view> miss_keys;
    std::vector<size_t> miss_pos;
    for (size_t i = 0; i < keys.size(); ++i) {
        auto cached = LoadCachedRoutes(keys[i]);
        if (!cached.empty()) {
            result[i] = std::move(cached);
        } else {
            miss_keys.push_back(keys[i]);
            miss_pos.push_back(i);
        }
    }
    if (miss_keys.empty()) {
        // all keys are found in route cache
        return result;
    }

    // Single batch RPC to master
    std::vector<tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>>
        responses;
    responses = master_client_.BatchGetReadRoute(miss_keys, config);
    for (size_t k = 0; k < responses.size(); ++k) {
        if (!responses[k]) {
            if (responses[k].error() != ErrorCode::OBJECT_NOT_FOUND) {
                LOG(ERROR) << "BatchFetchReadRoutes failed: "
                           << responses[k].error();
            }
            result[miss_pos[k]] = tl::unexpected(responses[k].error());
            continue;
        }
        auto routes = RouteDescriptorsToRoutes(responses[k].value());
        if (routes.empty()) {
            LOG(ERROR) << "invalid route, key=" << miss_keys[k];
            result[miss_pos[k]] = tl::unexpected(ErrorCode::INTERNAL_ERROR);
            continue;
        }
        if (route_cache_) {
            std::vector<P2PRouteDescriptor> descriptors;
            descriptors.reserve(routes.size());
            for (const auto& r : routes) {
                descriptors.push_back(r.proxy);
            }
            route_cache_->Upsert(miss_keys[k], std::move(descriptors));
        }
        result[miss_pos[k]] = std::move(routes);
    }
    return result;
}

std::vector<P2PClientService::ResolvedRoute> P2PClientService::LoadCachedRoutes(
    std::string_view key) {
    std::vector<ResolvedRoute> routes;
    if (route_cache_) {
        // The handle owns the storage referenced by items() during iteration.
        auto cached = route_cache_->Get(key);
        for (const auto& item : cached.items()) {
            P2PRouteDescriptor proxy;
            proxy.client_id = item.client_id;
            proxy.segment_id = item.segment_id;
            proxy.ip_address = item.ip_address;
            proxy.rpc_port = item.rpc_port;
            proxy.object_size = item.object_size;
            if (proxy.ip_address.empty() || proxy.rpc_port == 0) {
                LOG(ERROR) << "skip invalid cached p2p route, empty ip or zero "
                              "port, key="
                           << key << ", client_id=" << proxy.client_id
                           << ", ip_address='" << proxy.ip_address << "'"
                           << ", rpc_port=" << proxy.rpc_port;
                continue;
            }
            std::string endpoint =
                buildHostNameWithPort(proxy.ip_address, proxy.rpc_port);
            auto& peer = GetOrCreatePeerClient(endpoint);
            routes.push_back(
                {&peer, proxy.object_size, /*is_cached=*/true, proxy});
        }
    }
    return routes;
}

std::vector<P2PClientService::ResolvedRoute>
P2PClientService::RouteDescriptorsToRoutes(
    const std::vector<P2PRouteDescriptor>& descriptors) {
    std::vector<ResolvedRoute> routes;
    if (descriptors.empty()) {
        LOG(WARNING) << "routes are empty";
        return routes;
    }
    const uint64_t total_size = descriptors.front().object_size;
    if (total_size == 0) {
        LOG(ERROR) << "invalid route, total size is 0";
        return routes;
    }

    for (const auto& proxy : descriptors) {
        if (proxy.ip_address.empty() || proxy.rpc_port == 0) {
            LOG(ERROR) << "skip invalid p2p route, empty ip or zero port"
                       << ", client_id=" << proxy.client_id << ", ip_address='"
                       << proxy.ip_address << "'"
                       << ", rpc_port=" << proxy.rpc_port;
            continue;
        }
        std::string endpoint =
            buildHostNameWithPort(proxy.ip_address, proxy.rpc_port);
        auto& peer = GetOrCreatePeerClient(endpoint);
        routes.push_back({&peer, total_size, /*is_cached=*/false, proxy});
    }
    return routes;
}

tl::expected<ReadTaskHandle, ErrorCode> P2PClientService::CreateRemoteGetHandle(
    std::string_view key, std::shared_ptr<ClientBufferAllocator> allocator,
    const P2PReadRouteConfig& config, std::vector<ResolvedRoute> pre_fetched) {
    auto iter = BuildRouteIter(key, config, std::move(pre_fetched));
    if (!iter) {
        if (iter.error() != ErrorCode::OBJECT_NOT_FOUND) {
            LOG(ERROR) << "Failed to build route iterator, key=" << key
                       << ", error=" << iter.error();
        }
        return tl::unexpected(iter.error());
    }

    const uint64_t object_size = iter->object_size();
    auto alloc_result = allocator->allocate(object_size);
    if (!alloc_result) {
        LOG(ERROR) << "Failed to allocate buffer for get, key: " << key;
        return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    auto read_buf = std::make_shared<BufferHandle>(std::move(*alloc_result));
    std::vector<Slice> slices = {{read_buf->ptr(), object_size}};

    auto result = InnerGetViaRoute(key, slices, std::move(*iter));
    if (!result) {
        LOG(ERROR) << "Failed to get via route, key=" << key
                   << ", error=" << result.error();
        return tl::unexpected(result.error());
    } else {
        // the read_buf is allocated in this function,
        // so we need to guarantee the lifetime of read_buf
        result->read_buf = std::move(read_buf);
    }
    return result;
}

tl::expected<ReadTaskHandle, ErrorCode> P2PClientService::CreateRemoteGetHandle(
    std::string_view key, std::vector<Slice>& slices,
    const P2PReadRouteConfig& config, std::vector<ResolvedRoute> pre_fetched) {
    auto iter = BuildRouteIter(key, config, std::move(pre_fetched));
    if (!iter) {
        if (iter.error() != ErrorCode::OBJECT_NOT_FOUND) {
            LOG(ERROR) << "Failed to build route iterator, key=" << key
                       << ", error=" << iter.error();
        }
        return tl::unexpected(iter.error());
    }
    auto result = InnerGetViaRoute(key, slices, std::move(*iter));
    if (!result) {
        LOG(ERROR) << "Failed to get via route, key=" << key
                   << ", error=" << result.error();
        return tl::unexpected(result.error());
    }
    return result;
}

tl::expected<ReadTaskHandle, ErrorCode> P2PClientService::InnerGetViaRoute(
    std::string_view key, std::vector<Slice>& slices, RouteIterator iter) {
    const uint64_t object_size = iter.object_size();
    auto req = std::make_shared<RemoteReadRequest>();
    req->key = key;
    uint64_t offset = 0;
    for (const auto& s : slices) {
        if (offset >= object_size) break;
        const uint64_t length =
            std::min<uint64_t>(s.size, object_size - offset);
        if (length == 0) continue;
        RemoteBufferDesc buf;
        buf.segment_endpoint = te_endpoint_;
        buf.addr = reinterpret_cast<uintptr_t>(s.ptr);
        buf.size = length;
        req->dest_buffers.push_back(buf);
        offset += length;
    }
    if (offset != object_size) {
        LOG(ERROR) << "Remote read destination is too small, key=" << key
                   << ", required=" << object_size << ", provided=" << offset;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto promise = std::make_shared<
        async_simple::Promise<tl::expected<void, ErrorCode>>>();
    auto future = promise->getFuture();

    RunReadWithRetry(std::move(iter), req, promise)
        .via(GetCoroExecutor())
        .start([](auto&&) {});

    ReadTaskHandle res;
    res.data_size = object_size;
    res.task_handle =
        FutureHandle<void>::Create(std::move(req), std::move(future));
    return res;
}

async_simple::coro::Lazy<ErrorCode> P2PClientService::RunForwardReadOnRoute(
    const ResolvedRoute& route, std::shared_ptr<RemoteReadRequest> req) {
    if (data_manager_ == nullptr) {
        LOG(ERROR) << "Forward transfer read requires DataManager";
        co_return ErrorCode::INTERNAL_ERROR;
    }
    if (req->dest_buffers.size() != 1) {
        LOG(ERROR)
            << "Forward transfer read supports a single dest buffer only, key="
            << req->key << ", buffer_count=" << req->dest_buffers.size();
        co_return ErrorCode::NOT_IMPLEMENTED;
    }
    void* base = reinterpret_cast<void*>(req->dest_buffers[0].addr);
    const size_t total = req->dest_buffers[0].size;

    // Keep tl::expected out of the TE-wait suspension to avoid GCC 11/12 ICEs.
    std::optional<async_simple::Future<tl::expected<void, ErrorCode>>>
        transfer_fut;
    UUID read_operation_id{};
    {
        PinKeyRequest pin_req;
        pin_req.key = req->key;
        auto pin = co_await route.peer->AsyncPinKey(pin_req);
        if (!pin) {
            if (pin.error() != ErrorCode::OBJECT_NOT_FOUND) {
                LOG(ERROR) << "AsyncPinKey failed, key=" << req->key
                           << ", error=" << pin.error();
            }
            co_return pin.error();
        }
        read_operation_id = pin.value().read_operation_id;
        transfer_fut = data_manager_->TransferDataAsync(
            base, total, {pin.value().remote_buffer},
            Transport::TransferRequest::READ);
    }

    auto tr = co_await AwaitExpectedFuture(std::move(*transfer_fut),
                                           GetCoroExecutor());
    if (!tr) {
        LOG(ERROR) << "Forward TE read failed, key=" << req->key
                   << ", error=" << tr.error();
        UnPinKeyRequest cleanup;
        cleanup.key = req->key;
        cleanup.read_operation_id = read_operation_id;
        metric_util::Stopwatch rollback_sw;
        bool cleanup_ok = false;
        ErrorCode cleanup_error = ErrorCode::OK;
        for (int attempt = 0; attempt < kRevokeRetryMaxCnt; ++attempt) {
            if (metrics_) {
                metrics_->rollback.unpin_key_requests.inc();
            }
            auto r = co_await route.peer->AsyncUnPinKey(cleanup);
            if (r) {
                cleanup_ok = true;
                break;
            }
            cleanup_error = r.error();
            if (cleanup_error == ErrorCode::LEASE_EXPIRED) {
                cleanup_ok = true;
                break;
            }
            if (attempt + 1 < kRevokeRetryMaxCnt) {
                LOG(WARNING)
                    << "AsyncUnPinKey retry after TE failure, key=" << req->key
                    << ", attempt=" << (attempt + 1)
                    << ", error=" << cleanup_error;
            }
        }
        if (metrics_) {
            if (cleanup_ok) {
                metrics_->rollback.unpin_key_latency_success.observe(
                    rollback_sw.elapsed_us());
            } else {
                metrics_->rollback.unpin_key_failures.inc();
                metrics_->rollback.unpin_key_latency_failure.observe(
                    rollback_sw.elapsed_us());
            }
        }
        if (!cleanup_ok) {
            LOG(ERROR) << "AsyncUnPinKey failed after TE read failure, key="
                       << req->key << ", error=" << cleanup_error;
        }
        co_return tr.error();
    }
    // Success: skip UnPinKey to save RPC latency; owner lease / scanner
    // releases pin.
    co_return ErrorCode::OK;
}

// Coroutine iterates route candidates and retries on failure.
async_simple::coro::Lazy<void> P2PClientService::RunReadWithRetry(
    RouteIterator iter, std::shared_ptr<RemoteReadRequest> req,
    std::shared_ptr<async_simple::Promise<tl::expected<void, ErrorCode>>>
        promise) {
    const uint64_t object_size = iter.object_size();
    ErrorCode final_result = ErrorCode::OBJECT_NOT_FOUND;
    try {
        bool first_attempt = true;
        while (auto route = co_await iter.AsyncNext()) {
            // Every route iteration after the first is a retry.
            if (!first_attempt && metrics_) {
                metrics_->remote_request.read_retries.inc();
            }
            first_attempt = false;
            auto attempt_start = std::chrono::steady_clock::now();
            try {
                const bool forward_read =
                    transfer_direction_mode_ == TransferDirectionMode::FORWARD;
                ErrorCode route_result;
                if (forward_read) {
                    route_result = co_await RunForwardReadOnRoute(*route, req);
                } else {
                    auto result =
                        co_await route->peer->AsyncReadRemoteData(*req);
                    route_result =
                        result.has_value() ? ErrorCode::OK : result.error();
                }

                auto elapsed =
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        std::chrono::steady_clock::now() - attempt_start)
                        .count();
                if (metrics_) {
                    metrics_->remote_request.RecordGet(elapsed, route_result,
                                                       object_size);
                }

                if (route_result == ErrorCode::OK) {
                    // The caller can release the client when Wait() returns.
                    promise->setValue(tl::expected<void, ErrorCode>{});
                    co_return;
                } else if (route_result != ErrorCode::OBJECT_NOT_FOUND) {
                    LOG(ERROR)
                        << (forward_read ? "Forward read failed, key: "
                                         : "Failed to get from remote, key: ")
                        << req->key << ", error: " << route_result
                        << ", route: " << route->proxy.ip_address << ":"
                        << route->proxy.rpc_port
                        << ", client_id: " << route->proxy.client_id
                        << ", segment_id: " << route->proxy.segment_id
                        << ", is_cached: " << route->is_cached;
                    if (route_result == ErrorCode::INVALID_PARAMS ||
                        route_result == ErrorCode::NOT_IMPLEMENTED) {
                        promise->setValue(tl::expected<void, ErrorCode>(
                            tl::unexpected(route_result)));
                        co_return;
                    }
                }

                if (route_result != ErrorCode::OBJECT_NOT_FOUND) {
                    final_result = route_result;
                }
            } catch (const std::exception& e) {
                auto elapsed =
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        std::chrono::steady_clock::now() - attempt_start)
                        .count();
                if (metrics_) {
                    metrics_->remote_request.RecordGet(
                        elapsed, ErrorCode::INTERNAL_ERROR, object_size);
                }

                final_result = ErrorCode::INTERNAL_ERROR;
                LOG(ERROR) << "Failed to get from remote, key: " << req->key
                           << ", exception: " << e.what()
                           << ", route: " << route->proxy.ip_address << ":"
                           << route->proxy.rpc_port
                           << ", client_id: " << route->proxy.client_id
                           << ", segment_id: " << route->proxy.segment_id
                           << ", is_cached: " << route->is_cached;
            } catch (...) {
                auto elapsed =
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        std::chrono::steady_clock::now() - attempt_start)
                        .count();
                if (metrics_) {
                    metrics_->remote_request.RecordGet(
                        elapsed, ErrorCode::INTERNAL_ERROR, object_size);
                }
                final_result = ErrorCode::INTERNAL_ERROR;
                LOG(ERROR) << "Failed to get from remote, key: " << req->key
                           << ", unknown exception"
                           << ", route: " << route->proxy.ip_address << ":"
                           << route->proxy.rpc_port
                           << ", client_id: " << route->proxy.client_id
                           << ", segment_id: " << route->proxy.segment_id
                           << ", is_cached: " << route->is_cached;
            }
            iter.Evict(*route);
        }
        if (final_result == ErrorCode::OBJECT_NOT_FOUND) {
            final_result = iter.master_error();
        }
        tl::expected<void, ErrorCode> err = tl::make_unexpected(final_result);
        promise->setValue(std::move(err));
    } catch (...) {
        tl::expected<void, ErrorCode> internal_err =
            tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        promise->setValue(std::move(internal_err));
    }
}

// ============================================================================
// P2PClientService::RouteIterator
// ============================================================================

P2PClientService::RouteIterator::RouteIterator(
    std::string_view key, std::vector<ResolvedRoute> initial,
    uint64_t object_size, RouteCache* route_cache, MasterFetch master_fetch)
    : key_(key),
      routes_(std::move(initial)),
      object_size_(object_size),
      route_cache_(route_cache),
      master_fetch_(std::move(master_fetch)) {}

void P2PClientService::RouteIterator::Prime() {
    if (!routes_.empty() || master_queried_) {
        return;
    }
    master_queried_ = true;
    // syncAwait is safe here: Prime() is always called from the user thread,
    // not an IO/RPC callback thread.
    auto master_routes = async_simple::coro::syncAwait(master_fetch_());
    if (!master_routes) {
        master_error_ = master_routes.error();
        return;
    }
    UpsertToCache(*master_routes);
    routes_.insert(routes_.end(),
                   std::make_move_iterator(master_routes->begin()),
                   std::make_move_iterator(master_routes->end()));
    if (!routes_.empty()) {
        object_size_ = routes_.front().object_size;
    }
}

auto P2PClientService::RouteIterator::AsyncNext()
    -> async_simple::coro::Lazy<std::optional<ResolvedRoute>> {
    if (idx_ < routes_.size()) {
        co_return routes_[idx_++];
    }
    if (master_queried_) {
        co_return std::nullopt;
    }
    master_queried_ = true;
    auto master_routes = co_await master_fetch_();
    if (!master_routes) {
        master_error_ = master_routes.error();
        co_return std::nullopt;
    }
    UpsertToCache(*master_routes);
    routes_.insert(routes_.end(),
                   std::make_move_iterator(master_routes->begin()),
                   std::make_move_iterator(master_routes->end()));
    if (object_size_ == 0) {
        object_size_ = routes_[idx_].object_size;
    }
    if (idx_ < routes_.size()) {
        co_return routes_[idx_++];
    }
    co_return std::nullopt;
}

void P2PClientService::RouteIterator::UpsertToCache(
    const std::vector<ResolvedRoute>& routes) {
    if (!route_cache_ || routes.empty()) {
        return;
    }
    std::vector<P2PRouteDescriptor> ps;
    ps.reserve(routes.size());
    for (const auto& r : routes) {
        ps.push_back(r.proxy);
    }
    route_cache_->Upsert(key_, ps);
}

void P2PClientService::RouteIterator::Evict(const ResolvedRoute& route) {
    if (route.is_cached && route_cache_) {
        route_cache_->RemoveReplica(key_, {route.proxy});
    }
}

tl::expected<P2PClientService::RouteIterator, ErrorCode>
P2PClientService::BuildRouteIter(std::string_view key,
                                 const P2PReadRouteConfig& config,
                                 std::vector<ResolvedRoute> pre_fetched) {
    auto routes = std::move(pre_fetched);
    uint64_t object_size = routes.empty() ? 0 : routes.front().object_size;
    RouteIterator iter(key, std::move(routes), object_size,
                       route_cache_ ? &(*route_cache_) : nullptr,
                       [this, key, config]() {
                           return AsyncResolveRoutesFromMaster(key, config);
                       });
    if (iter.empty()) {
        iter.Prime();
        if (iter.empty()) {
            return tl::unexpected(iter.master_error());
        }
    }
    return iter;
}

async_simple::coro::Lazy<P2PClientService::RouteIterator::RouteResult>
P2PClientService::AsyncResolveRoutesFromMaster(
    std::string_view key, const P2PReadRouteConfig& config) {
    auto replica_result =
        co_await master_client_.AsyncGetReadRoute(key, config);
    if (!replica_result) {
        if (replica_result.error() != ErrorCode::OBJECT_NOT_FOUND) {
            LOG(ERROR) << "Failed to query replica list, key=" << key
                       << ", error=" << replica_result.error();
        }
        co_return tl::make_unexpected(replica_result.error());
    }
    auto routes = RouteDescriptorsToRoutes(replica_result.value());
    if (routes.empty()) {
        LOG(ERROR) << "Cannot determine size for key: " << key;
        co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    co_return routes;
}

// ============================================================================
// IsExist / BatchIsExist (P2P: local-first)
// ============================================================================

tl::expected<bool, ErrorCode> P2PClientService::IsExist(
    const std::string& key) {
    return BatchIsExist({key}).front();
}

std::vector<tl::expected<bool, ErrorCode>> P2PClientService::BatchIsExist(
    const std::vector<std::string>& keys) {
    auto guard = AcquireInflightGuard();
    if (!guard.is_valid()) {
        LOG(ERROR) << "client is shutting down";
        return std::vector<tl::expected<bool, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::SHUTTING_DOWN));
    }

    std::vector<tl::expected<bool, ErrorCode>> results(keys.size());
    std::vector<size_t> miss_indices;
    std::vector<std::string_view> miss_keys;

    // Batch local check
    for (size_t i = 0; i < keys.size(); ++i) {
        const bool local_hit =
            data_manager_ != nullptr && data_manager_->Exist(keys[i]);
        if (local_hit) {
            results[i] = true;
        } else {
            miss_indices.push_back(i);
            miss_keys.emplace_back(keys[i]);
        }
    }

    // Local-only service (LOCAL_ONLY/DEGRADED): skip the master fallback and
    // report misses as not-found, matching the singular IsExist().
    if (IsLocalService()) {
        for (size_t idx : miss_indices) {
            results[idx] = false;
        }
        return results;
    }

    if (miss_keys.empty()) return results;
    const auto ordinary = master_client_.BatchExistKey(miss_keys);
    for (size_t j = 0; j < miss_indices.size(); ++j) {
        results[miss_indices[j]] = ordinary[j];
    }
    if (!IsLocalService() && kvcs_peer_->IsEnabled()) {
        std::vector<std::string> cold_keys;
        std::vector<size_t> cold_indices;
        for (size_t j = 0; j < miss_indices.size(); ++j) {
            if (ordinary[j] && !*ordinary[j]) {
                cold_keys.push_back(keys[miss_indices[j]]);
                cold_indices.push_back(miss_indices[j]);
            }
        }
        if (!cold_keys.empty()) {
            const auto cold = kvcs_peer_->CheckExists(cold_keys);
            ErrorCode first_error = ErrorCode::OK;
            for (size_t j = 0; j < cold_indices.size(); ++j) {
                auto& result = results[cold_indices[j]];
                if (!cold[j]) {
                    const auto error = cold[j].error();
                    if (error != ErrorCode::OBJECT_NOT_FOUND)
                        result = tl::make_unexpected(error);
                } else if (IsLocalService()) {
                    result = tl::make_unexpected(
                        ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
                } else {
                    result = *cold[j];
                }
                if (!result && first_error == ErrorCode::OK)
                    first_error = result.error();
            }
            if (first_error != ErrorCode::OK) {
                LOG_EVERY_N(WARNING, 100)
                    << "P2P KVCS BatchIsExist failed, first_error="
                    << first_error << ", cold_keys=" << cold_keys.size();
            }
        }
    }

    return results;
}

tl::expected<uint64_t, ErrorCode> P2PClientService::GetObjectSize(
    const std::string& key) {
    auto guard = AcquireInflightGuard();
    if (!guard.is_valid()) {
        return tl::make_unexpected(ErrorCode::SHUTTING_DOWN);
    }
    auto local = QueryLocalRoute(key);
    if (local) {
        return local->object_size;
    }
    if (local.error() != ErrorCode::OBJECT_NOT_FOUND || IsLocalService()) {
        return tl::make_unexpected(local.error());
    }
    const auto routes = master_client_.GetReadRoute(key, {});
    if (!routes) {
        if (routes.error() == ErrorCode::OBJECT_NOT_FOUND &&
            !IsLocalService() && kvcs_peer_->IsEnabled()) {
            const auto cold = kvcs_peer_->LookupSizes({key});
            const auto error = cold.empty()    ? ErrorCode::INTERNAL_ERROR
                               : !cold.front() ? cold.front().error()
                               : IsLocalService()
                                   ? ErrorCode::UNAVAILABLE_IN_CURRENT_MODE
                                   : ErrorCode::OK;
            if (error == ErrorCode::OK) return *cold.front();
            if (error != ErrorCode::OBJECT_NOT_FOUND &&
                error != ErrorCode::NOT_IMPLEMENTED) {
                LOG_EVERY_N(WARNING, 100)
                    << "P2P KVCS GetObjectSize failed, error=" << error;
            }
            return tl::make_unexpected(error);
        }
        return tl::make_unexpected(routes.error());
    }
    if (routes->empty()) {
        LOG(ERROR) << "Empty read route, key=" << key;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return routes->front().object_size;
}

// ============================================================================
// Query Operations
// ============================================================================

tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>
P2PClientService::Query(const std::string& object_key,
                        const P2PReadRouteConfig& config) {
    auto guard = AcquireInflightGuard();
    if (!guard.is_valid()) {
        LOG(ERROR) << "client is shutting down";
        return tl::make_unexpected(ErrorCode::SHUTTING_DOWN);
    }

    // 1) Local first, shared with the batch query path.
    auto local = QueryLocalRoute(object_key);
    if (local) {
        return std::vector<P2PRouteDescriptor>{std::move(*local)};
    } else if (local.error() != ErrorCode::OBJECT_NOT_FOUND) {
        LOG(ERROR) << "fail to query local object"
                   << ", key=" << object_key << ", error=" << local.error();
        return tl::unexpected(local.error());
    } else {
        // local miss
    }

    // 2) Local miss + DEGRADED: master unreachable, treat as not found.
    if (IsLocalService()) {
        LOG(WARNING) << "fail to access master"
                     << ", key=" << object_key;
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    // 3) Local miss + healthy: fall back to master.
    auto result = master_client_.GetReadRoute(object_key, config);
    if (!result) {
        LOG(WARNING) << "fail to get replica list"
                     << ", key=" << object_key << ", error=" << result.error();
        return tl::unexpected(result.error());
    }

    return result;
}

std::vector<tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>>
P2PClientService::BatchQuery(const std::vector<std::string>& object_keys,
                             const P2PReadRouteConfig& config) {
    auto guard = AcquireInflightGuard();
    if (!guard.is_valid()) {
        LOG(ERROR) << "client is shutting down";
        std::vector<tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>>
            results;
        results.reserve(object_keys.size());
        for (size_t i = 0; i < object_keys.size(); ++i) {
            results.push_back(tl::make_unexpected(ErrorCode::SHUTTING_DOWN));
        }
        return results;
    }
    if (IsLocalService()) {
        std::vector<tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>>
            results;
        results.reserve(object_keys.size());
        for (const auto& key : object_keys) {
            auto local = QueryLocalRoute(key);
            if (local) {
                results.emplace_back(
                    std::vector<P2PRouteDescriptor>{std::move(*local)});
            } else {
                results.emplace_back(tl::unexpected(local.error()));
            }
        }
        return results;
    }

    std::vector<std::string_view> key_views(object_keys.begin(),
                                            object_keys.end());
    return master_client_.BatchGetReadRoute(key_views, config);
}

tl::expected<P2PRouteDescriptor, ErrorCode> P2PClientService::QueryLocalRoute(
    const std::string& key) {
    if (!data_manager_) {
        LOG(ERROR) << "data manager is null, failed to query local route, "
                   << "key=" << key;
        return tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }
    auto local = data_manager_->Query(key);
    if (!local) {
        if (local.error() != ErrorCode::OBJECT_NOT_FOUND) {
            LOG(ERROR) << "fail to query local object"
                       << ", key=" << key << ", error=" << local.error();
        }
        return tl::unexpected(local.error());
    }
    P2PRouteDescriptor route;
    route.client_id = client_id_;
    route.segment_id = local->first;
    route.ip_address = local_ip_;
    route.rpc_port = client_rpc_port_;
    route.object_size = local->second;
    return route;
}

tl::expected<void, ErrorCode> P2PClientService::Remove(const ObjectKey& key,
                                                       bool /*force*/) {
    auto guard = AcquireInflightGuard();
    tl::expected<void, ErrorCode> result;
    if (!guard.is_valid()) {
        LOG(ERROR) << "client is shutting down";
        result = tl::unexpected(ErrorCode::SHUTTING_DOWN);
    } else {
        result = InnerRemove(key);
    }
    if (metrics_) metrics_->remove.Record(result.has_value());
    return result;
}

tl::expected<void, ErrorCode> P2PClientService::InnerRemove(
    const ObjectKey& key) {
    if (key.empty()) {
        LOG(ERROR) << "Remove: empty key";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!data_manager_) {
        LOG(ERROR) << "Remove: data manager is not initialized";
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (IsLocalService()) {
        auto result = data_manager_->Delete(key);
        if (!result) {
            LOG(ERROR) << "Remove: local deletion failed, key=" << key
                       << ", error=" << result.error();
        }
        return result;
    }

    auto clients = master_client_.GetKeyClients(key);
    if (!clients) {
        if (clients.error() == ErrorCode::OBJECT_NOT_FOUND) {
            auto result = data_manager_->Delete(key);
            if (!result) {
                LOG(ERROR) << "Remove: local deletion failed, key=" << key
                           << ", error=" << result.error();
            }
            return result;
        }
        LOG(ERROR) << "Remove: failed to discover clients, key=" << key
                   << ", error=" << clients.error();
        return tl::unexpected(clients.error());
    }
    // Master already returns distinct clients. Include any unpublished local
    // replica without adding this client a second time.
    if (std::none_of(clients->begin(), clients->end(),
                     [this](const auto& client) {
                         return client.client_id == client_id_;
                     })) {
        clients->push_back({.client_id = client_id_});
    }

    ErrorCode first_error = ErrorCode::OK;
    for (const auto& client : *clients) {
        tl::expected<void, ErrorCode> result;
        if (client.client_id == client_id_) {
            result = data_manager_->Delete(key);
            if (!result && result.error() == ErrorCode::OBJECT_NOT_FOUND) {
                data_manager_->RectifyReadRoute(key);
                continue;
            }
        } else {
            auto& peer = GetOrCreatePeerClient(
                buildHostNameWithPort(client.ip_address, client.rpc_port));
            RemoteRemoveRequest request{key, client.client_id};
            result = peer.RemoveRemoteData(request);
        }
        if (!result) {
            LOG(ERROR) << "Remove failed, key=" << key
                       << ", client_id=" << client.client_id
                       << ", error=" << result.error();
            if (first_error == ErrorCode::OK) first_error = result.error();
        }
    }
    if (first_error != ErrorCode::OK) return tl::unexpected(first_error);
    return {};
}

tl::expected<long, ErrorCode> P2PClientService::RemoveByRegex(
    const ObjectKey& pattern, bool /*force*/) {
    auto guard = AcquireInflightGuard();
    tl::expected<long, ErrorCode> result;
    if (!guard.is_valid()) {
        LOG(ERROR) << "client is shutting down";
        result = tl::unexpected(ErrorCode::SHUTTING_DOWN);
    } else {
        result = InnerRemoveByRegex(pattern);
    }
    if (metrics_) metrics_->remove_by_regex.Record(result.has_value());
    return result;
}

tl::expected<long, ErrorCode> P2PClientService::InnerRemoveByRegex(
    const ObjectKey& pattern) {
    if (!data_manager_) {
        LOG(ERROR) << "RemoveByRegex: data manager is not initialized";
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }

    std::regex regex;
    try {
        regex.assign(pattern, std::regex::ECMAScript);
    } catch (const std::regex_error& e) {
        LOG(ERROR) << "RemoveByRegex: invalid regex: " << e.what();
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (IsLocalService()) {
        return data_manager_->RemoveByRegex(regex);
    }

    auto clients = master_client_.ListClients();
    if (!clients) {
        LOG(ERROR) << "RemoveByRegex: failed to discover clients, error="
                   << clients.error();
        return tl::unexpected(clients.error());
    }

    // Report peer errors in client ID order.
    std::sort(
        clients->begin(), clients->end(),
        [](const auto& a, const auto& b) { return a.client_id < b.client_id; });
    std::vector<RemoteRemoveByRegexRequest> requests;
    std::vector<async_simple::coro::Lazy<tl::expected<long, ErrorCode>>> tasks;
    requests.reserve(clients->size());
    tasks.reserve(clients->size());
    for (const auto& client : *clients) {
        if (client.client_id == client_id_) continue;
        auto& peer = GetOrCreatePeerClient(
            buildHostNameWithPort(client.ip_address, client.rpc_port));
        requests.push_back({pattern, client.client_id});
        tasks.push_back(peer.AsyncRemoveByRegexRemoteData(requests.back()));
    }
    auto results = async_simple::coro::syncAwait(
        async_simple::coro::collectAllPara(std::move(tasks))
            .via(GetCoroExecutor()));

    long removed = 0;
    ErrorCode first_error = ErrorCode::OK;
    auto record = [&](const UUID& id,
                      const tl::expected<long, ErrorCode>& result) {
        if (result) {
            removed += *result;
            return;
        }
        LOG(ERROR) << "RemoveByRegex failed, client_id=" << id
                   << ", error=" << result.error();
        if (first_error == ErrorCode::OK) first_error = result.error();
    };
    for (size_t i = 0; i < results.size(); ++i) {
        auto& result = results[i];
        if (result.hasError()) {
            record(requests[i].client_id,
                   tl::unexpected(ErrorCode::INTERNAL_ERROR));
        } else {
            record(requests[i].client_id, result.value());
        }
    }
    record(client_id_, data_manager_->RemoveByRegex(regex));
    if (first_error != ErrorCode::OK) {
        LOG(ERROR) << "RemoveByRegex incomplete, confirmed_removed_keys="
                   << removed << ", error=" << first_error;
        return tl::unexpected(first_error);
    }
    return removed;
}

tl::expected<long, ErrorCode> P2PClientService::RemoveAll(bool /*force*/) {
    auto guard = AcquireInflightGuard();
    tl::expected<long, ErrorCode> result;
    if (!guard.is_valid()) {
        LOG(ERROR) << "client is shutting down";
        result = tl::unexpected(ErrorCode::SHUTTING_DOWN);
    } else {
        result = InnerRemoveAll();
    }
    if (metrics_) metrics_->remove_all.Record(result.has_value());
    return result;
}

tl::expected<long, ErrorCode> P2PClientService::InnerRemoveAll() {
    if (!data_manager_) {
        LOG(ERROR) << "RemoveAll: data manager is not initialized";
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (IsLocalService()) {
        auto result = data_manager_->RemoveAll();
        if (!result) {
            LOG(ERROR) << "RemoveAll: local deletion failed, error="
                       << result.error();
        }
        return result;
    }

    auto clients = master_client_.ListClients();
    if (!clients) {
        LOG(ERROR) << "RemoveAll: failed to discover clients, error="
                   << clients.error();
        return tl::unexpected(clients.error());
    }

    // Reserve before taking references: requests must outlive all RPC tasks.
    std::vector<RemoteRemoveAllRequest> requests;
    std::vector<async_simple::coro::Lazy<tl::expected<long, ErrorCode>>> tasks;
    requests.reserve(clients->size());
    tasks.reserve(clients->size());
    for (const auto& client : *clients) {
        if (client.client_id == client_id_) continue;
        auto& peer = GetOrCreatePeerClient(
            buildHostNameWithPort(client.ip_address, client.rpc_port));
        requests.push_back({client.client_id});
        tasks.push_back(peer.AsyncRemoveAllRemoteData(requests.back()));
    }
    auto results = async_simple::coro::syncAwait(
        async_simple::coro::collectAllPara(std::move(tasks))
            .via(GetCoroExecutor()));
    ErrorCode first_error = ErrorCode::OK;
    long removed = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        auto& result = results[i];
        auto error =
            result.hasError()
                ? ErrorCode::INTERNAL_ERROR
                : (result.value() ? ErrorCode::OK : result.value().error());
        if (error != ErrorCode::OK) {
            LOG(ERROR) << "RemoveAll failed, client_id="
                       << requests[i].client_id << ", error=" << error;
            if (first_error == ErrorCode::OK) first_error = error;
        } else {
            removed += result.value().value();
        }
    }

    auto local_result = data_manager_->RemoveAll();
    if (local_result) {
        removed += local_result.value();
    } else {
        LOG(ERROR) << "RemoveAll: local deletion failed, error="
                   << local_result.error();
        if (first_error == ErrorCode::OK) first_error = local_result.error();
    }
    if (first_error != ErrorCode::OK) {
        LOG(ERROR) << "RemoveAll partially completed, removed_local_keys="
                   << removed << ", error=" << first_error;
        return tl::unexpected(first_error);
    }
    return removed;
}

tl::expected<long, ErrorCode> P2PClientService::RemoveAllLocal() {
    auto guard = AcquireInflightGuard();
    if (!guard.is_valid()) {
        LOG(ERROR) << "client is shutting down";
        return tl::make_unexpected(ErrorCode::SHUTTING_DOWN);
    }
    if (data_manager_ == nullptr) {
        LOG(ERROR) << "data_manager_ is not initialized";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    auto result = data_manager_->RemoveAll();
    if (!result.has_value()) {
        LOG(ERROR) << "fail to call RemoveAll"
                   << ", error_code=" << result.error();
        return tl::make_unexpected(result.error());
    }
    LOG(INFO) << "RemoveAllLocal: removed " << result.value() << " local keys";
    return result.value();
}

tl::expected<void, ErrorCode> P2PClientService::RemoveLocal(
    const ObjectKey& key) {
    auto guard = AcquireInflightGuard();
    if (!guard.is_valid()) {
        LOG(ERROR) << "client is shutting down";
        return tl::make_unexpected(ErrorCode::SHUTTING_DOWN);
    }
    if (data_manager_ == nullptr) {
        LOG(ERROR) << "data_manager_ is not initialized";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    auto result = data_manager_->Delete(key);
    if (!result.has_value()) {
        LOG(ERROR) << "fail to call Delete"
                   << ", key=" << key << ", error_code=" << result.error();
        return tl::make_unexpected(result.error());
    }
    LOG(INFO) << "RemoveLocal: removed key=" << key;
    return {};
}

tl::expected<size_t, ErrorCode> P2PClientService::GetLocalKeyCount() {
    auto guard = AcquireInflightGuard();
    if (!guard.is_valid()) {
        LOG(ERROR) << "client is shutting down";
        return tl::make_unexpected(ErrorCode::SHUTTING_DOWN);
    }
    if (data_manager_ == nullptr) {
        LOG(ERROR) << "data_manager_ is not initialized";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    size_t count = 0;
    data_manager_->ForEachKeyBatch(
        [&count](std::vector<ReplicaLocation>&& batch) {
            count += batch.size();
            return true;
        });
    return count;
}

tl::expected<std::vector<std::string>, ErrorCode>
P2PClientService::GetLocalKeys(size_t limit) {
    auto guard = AcquireInflightGuard();
    if (!guard.is_valid()) {
        LOG(ERROR) << "client is shutting down";
        return tl::make_unexpected(ErrorCode::SHUTTING_DOWN);
    }
    if (data_manager_ == nullptr) {
        LOG(ERROR) << "data_manager_ is not initialized";
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    std::vector<std::string> keys;
    data_manager_->ForEachKeyBatch(
        [&keys, limit](std::vector<ReplicaLocation>&& batch) {
            // limit <= 0 means no limit
            const bool need_limit = limit > 0;
            keys.reserve(keys.size() + batch.size());
            for (auto& loc : batch) {
                keys.push_back(std::move(loc.key));
                if (need_limit && keys.size() >= limit) {
                    return false;  // no need to continue
                }
            }
            return true;
        });
    return keys;
}

// ============================================================================
// PeerClient management
// ============================================================================

async_simple::Executor* P2PClientService::GetCoroExecutor() const {
    if (data_manager_ != nullptr) {
        if (async_simple::Executor* ex = data_manager_->GetCoroExecutor()) {
            return ex;
        }
    }
    return coro_io::get_global_executor();
}

PeerClient& P2PClientService::GetOrCreatePeerClient(
    const std::string& endpoint) {
    std::lock_guard<std::mutex> lock(peer_clients_mutex_);
    auto it = peer_clients_.find(endpoint);
    if (it != peer_clients_.end()) {
        return *it->second;
    }

    auto client = std::make_unique<PeerClient>();
    auto connect_result = client->Connect(endpoint);
    if (!connect_result) {
        LOG(ERROR) << "Failed to connect PeerClient to " << endpoint
                   << " error: " << connect_result.error();
        // Still store it; Connect may succeed lazily on first RPC.
    }

    auto [inserted_it, _] = peer_clients_.emplace(endpoint, std::move(client));
    return *inserted_it->second;
}

async_simple::coro::Lazy<void>
P2PClientService::RemoteForwardWriteOp::RunForwardRemotePut(
    std::shared_ptr<WritePromise> promise, PeerClient* peer,
    std::shared_ptr<P2PClientMetric> metrics, TeTransferFn te_transfer,
    std::shared_ptr<RemoteWriteRequest> write_req, std::vector<Slice>* slices) {
    // Ensure the Dispatch()-side WritePromise always completes. TE poll cancel
    // / shutdown completes the transfer Future with setException; without this
    // catch the outer promise would hang forever (.start ignores Lazy errors).
    try {
        if (!peer || !te_transfer || !write_req || !slices) {
            promise->setValue(tl::expected<void, ErrorCode>(
                tl::unexpected(ErrorCode::INTERNAL_ERROR)));
            co_return;
        }
        if (slices->size() != 1) {
            LOG(ERROR)
                << "Forward transfer write supports a single slice only, key="
                << write_req->key << ", slice_count=" << slices->size();
            promise->setValue(tl::expected<void, ErrorCode>(
                tl::unexpected(ErrorCode::NOT_IMPLEMENTED)));
            co_return;
        }
        PreWriteRequest pre_req;
        pre_req.key = write_req->key;
        pre_req.size_bytes = slices->front().size;
        pre_req.target_tier_id = write_req->target_tier_id;

        auto pre = co_await peer->AsyncPreWrite(pre_req);
        if (!pre) {
            if (!IsAlreadyExistsError(pre.error())) {
                LOG(ERROR) << "AsyncPreWrite failed, key=" << write_req->key
                           << ", error=" << pre.error();
            }
            promise->setValue(
                tl::expected<void, ErrorCode>(tl::unexpected(pre.error())));
            co_return;
        }

        std::vector<RemoteBufferDesc> dest{pre.value().remote_buffer};
        void* base = slices->front().ptr;
        auto te = co_await AwaitExpectedFuture(
            te_transfer(base, slices->front().size, dest));
        if (!te) {
            LOG(ERROR) << "Forward TE write failed, key=" << write_req->key
                       << ", error=" << te.error();
            WriteRevokeRequest revoke_req;
            revoke_req.key = write_req->key;
            revoke_req.write_operation_id = pre.value().write_operation_id;
            metric_util::Stopwatch rollback_sw;
            tl::expected<void, ErrorCode> revoke_res;
            for (int attempt = 0; attempt < kRevokeRetryMaxCnt; ++attempt) {
                if (metrics) {
                    metrics->rollback.write_revoke_requests.inc();
                }
                revoke_res = co_await peer->AsyncWriteRevoke(revoke_req);
                if (revoke_res) {
                    break;
                }
                if (revoke_res.error() == ErrorCode::LEASE_EXPIRED) {
                    revoke_res = tl::expected<void, ErrorCode>{};
                    break;
                }
                if (attempt + 1 < kRevokeRetryMaxCnt) {
                    LOG(WARNING)
                        << "AsyncWriteRevoke retry after TE failure, key="
                        << write_req->key << ", attempt=" << (attempt + 1)
                        << ", error=" << revoke_res.error();
                }
            }
            if (metrics) {
                if (revoke_res) {
                    metrics->rollback.write_revoke_latency_success.observe(
                        rollback_sw.elapsed_us());
                } else {
                    metrics->rollback.write_revoke_failures.inc();
                    metrics->rollback.write_revoke_latency_failure.observe(
                        rollback_sw.elapsed_us());
                }
            }
            if (!revoke_res) {
                LOG(ERROR) << "AsyncWriteRevoke failed after TE failure, key="
                           << write_req->key
                           << ", error=" << revoke_res.error();
            }
            promise->setValue(
                tl::expected<void, ErrorCode>(tl::unexpected(te.error())));
            co_return;
        }

        WriteCommitRequest commit;
        commit.key = write_req->key;
        commit.write_operation_id = pre.value().write_operation_id;
        auto cm = co_await peer->AsyncWriteCommit(commit);
        if (!cm) {
            promise->setValue(
                tl::expected<void, ErrorCode>(tl::unexpected(cm.error())));
            co_return;
        }
        promise->setValue(tl::expected<void, ErrorCode>{});
    } catch (const std::exception& e) {
        LOG(ERROR) << "RunForwardRemotePut exception"
                   << ", key=" << (write_req ? write_req->key : "<null>")
                   << ", what=" << e.what();
        promise->setValue(tl::expected<void, ErrorCode>(
            tl::unexpected(ErrorCode::INTERNAL_ERROR)));
    } catch (...) {
        LOG(ERROR) << "RunForwardRemotePut unknown exception"
                   << ", key=" << (write_req ? write_req->key : "<null>");
        promise->setValue(tl::expected<void, ErrorCode>(
            tl::unexpected(ErrorCode::INTERNAL_ERROR)));
    }
}

// ============================================================================
// HTTP data-ops endpoints
// ============================================================================

namespace {

// Map ErrorCode to a sensible HTTP status. Defaults to 500 for unknown codes.
coro_http::status_type ErrorToHttpStatus(ErrorCode err) {
    using ST = coro_http::status_type;
    switch (err) {
        case ErrorCode::OBJECT_NOT_FOUND:
            return ST::not_found;
        case ErrorCode::SHUTTING_DOWN:
            return ST::service_unavailable;
        case ErrorCode::INVALID_PARAMS:
            return ST::bad_request;
        default:
            return ST::internal_server_error;
    }
}

}  // namespace

void P2PClientService::RegisterStatusHttpMethods() {
    if (!http_server_) return;

    using namespace coro_http;

    // Prometheus-style metrics endpoint
    http_server_->set_http_handler<GET>(
        "/metrics", [this](coro_http_request& req, coro_http_response& resp) {
            auto metrics = SerializeMetrics();
            if (!metrics) {
                resp.set_status_and_content(status_type::service_unavailable,
                                            "Metrics not available");
                return;
            }
            resp.add_header("Content-Type", "text/plain; version=0.0.4");
            resp.set_status_and_content(status_type::ok,
                                        std::move(metrics.value()));
        });

    // Human-readable summary endpoint
    http_server_->set_http_handler<GET>(
        "/metrics/summary",
        [this](coro_http_request& req, coro_http_response& resp) {
            auto metrics = GetSummaryMetrics();
            if (!metrics) {
                resp.set_status_and_content(status_type::service_unavailable,
                                            "Metrics not available");
                return;
            }
            resp.add_header("Content-Type", "text/plain");
            resp.set_status_and_content(status_type::ok,
                                        std::move(metrics.value()));
        });

    // Health check endpoint
    http_server_->set_http_handler<GET>(
        "/health", [this](coro_http_request& req, coro_http_response& resp) {
            resp.add_header("Content-Type", "text/plain; version=0.0.4");
            resp.set_status_and_content(status_type::ok, GetHealthStatus());
        });
}

void P2PClientService::RegisterRuntimeConfigHttpMethods() {
    if (!http_server_) return;

    using namespace coro_http;

    auto respond_json = [](coro_http_response& resp, const Json::Value& val) {
        Json::StreamWriterBuilder writer;
        resp.add_header("Content-Type", "application/json");
        resp.set_status_and_content(status_type::ok,
                                    Json::writeString(writer, val));
    };

    auto parse_json = [](coro_http_request& req, coro_http_response& resp,
                         Json::Value& out) -> bool {
        auto body = req.get_body();
        if (body.empty()) {
            resp.set_status_and_content(status_type::bad_request,
                                        "Empty request body");
            return false;
        }
        Json::CharReaderBuilder builder;
        auto reader =
            std::unique_ptr<Json::CharReader>(builder.newCharReader());
        std::string errors;
        if (!reader->parse(body.data(), body.data() + body.size(), &out,
                           &errors)) {
            resp.set_status_and_content(status_type::bad_request,
                                        "Invalid JSON: " + errors);
            return false;
        }
        return true;
    };

    auto parse_body = [parse_json](coro_http_request& req,
                                   coro_http_response& resp,
                                   Json::Value& out) -> bool {
        if (!parse_json(req, resp, out)) return false;
        if (!out.isObject()) {
            resp.set_status_and_content(status_type::bad_request,
                                        "Expected JSON object");
            return false;
        }
        return true;
    };

    http_server_->set_http_handler<GET>(
        "/kvcs/config",
        [this, respond_json](coro_http_request&, coro_http_response& resp) {
            Json::Value status;
            status["enabled"] = kvcs_peer_->IsEnabled();
            respond_json(resp, status);
        });

    // GET /config — all runtime config
    http_server_->set_http_handler<GET>(
        "/config",
        [this, respond_json](coro_http_request&, coro_http_response& resp) {
            respond_json(resp, runtime_config_store_->exportConfig());
        });

    // GET /config/write — write config
    http_server_->set_http_handler<GET>(
        "/config/write",
        [this, respond_json](coro_http_request& req, coro_http_response& resp) {
            respond_json(resp, runtime_config_store_->exportConfig()["write"]);
        });

    // GET /config/read — read config
    http_server_->set_http_handler<GET>(
        "/config/read",
        [this, respond_json](coro_http_request& req, coro_http_response& resp) {
            respond_json(resp, runtime_config_store_->exportConfig()["read"]);
        });

    // POST /config/update — full update (body: {"write":{...}, "read":{...}})
    http_server_->set_http_handler<POST>(
        "/config/update",
        [this, parse_body, respond_json](coro_http_request& req,
                                         coro_http_response& resp) {
            Json::Value json;
            if (!parse_body(req, resp, json)) return;
            if (json.isObject() && json.isMember("kvcs_enabled")) {
                resp.set_status_and_content(
                    status_type::bad_request,
                    "kvcs_enabled is startup-only; update the startup config "
                    "and restart");
                return;
            }
            if (!runtime_config_store_->loadFromJson(json)) {
                resp.set_status_and_content(
                    status_type::bad_request,
                    "invalid write config: contradictory "
                    "waterline/remote_weight extremes");
                return;
            }
            respond_json(resp, runtime_config_store_->exportConfig());
        });

    // POST /config/update_write — patch write config (body: {...})
    http_server_->set_http_handler<POST>(
        "/config/update_write",
        [this, parse_body, respond_json](coro_http_request& req,
                                         coro_http_response& resp) {
            Json::Value json;
            if (!parse_body(req, resp, json)) return;
            if (!runtime_config_store_->updateWriteConfig(json)) {
                resp.set_status_and_content(
                    status_type::bad_request,
                    "invalid write config: contradictory "
                    "waterline/remote_weight extremes");
                return;
            }
            LOG(INFO) << "Runtime write config updated via HTTP";
            respond_json(resp, runtime_config_store_->exportConfig()["write"]);
        });

    // POST /config/update_read — patch read config (body: {...})
    http_server_->set_http_handler<POST>(
        "/config/update_read",
        [this, parse_body, respond_json](coro_http_request& req,
                                         coro_http_response& resp) {
            Json::Value json;
            if (!parse_body(req, resp, json)) return;
            runtime_config_store_->updateReadConfig(json);
            LOG(INFO) << "Runtime read config updated via HTTP";
            respond_json(resp, runtime_config_store_->exportConfig()["read"]);
        });

    // GET /config/get?section=write&key=remote_weight — get single field
    http_server_->set_http_handler<GET>(
        "/config/get",
        [this, respond_json](coro_http_request& req, coro_http_response& resp) {
            auto section = req.get_query_value("section");
            auto key = req.get_query_value("key");
            if (section.empty() || key.empty()) {
                resp.set_status_and_content(
                    status_type::bad_request,
                    "Missing 'section' or 'key' query parameter");
                return;
            }
            Json::Value full = runtime_config_store_->exportConfig();
            std::string sec(section);
            std::string k(key);
            if (!full.isMember(sec) || !full[sec].isMember(k)) {
                resp.set_status_and_content(status_type::not_found,
                                            "Key not found");
                return;
            }
            respond_json(resp, full[sec][k]);
        });

    // POST /config/set?section=write&key=remote_weight — set single field
    // Body: the JSON value
    http_server_->set_http_handler<POST>(
        "/config/set", [this, parse_json, respond_json](
                           coro_http_request& req, coro_http_response& resp) {
            auto section = req.get_query_value("section");
            auto key = req.get_query_value("key");
            if (section.empty() || key.empty()) {
                resp.set_status_and_content(
                    status_type::bad_request,
                    "Missing 'section' or 'key' query parameter");
                return;
            }
            std::string sec(section);
            std::string k(key);
            if (sec != "write" && sec != "read") {
                resp.set_status_and_content(status_type::bad_request,
                                            "Unknown section: " + sec);
                return;
            }
            Json::Value current = runtime_config_store_->exportConfig();
            if (!current.isMember(sec) || !current[sec].isMember(k)) {
                resp.set_status_and_content(status_type::not_found,
                                            "Unknown key: " + sec + "." + k);
                return;
            }
            Json::Value value;
            if (!parse_json(req, resp, value)) return;
            Json::Value patch;
            patch[k] = value;
            if (sec == "write") {
                if (!runtime_config_store_->updateWriteConfig(patch)) {
                    resp.set_status_and_content(
                        status_type::bad_request,
                        "invalid write config: contradictory "
                        "waterline/remote_weight extremes");
                    return;
                }
            } else {
                runtime_config_store_->updateReadConfig(patch);
            }
            LOG(INFO) << "Runtime config field " << sec << "." << k
                      << " updated via HTTP";
            respond_json(resp, runtime_config_store_->exportConfig()[sec]);
        });
}

void P2PClientService::RegisterHttpMethods() {
    RegisterStatusHttpMethods();
    RegisterRuntimeConfigHttpMethods();
    RegisterBusinessHttpMethods();
}

void P2PClientService::RegisterBusinessHttpMethods() {
    if (!http_server_) return;

    using namespace coro_http;

    // curl "localhost:9003/get?key=test_key"
    http_server_->set_http_handler<GET>(
        "/get", [this](coro_http_request& req, coro_http_response& resp) {
            auto key_view = req.get_query_value("key");
            if (key_view.empty()) {
                resp.set_status_and_content(status_type::bad_request,
                                            "Missing key parameter");
                return;
            }
            std::string key(key_view);

            auto result = Get(key);
            if (!result) {
                resp.set_status_and_content(
                    ErrorToHttpStatus(result.error()),
                    std::string(toString(result.error())));
                return;
            }
            const auto& buffer = result.value();
            resp.add_header("Content-Type", "application/octet-stream");
            resp.set_status_and_content(
                status_type::ok,
                std::string(static_cast<const char*>(buffer->ptr()),
                            buffer->size()));
        });

    // curl -X POST -d "hello world" "localhost:9003/put?key=test_key"
    http_server_->set_http_handler<POST>(
        "/put", [this](coro_http_request& req, coro_http_response& resp) {
            auto key_view = req.get_query_value("key");
            if (key_view.empty()) {
                resp.set_status_and_content(status_type::bad_request,
                                            "Missing key parameter");
                return;
            }
            std::string key(key_view);
            auto body = req.get_body();

            if (body.empty()) {
                resp.set_status_and_content(status_type::bad_request,
                                            "Missing body");
                return;
            }

            const std::span<const char> bytes(body.data(), body.size());
            auto result = Put(key, {&bytes, 1});
            if (!result) {
                resp.set_status_and_content(
                    ErrorToHttpStatus(result.error()),
                    std::string(toString(result.error())));
                return;
            }
            resp.set_status_and_content(status_type::ok, "OK");
        });

    // curl -X POST "localhost:9003/remove_local?key=test_key"
    http_server_->set_http_handler<POST>(
        "/remove_local",
        [this](coro_http_request& req, coro_http_response& resp) {
            auto key_view = req.get_query_value("key");
            if (key_view.empty()) {
                resp.set_status_and_content(status_type::bad_request,
                                            "Missing key parameter");
                return;
            }
            std::string key(key_view);
            auto result = RemoveLocal(key);
            if (!result) {
                resp.set_status_and_content(
                    ErrorToHttpStatus(result.error()),
                    std::string(toString(result.error())));
                return;
            }
            resp.set_status_and_content(status_type::ok, "OK");
        });

    // curl -X POST "localhost:9003/remove_all_local"
    http_server_->set_http_handler<POST>(
        "/remove_all_local",
        [this](coro_http_request& req, coro_http_response& resp) {
            auto result = RemoveAllLocal();
            if (!result) {
                resp.set_status_and_content(
                    ErrorToHttpStatus(result.error()),
                    std::string(toString(result.error())));
                return;
            }
            resp.set_status_and_content(status_type::ok,
                                        std::to_string(result.value()));
        });

    // Number of keys stored in the local data plane.
    // curl "localhost:9003/get_key_count"
    http_server_->set_http_handler<GET>(
        "/get_key_count",
        [this](coro_http_request& req, coro_http_response& resp) {
            auto result = GetLocalKeyCount();
            if (!result) {
                resp.set_status_and_content(
                    ErrorToHttpStatus(result.error()),
                    std::string(toString(result.error())));
                return;
            }
            resp.add_header("Content-Type", "text/plain; version=0.0.4");
            resp.set_status_and_content(status_type::ok,
                                        std::to_string(result.value()));
        });

    // Local keys, newline-separated in metadata iteration order. A key with
    // replicas on multiple tiers appears once per replica.
    // Optional ?limit=N truncates the response to the first N entries.
    // curl "localhost:9003/get_all_keys"
    // curl "localhost:9003/get_all_keys?limit=100"
    http_server_->set_http_handler<GET>(
        "/get_all_keys",
        [this](coro_http_request& req, coro_http_response& resp) {
            size_t limit = 0;  // 0 means no limit
            auto limit_view = req.get_query_value("limit");
            if (!limit_view.empty()) {
                auto [ptr, ec] = std::from_chars(
                    limit_view.data(), limit_view.data() + limit_view.size(),
                    limit);
                if (ec != std::errc() ||
                    ptr != limit_view.data() + limit_view.size() ||
                    limit <= 0) {
                    resp.set_status_and_content(
                        status_type::bad_request,
                        "limit must be a positive integer");
                    return;
                }
            }

            auto result = GetLocalKeys(limit);
            if (!result) {
                resp.set_status_and_content(
                    ErrorToHttpStatus(result.error()),
                    std::string(toString(result.error())));
                return;
            }
            auto keys = std::move(result.value());
            std::string body;
            for (const auto& key : keys) {
                body += key;
                body += "\n";
            }
            resp.add_header("Content-Type", "text/plain; version=0.0.4");
            resp.set_status_and_content(status_type::ok, std::move(body));
        });

    // Re-register with the master (e.g. after a prior /unregister), restoring
    // global routing. curl -X POST "localhost:9003/register"
    http_server_->set_http_handler<POST>(
        "/register", [this](coro_http_request& req, coro_http_response& resp) {
            auto result = RegisterClient();
            if (!result) {
                resp.set_status_and_content(
                    ErrorToHttpStatus(result.error()),
                    std::string(toString(result.error())));
                return;
            }
            resp.set_status_and_content(status_type::ok, "OK");
        });

    // Unregister from the master and switch to local-only service.
    // curl -X POST "localhost:9003/unregister"
    http_server_->set_http_handler<POST>(
        "/unregister",
        [this](coro_http_request& req, coro_http_response& resp) {
            auto result = UnregisterClient();
            if (!result) {
                resp.set_status_and_content(
                    ErrorToHttpStatus(result.error()),
                    std::string(toString(result.error())));
                return;
            }
            resp.set_status_and_content(status_type::ok, "OK");
        });
}

void P2PClientService::StartHttpServer() {
    if (!http_server_) return;
    std::string error;
    try {
        RegisterHttpMethods();
        // Binding is synchronous. The future completes when the server exits.
        auto result = http_server_->async_start();
        if (!result.hasResult()) {
            http_port_ = http_server_->port();
            LOG(INFO) << "Client HTTP server started on port " << http_port_;
            return;
        }
        error = result.value().message();
    } catch (const std::exception& e) {
        error = e.what();
    }
    LOG(ERROR) << "Failed to start client HTTP server on port " << http_port_
               << ": " << error;
    http_server_.reset();
    http_port_ = 0;
    LOG(WARNING) << "Continuing without client HTTP endpoints";
}

void P2PClientService::StopHttpServer() {
    if (http_server_) {
        LOG(INFO) << "Stopping client HTTP server on port " << http_port_;
        http_server_->stop();
        http_server_.reset();
    }
}

}  // namespace mooncake
