#include "master/p2p_master.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <exception>
#include <functional>
#include <iomanip>
#include <limits>
#include <memory>
#include <optional>
#include <random>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

#include <glog/logging.h>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "ha/ha_metric_manager.h"
#include "ha/ha_status.h"
#include "ha/p2p_election_readiness.h"
#include "ha/p2p_status_http_server.h"
#include "ha/oplog/p2p_hot_standby_service.h"
#include "ha/p2p_master_view.h"
#include "master/p2p_rpc_service.h"
#include "common/utils.h"
#ifdef STORE_USE_REDIS
#include "ha/oplog/redis_oplog_store.h"
#include "ha/oplog/redis_oplog_trim_worker.h"
#endif

#include "common.h"

namespace mooncake {

std::atomic<bool> P2PMaster::shutdown_requested_{false};

void P2PMaster::request_shutdown() {
    shutdown_requested_.store(true, std::memory_order_release);
}

bool P2PMaster::is_shutdown_requested() {
    return shutdown_requested_.load(std::memory_order_acquire);
}

void P2PMaster::handle_signal_(int signal) { request_shutdown(); }

namespace {

constexpr uint32_t SHUTDOWN_DRAIN_TIMEOUT_MS = 3000;

// Callers retain their contextual startup log; lower layers log the detailed
// failure. Updating the diagnostic cache must not emit another error log.
void RecordHAStartupFailure(const std::string& role, std::string error) {
    auto& status = HAStatusManager::instance();
    status.set_snapshot_ready(false);
    status.set_role_state(role, "FAILED");
    status.set_last_error(std::move(error));
}

void RecordHAStartupFailure(const std::string& role, const std::string& message,
                            ErrorCode error) {
    RecordHAStartupFailure(role, message + ": " + ToString(error));
}

// The caller owns the service so it can join the keep-leader thread before
// destroying a partially initialized primary.
ErrorCode InitMasterRpcService(const P2PMasterConfig& config,
                               ViewVersionId view_version,
                               const auto& on_stepdown,
                               std::unique_ptr<P2PMasterRpcService>& service) {
    std::string reason;
    try {
        service = std::make_unique<P2PMasterRpcService>(config, view_version);
        if (config.ha.enabled) service->set_stepdown_callback(on_stepdown);
        auto result = service->init();
        if (result) return ErrorCode::OK;
        reason = std::move(result.error());
    } catch (const std::exception& e) {
        reason = e.what();
    } catch (...) {
        reason = "Unknown exception initializing P2P master RPC service";
    }

    LOG(ERROR) << (config.ha.enabled ? "Primary" : "Standalone master")
               << " initialization failed, cluster=" << config.cluster_id
               << ", view_version=" << view_version
               << ", error=" << ErrorCode::INTERNAL_ERROR << ": " << reason;
    if (config.ha.enabled) RecordHAStartupFailure("primary", std::move(reason));
    return ErrorCode::INTERNAL_ERROR;
}

std::unique_ptr<coro_rpc::coro_rpc_server> CreateRpcServer(
    const P2PMasterConfig& config) {
    auto server = std::make_unique<coro_rpc::coro_rpc_server>(
        config.rpc.thread_num,
        buildHostNameWithPort(config.rpc.address, config.rpc.port),
        std::chrono::seconds(config.rpc.connection_timeout_seconds),
        config.rpc.enable_tcp_no_delay);
    const char* protocol = std::getenv("MC_RPC_PROTOCOL");
    if (protocol && std::string_view(protocol) == "rdma") {
        server->init_ibv();
    }
    return server;
}

uint64_t NonNegativeSequenceMetric(int64_t value) {
    return value > 0 ? static_cast<uint64_t>(value) : 0;
}

void UpdateHAOpLogProgress(uint64_t applied_sequence_id,
                           std::optional<uint64_t> latest_sequence_id) {
    auto& metrics = HAMetricManager::instance();
    HAStatusManager::instance().set_op_log_progress(
        applied_sequence_id, latest_sequence_id,
        NonNegativeSequenceMetric(metrics.get_oplog_trimmed_sequence_id()),
        NonNegativeSequenceMetric(metrics.get_oplog_gc_cursor_sequence_id()));
}

uint64_t UpdatePrimaryHAOpLogProgress(P2PMasterService& primary_service) {
    const uint64_t local_sequence_id =
        primary_service.get_latest_op_log_sequence_id();
    const auto latest_sequence_id =
        primary_service.read_latest_op_log_sequence_id();
    UpdateHAOpLogProgress(local_sequence_id,
                          latest_sequence_id.has_value()
                              ? std::optional<uint64_t>(*latest_sequence_id)
                              : std::nullopt);
    return local_sequence_id;
}

#ifdef STORE_USE_REDIS
std::string GenerateMasterInstanceId() {
    std::random_device random;
    std::mt19937_64 generator(random());
    std::ostringstream stream;
    stream << std::hex << std::setfill('0') << std::setw(16) << generator()
           << std::setw(16) << generator();
    return stream.str();
}

std::string BuildSnapshotEndpoint(const std::string& master_endpoint,
                                  uint32_t snapshot_port,
                                  const std::string& override_endpoint) {
    if (!override_endpoint.empty()) {
        return override_endpoint;
    }
    if (snapshot_port == 0 || master_endpoint.empty()) {
        return "";
    }
    std::string host;
    if (master_endpoint.front() == '[') {
        const auto closing_bracket = master_endpoint.find(']');
        if (closing_bracket == std::string::npos) {
            return "";
        }
        host = master_endpoint.substr(0, closing_bracket + 1);
    } else {
        const auto separator = master_endpoint.rfind(':');
        host = separator == std::string::npos
                   ? master_endpoint
                   : master_endpoint.substr(0, separator);
    }
    if (host.empty() || host == "0.0.0.0" || host == "[::]") {
        return "";
    }
    return host + ":" + std::to_string(snapshot_port);
}

void UpdateHAStatusFromStandby(P2PHotStandbyService& standby) {
    const auto status = standby.get_sync_status();
    auto& ha_status = HAStatusManager::instance();
    ha_status.set_role_state("standby", StandbyStateToString(status.state));
    UpdateHAOpLogProgress(status.applied_seq_id,
                          status.primary_seq_id_known
                              ? std::optional<uint64_t>(status.primary_seq_id)
                              : std::nullopt);
    ha_status.set_snapshot_ready(standby.can_serve_snapshot());
    ha_status.set_doctor_issue(
        "OPLOG_APPLY_FAILED",
        status.apply_healthy
            ? ""
            : "seq=" + std::to_string(status.failed_sequence_id) +
                  ", op=" + std::to_string(status.failed_op_type) + ": " +
                  status.failure_reason);
}

class ScopedStandbyRegistryProviders final {
   public:
    ScopedStandbyRegistryProviders(
        RedisMasterRegistryHeartbeat& registry_heartbeat,
        P2PHotStandbyService& standby)
        : registry_heartbeat_(&registry_heartbeat) {
        registry_heartbeat_->set_standby_providers(
            [&standby] {
                UpdateHAStatusFromStandby(standby);
                return standby.get_latest_applied_sequence_id();
            },
            [&standby] {
                const bool ready = standby.can_serve_snapshot();
                HAStatusManager::instance().set_snapshot_ready(ready);
                return ready;
            });
    }

    ~ScopedStandbyRegistryProviders() { reset(); }

    ScopedStandbyRegistryProviders(const ScopedStandbyRegistryProviders&) =
        delete;
    ScopedStandbyRegistryProviders& operator=(
        const ScopedStandbyRegistryProviders&) = delete;

    void reset() {
        if (registry_heartbeat_ == nullptr) {
            return;
        }
        registry_heartbeat_->clear_standby_providers();
        registry_heartbeat_ = nullptr;
    }

   private:
    RedisMasterRegistryHeartbeat* registry_heartbeat_;
};
#endif

struct SnapshotReadinessResetOnExit {
    ~SnapshotReadinessResetOnExit() {
        HAStatusManager::instance().set_snapshot_ready(false);
    }
};

struct P2PPrimaryDemotionHandoff {
    P2PStandbyMetadataStore::ExportedMetadata metadata;
    uint64_t sequence_id{0};
};

bool WaitForElectionPause(std::chrono::steady_clock::time_point deadline,
                          const std::function<bool()>& stopping) {
    bool waited = false;
    while (!stopping()) {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline) {
            if (waited) {
                LOG(INFO) << "HA election pause completed";
            }
            return true;
        }
        if (!waited) {
            LOG(INFO) << "HA election paused after stepdown"
                      << ", remaining_ms="
                      << std::chrono::duration_cast<std::chrono::milliseconds>(
                             deadline - now)
                             .count();
            waited = true;
        }
        std::this_thread::sleep_until(
            std::min(deadline, now + std::chrono::milliseconds(100)));
    }
    return false;
}

}  // namespace

int P2PMaster::run_active_rpc_servers_(coro_rpc::coro_rpc_server& server,
                                       P2PMasterRpcService& p2p_service,
                                       std::function<void()> after_start,
                                       std::function<void()> after_stop,
                                       std::function<bool()> stopping,
                                       std::function<bool()> stepping_down,
                                       std::string* startup_error) {
    if (startup_error) {
        startup_error->clear();
    }
    auto startup_result = [startup_error](const std::string& service,
                                          uint32_t port,
                                          coro_rpc::err_code error) {
        // Each runner owns fresh servers. stop() may win before async_start()
        // (server_has_ran), or cancel its accept loop during startup. These
        // shutdown/demotion races are not bind/listen failures.
        if (error == coro_rpc::errc::operation_canceled ||
            error == coro_rpc::errc::server_has_ran) {
            LOG(INFO) << service << " startup cancelled: " << error.message();
            return 0;
        }
        const std::string message = "Failed to start " + service +
                                    ", port=" + std::to_string(port) + ": " +
                                    std::string(error.message());
        LOG(ERROR) << message;
        if (startup_error) {
            *startup_error = message;
        }
        return -1;
    };
    auto is_stopping = [&stopping] { return stopping && stopping(); };
    std::optional<coro_rpc::coro_rpc_server> heartbeat_server;
    auto finish = [&] {
        // Join all admitted handlers before draining. The expiry monitor can
        // also enqueue unregister entries, so stop it while the writer and
        // leader renewal are still running. HTTP metadata endpoints are
        // read-only.
        server.stop();
        if (heartbeat_server) {
            heartbeat_server->stop();
            heartbeat_server.reset();
        }
        p2p_service.get_master_service().get_client_manager().stop();
        if (after_stop) {
            after_stop();
        }
    };
    if (is_stopping()) {
        finish();
        return 0;
    }

    const bool dedicated_heartbeat = config_.rpc.heartbeat_port > 0;
    RegisterP2PRpcService(server, p2p_service,
                          /*include_heartbeat=*/!dedicated_heartbeat);

    if (dedicated_heartbeat) {
        heartbeat_server.emplace(
            std::max<uint32_t>(1u, config_.rpc.heartbeat_thread_num),
            buildHostNameWithPort(config_.rpc.address,
                                  config_.rpc.heartbeat_port),
            std::chrono::seconds(config_.rpc.connection_timeout_seconds),
            config_.rpc.enable_tcp_no_delay);
        RegisterP2PHeartbeatRpcService(*heartbeat_server, p2p_service);
        auto heartbeat_result = heartbeat_server->async_start();
        if (heartbeat_result.hasResult()) {
            const int result = startup_result(
                "heartbeat RPC server", config_.rpc.heartbeat_port,
                heartbeat_result.result().value());
            finish();
            return result;
        }
    }

    auto server_result = server.async_start();
    if (server_result.hasResult()) {
        const int result =
            startup_result("P2P master RPC server", config_.rpc.port,
                           server_result.result().value());
        // A concurrent stop can also complete the future during startup.
        finish();
        return result;
    }
    // Publish RUNNING only after both listeners have started successfully.
    if (after_start && !is_stopping()) {
        after_start();
    }
    while (!is_stopping() && !server_result.hasResult()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    if (is_stopping()) {
        finish();
        return 0;
    }
    auto error = std::move(server_result).get();
    // Closing the listener for voluntary stepdown cancels its accept loop.
    // An unexpected exit, including lease loss, must remain an error.
    if (stepping_down && stepping_down() &&
        error == coro_rpc::errc::operation_canceled) {
        LOG(INFO) << "P2P master RPC server stopped for active stepdown: "
                  << error.message();
    } else {
        LOG(ERROR) << "P2P master RPC server stopped: " << error.message();
    }
    finish();
    return 0;
}

bool P2PMaster::drain_op_log_before_stop_(OpLogManager& manager,
                                          uint32_t timeout_ms,
                                          const char* reason) {
    const std::string prefix = std::string("P2P primary ") + reason;
    LOG(INFO) << prefix << " OpLog drain started"
              << ", drain_timeout_ms=" << timeout_ms;
    const auto drain = manager.drain_writing(timeout_ms);
    auto& status = HAStatusManager::instance();
    const std::string error_prefix = prefix + " OpLog drain incomplete";
    if (drain.drained) {
        status.set_doctor_issue("OPLOG_DRAIN_INCOMPLETE");
        status.clear_last_error_if_prefix(
            "P2P primary stepdown OpLog drain incomplete");
        status.clear_last_error_if_prefix(
            "P2P primary shutdown OpLog drain incomplete");
        LOG(INFO) << prefix << " OpLog drain completed"
                  << ", drain_timeout_ms=" << timeout_ms
                  << ", committed_sequence_id=" << drain.committed_sequence_id
                  << ", max_known_sequence_id=" << drain.max_known_sequence_id;
        return true;
    }
    std::string error = error_prefix +
                        ", drain_timeout_ms=" + std::to_string(timeout_ms) +
                        ", queued=" + std::to_string(drain.queued_count) +
                        ", inflight=" + std::to_string(drain.inflight_count) +
                        ", committed_sequence_id=" +
                        std::to_string(drain.committed_sequence_id) +
                        ", max_known_sequence_id=" +
                        std::to_string(drain.max_known_sequence_id);
    LOG(WARNING) << error;
    status.set_doctor_issue("OPLOG_DRAIN_INCOMPLETE", error);
    status.set_last_error(std::move(error));
    return false;
}

int P2PMaster::run_standalone_() {
    HAStatusManager::instance().configure(
        /*ha_enabled=*/false, config_.cluster_id,
        buildHostNameWithPort(config_.rpc.address, config_.rpc.port),
        config_.oplog.latest_stall_timeout_sec,
        config_.oplog.catchup_stall_timeout_sec);
    HAStatusManager::instance().set_role_state("disabled", "STANDALONE");
    auto server = CreateRpcServer(config_);
    std::unique_ptr<P2PMasterRpcService> active_service;
    if (InitMasterRpcService(config_, /*view_version=*/0,
                             /*on_stepdown=*/nullptr,
                             active_service) != ErrorCode::OK) {
        return -1;
    }
    return run_active_rpc_servers_(
        *server, *active_service, /*after_start=*/{}, /*after_stop=*/{},
        [this] { return P2PMaster::is_shutdown_requested(); });
}

int P2PMaster::run_with_ha_() {
    const SnapshotReadinessResetOnExit snapshot_readiness_reset;
    auto stopping = [] { return P2PMaster::is_shutdown_requested(); };
    HAStatusManager::instance().configure(
        /*ha_enabled=*/true, config_.cluster_id, "",
        config_.oplog.latest_stall_timeout_sec,
        config_.oplog.catchup_stall_timeout_sec);
    std::string master_instance_id;
#ifdef STORE_USE_REDIS
    if (config_.oplog.enabled &&
        config_.ha.election_backend == ElectionBackend::REDIS) {
        master_instance_id = GenerateMasterInstanceId();
        HAStatusManager::instance().set_instance_id(master_instance_id);
    }
#endif  // STORE_USE_REDIS
    const std::string local_endpoint =
        buildHostNameWithPort(config_.rpc.address, config_.rpc.port);
    std::optional<P2PPrimaryDemotionHandoff> demoted_primary_handoff;
    // Preserve the accepted request's deadline across active/standby rounds.
    // The HTTP callback writes it before publishing the stepdown flag; the
    // next round reads it after the active service has been destroyed.
    std::chrono::steady_clock::time_point election_paused_until{};
    while (!stopping()) {
        HAStatusManager::instance().set_snapshot_ready(false);
        // The previous primary's drain result must remain visible after
        // demotion; clear it on a successful drain instead of hiding it here.
        HAStatusManager::instance().clear_doctor_issues(
            /*preserve_stepdown_drain=*/true);
        // Read-only diagnostics must be reachable in every role. A standby
        // blocks inside ElectLeader below, so start the diagnostic server
        // before the active (primary-only) HTTP server exists.
        P2PStatusHttpServer status_http_server(
            static_cast<uint16_t>(config_.metrics.http_port),
            config_.metrics.host);
        status_http_server.start();
        auto server = CreateRpcServer(config_);
        std::unique_ptr<P2PMasterView> master_view;
        ErrorCode connect_result = ErrorCode::INVALID_PARAMS;
        if (config_.ha.election_backend == ElectionBackend::REDIS) {
#ifdef STORE_USE_REDIS
            auto redis_view = std::make_unique<P2PRedisMasterView>(
                config_.cluster_id, config_.redis.endpoint,
                config_.redis.password, config_.redis.db_index,
                config_.redis.master_view_ttl_seconds,
                config_.redis.heartbeat_interval_seconds,
                config_.redis.username, master_instance_id);
            connect_result = redis_view->connect();
            master_view = std::move(redis_view);
#else
            LOG(ERROR) << "Redis election requires STORE_USE_REDIS";
            RecordHAStartupFailure("starting",
                                   "Redis election requires STORE_USE_REDIS");
            return -1;
#endif
        } else {
            // TODO(P2P HA): the etcd election backend is not fully supported
            // by the HA status/doctor surface yet. It publishes no master
            // view into the diagnostics cache, so a running etcd primary can
            // report MASTER_VIEW_MISMATCH/MASTER_VIEW_LEASE_EXPIRED false
            // positives. Treat Redis election as the supported HA backend
            // until etcd state sampling is implemented.
            auto etcd_view =
                std::make_unique<P2PEtcdMasterView>(config_.cluster_id);
            connect_result = etcd_view->connect(config_.ha.etcd_endpoints);
            master_view = std::move(etcd_view);
        }
        if (connect_result != ErrorCode::OK) {
            const std::string error =
                std::string("Failed to initialize P2P master view: ") +
                ToString(connect_result);
            RecordHAStartupFailure("starting", error);
            LOG(ERROR) << error;
            return -1;
        }

#ifdef STORE_USE_REDIS
        HAStatusManager::instance().set_role_state(
            config_.oplog.enabled ? "standby" : "starting", "INITIALIZING");
        std::unique_ptr<RedisMasterRegistryHeartbeat> master_registry_heartbeat;
        std::string p2p_snapshot_endpoint;
        if (config_.oplog.enabled &&
            config_.ha.election_backend == ElectionBackend::REDIS) {
            RedisMasterRegistryEntry entry;
            entry.instance_id = master_instance_id;
            entry.master_endpoint = local_endpoint;
            p2p_snapshot_endpoint = BuildSnapshotEndpoint(
                local_endpoint, config_.ha.snapshot_service_port,
                config_.ha.snapshot_service_endpoint);
            entry.snapshot_endpoint = p2p_snapshot_endpoint;
            entry.role = "starting";
            entry.snapshot_ready = false;
            master_registry_heartbeat =
                std::make_unique<RedisMasterRegistryHeartbeat>(
                    std::make_unique<RedisMasterRegistry>(
                        config_.cluster_id, config_.redis.endpoint,
                        config_.redis.username, config_.redis.password,
                        config_.redis.db_index),
                    std::move(entry));
            if (master_registry_heartbeat->start() != ErrorCode::OK) {
                LOG(WARNING) << "Initial Redis master registration failed; "
                                "heartbeat will retry";
            }
        }
#endif

        std::unique_ptr<P2PHotStandbyService> standby;
#ifdef STORE_USE_REDIS
        std::unique_ptr<ScopedStandbyRegistryProviders>
            standby_registry_providers;
#endif
        if (config_.oplog.enabled) {
            P2PHotStandbyConfig standby_config;
            standby_config.cluster_id = config_.cluster_id;
            standby_config.oplog_store_type =
                ParseOpLogStoreType(config_.oplog.store_type);
            standby_config.oplog_store_root_dir = config_.oplog.data_dir;
            standby_config.redis_endpoint = config_.redis.endpoint;
            standby_config.redis_username = config_.redis.username;
            standby_config.redis_password = config_.redis.password;
            standby_config.redis_db_index = config_.redis.db_index;
            standby_config.snapshot_service_port =
                static_cast<uint16_t>(config_.ha.snapshot_service_port);
#ifdef STORE_USE_REDIS
            standby_config.master_instance_id = master_instance_id;
            standby_config.local_master_endpoint = local_endpoint;
            standby_config.local_snapshot_endpoint = p2p_snapshot_endpoint;
#endif
            standby_config.oplog_pending_max_entries =
                config_.ha.standby_oplog_pending_max_entries;
            standby_config.oplog_poll_batch_size =
                config_.ha.standby_oplog_poll_batch_size;
            standby_config.snapshot_chunk_size = config_.ha.snapshot_chunk_size;
            if (!config_.ha.snapshot_sources.empty()) {
                standby_config.snapshot_source_endpoints = SplitString(
                    config_.ha.snapshot_sources, ',', /*trim=*/true);
            }
            standby = std::make_unique<P2PHotStandbyService>(standby_config);
            uint64_t standby_baseline_sequence_id = 0;
            std::optional<P2PStandbyMetadataStore::ExportedMetadata>
                standby_initial_metadata;
            if (demoted_primary_handoff.has_value()) {
                standby_baseline_sequence_id =
                    demoted_primary_handoff->sequence_id;
                standby_initial_metadata =
                    std::move(demoted_primary_handoff->metadata);
                demoted_primary_handoff.reset();
                LOG(INFO) << "Starting P2P standby from demoted primary "
                             "handoff"
                          << ", baseline_sequence_id="
                          << standby_baseline_sequence_id;
            }
            auto start_result =
                standby->start(standby_baseline_sequence_id,
                               std::move(standby_initial_metadata));
            if (start_result != ErrorCode::OK) {
                LOG(ERROR) << "Failed to start P2P standby: "
                           << ToString(start_result);
                RecordHAStartupFailure("standby", "Failed to start P2P standby",
                                       start_result);
                return -1;
            }
#ifdef STORE_USE_REDIS
            if (master_registry_heartbeat) {
                standby_registry_providers =
                    std::make_unique<ScopedStandbyRegistryProviders>(
                        *master_registry_heartbeat, *standby);
                UpdateHAStatusFromStandby(*standby);
                master_registry_heartbeat->update_role(
                    "standby", standby->can_serve_snapshot());
            }
#endif
        }

#ifdef STORE_USE_REDIS
        if (standby && config_.ha.election_backend == ElectionBackend::REDIS) {
            auto* redis_view =
                dynamic_cast<P2PRedisMasterView*>(master_view.get());
            if (redis_view) {
                redis_view->set_should_elect([this,
                                              self_instance_id =
                                                  master_instance_id,
                                              standby = standby.get()] {
                    if (P2PMaster::is_shutdown_requested()) {
                        return false;
                    }
                    const auto self_status = standby->get_sync_status();
                    auto readiness_decision =
                        EvaluateP2PElectionStandbyReadiness(
                            self_status.state, self_status.primary_seq_id_known,
                            self_status.primary_seq_id,
                            self_status.applied_seq_id,
                            config_.oplog.election_max_standby_lag_entries);
                    if (!readiness_decision.should_wait) {
                        HAStatusManager::instance()
                            .set_election_readiness_blocked(false);
                        return true;
                    }
                    if (self_status.state == StandbyState::WATCHING) {
                        HAStatusManager::instance()
                            .set_election_readiness_blocked(
                                true, self_status.applied_seq_id,
                                self_status.primary_seq_id_known
                                    ? std::optional<uint64_t>(
                                          self_status.primary_seq_id)
                                    : std::nullopt,
                                config_.oplog.election_max_standby_lag_entries);
                    } else {
                        HAStatusManager::instance()
                            .set_election_readiness_blocked(false);
                    }
                    LOG_EVERY_N(WARNING, 30)
                        << "P2P election attempt blocked by standby readiness"
                        << ", self_instance_id=" << self_instance_id
                        << ", self_endpoint=" << config_.rpc.address
                        << ", standby_state="
                        << StandbyStateToString(self_status.state)
                        << ", self_applied_sequence_id="
                        << self_status.applied_seq_id
                        << ", latest_sequence_id_known="
                        << self_status.primary_seq_id_known
                        << ", latest_sequence_id=" << self_status.primary_seq_id
                        << ", lag_entries=" << readiness_decision.lag_entries
                        << ", max_lag_entries="
                        << config_.oplog.election_max_standby_lag_entries;
                    return false;
                });
            }
        }
#endif
        // Keep standby replication and diagnostics running during cooldown.
        if (!WaitForElectionPause(election_paused_until, stopping)) {
            LOG(INFO) << "HA shutdown requested during election pause";
            return 0;
        }
        if (standby) {
            if (!WaitForP2PElectionReadiness(config_, master_instance_id,
                                             *standby, stopping)) {
                LOG(INFO) << "HA shutdown requested during election readiness "
                             "wait";
                return 0;
            }
        }

        LOG(INFO) << "Trying to elect self as leader...";
        EtcdLeaseId lease_id = 0;
        ViewVersionId view_version = 0;
        std::atomic<bool> election_done{false};
        std::thread election_thread([&] {
            master_view->elect_leader(local_endpoint, view_version, lease_id);
            election_done.store(true, std::memory_order_release);
        });
        while (!election_done.load(std::memory_order_acquire) && !stopping()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        if (stopping()) {
            master_view->cancel_election();
        }
        election_thread.join();
        if (stopping()) {
            // Election may have won before cancellation; release only our view.
            const auto release_result = master_view->release_leader();
            LOG(INFO) << "HA shutdown requested during election"
                      << ", release_result=" << ToString(release_result);
            return 0;
        }

        std::atomic<bool> leadership_lost{false};
        std::atomic<bool> active_stepdown_requested{false};
        // Published with active_stepdown_requested's release/acquire pair.
        uint32_t stepdown_drain_timeout_ms = 0;
        std::atomic<OpLogManager*> primary_oplog_manager{nullptr};
        const auto stop_for_leadership_loss = [&server, &leadership_lost,
                                               &primary_oplog_manager] {
            leadership_lost.store(true, std::memory_order_release);
            // A lost lease can overlap with the next primary. Stop accepting
            // and enqueueing new OpLog write immediately; DrainWriting below is
            // deliberately skipped for this path. TODO(P2P HA): add an
            // epoch/fencing check in the shared store so an already in-flight
            // command cannot modify the new primary's OpLog.
            if (auto* manager =
                    primary_oplog_manager.load(std::memory_order_acquire)) {
                manager->request_stop_writing();
            }
            server->stop();
        };
        const auto stop_for_active_stepdown =
            [&server, &active_stepdown_requested, &election_paused_until,
             &stepdown_drain_timeout_ms](
                const P2PMasterRpcService::StepdownRequest& request) {
                election_paused_until = request.election_paused_until;
                stepdown_drain_timeout_ms = request.drain_timeout_ms;
                // Active stepdown is voluntary: close the write request entry
                // first, then let run_active_rpc_servers_ wait for accepted
                // handlers and drain confirmed writes while this primary still
                // renews its lease.
                active_stepdown_requested.store(true,
                                                std::memory_order_release);
                server->stop();
            };
        auto keep_leader_thread = std::thread(
            [view = master_view.get(), lease_id, stop_for_leadership_loss] {
                view->keep_leader(lease_id);
                stop_for_leadership_loss();
            });
        const auto retire_deadline =
            std::chrono::steady_clock::now() +
            std::chrono::seconds(master_view->get_leader_lease_ttl_seconds());
        while (!stopping() &&
               std::chrono::steady_clock::now() < retire_deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        if (stopping()) {
            master_view->cancel_keep_alive(lease_id);
            keep_leader_thread.join();
            const auto release_result = master_view->release_leader();
            LOG(INFO) << "HA shutdown requested before promotion"
                      << ", release_result=" << ToString(release_result);
            return 0;
        }

#ifdef STORE_USE_REDIS
        // Wait for old standby callbacks before publishing the new role and
        // readiness; otherwise an in-flight heartbeat can overwrite them.
        standby_registry_providers.reset();
#endif
        HAStatusManager::instance().set_snapshot_ready(false);
#ifdef STORE_USE_REDIS
        HAStatusManager::instance().set_role_state("promoting", "PROMOTING");
        if (master_registry_heartbeat) {
            master_registry_heartbeat->update_role("promoting", false);
        }
#endif

        std::optional<P2PStandbyMetadataStore::ExportedMetadata>
            promoted_metadata;
        uint64_t promoted_sequence_id = 0;
        if (standby) {
            auto promote_result = standby->promote();
            if (promote_result != ErrorCode::OK) {
                LOG(ERROR) << "Failed to promote P2P standby: "
                           << ToString(promote_result);
                RecordHAStartupFailure("promoting",
                                       "Failed to promote P2P standby",
                                       promote_result);
                master_view->cancel_keep_alive(lease_id);
                keep_leader_thread.join();
                return -1;
            }
            promoted_sequence_id = standby->get_latest_applied_sequence_id();
            promoted_metadata = standby->export_metadata();
            UpdateHAOpLogProgress(promoted_sequence_id, promoted_sequence_id);
            standby.reset();
        }

        if (stopping()) {
            master_view->cancel_keep_alive(lease_id);
            keep_leader_thread.join();
            const auto release_result = master_view->release_leader();
            LOG(INFO) << "HA shutdown requested during promotion"
                      << ", release_result=" << ToString(release_result);
            return 0;
        }

        HAStatusManager::instance().set_role_state("primary", "STARTING");
        HAStatusManager::instance().set_snapshot_ready(false);
        // A late SIGTERM during another exit path must not report a graceful
        // shutdown unless the admitted writes were actually drained.
        bool graceful_drain_complete = !config_.oplog.enabled;
        auto drain_before_stop = [&active_stepdown_requested, &leadership_lost,
                                  &primary_oplog_manager,
                                  &stepdown_drain_timeout_ms,
                                  &graceful_drain_complete, stopping] {
            const bool shutdown = stopping();
            if (!shutdown &&
                !active_stepdown_requested.load(std::memory_order_acquire)) {
                return;
            }
            auto* manager =
                primary_oplog_manager.load(std::memory_order_acquire);
            if (!manager) {
                return;
            }
            // Graceful shutdown must not cancel accepted writes before drain.
            // Lease loss still cancels immediately, including during this wait.
            if (leadership_lost.load(std::memory_order_acquire)) {
                graceful_drain_complete = false;
                LOG(WARNING)
                    << "Skipping graceful OpLog drain after lease loss";
                return;
            }
            graceful_drain_complete =
                drain_op_log_before_stop_(*manager,
                                          shutdown ? SHUTDOWN_DRAIN_TIMEOUT_MS
                                                   : stepdown_drain_timeout_ms,
                                          shutdown ? "shutdown" : "stepdown");
        };
        // The active service serves the full HTTP surface (including
        // business endpoints) on the same metrics port, so hand it over now.
        status_http_server.stop();
        std::unique_ptr<P2PMasterRpcService> active_service;
        if (InitMasterRpcService(config_, view_version,
                                 stop_for_active_stepdown,
                                 active_service) != ErrorCode::OK) {
            master_view->cancel_keep_alive(lease_id);
            keep_leader_thread.join();
            return -1;
        }
        {
            auto* manager =
                active_service->get_master_service().get_op_log_manager();
            primary_oplog_manager.store(manager, std::memory_order_release);
            // Handle a leader loss that races with service publication.
            // The keep-leader callback can fire before the manager is
            // published. Replay the cancellation and server stop here to close
            // that publication race.
            if (leadership_lost.load(std::memory_order_acquire)) {
                stop_for_leadership_loss();
            }
        }
        if (promoted_metadata.has_value()) {
            auto restore_result =
                active_service->get_master_service()
                    .restore_from_standby_metadata(promoted_metadata.value(),
                                                   promoted_sequence_id);
            if (restore_result != ErrorCode::OK) {
                LOG(ERROR) << "Failed to restore promoted metadata: "
                           << ToString(restore_result);
                RecordHAStartupFailure("primary",
                                       "Failed to restore promoted metadata",
                                       restore_result);
                master_view->cancel_keep_alive(lease_id);
                keep_leader_thread.join();
                return -1;
            }
        }

        std::unique_ptr<P2PStandbySnapshotService> primary_snapshot_service;
        std::unique_ptr<coro_rpc::coro_rpc_server> primary_snapshot_server;
#ifdef STORE_USE_REDIS
        const bool redis_election =
            config_.ha.election_backend == ElectionBackend::REDIS;
        const bool dedicated_heartbeat = config_.rpc.heartbeat_port > 0;
        const bool invalid_snapshot_port =
            config_.ha.snapshot_service_port == config_.rpc.port ||
            (dedicated_heartbeat &&
             config_.ha.snapshot_service_port == config_.rpc.heartbeat_port);
        if (redis_election && config_.oplog.enabled &&
            config_.ha.snapshot_service_port > 0 && invalid_snapshot_port) {
            LOG(ERROR) << "P2P primary snapshot fallback port conflicts with "
                          "active RPC port";
            RecordHAStartupFailure("primary",
                                   "P2P primary snapshot fallback port "
                                   "conflicts with active RPC port");
            master_view->cancel_keep_alive(lease_id);
            keep_leader_thread.join();
            return -1;
        }
        if (redis_election && config_.oplog.enabled &&
            config_.ha.snapshot_service_port > 0) {
            auto* primary_service = &active_service->get_master_service();
            primary_snapshot_service =
                std::make_unique<P2PStandbySnapshotService>(
                    MakeP2PPrimarySnapshotSource(config_.cluster_id,
                                                 primary_service));
            primary_snapshot_server =
                std::make_unique<coro_rpc::coro_rpc_server>(
                    1, buildHostNameWithPort(config_.rpc.address,
                                             config_.ha.snapshot_service_port));
            RegisterP2PStandbySnapshotRpcHandlers(
                *primary_snapshot_server, primary_snapshot_service.get());
            auto snapshot_result = primary_snapshot_server->async_start();
            if (snapshot_result.hasResult()) {
                const std::string error =
                    "P2P primary snapshot fallback server failed, port=" +
                    std::to_string(config_.ha.snapshot_service_port) + ": " +
                    std::string(snapshot_result.result().value().message());
                LOG(ERROR) << error;
                RecordHAStartupFailure("primary", error);
                primary_snapshot_server->stop();
                primary_snapshot_server.reset();
                primary_snapshot_service.reset();
                master_view->cancel_keep_alive(lease_id);
                keep_leader_thread.join();
                return -1;
            }
            LOG(INFO) << "P2P primary snapshot fallback server started"
                      << ", port=" << config_.ha.snapshot_service_port;
        }
#endif

#ifdef STORE_USE_REDIS
        std::unique_ptr<RedisOpLogTrimWorker> redis_oplog_trim_worker;
        if (config_.oplog.enable_auto_trim) {
            RedisOpLogTrimWorkerConfig trim_config;
            trim_config.cluster_id = config_.cluster_id;
            trim_config.self_instance_id = master_instance_id;
            trim_config.redis_endpoint = config_.redis.endpoint;
            trim_config.redis_username = config_.redis.username;
            trim_config.redis_password = config_.redis.password;
            trim_config.redis_db_index = config_.redis.db_index;
            trim_config.registry_ttl = std::chrono::seconds(10);
            trim_config.interval =
                std::chrono::seconds(config_.oplog.auto_trim_interval_sec);
            trim_config.retention_entries =
                config_.oplog.trim_retention_entries;
            trim_config.delete_batch_size =
                config_.oplog.trim_delete_batch_size;
            trim_config.min_snapshot_ready_standby_count =
                config_.oplog.trim_min_snapshot_ready_standby_count;
            redis_oplog_trim_worker =
                std::make_unique<RedisOpLogTrimWorker>(std::move(trim_config));
            auto trim_start = redis_oplog_trim_worker->start();
            if (trim_start != ErrorCode::OK) {
                LOG(ERROR) << "Failed to start Redis OpLog auto trim worker: "
                           << ToString(trim_start);
                RecordHAStartupFailure(
                    "primary", "Failed to start Redis OpLog auto trim worker",
                    trim_start);
                redis_oplog_trim_worker.reset();
                master_view->cancel_keep_alive(lease_id);
                keep_leader_thread.join();
                return -1;
            }
        }

#endif
        auto mark_primary_running = [primary_service =
                                         &active_service->get_master_service(),
                                     snapshot_ready =
                                         primary_snapshot_server != nullptr] {
            UpdatePrimaryHAOpLogProgress(*primary_service);
            HAStatusManager::instance().set_role_state("primary", "RUNNING");
            HAStatusManager::instance().set_snapshot_ready(snapshot_ready);
        };
#ifdef STORE_USE_REDIS
        auto mark_redis_registry = [&master_registry_heartbeat,
                                    primary_service =
                                        &active_service->get_master_service()] {
            if (!master_registry_heartbeat) {
                return;
            }
            master_registry_heartbeat->set_applied_sequence_provider(
                [primary_service] {
                    return UpdatePrimaryHAOpLogProgress(*primary_service);
                });
            master_registry_heartbeat->set_snapshot_ready_provider({});
            master_registry_heartbeat->update_role("primary", false);
        };
        auto mark_primary = [mark_primary_running,
                             mark_redis_registry =
                                 std::move(mark_redis_registry)] {
            mark_primary_running();
            mark_redis_registry();
        };
#else
        auto mark_primary = std::move(mark_primary_running);
#endif
        std::string rpc_startup_error;
        const int run_result = run_active_rpc_servers_(
            *server, *active_service, std::move(mark_primary),
            std::move(drain_before_stop), stopping,
            [&active_stepdown_requested, &leadership_lost] {
                return active_stepdown_requested.load(
                           std::memory_order_acquire) &&
                       !leadership_lost.load(std::memory_order_acquire);
            },
            &rpc_startup_error);
        if (run_result != 0) {
            RecordHAStartupFailure("primary", rpc_startup_error);
        }
        HAStatusManager::instance().set_snapshot_ready(false);
#ifdef STORE_USE_REDIS
        redis_oplog_trim_worker.reset();
#endif
        const bool demoted_primary =
            active_stepdown_requested.load(std::memory_order_acquire) ||
            leadership_lost.load(std::memory_order_acquire);
        // Preserve startup failure diagnostics through the common cleanup.
        if (run_result == 0) {
            HAStatusManager::instance().set_role_state(
                demoted_primary ? "standby" : "primary",
                leadership_lost.load(std::memory_order_acquire)
                    ? "LEADERSHIP_LOST"
                    : (active_stepdown_requested.load(std::memory_order_acquire)
                           ? "STEPPED_DOWN"
                           : "STOPPED"));
        }
        if (auto* manager =
                primary_oplog_manager.load(std::memory_order_acquire)) {
            manager->stop_writing();
            if (stopping()) {
                primary_oplog_manager.store(nullptr, std::memory_order_release);
            }
        }
        if (primary_snapshot_server) {
            primary_snapshot_server->stop();
        }
        primary_snapshot_server.reset();
        primary_snapshot_service.reset();
#ifdef STORE_USE_REDIS
        if (master_registry_heartbeat) {
            master_registry_heartbeat->set_applied_sequence_provider({});
            master_registry_heartbeat->set_snapshot_ready_provider({});
        }
#endif
        auto* active_p2p_service = &active_service->get_master_service();
        if (config_.oplog.enabled && demoted_primary) {
            const uint64_t local_assigned_sequence_id =
                active_p2p_service->get_latest_op_log_sequence_id();
            auto local_committed_sequence_id =
                active_p2p_service->get_local_committed_op_log_sequence_id();
            demoted_primary_handoff.reset();
            if (!local_committed_sequence_id.has_value()) {
                LOG(WARNING)
                    << "Skip P2P primary demotion handoff because local "
                       "committed OpLog sequence is unavailable"
                    << ", local_assigned_sequence_id="
                    << local_assigned_sequence_id << ", error="
                    << ToString(local_committed_sequence_id.error());
            } else {
                auto metadata =
                    active_p2p_service
                        ->export_local_committed_metadata_for_standby(
                            local_committed_sequence_id.value());
                if (!metadata.has_value()) {
                    LOG(WARNING) << "Skip P2P primary demotion handoff because "
                                    "uncommitted metadata rollback failed"
                                 << ", local_committed_sequence_id="
                                 << local_committed_sequence_id.value()
                                 << ", local_assigned_sequence_id="
                                 << local_assigned_sequence_id
                                 << ", error=" << ToString(metadata.error());
                } else {
                    demoted_primary_handoff.emplace();
                    demoted_primary_handoff->sequence_id =
                        local_committed_sequence_id.value();
                    // TODO(P2P HA): Avoid a full metadata copy on demotion by
                    // moving primary metadata into the next standby or by
                    // supporting an in-place role transition.
                    demoted_primary_handoff->metadata =
                        std::move(metadata.value());
                    LOG(INFO)
                        << "Captured P2P primary demotion handoff"
                        << ", baseline_sequence_id="
                        << demoted_primary_handoff->sequence_id
                        << ", local_committed_sequence_id="
                        << local_committed_sequence_id.value()
                        << ", local_assigned_sequence_id="
                        << local_assigned_sequence_id << ", routes="
                        << demoted_primary_handoff->metadata.routes.size()
                        << ", clients="
                        << demoted_primary_handoff->metadata.clients.size();
                }
            }
        } else {
            demoted_primary_handoff.reset();
            LOG(WARNING)
                << "Skip P2P primary demotion handoff because master "
                   "service stopped without a primary demotion request";
        }
        master_view->cancel_keep_alive(lease_id);
        keep_leader_thread.join();
        if (stopping()) {
            const auto release_result = master_view->release_leader();
            if (run_result == 0) {
                HAStatusManager::instance().set_role_state("primary",
                                                           "STOPPED");
            }
            if (!graceful_drain_complete) {
                // The drain path already reports queue/sequence details. This
                // aggregate log and exit status distinguish incomplete
                // shutdown.
                LOG(ERROR)
                    << "HA shutdown completed with incomplete OpLog drain"
                    << ", release_result=" << ToString(release_result);
                return -1;
            }
            LOG(INFO) << "HA shutdown completed"
                      << ", release_result=" << ToString(release_result);
            return run_result;
        }
        if (active_stepdown_requested.load(std::memory_order_acquire)) {
            // Release only after RPC handlers, OpLog writes, and keepalive have
            // stopped.
            const auto release_result = master_view->release_leader();
            LOG(INFO) << "HA primary stepdown completed"
                      << ", release_result=" << ToString(release_result);
        }
        active_service.reset();
        if (run_result != 0) {
            return run_result;
        }
    }
    return 0;
}

P2PMaster::P2PMaster(const P2PMasterConfig& config) : config_(config) {}

int P2PMaster::run() {
    // TODO(P2P HA): graceful HA shutdown currently supports Redis only.
    // The etcd view does not implement cancel_election(), so SIGINT/SIGTERM
    // during an etcd election can leave run_with_ha_() waiting for that thread.
    const auto previous_sigint_handler = std::signal(SIGINT, handle_signal_);
    const auto previous_sigterm_handler = std::signal(SIGTERM, handle_signal_);
    const int result = config_.ha.enabled ? run_with_ha_() : run_standalone_();
    if (previous_sigint_handler != SIG_ERR) {
        std::signal(SIGINT, previous_sigint_handler);
    }
    if (previous_sigterm_handler != SIG_ERR) {
        std::signal(SIGTERM, previous_sigterm_handler);
    }
    return result;
}

}  // namespace mooncake
