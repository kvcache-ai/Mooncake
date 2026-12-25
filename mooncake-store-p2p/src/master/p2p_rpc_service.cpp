#include "master/p2p_rpc_service.h"

#include <algorithm>
#include <charconv>
#include <chrono>
#include <csignal>
#include <sstream>
#include <thread>

#include <glog/logging.h>
#include <json/json.h>

#include "ha/ha_metric_manager.h"
#include "ha/ha_status.h"
#include "ha/p2p_status_http_server.h"
#include "http_body_limit.h"
#include "master/p2p_master_metric_manager.h"
#include "common/rpc_helper.h"
#include "common/scoped_vlog_timer.h"
#include "version.h"

#include "common.h"

namespace mooncake {

namespace {

constexpr uint32_t DEFAULT_STEP_DOWN_COOLDOWN_SEC = 30;
constexpr uint32_t MAX_STEP_DOWN_COOLDOWN_SEC = 3600;
constexpr uint32_t DEFAULT_STEP_DOWN_DRAIN_TIMEOUT_MS = 3000;
constexpr uint32_t MAX_STEP_DOWN_DRAIN_TIMEOUT_MS = 30000;

tl::expected<uint32_t, std::string> ParseUint32Query(std::string_view value,
                                                     uint32_t default_value,
                                                     uint32_t max_value,
                                                     std::string_view name) {
    if (value.empty()) {
        return default_value;
    }
    uint32_t parsed = 0;
    const auto [end, error] =
        std::from_chars(value.data(), value.data() + value.size(), parsed);
    if (error != std::errc{} || end != value.data() + value.size() ||
        parsed > max_value) {
        return tl::make_unexpected(std::string(name) +
                                   " must be an integer in [0, " +
                                   std::to_string(max_value) + "]");
    }
    return parsed;
}

std::string GetMasterMetricsSummary() {
    std::string summary =
        P2PMasterMetricManager::instance().get_summary_string();
    summary += " | ";
    summary += HAMetricManager::instance().get_summary_string();
    return summary;
}

}  // namespace

P2PMasterRpcService::P2PMasterRpcService(const P2PMasterConfig& config,
                                         ViewVersionId view_version)
    : master_service_(config, view_version),
      http_server_(4, static_cast<uint16_t>(config.metrics.http_port),
                   config.metrics.host),
      metric_report_running_(config.metrics.enable_reporting),
      heartbeat_rpc_port_(config.rpc.heartbeat_port) {
    // Copied onto each connection at accept time.
    http_server_.set_max_http_body_size(kMaxHttpBodyBytes);
    HAStatusManager::instance().configure(
        config.ha.enabled, config.cluster_id,
        buildHostNameWithPort(config.rpc.address, config.rpc.port),
        config.oplog.latest_stall_timeout_sec,
        config.oplog.catchup_stall_timeout_sec);
    P2PMasterMetricManager::instance().set_component_info(
        "p2p_master", GetMooncakeStoreVersion(), "p2p");
}

P2PMasterRpcService::~P2PMasterRpcService() {
    http_server_.stop();
    {
        std::lock_guard<std::mutex> lock(metric_report_mutex_);
        metric_report_running_ = false;
    }
    metric_report_cv_.notify_all();
    if (metric_report_thread_.joinable()) {
        metric_report_thread_.join();
    }
}

void P2PMasterRpcService::set_stepdown_callback(StepdownCallback callback) {
    stepdown_callback_ = std::move(callback);
}

tl::expected<void, std::string> P2PMasterRpcService::init() {
    register_http_handlers_();
    // Binding is synchronous. The future completes when the server exits.
    auto result = http_server_.async_start();
    if (result.hasResult()) {
        const std::string error =
            "Failed to start P2P master HTTP server on port " +
            std::to_string(http_server_.port()) + ": " +
            result.value().message();
        LOG(ERROR) << error;
        return tl::make_unexpected(error);
    }
    LOG(INFO) << "HTTP metrics server started on port " << http_server_.port();

    if (metric_report_running_) {
        metric_report_thread_ = std::thread([this]() {
            while (metric_report_running_) {
                const std::string metrics_summary = GetMasterMetricsSummary();
                LOG(INFO) << "Master Metrics: " << metrics_summary;
                std::unique_lock<std::mutex> lock(metric_report_mutex_);
                metric_report_cv_.wait_for(
                    lock,
                    std::chrono::seconds(P2P_METRIC_REPORT_INTERVAL_SECONDS),
                    [this] { return !metric_report_running_.load(); });
            }
        });
    }
    return {};
}

void P2PMasterRpcService::register_http_handlers_() {
    using namespace coro_http;

    RegisterStatusHttpHandlers(http_server_);

    http_server_.set_http_handler<GET>(
        "/get_all_keys", [&](coro_http_request& req, coro_http_response& resp) {
            resp.add_header("Content-Type", "text/plain; version=0.0.4");

            auto result = master_service_.get_all_keys();
            if (result) {
                std::string keys_text;
                for (const auto& key : result.value()) {
                    keys_text += key;
                    keys_text += "\n";
                }
                resp.set_status_and_content(status_type::ok,
                                            std::move(keys_text));
            } else {
                resp.set_status_and_content(status_type::internal_server_error,
                                            "Failed to get all keys");
            }
        });

    http_server_.set_http_handler<GET>(
        "/get_key_count",
        [&](coro_http_request& req, coro_http_response& resp) {
            resp.add_header("Content-Type", "text/plain; version=0.0.4");
            resp.set_status_and_content(
                status_type::ok,
                std::to_string(master_service_.get_key_count()));
        });

    http_server_.set_http_handler<
        POST>("/ha/stepdown", [this](coro_http_request& req,
                                     coro_http_response& resp) {
        resp.add_header("Content-Type", "application/json; charset=utf-8");
        const auto cooldown = ParseUint32Query(
            req.get_query_value("cooldown_sec"), DEFAULT_STEP_DOWN_COOLDOWN_SEC,
            MAX_STEP_DOWN_COOLDOWN_SEC, "cooldown_sec");
        if (!cooldown) {
            LOG_EVERY_N(WARNING, 30)
                << "Rejected P2P master stepdown: " << cooldown.error();
            resp.set_status_and_content(
                status_type::bad_request,
                "{\"success\":false,\"error\":\"" + cooldown.error() + "\"}");
            return;
        }
        const auto drain_timeout = ParseUint32Query(
            req.get_query_value("drain_timeout_ms"),
            DEFAULT_STEP_DOWN_DRAIN_TIMEOUT_MS, MAX_STEP_DOWN_DRAIN_TIMEOUT_MS,
            "drain_timeout_ms");
        if (!drain_timeout) {
            LOG_EVERY_N(WARNING, 30)
                << "Rejected P2P master stepdown: " << drain_timeout.error();
            resp.set_status_and_content(status_type::bad_request,
                                        "{\"success\":false,\"error\":\"" +
                                            drain_timeout.error() + "\"}");
            return;
        }
        if (!stepdown_callback_) {
            resp.set_status_and_content(
                status_type::service_unavailable,
                "{\"success\":false,\"error\":\"stepdown callback is not "
                "installed\"}");
            return;
        }
        const auto status = HAStatusManager::instance().snapshot();
        if (!status.ha_enabled || status.role != "primary" ||
            status.state != "RUNNING") {
            LOG_EVERY_N(WARNING, 30)
                << "Rejected P2P master stepdown: requires HA-enabled "
                   "primary/RUNNING"
                << ", ha_enabled=" << status.ha_enabled
                << ", role=" << status.role << ", state=" << status.state;
            resp.set_status_and_content(
                status_type::service_unavailable,
                "{\"success\":false,\"error\":\"stepdown requires HA-enabled "
                "primary/RUNNING\"}");
            return;
        }
        StepdownRequest request{*cooldown, *drain_timeout};
        bool already_requested;
        {
            std::lock_guard<std::mutex> lock(stepdown_mutex_);
            already_requested = stepdown_request_.has_value();
            if (already_requested) {
                request = *stepdown_request_;
            } else {
                const auto duration =
                    std::chrono::seconds(request.cooldown_sec);
                request.election_paused_until =
                    std::chrono::steady_clock::now() + duration;
                request.election_paused_until_ms =
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        (std::chrono::system_clock::now() + duration)
                            .time_since_epoch())
                        .count();
                stepdown_request_ = request;
            }
        }
        if (already_requested) {
            VLOG(1) << "P2P master stepdown request already pending"
                    << ", cooldown_sec=" << request.cooldown_sec
                    << ", drain_timeout_ms=" << request.drain_timeout_ms
                    << ", election_paused_until_ms="
                    << request.election_paused_until_ms
                    << ", requested_cooldown_sec=" << *cooldown
                    << ", requested_drain_timeout_ms=" << *drain_timeout;
        } else {
            LOG(INFO) << "P2P master stepdown requested"
                      << ", cooldown_sec=" << request.cooldown_sec
                      << ", drain_timeout_ms=" << request.drain_timeout_ms
                      << ", election_paused_until_ms="
                      << request.election_paused_until_ms;
            stepdown_callback_(request);
        }
        resp.set_status_and_content(
            status_type::ok,
            "{\"success\":true,\"message\":\"stepdown "
            "accepted\",\"cooldown_sec\":" +
                std::to_string(request.cooldown_sec) +
                ",\"drain_timeout_ms\":" +
                std::to_string(request.drain_timeout_ms) +
                ",\"election_paused_until_ms\":" +
                std::to_string(request.election_paused_until_ms) +
                ",\"already_requested\":" +
                (already_requested ? "true" : "false") + "}");
    });

    http_server_.set_http_handler<GET>(
        "/batch_query_routes",
        [&](coro_http_request& req, coro_http_response& resp) {
            auto keys_view = req.get_query_value("keys");
            std::vector<std::string> keys;
            if (!keys_view.empty()) {
                std::istringstream iss{std::string(keys_view)};
                std::string key;
                while (std::getline(iss, key, ',')) {
                    keys.push_back(std::move(key));
                }
            }

            resp.add_header("Content-Type", "application/json; charset=utf-8");
            if (keys.empty()) {
                resp.set_status_and_content(
                    status_type::bad_request,
                    "{\"success\":false,\"error\":\"No keys provided. Use "
                    "?keys=key1,key2,...\"}");
                return;
            }

            std::vector<std::string_view> key_views;
            key_views.reserve(keys.size());
            for (const auto& key : keys) {
                key_views.push_back(key);
            }
            const auto results = batch_get_read_route(
                P2PBatchGetReadRouteRequest{.keys = std::move(key_views)});
            // UUID is a std::pair, which YLT treats as a JSON object entry.
            // Encode both halves explicitly as an array for the HTTP API.
            const auto uuid_json = [](const UUID& id) {
                Json::Value value(Json::arrayValue);
                value.append(Json::UInt64(id.first));
                value.append(Json::UInt64(id.second));
                return value;
            };
            Json::Value response(Json::objectValue);
            response["responses"] = Json::Value(Json::arrayValue);
            response["error_codes"] = Json::Value(Json::arrayValue);
            for (const auto& routes : results.responses) {
                Json::Value entries(Json::arrayValue);
                for (const auto& route : routes) {
                    Json::Value entry(Json::objectValue);
                    entry["client_id"] = uuid_json(route.client_id);
                    entry["segment_id"] = uuid_json(route.segment_id);
                    entry["ip_address"] = route.ip_address;
                    entry["rpc_port"] = route.rpc_port;
                    entry["object_size"] = Json::UInt64(route.object_size);
                    entries.append(std::move(entry));
                }
                response["responses"].append(std::move(entries));
            }
            for (const auto error : results.error_codes) {
                response["error_codes"].append(static_cast<int>(error));
            }
            Json::StreamWriterBuilder writer;
            writer["indentation"] = "";
            resp.set_status_and_content(status_type::ok,
                                        Json::writeString(writer, response));
        });
}

tl::expected<bool, ErrorCode> P2PMasterRpcService::exist_key(
    std::string_view key) {
    return ExecuteRpc(
        "ExistKey", [&] { return master_service_.exist_key(key); },
        [&](auto& timer) { timer.log_request("key=", key); },
        [] { P2PMasterMetricManager::instance().inc_exist_key_requests(); },
        [] { P2PMasterMetricManager::instance().inc_exist_key_failures(); });
}

std::vector<tl::expected<bool, ErrorCode>> P2PMasterRpcService::batch_exist_key(
    const std::vector<std::string_view>& keys) {
    ScopedVLogTimer timer(1, "BatchExistKey");
    const size_t total_keys = keys.size();
    timer.log_request("keys_count=", total_keys);
    P2PMasterMetricManager::instance().inc_batch_exist_key_requests(total_keys);

    auto result = master_service_.batch_exist_key(keys);
    size_t failure_count = 0;
    for (size_t i = 0; i < result.size(); ++i) {
        if (!result[i].has_value()) {
            ++failure_count;
            LOG(ERROR) << "BatchExistKey failed for key[" << i << "] '"
                       << keys[i] << "': " << ToString(result[i].error());
        }
    }
    if (failure_count == total_keys) {
        P2PMasterMetricManager::instance().inc_batch_exist_key_failures(
            failure_count);
    } else if (failure_count != 0) {
        P2PMasterMetricManager::instance().inc_batch_exist_key_partial_success(
            failure_count);
    }
    timer.log_response("total=", result.size(),
                       ", success=", result.size() - failure_count,
                       ", failures=", failure_count);
    return result;
}

tl::expected<
    std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
    ErrorCode>
P2PMasterRpcService::batch_query_ip(const std::vector<UUID>& client_ids) {
    ScopedVLogTimer timer(1, "BatchQueryIp");
    const size_t total_client_ids = client_ids.size();
    timer.log_request("client_ids_count=", total_client_ids);
    P2PMasterMetricManager::instance().inc_batch_query_ip_requests(
        total_client_ids);

    auto result = master_service_.batch_query_ip(client_ids);

    size_t failure_count = 0;
    if (!result.has_value()) {
        failure_count = total_client_ids;
    } else {
        for (size_t i = 0; i < client_ids.size(); ++i) {
            const auto& client_id = client_ids[i];
            if (result.value().find(client_id) == result.value().end()) {
                failure_count++;
                VLOG(1) << "BatchQueryIp failed for client_id[" << i << "] '"
                        << client_id << "': not found in results";
            }
        }
    }

    if (failure_count != 0 && failure_count == total_client_ids) {
        P2PMasterMetricManager::instance().inc_batch_query_ip_failures(
            failure_count);
    } else if (failure_count != 0) {
        P2PMasterMetricManager::instance().inc_batch_query_ip_partial_success(
            failure_count);
    }

    timer.log_response("total=", total_client_ids,
                       ", success=", total_client_ids - failure_count,
                       ", failures=", failure_count);
    return result;
}

tl::expected<std::vector<P2PClientInfo>, ErrorCode>
P2PMasterRpcService::get_key_clients(std::string_view key) {
    ScopedVLogTimer timer(1, "GetKeyClients");
    timer.log_request("key=", key);
    auto result = master_service_.get_key_clients(key);
    timer.log_response_expected(result);
    return result;
}

tl::expected<std::vector<P2PClientInfo>, ErrorCode>
P2PMasterRpcService::list_clients() {
    ScopedVLogTimer timer(1, "ListClients");
    auto result = master_service_.list_clients();
    timer.log_response_expected(result);
    return result;
}

tl::expected<std::unordered_map<std::string, std::vector<P2PRouteDescriptor>>,
             ErrorCode>
P2PMasterRpcService::get_read_route_by_regex(std::string_view regex) {
    return ExecuteRpc(
        "GetReadRouteByRegex",
        [&] { return master_service_.get_read_route_by_regex(regex); },
        [&](auto& timer) { timer.log_request("Regex=", regex); },
        [] {
            P2PMasterMetricManager::instance()
                .inc_get_read_route_by_regex_requests();
        },
        [] {
            P2PMasterMetricManager::instance()
                .inc_get_read_route_by_regex_failures();
        });
}

tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>
P2PMasterRpcService::get_read_route(const P2PGetReadRouteRequest& req) {
    return ExecuteRpc(
        "GetReadRoute",
        [&] { return master_service_.get_read_route(req.key, req.config); },
        [&](auto& timer) { timer.log_request("key=", req.key); },
        [] {
            P2PMasterMetricManager::instance().inc_get_read_route_requests();
        },
        [] {
            P2PMasterMetricManager::instance().inc_get_read_route_failures();
        });
}

P2PBatchGetReadRouteResponse P2PMasterRpcService::batch_get_read_route(
    const P2PBatchGetReadRouteRequest& req) {
    ScopedVLogTimer timer(1, "BatchGetReadRoute");
    const size_t total_requests = req.keys.size();
    timer.log_request("requests_count=", total_requests);
    P2PMasterMetricManager::instance().inc_batch_get_read_route_requests(
        total_requests);

    std::vector<tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>>
        results;
    results.reserve(total_requests);
    for (const auto& key : req.keys) {
        results.emplace_back(master_service_.get_read_route(key, req.config));
    }

    P2PBatchGetReadRouteResponse response;
    response.responses.resize(total_requests);
    response.error_codes.resize(total_requests, ErrorCode::OK);
    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            ++failure_count;
            auto error = results[i].error();
            response.error_codes[i] = error;
            if (error == ErrorCode::OBJECT_NOT_FOUND ||
                error == ErrorCode::REPLICA_IS_NOT_READY) {
                VLOG(1) << "BatchGetReadRoute failed for key[" << i << "] '"
                        << req.keys[i] << "': " << ToString(error);
            } else {
                LOG(ERROR) << "BatchGetReadRoute failed for key[" << i << "] '"
                           << req.keys[i] << "': " << ToString(error);
            }
        } else {
            response.responses[i] = std::move(*results[i]);
        }
    }
    if (failure_count == total_requests) {
        P2PMasterMetricManager::instance().inc_batch_get_read_route_failures(
            failure_count);
    } else if (failure_count != 0) {
        P2PMasterMetricManager::instance()
            .inc_batch_get_read_route_partial_success(failure_count);
    }
    timer.log_response("total=", results.size(),
                       ", success=", results.size() - failure_count,
                       ", failures=", failure_count);
    return response;
}

tl::expected<void, ErrorCode> P2PMasterRpcService::unmount_segment(
    const P2PUnmountSegmentRequest& req) {
    return ExecuteRpc(
        "UnmountSegment",
        [&] {
            return master_service_.unmount_segment(req.segment_id,
                                                   req.client_id);
        },
        [&](auto& timer) {
            timer.log_request("segment_id=", req.segment_id,
                              ", client_id=", req.client_id);
        },
        [] {
            P2PMasterMetricManager::instance().inc_unmount_segment_requests();
        },
        [] {
            P2PMasterMetricManager::instance().inc_unmount_segment_failures();
        });
}

tl::expected<void, ErrorCode> P2PMasterRpcService::mount_segment(
    const P2PMountSegmentRequest& req) {
    return ExecuteRpc(
        "MountSegment",
        [&] {
            return master_service_.mount_segment(req.segment, req.client_id);
        },
        [&](auto& timer) {
            timer.log_request("segment_name=", req.segment.name,
                              ", client_id=", req.client_id);
        },
        [] { P2PMasterMetricManager::instance().inc_mount_segment_requests(); },
        [] {
            P2PMasterMetricManager::instance().inc_mount_segment_failures();
        });
}

tl::expected<P2PHeartbeatResponse, ErrorCode> P2PMasterRpcService::heartbeat(
    const P2PHeartbeatRequest& req) {
    ScopedVLogTimer timer(1, "Heartbeat");
    timer.log_request("client_id=", req.client_id);
    P2PMasterMetricManager::instance().inc_heartbeat_requests();
    auto result = master_service_.heartbeat(req);
    timer.log_response_expected(result);
    return result;
}

tl::expected<P2PClientStatus, ErrorCode>
P2PMasterRpcService::query_client_status(const UUID& client_id) {
    ScopedVLogTimer timer(1, "QueryClientStatus");
    timer.log_request("client_id=", client_id);
    auto result = master_service_.query_client_status(client_id);
    timer.log_response_expected(result);
    return result;
}

tl::expected<ViewVersionId, ErrorCode> P2PMasterRpcService::register_client(
    const P2PRegisterClientRequest& req) {
    return ExecuteRpc(
        "RegisterClient", [&] { return master_service_.register_client(req); },
        [&](auto& timer) {
            timer.log_request("client_id=", req.client_id,
                              ", segments=", req.segments.size());
        },
        [] {
            P2PMasterMetricManager::instance().inc_register_client_requests();
        },
        [] {
            P2PMasterMetricManager::instance().inc_register_client_failures();
        });
}

tl::expected<ViewVersionId, ErrorCode> P2PMasterRpcService::unregister_client(
    const UUID& client_id) {
    return ExecuteRpc(
        "UnregisterClient",
        [&] { return master_service_.unregister_client(client_id); },
        [&](auto& timer) { timer.log_request("client_id=", client_id); },
        [] {
            P2PMasterMetricManager::instance().inc_unregister_client_requests();
        },
        [] {
            P2PMasterMetricManager::instance().inc_unregister_client_failures();
        });
}

tl::expected<std::string, ErrorCode> P2PMasterRpcService::service_ready() {
    return GetMooncakeStoreVersion();
}

tl::expected<uint32_t, ErrorCode>
P2PMasterRpcService::heartbeat_service_ready() {
    return heartbeat_rpc_port_;
}

tl::expected<std::vector<P2PWriteCandidate>, ErrorCode>
P2PMasterRpcService::get_write_route(const P2PGetWriteRouteRequest& req) {
    return ExecuteRpc(
        "GetWriteRoute", [&] { return master_service_.get_write_route(req); },
        [&](auto& timer) { timer.log_request("key=", req.key); },
        [] {
            P2PMasterMetricManager::instance().inc_get_write_route_requests();
        },
        [] {
            P2PMasterMetricManager::instance().inc_get_write_route_failures();
        });
}

P2PBatchGetWriteRouteResponse P2PMasterRpcService::batch_get_write_route(
    const P2PBatchGetWriteRouteRequest& req) {
    ScopedVLogTimer timer(1, "BatchGetWriteRoute");
    const size_t total = req.keys.size();
    timer.log_request("client_id=", req.client_id, ", key_count=", total);
    P2PMasterMetricManager::instance().inc_batch_get_write_route_requests(
        total);

    auto response = master_service_.batch_get_write_route(req);

    size_t failure_count = 0;
    for (size_t i = 0; i < response.error_codes.size(); ++i) {
        if (response.error_codes[i] != ErrorCode::OK) {
            failure_count++;
            LOG(ERROR) << "BatchGetWriteRoute failed for key '" << req.keys[i]
                       << "': " << ToString(response.error_codes[i]);
        }
    }
    if (failure_count == total && total > 0) {
        P2PMasterMetricManager::instance().inc_batch_get_write_route_failures(
            failure_count);
    } else if (failure_count != 0) {
        P2PMasterMetricManager::instance()
            .inc_batch_get_write_route_partial_success(failure_count);
    }
    timer.log_response("total=", total, ", success=", total - failure_count,
                       ", failures=", failure_count);
    return response;
}

tl::expected<void, ErrorCode> P2PMasterRpcService::publish_route(
    const P2PPublishRouteRequest& req) {
    return ExecuteRpc(
        "PublishRoute", [&] { return master_service_.publish_route(req); },
        [&](auto& timer) { timer.log_request("key=", req.key); },
        [] { P2PMasterMetricManager::instance().inc_publish_route_requests(); },
        [] {
            P2PMasterMetricManager::instance().inc_publish_route_failures();
        });
}

tl::expected<void, ErrorCode> P2PMasterRpcService::withdraw_route(
    const P2PWithdrawRouteRequest& req) {
    return ExecuteRpc(
        "WithdrawRoute", [&] { return master_service_.withdraw_route(req); },
        [&](auto& timer) { timer.log_request("key=", req.key); },
        [] {
            P2PMasterMetricManager::instance().inc_withdraw_route_requests();
        },
        [] {
            P2PMasterMetricManager::instance().inc_withdraw_route_failures();
        });
}

std::vector<tl::expected<void, ErrorCode>>
P2PMasterRpcService::batch_withdraw_route(
    const P2PBatchWithdrawRouteRequest& req) {
    ScopedVLogTimer timer(1, "BatchWithdrawRoute");
    const size_t total_requests = req.segment_ids.size();
    timer.log_request("key=", req.key, "segment_count=", total_requests);
    P2PMasterMetricManager::instance().inc_batch_withdraw_route_requests(
        total_requests);

    auto results = master_service_.batch_withdraw_route(req);

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            LOG(ERROR) << "BatchWithdrawRoute failed for key '" << req.key
                       << "', segment_id: " << req.segment_ids[i] << ": "
                       << ToString(error);
        }
    }

    if (failure_count == total_requests && total_requests > 0) {
        P2PMasterMetricManager::instance().inc_batch_withdraw_route_failures(
            failure_count);
    } else if (failure_count != 0) {
        P2PMasterMetricManager::instance()
            .inc_batch_withdraw_route_partial_success(failure_count);
    }

    timer.log_response("total=", results.size(),
                       ", success=", results.size() - failure_count,
                       ", failures=", failure_count);
    return results;
}

P2PBatchSyncRoutesResponse P2PMasterRpcService::batch_sync_routes(
    const P2PBatchSyncRoutesRequest& req) {
    ScopedVLogTimer timer(1, "BatchSyncRoutes");
    timer.log_request("client_id=", req.client_id,
                      ", adds=", req.publish_operations.size(),
                      ", removes=", req.withdraw_operations.size());

    auto response = master_service_.batch_sync_routes(req);

    size_t add_failures = 0;
    for (auto ec : response.publish_results) {
        if (ec != ErrorCode::OK) add_failures++;
    }
    size_t remove_failures = 0;
    for (auto ec : response.withdraw_results) {
        if (ec != ErrorCode::OK) remove_failures++;
    }

    P2PMasterMetricManager::instance().inc_publish_route_requests(
        req.publish_operations.size());
    P2PMasterMetricManager::instance().inc_publish_route_failures(add_failures);
    P2PMasterMetricManager::instance().inc_withdraw_route_requests(
        req.withdraw_operations.size());
    P2PMasterMetricManager::instance().inc_withdraw_route_failures(
        remove_failures);
    timer.log_response("add_failures=", add_failures,
                       ", remove_failures=", remove_failures);
    return response;
}

void RegisterP2PRpcService(
    coro_rpc::coro_rpc_server& server,
    mooncake::P2PMasterRpcService& wrapped_master_service,
    bool include_heartbeat) {
    server.register_handler<&P2PMasterRpcService::exist_key>(
        &wrapped_master_service);
    server.register_handler<&P2PMasterRpcService::batch_exist_key>(
        &wrapped_master_service);
    server.register_handler<&P2PMasterRpcService::batch_query_ip>(
        &wrapped_master_service);
    server.register_handler<&P2PMasterRpcService::get_key_clients>(
        &wrapped_master_service);
    server.register_handler<&P2PMasterRpcService::list_clients>(
        &wrapped_master_service);
    server.register_handler<&P2PMasterRpcService::get_read_route_by_regex>(
        &wrapped_master_service);
    server.register_handler<&P2PMasterRpcService::get_read_route>(
        &wrapped_master_service);
    server.register_handler<&P2PMasterRpcService::batch_get_read_route>(
        &wrapped_master_service);
    server.register_handler<&P2PMasterRpcService::unmount_segment>(
        &wrapped_master_service);
    server.register_handler<&P2PMasterRpcService::mount_segment>(
        &wrapped_master_service);
    if (include_heartbeat) {
        server.register_handler<&P2PMasterRpcService::heartbeat>(
            &wrapped_master_service);
    }
    server.register_handler<&P2PMasterRpcService::query_client_status>(
        &wrapped_master_service);
    server.register_handler<&P2PMasterRpcService::register_client>(
        &wrapped_master_service);
    server.register_handler<&P2PMasterRpcService::unregister_client>(
        &wrapped_master_service);
    server.register_handler<&P2PMasterRpcService::service_ready>(
        &wrapped_master_service);
    server.register_handler<&P2PMasterRpcService::heartbeat_service_ready>(
        &wrapped_master_service);

    server.register_handler<&P2PMasterRpcService::get_write_route>(
        &wrapped_master_service);
    server.register_handler<&P2PMasterRpcService::batch_get_write_route>(
        &wrapped_master_service);
    server.register_handler<&P2PMasterRpcService::publish_route>(
        &wrapped_master_service);
    server.register_handler<&P2PMasterRpcService::withdraw_route>(
        &wrapped_master_service);
    server.register_handler<&P2PMasterRpcService::batch_withdraw_route>(
        &wrapped_master_service);
    server.register_handler<&P2PMasterRpcService::batch_sync_routes>(
        &wrapped_master_service);
}

void RegisterP2PHeartbeatRpcService(
    coro_rpc::coro_rpc_server& server,
    mooncake::P2PMasterRpcService& wrapped_master_service) {
    server.register_handler<&P2PMasterRpcService::heartbeat>(
        &wrapped_master_service);
    server.register_handler<&P2PMasterRpcService::service_ready>(
        &wrapped_master_service);
}

}  // namespace mooncake
