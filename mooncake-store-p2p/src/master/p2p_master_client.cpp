#include "master/p2p_master_client.h"

#include "master/p2p_rpc_service.h"
#include "common/scoped_vlog_timer.h"
#include "version.h"

#include "common.h"

#include <chrono>

namespace mooncake {

P2PMasterClient::P2PMasterClient(const UUID& client_id,
                                 P2PMasterClientMetric* metrics)
    : client_id_(client_id), metrics_(metrics) {
    coro_io::client_pool<coro_rpc::coro_rpc_client>::pool_config pool_conf{};
    const char* value = std::getenv("MC_RPC_PROTOCOL");
    if (value && std::string_view(value) == "rdma") {
        pool_conf.client_config.socket_config =
            coro_io::ib_socket_t::config_t{};
    }
    client_pools_ =
        std::make_shared<coro_io::client_pools<coro_rpc::coro_rpc_client>>(
            pool_conf);
}

ErrorCode P2PMasterClient::set_heartbeat_rpc_timeout_ms(int32_t timeout_ms) {
    MutexLocker lock(&connect_mutex_);
    if (timeout_ms <= 0) {
        LOG(ERROR) << "heartbeat_rpc_timeout_ms must be greater than 0";
        return ErrorCode::INVALID_PARAMS;
    }
    const auto timeout = std::chrono::milliseconds(timeout_ms);
    if (timeout == heartbeat_rpc_timeout_) {
        return ErrorCode::OK;
    }
    if (heartbeat_client_pools_) {
        LOG(ERROR) << "Cannot change heartbeat RPC timeout after Connect";
        return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    heartbeat_rpc_timeout_ = timeout;
    return ErrorCode::OK;
}

template <>
struct RpcNameTraits<&P2PMasterRpcService::exist_key> {
    static constexpr const char* value = "ExistKey";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::batch_exist_key> {
    static constexpr const char* value = "BatchExistKey";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::batch_query_ip> {
    static constexpr const char* value = "BatchQueryIp";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::get_read_route_by_regex> {
    static constexpr const char* value = "GetReadRouteByRegex";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::get_key_clients> {
    static constexpr const char* value = "GetKeyClients";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::list_clients> {
    static constexpr const char* value = "ListClients";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::get_read_route> {
    static constexpr const char* value = "GetReadRoute";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::batch_get_read_route> {
    static constexpr const char* value = "BatchGetReadRoute";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::mount_segment> {
    static constexpr const char* value = "MountSegment";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::unmount_segment> {
    static constexpr const char* value = "UnmountSegment";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::heartbeat> {
    static constexpr const char* value = "Heartbeat";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::register_client> {
    static constexpr const char* value = "RegisterClient";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::unregister_client> {
    static constexpr const char* value = "UnregisterClient";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::query_client_status> {
    static constexpr const char* value = "QueryClientStatus";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::service_ready> {
    static constexpr const char* value = "ServiceReady";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::heartbeat_service_ready> {
    static constexpr const char* value = "HeartbeatServiceReady";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::get_write_route> {
    static constexpr const char* value = "GetWriteRoute";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::batch_get_write_route> {
    static constexpr const char* value = "BatchGetWriteRoute";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::publish_route> {
    static constexpr const char* value = "PublishRoute";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::withdraw_route> {
    static constexpr const char* value = "WithdrawRoute";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::batch_withdraw_route> {
    static constexpr const char* value = "BatchWithdrawRoute";
};

template <>
struct RpcNameTraits<&P2PMasterRpcService::batch_sync_routes> {
    static constexpr const char* value = "BatchSyncRoutes";
};

ErrorCode P2PMasterClient::connect(const std::string& master_addr) {
    ScopedVLogTimer timer(1, "P2PMasterClient::Connect");
    timer.log_request("master_addr=", master_addr);

    MutexLocker lock(&connect_mutex_);
    try {
        bool is_same_addr = (client_addr_param_ == master_addr);
        if (!is_same_addr) {
            auto client_pool = client_pools_->at(master_addr);
            if (!heartbeat_client_pools_) {
                auto heartbeat_pool_conf = client_pool->get_pool_config();
                heartbeat_pool_conf.connect_retry_count = 0;
                heartbeat_pool_conf.reconnect_wait_time =
                    heartbeat_rpc_timeout_;
                heartbeat_pool_conf.client_config.connect_timeout_duration =
                    heartbeat_rpc_timeout_;
                heartbeat_pool_conf.client_config.request_timeout_duration =
                    heartbeat_rpc_timeout_;
                heartbeat_client_pools_ = std::make_shared<
                    coro_io::client_pools<coro_rpc::coro_rpc_client>>(
                    heartbeat_pool_conf);
            }
            client_accessor_.set_client_pool(client_pool);
            client_addr_param_ = master_addr;
            if (heartbeat_rpc_port_ > 0) {
                const auto host = getHostNameWithoutPort(master_addr);
                heartbeat_accessor_.set_client_pool(heartbeat_client_pools_->at(
                    buildHostNameWithPort(host, heartbeat_rpc_port_)));
            } else {
                heartbeat_accessor_.set_client_pool(
                    heartbeat_client_pools_->at(master_addr));
            }
        }

        auto result =
            invoke_rpc_<&P2PMasterRpcService::service_ready, std::string>();
        if (!result.has_value() && is_same_addr) {
            timer.log_response("error_code=", result.error());
            result =
                invoke_rpc_<&P2PMasterRpcService::service_ready, std::string>();
        }
        if (!result.has_value()) {
            LOG(ERROR) << "ServiceReady probe failed, address=" << master_addr
                       << ", error=" << result.error();
            timer.log_response("error_code=", result.error());
            client_addr_param_.clear();
            return result.error();
        }

        std::string client_version = GetMooncakeStoreVersion();
        if (result.value() != client_version) {
            LOG(ERROR) << "Version mismatch: server=" << result.value()
                       << " client=" << client_version;
            timer.log_response("error_code=", ErrorCode::INVALID_VERSION);
            return ErrorCode::INVALID_VERSION;
        }

        auto hb_ready =
            invoke_rpc_<&P2PMasterRpcService::heartbeat_service_ready,
                        uint32_t>();
        if (!hb_ready.has_value()) {
            LOG(ERROR)
                << "HeartbeatServiceReady probe failed: error_code="
                << hb_ready.error()
                << " (master may predate this RPC; upgrade master first)";
            timer.log_response("error_code=", hb_ready.error());
            client_addr_param_.clear();
            return hb_ready.error();
        }
        const bool client_dedicated = heartbeat_rpc_port_ > 0;
        const bool master_dedicated = *hb_ready > 0;
        if (client_dedicated != master_dedicated) {
            LOG(ERROR) << "Heartbeat routing mismatch: client_hb_port="
                       << heartbeat_rpc_port_ << " master_hb_port=" << *hb_ready
                       << " (one side is dedicated, the other is legacy)";
            timer.log_response("error_code=",
                               ErrorCode::HEARTBEAT_ROUTING_MISMATCH);
            client_addr_param_.clear();
            return ErrorCode::HEARTBEAT_ROUTING_MISMATCH;
        }

        if (client_dedicated) {
            auto hb_result =
                invoke_rpc_via_<&P2PMasterRpcService::service_ready,
                                std::string>(heartbeat_accessor_);
            if (!hb_result.has_value() && is_same_addr) {
                hb_result = invoke_rpc_via_<&P2PMasterRpcService::service_ready,
                                            std::string>(heartbeat_accessor_);
            }
            if (!hb_result.has_value()) {
                LOG(ERROR) << "Dedicated heartbeat RPC server unreachable at"
                           << " heartbeat_rpc_port=" << heartbeat_rpc_port_
                           << ": error_code=" << hb_result.error();
                timer.log_response("error_code=",
                                   ErrorCode::HEARTBEAT_RPC_UNREACHABLE);
                client_addr_param_.clear();
                return ErrorCode::HEARTBEAT_RPC_UNREACHABLE;
            }
        }

        timer.log_response("error_code=", ErrorCode::OK);
        return ErrorCode::OK;
    } catch (const std::exception& e) {
        LOG(ERROR) << "P2P master connection setup threw, address="
                   << master_addr << ", what=" << e.what()
                   << ", error=" << ErrorCode::INTERNAL_ERROR;
    } catch (...) {
        LOG(ERROR) << "P2P master connection setup threw unknown, address="
                   << master_addr << ", error=" << ErrorCode::INTERNAL_ERROR;
    }
    client_addr_param_.clear();
    return ErrorCode::INTERNAL_ERROR;
}

tl::expected<bool, ErrorCode> P2PMasterClient::exist_key(
    std::string_view object_key) {
    ScopedVLogTimer timer(1, "P2PMasterClient::ExistKey");
    timer.log_request("object_key=", object_key);
    auto result =
        invoke_rpc_<&P2PMasterRpcService::exist_key, bool>(object_key);
    timer.log_response_expected(result);
    return result;
}

std::vector<tl::expected<bool, ErrorCode>> P2PMasterClient::batch_exist_key(
    const std::vector<std::string_view>& object_keys) {
    ScopedVLogTimer timer(1, "P2PMasterClient::BatchExistKey");
    timer.log_request("keys_count=", object_keys.size());
    auto result =
        invoke_batch_rpc_<&P2PMasterRpcService::batch_exist_key, bool>(
            object_keys.size(), object_keys);
    timer.log_response("result=", result.size(), " keys");
    if (result.size() != object_keys.size()) {
        LOG(ERROR) << "BatchExistKey RPC returned inconsistent result";
        result.assign(object_keys.size(),
                      tl::make_unexpected(ErrorCode::RPC_FAIL));
    }
    return result;
}

tl::expected<
    std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
    ErrorCode>
P2PMasterClient::batch_query_ip(const std::vector<UUID>& client_ids) {
    ScopedVLogTimer timer(1, "P2PMasterClient::BatchQueryIp");
    timer.log_request("client_ids_count=", client_ids.size());

    auto result = invoke_rpc_<
        &P2PMasterRpcService::batch_query_ip,
        std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>>(
        client_ids);

    timer.log_response_expected(result);
    return result;
}

tl::expected<std::vector<P2PClientInfo>, ErrorCode>
P2PMasterClient::get_key_clients(std::string_view key) {
    ScopedVLogTimer timer(1, "P2PMasterClient::GetKeyClients");
    timer.log_request("key=", key);
    auto result = invoke_rpc_<&P2PMasterRpcService::get_key_clients,
                              std::vector<P2PClientInfo>>(key);
    timer.log_response_expected(result);
    return result;
}

tl::expected<std::vector<P2PClientInfo>, ErrorCode>
P2PMasterClient::list_clients() {
    ScopedVLogTimer timer(1, "P2PMasterClient::ListClients");
    auto result = invoke_rpc_<&P2PMasterRpcService::list_clients,
                              std::vector<P2PClientInfo>>();
    timer.log_response_expected(result);
    return result;
}

tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>
P2PMasterClient::get_read_route(std::string_view key,
                                const P2PReadRouteConfig& config) {
    ScopedVLogTimer timer(1, "P2PMasterClient::GetReadRoute");
    timer.log_request("object_key=", key);
    auto result = invoke_rpc_<&P2PMasterRpcService::get_read_route,
                              std::vector<P2PRouteDescriptor>>(
        P2PGetReadRouteRequest{.key = key, .config = config});
    timer.log_response_expected(result);
    return result;
}

async_simple::coro::Lazy<
    tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>>
P2PMasterClient::async_get_read_route(std::string_view key,
                                      const P2PReadRouteConfig& config) {
    co_return co_await invoke_rpc_async_<&P2PMasterRpcService::get_read_route,
                                         std::vector<P2PRouteDescriptor>>(
        P2PGetReadRouteRequest{.key = key, .config = config});
}

std::vector<tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>>
P2PMasterClient::batch_get_read_route(const std::vector<std::string_view>& keys,
                                      const P2PReadRouteConfig& config) {
    ScopedVLogTimer timer(1, "P2PMasterClient::BatchGetReadRoute");
    timer.log_request("requests_count=", keys.size());
    if (keys.empty()) return {};

    P2PBatchGetReadRouteRequest req;
    req.config = config;
    req.keys.reserve(keys.size());
    for (std::string_view key : keys) {
        req.keys.emplace_back(key);
    }
    auto result = invoke_rpc_<&P2PMasterRpcService::batch_get_read_route,
                              P2PBatchGetReadRouteResponse>(req);
    if (!result.has_value()) {
        LOG_EVERY_N(ERROR, 100)
            << "BatchGetReadRoute RPC failed, keys=" << keys.size()
            << ", error=" << result.error();
        return std::vector<
            tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>>(
            keys.size(), tl::make_unexpected(result.error()));
    }
    if (result->responses.size() != keys.size() ||
        result->error_codes.size() != keys.size()) {
        LOG_EVERY_N(ERROR, 100)
            << "BatchGetReadRoute RPC returned inconsistent result, keys="
            << keys.size() << ", responses=" << result->responses.size()
            << ", error_codes=" << result->error_codes.size()
            << ", error=" << ErrorCode::RPC_FAIL;
        return std::vector<
            tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>>(
            keys.size(), tl::make_unexpected(ErrorCode::RPC_FAIL));
    }
    std::vector<tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>>
        response;
    response.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        if (result->error_codes[i] == ErrorCode::OK) {
            response.push_back(std::move(result->responses[i]));
        } else {
            response.emplace_back(tl::make_unexpected(result->error_codes[i]));
        }
    }
    timer.log_response("result=", response.size(), " requests");
    return response;
}

tl::expected<std::unordered_map<std::string, std::vector<P2PRouteDescriptor>>,
             ErrorCode>
P2PMasterClient::get_read_route_by_regex(std::string_view regex) {
    ScopedVLogTimer timer(1, "P2PMasterClient::GetReadRouteByRegex");
    timer.log_request("Regex=", regex);
    auto result = invoke_rpc_<
        &P2PMasterRpcService::get_read_route_by_regex,
        std::unordered_map<std::string, std::vector<P2PRouteDescriptor>>>(
        regex);
    timer.log_response_expected(result);
    return result;
}

tl::expected<void, ErrorCode> P2PMasterClient::unmount_segment(
    const UUID& segment_id) {
    ScopedVLogTimer timer(1, "P2PMasterClient::UnmountSegment");
    timer.log_request("segment_id=", segment_id, ", client_id=", client_id_);
    auto result = invoke_rpc_<&P2PMasterRpcService::unmount_segment, void>(
        P2PUnmountSegmentRequest{.client_id = client_id_,
                                 .segment_id = segment_id});
    timer.log_response_expected(result);
    return result;
}

tl::expected<P2PHeartbeatResponse, ErrorCode> P2PMasterClient::heartbeat(
    const P2PHeartbeatRequest& req) {
    ScopedVLogTimer timer(1, "P2PMasterClient::Heartbeat");
    timer.log_request("client_id=", client_id_);
    auto result = invoke_rpc_via_config_<&P2PMasterRpcService::heartbeat,
                                         P2PHeartbeatResponse>(
        heartbeat_accessor_,
        coro_rpc::request_config_t{
            .request_timeout_duration = heartbeat_rpc_timeout_,
            .request_attachment = {},
            .resp_attachment_buf = {}},
        req);
    timer.log_response_expected(result);
    return result;
}

tl::expected<P2PClientStatus, ErrorCode> P2PMasterClient::query_client_status(
    const UUID& client_id) {
    ScopedVLogTimer timer(1, "P2PMasterClient::QueryClientStatus");
    timer.log_request("client_id=", client_id);
    auto result =
        invoke_rpc_<&P2PMasterRpcService::query_client_status, P2PClientStatus>(
            client_id);
    timer.log_response_expected(result);
    return result;
}

tl::expected<void, ErrorCode> P2PMasterClient::mount_segment(
    const P2PSegment& segment) {
    ScopedVLogTimer timer(1, "P2PMasterClient::MountSegment");
    timer.log_request("segment_name=", segment.name,
                      ", client_id=", client_id_);
    auto result = invoke_rpc_<&P2PMasterRpcService::mount_segment, void>(
        P2PMountSegmentRequest{.client_id = client_id_, .segment = segment});
    timer.log_response_expected(result);
    return result;
}

tl::expected<ViewVersionId, ErrorCode> P2PMasterClient::register_client(
    const P2PRegisterClientRequest& req) {
    ScopedVLogTimer timer(1, "P2PMasterClient::RegisterClient");
    timer.log_request("client_id=", client_id_,
                      ", segments_count=", req.segments.size());
    auto result =
        invoke_rpc_<&P2PMasterRpcService::register_client, ViewVersionId>(req);
    timer.log_response_expected(result);
    return result;
}

tl::expected<ViewVersionId, ErrorCode> P2PMasterClient::unregister_client(
    const UUID& client_id) {
    ScopedVLogTimer timer(1, "P2PMasterClient::UnregisterClient");
    timer.log_request("client_id=", client_id_);
    auto result =
        invoke_rpc_<&P2PMasterRpcService::unregister_client, ViewVersionId>(
            client_id);
    timer.log_response_expected(result);
    return result;
}

tl::expected<std::vector<P2PWriteCandidate>, ErrorCode>
P2PMasterClient::get_write_route(const P2PGetWriteRouteRequest& req) {
    ScopedVLogTimer timer(1, "P2PMasterClient::GetWriteRoute");
    timer.log_request("key=", req.key);

    auto result = invoke_rpc_<&P2PMasterRpcService::get_write_route,
                              std::vector<P2PWriteCandidate>>(req);
    timer.log_response_expected(result);
    return result;
}

tl::expected<P2PBatchGetWriteRouteResponse, ErrorCode>
P2PMasterClient::batch_get_write_route(
    const P2PBatchGetWriteRouteRequest& req) {
    ScopedVLogTimer timer(1, "P2PMasterClient::BatchGetWriteRoute");
    timer.log_request("key_count=", req.keys.size());

    auto result = invoke_rpc_<&P2PMasterRpcService::batch_get_write_route,
                              P2PBatchGetWriteRouteResponse>(req);
    timer.log_response_expected(result);
    return result;
}

tl::expected<void, ErrorCode> P2PMasterClient::publish_route(
    const P2PPublishRouteRequest& req) {
    ScopedVLogTimer timer(1, "P2PMasterClient::PublishRoute");
    timer.log_request("key=", req.key);

    auto result = invoke_rpc_<&P2PMasterRpcService::publish_route, void>(req);
    timer.log_response_expected(result);
    return result;
}

tl::expected<void, ErrorCode> P2PMasterClient::withdraw_route(
    const P2PWithdrawRouteRequest& req) {
    ScopedVLogTimer timer(1, "P2PMasterClient::WithdrawRoute");
    timer.log_request("key=", req.key);

    auto result = invoke_rpc_<&P2PMasterRpcService::withdraw_route, void>(req);
    timer.log_response_expected(result);
    return result;
}

std::vector<tl::expected<void, ErrorCode>>
P2PMasterClient::batch_withdraw_route(const P2PBatchWithdrawRouteRequest& req) {
    ScopedVLogTimer timer(1, "P2PMasterClient::BatchWithdrawRoute");
    timer.log_request("key=", req.key,
                      "segment_count=", req.segment_ids.size());

    auto result =
        invoke_batch_rpc_<&P2PMasterRpcService::batch_withdraw_route, void>(
            req.segment_ids.size(), req);
    timer.log_response("result=", result.size(), " routes");
    return result;
}

tl::expected<P2PBatchSyncRoutesResponse, ErrorCode>
P2PMasterClient::batch_sync_routes(const P2PBatchSyncRoutesRequest& req) {
    ScopedVLogTimer timer(1, "P2PMasterClient::BatchSyncRoutes");
    timer.log_request("adds=", req.publish_operations.size(),
                      ", removes=", req.withdraw_operations.size());

    auto result = invoke_rpc_<&P2PMasterRpcService::batch_sync_routes,
                              P2PBatchSyncRoutesResponse>(req);
    timer.log_response_expected(result);
    return result;
}

}  // namespace mooncake
