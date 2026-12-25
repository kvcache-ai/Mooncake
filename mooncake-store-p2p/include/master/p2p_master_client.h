#pragma once

#include <async_simple/coro/FutureAwaiter.h>
#include <async_simple/coro/Lazy.h>
#include <async_simple/coro/SyncAwait.h>
#include <boost/functional/hash.hpp>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <glog/logging.h>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>
#include <ylt/coro_io/client_pool.hpp>
#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include "common/mutex.h"
#include "client/p2p_client_metric.h"
#include "common/p2p_rpc_types.h"
#include "common/types.h"

namespace mooncake {

template <auto Method>
struct RpcNameTraits;

inline const std::string DEFAULT_P2P_MASTER_ADDRESS = "localhost:50051";

/**
 * @brief Standalone client for the P2P master RPC service.
 */
class P2PMasterClient final {
   public:
    P2PMasterClient(const UUID& client_id,
                    P2PMasterClientMetric* metrics = nullptr);

    ~P2PMasterClient() = default;

    P2PMasterClient(const P2PMasterClient&) = delete;
    P2PMasterClient& operator=(const P2PMasterClient&) = delete;

    [[nodiscard]] ErrorCode connect(
        const std::string& master_addr = DEFAULT_P2P_MASTER_ADDRESS);

    void set_heartbeat_rpc_port(uint16_t port) { heartbeat_rpc_port_ = port; }

    // Configure before the first Connect; also applies when using the main
    // port.
    [[nodiscard]] ErrorCode set_heartbeat_rpc_timeout_ms(int32_t timeout_ms);

    [[nodiscard]] tl::expected<bool, ErrorCode> exist_key(
        std::string_view object_key);

    [[nodiscard]] std::vector<tl::expected<bool, ErrorCode>> batch_exist_key(
        const std::vector<std::string_view>& object_keys);

    [[nodiscard]] tl::expected<
        std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
        ErrorCode>
    batch_query_ip(const std::vector<UUID>& client_ids);

    [[nodiscard]] tl::expected<std::vector<P2PClientInfo>, ErrorCode>
    get_key_clients(std::string_view key);

    [[nodiscard]] tl::expected<std::vector<P2PClientInfo>, ErrorCode>
    list_clients();

    [[nodiscard]] tl::expected<
        std::unordered_map<std::string, std::vector<P2PRouteDescriptor>>,
        ErrorCode>
    get_read_route_by_regex(std::string_view regex);

    [[nodiscard]] tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>
    get_read_route(std::string_view key, const P2PReadRouteConfig& config);

    [[nodiscard]] async_simple::coro::Lazy<
        tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>>
    async_get_read_route(std::string_view key,
                         const P2PReadRouteConfig& config);

    [[nodiscard]] std::vector<
        tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>>
    batch_get_read_route(const std::vector<std::string_view>& keys,
                         const P2PReadRouteConfig& config);

    [[nodiscard]] tl::expected<void, ErrorCode> unmount_segment(
        const UUID& segment_id);

    [[nodiscard]] tl::expected<P2PClientStatus, ErrorCode> query_client_status(
        const UUID& client_id);

    [[nodiscard]] tl::expected<P2PHeartbeatResponse, ErrorCode> heartbeat(
        const P2PHeartbeatRequest& req);

    [[nodiscard]] tl::expected<void, ErrorCode> mount_segment(
        const P2PSegment& segment);

    [[nodiscard]] tl::expected<ViewVersionId, ErrorCode> register_client(
        const P2PRegisterClientRequest& req);

    [[nodiscard]] tl::expected<ViewVersionId, ErrorCode> unregister_client(
        const UUID& client_id);

    [[nodiscard]] tl::expected<std::vector<P2PWriteCandidate>, ErrorCode>
    get_write_route(const P2PGetWriteRouteRequest& req);

    /**
     * @brief Batch gets write candidate routes for multiple keys in one RPC
     */
    [[nodiscard]] tl::expected<P2PBatchGetWriteRouteResponse, ErrorCode>
    batch_get_write_route(const P2PBatchGetWriteRouteRequest& req);

    /**
     * @brief Publishes a route to master
     */
    [[nodiscard]] tl::expected<void, ErrorCode> publish_route(
        const P2PPublishRouteRequest& req);

    /**
     * @brief Withdraws a route from master
     */
    [[nodiscard]] tl::expected<void, ErrorCode> withdraw_route(
        const P2PWithdrawRouteRequest& req);

    /**
     * @brief Withdraws routes from multiple segments in one call
     */
    [[nodiscard]] std::vector<tl::expected<void, ErrorCode>>
    batch_withdraw_route(const P2PBatchWithdrawRouteRequest& req);

    /**
     * @brief Batch sync routes with mixed publish and withdraw operations
     */
    [[nodiscard]] tl::expected<P2PBatchSyncRoutesResponse, ErrorCode>
    batch_sync_routes(const P2PBatchSyncRoutesRequest& req);

   private:
    // Pool access, invocation and RPC metrics stay with the P2P protocol owner.
    template <auto ServiceMethod, typename ReturnType, typename... Args>
    [[nodiscard]] async_simple::coro::Lazy<tl::expected<ReturnType, ErrorCode>>
    invoke_rpc_async_(Args&&... args) {
        return invoke_rpc_async_with_pool_<ServiceMethod, ReturnType>(
            client_accessor_.get_client_pool(), std::forward<Args>(args)...);
    }

    template <auto ServiceMethod, typename ReturnType, typename... Args>
    [[nodiscard]] async_simple::coro::Lazy<tl::expected<ReturnType, ErrorCode>>
    invoke_rpc_async_with_pool_(
        std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>> pool,
        Args&&... args) {
        return invoke_rpc_async_with_pool_config_<ServiceMethod, ReturnType>(
            pool, coro_rpc::request_config_t{}, std::forward<Args>(args)...);
    }

    template <auto ServiceMethod, typename ReturnType, typename... Args>
    [[nodiscard]] async_simple::coro::Lazy<tl::expected<ReturnType, ErrorCode>>
    invoke_rpc_async_with_pool_config_(
        std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>> pool,
        coro_rpc::request_config_t config, Args&&... args) {
        if (metrics_) {
            metrics_->rpc_count.inc({RpcNameTraits<ServiceMethod>::value});
        }

        if (!pool) {
            LOG(ERROR) << "P2P master RPC pool is not initialized: "
                       << RpcNameTraits<ServiceMethod>::value
                       << ", error=" << ErrorCode::RPC_FAIL;
            co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }

        auto start_time = std::chrono::steady_clock::now();
        auto ret = co_await pool->send_request(
            [&](coro_io::client_reuse_hint, coro_rpc::coro_rpc_client& client) {
                return client.send_request<ServiceMethod>(
                    config, std::forward<Args>(args)...);
            });
        if (!ret.has_value()) {
            LOG_EVERY_N(ERROR, 100) << "Master RPC client unavailable, method="
                                    << RpcNameTraits<ServiceMethod>::value
                                    << ", error=" << ErrorCode::RPC_FAIL;
            co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        auto result = co_await std::move(ret.value());
        if (!result) {
            LOG_EVERY_N(ERROR, 100) << "Master RPC failed, method="
                                    << RpcNameTraits<ServiceMethod>::value
                                    << ", error=" << ErrorCode::RPC_FAIL << ": "
                                    << result.error().msg;
            co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        if (metrics_) {
            auto end_time = std::chrono::steady_clock::now();
            auto latency =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    end_time - start_time);
            metrics_->rpc_latency.observe({RpcNameTraits<ServiceMethod>::value},
                                          latency.count());
        }
        co_return result->result();
    }

    template <auto ServiceMethod, typename ReturnType, typename... Args>
    [[nodiscard]] tl::expected<ReturnType, ErrorCode> invoke_rpc_(
        Args&&... args) {
        return invoke_rpc_via_<ServiceMethod, ReturnType>(
            client_accessor_, std::forward<Args>(args)...);
    }

    template <auto ServiceMethod, typename ResultType, typename... Args>
    [[nodiscard]] std::vector<tl::expected<ResultType, ErrorCode>>
    invoke_batch_rpc_(size_t input_size, Args&&... args) {
        auto pool = client_accessor_.get_client_pool();

        if (metrics_) {
            metrics_->rpc_count.inc({RpcNameTraits<ServiceMethod>::value});
        }

        if (!pool) {
            LOG(ERROR) << "P2P master RPC pool is not initialized: "
                       << RpcNameTraits<ServiceMethod>::value
                       << ", error=" << ErrorCode::RPC_FAIL;
            return std::vector<tl::expected<ResultType, ErrorCode>>(
                input_size, tl::make_unexpected(ErrorCode::RPC_FAIL));
        }

        auto start_time = std::chrono::steady_clock::now();
        return async_simple::coro::syncAwait(
            [&]() -> async_simple::coro::Lazy<
                      std::vector<tl::expected<ResultType, ErrorCode>>> {
                auto ret = co_await pool->send_request(
                    [&](coro_io::client_reuse_hint,
                        coro_rpc::coro_rpc_client& client) {
                        return client.send_request<ServiceMethod>(
                            std::forward<Args>(args)...);
                    });
                if (!ret.has_value()) {
                    LOG_EVERY_N(ERROR, 100)
                        << "Master RPC client unavailable, method="
                        << RpcNameTraits<ServiceMethod>::value
                        << ", error=" << ErrorCode::RPC_FAIL;
                    co_return std::vector<tl::expected<ResultType, ErrorCode>>(
                        input_size, tl::make_unexpected(ErrorCode::RPC_FAIL));
                }
                auto result = co_await std::move(ret.value());
                if (!result) {
                    LOG_EVERY_N(ERROR, 100)
                        << "Master batch RPC failed, method="
                        << RpcNameTraits<ServiceMethod>::value
                        << ", error=" << ErrorCode::RPC_FAIL << ": "
                        << result.error().msg;
                    std::vector<tl::expected<ResultType, ErrorCode>>
                        error_results;
                    error_results.reserve(input_size);
                    for (size_t i = 0; i < input_size; ++i) {
                        error_results.emplace_back(
                            tl::make_unexpected(ErrorCode::RPC_FAIL));
                    }
                    co_return error_results;
                }
                if (metrics_) {
                    auto end_time = std::chrono::steady_clock::now();
                    auto latency =
                        std::chrono::duration_cast<std::chrono::microseconds>(
                            end_time - start_time);
                    metrics_->rpc_latency.observe(
                        {RpcNameTraits<ServiceMethod>::value}, latency.count());
                }
                co_return result->result();
            }());
    }

    class RpcClientAccessor {
       public:
        void set_client_pool(
            std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>>
                client_pool) {
            std::lock_guard<std::shared_mutex> lock(client_mutex_);
            client_pool_ = client_pool;
        }

        std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>>
        get_client_pool() {
            std::shared_lock<std::shared_mutex> lock(client_mutex_);
            return client_pool_;
        }

       private:
        mutable std::shared_mutex client_mutex_;
        std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>>
            client_pool_;
    };

    template <auto ServiceMethod, typename ReturnType, typename... Args>
    [[nodiscard]] tl::expected<ReturnType, ErrorCode> invoke_rpc_via_(
        RpcClientAccessor& accessor, Args&&... args) {
        return invoke_rpc_via_config_<ServiceMethod, ReturnType>(
            accessor, coro_rpc::request_config_t{},
            std::forward<Args>(args)...);
    }

    template <auto ServiceMethod, typename ReturnType, typename... Args>
    [[nodiscard]] tl::expected<ReturnType, ErrorCode> invoke_rpc_via_config_(
        RpcClientAccessor& accessor, coro_rpc::request_config_t config,
        Args&&... args) {
        try {
            return async_simple::coro::syncAwait(
                invoke_rpc_async_with_pool_config_<ServiceMethod, ReturnType>(
                    accessor.get_client_pool(), config,
                    std::forward<Args>(args)...));
        } catch (const std::exception& e) {
            LOG(ERROR) << "P2P master RPC threw: "
                       << RpcNameTraits<ServiceMethod>::value
                       << ", what=" << e.what()
                       << ", error=" << ErrorCode::INTERNAL_ERROR;
        } catch (...) {
            LOG(ERROR) << "P2P master RPC threw unknown: "
                       << RpcNameTraits<ServiceMethod>::value
                       << ", error=" << ErrorCode::INTERNAL_ERROR;
        }
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    RpcClientAccessor client_accessor_;
    RpcClientAccessor heartbeat_accessor_;
    uint16_t heartbeat_rpc_port_ = 0;
    std::chrono::milliseconds heartbeat_rpc_timeout_{1000};

    const UUID client_id_;
    P2PMasterClientMetric* metrics_;
    std::shared_ptr<coro_io::client_pools<coro_rpc::coro_rpc_client>>
        client_pools_;
    std::shared_ptr<coro_io::client_pools<coro_rpc::coro_rpc_client>>
        heartbeat_client_pools_;

    mutable Mutex connect_mutex_;
    std::string client_addr_param_ GUARDED_BY(connect_mutex_);
};

}  // namespace mooncake
