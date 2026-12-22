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

inline const std::string kDefaultP2PMasterAddress = "localhost:50051";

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

    [[nodiscard]] ErrorCode Connect(
        const std::string& master_addr = kDefaultP2PMasterAddress);

    void SetHeartbeatRpcPort(uint16_t port) { heartbeat_rpc_port_ = port; }

    // Configure before the first Connect; also applies when using the main
    // port.
    [[nodiscard]] ErrorCode SetHeartbeatRpcTimeoutMs(int32_t timeout_ms);

    [[nodiscard]] tl::expected<bool, ErrorCode> ExistKey(
        std::string_view object_key);

    [[nodiscard]] std::vector<tl::expected<bool, ErrorCode>> BatchExistKey(
        const std::vector<std::string_view>& object_keys);
    [[nodiscard]] std::vector<tl::expected<void, ErrorCode>>
    RegisterKvcsObjects(const std::vector<P2PKvcsRegistration>& objects);
    [[nodiscard]] std::vector<tl::expected<P2PKvcsLayout, ErrorCode>>
    BatchGetKvcsLayout(const std::vector<std::string_view>& keys);
    [[nodiscard]] std::vector<tl::expected<uint64_t, ErrorCode>>
    BatchQueryMetadata(const P2PBatchQueryMetadataRequest& req);

    // Advances the Master cursor on assignment, with no lease or retry queue.
    // An empty successful result means the cold index is empty.
    [[nodiscard]] tl::expected<std::vector<P2PKvcsProbeItem>, ErrorCode>
    PullKvcsProbeBatch();
    // Report only confirmed misses. The acknowledgment counts removals made
    // by this call; absent keys, stale generations and replays are no-ops.
    // At most 4096 items; both RPCs return UNAVAILABLE_IN_CURRENT_MODE when
    // off.
    [[nodiscard]] tl::expected<uint64_t, ErrorCode> ReportKvcsProbeMissing(
        const std::vector<P2PKvcsProbeMissing>& missing);

    [[nodiscard]] tl::expected<
        std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
        ErrorCode>
    BatchQueryIp(const std::vector<UUID>& client_ids);

    [[nodiscard]] tl::expected<std::vector<P2PClientInfo>, ErrorCode>
    GetKeyClients(std::string_view key);

    [[nodiscard]] tl::expected<std::vector<P2PClientInfo>, ErrorCode>
    ListClients();

    [[nodiscard]] tl::expected<
        std::unordered_map<std::string, std::vector<P2PRouteDescriptor>>,
        ErrorCode>
    GetReadRouteByRegex(std::string_view regex);

    [[nodiscard]] tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>
    GetReadRoute(std::string_view key, const P2PReadRouteConfig& config);

    [[nodiscard]] async_simple::coro::Lazy<
        tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>>
    AsyncGetReadRoute(std::string_view key, const P2PReadRouteConfig& config);

    [[nodiscard]] std::vector<
        tl::expected<std::vector<P2PRouteDescriptor>, ErrorCode>>
    BatchGetReadRoute(const std::vector<std::string_view>& keys,
                      const P2PReadRouteConfig& config);

    [[nodiscard]] tl::expected<void, ErrorCode> UnmountSegment(
        const UUID& segment_id);

    [[nodiscard]] tl::expected<P2PClientStatus, ErrorCode> QueryClientStatus(
        const UUID& client_id);

    [[nodiscard]] tl::expected<P2PHeartbeatResponse, ErrorCode> Heartbeat(
        const P2PHeartbeatRequest& req);

    [[nodiscard]] tl::expected<void, ErrorCode> MountSegment(
        const P2PSegment& segment);

    [[nodiscard]] tl::expected<ViewVersionId, ErrorCode> RegisterClient(
        const P2PRegisterClientRequest& req);

    [[nodiscard]] tl::expected<ViewVersionId, ErrorCode> UnregisterClient(
        const UUID& client_id);

    [[nodiscard]] tl::expected<std::vector<P2PWriteCandidate>, ErrorCode>
    GetWriteRoute(const P2PGetWriteRouteRequest& req);

    /**
     * @brief Batch gets write candidate routes for multiple keys in one RPC
     */
    [[nodiscard]] tl::expected<P2PBatchGetWriteRouteResponse, ErrorCode>
    BatchGetWriteRoute(const P2PBatchGetWriteRouteRequest& req);

    /**
     * @brief Publishes a route to master
     */
    [[nodiscard]] tl::expected<void, ErrorCode> PublishRoute(
        const P2PPublishRouteRequest& req);

    /**
     * @brief Withdraws a route from master
     */
    [[nodiscard]] tl::expected<void, ErrorCode> WithdrawRoute(
        const P2PWithdrawRouteRequest& req);

    /**
     * @brief Withdraws routes from multiple segments in one call
     */
    [[nodiscard]] std::vector<tl::expected<void, ErrorCode>> BatchWithdrawRoute(
        const P2PBatchWithdrawRouteRequest& req);

    /**
     * @brief Batch sync routes with mixed publish and withdraw operations
     */
    [[nodiscard]] tl::expected<P2PBatchSyncRoutesResponse, ErrorCode>
    BatchSyncRoutes(const P2PBatchSyncRoutesRequest& req);

   private:
    // Pool access, invocation and RPC metrics stay with the P2P protocol owner.
    template <auto ServiceMethod, typename ReturnType, typename... Args>
    [[nodiscard]] async_simple::coro::Lazy<tl::expected<ReturnType, ErrorCode>>
    invoke_rpc_async(Args&&... args) {
        return invoke_rpc_async_with_pool<ServiceMethod, ReturnType>(
            client_accessor_.GetClientPool(), std::forward<Args>(args)...);
    }

    template <auto ServiceMethod, typename ReturnType, typename... Args>
    [[nodiscard]] async_simple::coro::Lazy<tl::expected<ReturnType, ErrorCode>>
    invoke_rpc_async_with_pool(
        std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>> pool,
        Args&&... args) {
        return invoke_rpc_async_with_pool_config<ServiceMethod, ReturnType>(
            pool, coro_rpc::request_config_t{}, std::forward<Args>(args)...);
    }

    template <auto ServiceMethod, typename ReturnType, typename... Args>
    [[nodiscard]] async_simple::coro::Lazy<tl::expected<ReturnType, ErrorCode>>
    invoke_rpc_async_with_pool_config(
        std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>> pool,
        coro_rpc::request_config_t config, Args&&... args) {
        if (metrics_) {
            metrics_->rpc_count.inc({RpcNameTraits<ServiceMethod>::value});
        }

        if (!pool) {
            LOG(ERROR) << "P2P master RPC pool is not initialized: "
                       << RpcNameTraits<ServiceMethod>::value;
            co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }

        auto start_time = std::chrono::steady_clock::now();
        auto ret = co_await pool->send_request(
            [&](coro_io::client_reuse_hint, coro_rpc::coro_rpc_client& client) {
                return client.send_request<ServiceMethod>(
                    config, std::forward<Args>(args)...);
            });
        if (!ret.has_value()) {
            LOG(ERROR) << "Client not available";
            co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        auto result = co_await std::move(ret.value());
        if (!result) {
            LOG(ERROR) << "RPC call failed: " << result.error().msg;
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
    [[nodiscard]] tl::expected<ReturnType, ErrorCode> invoke_rpc(
        Args&&... args) {
        return invoke_rpc_via<ServiceMethod, ReturnType>(
            client_accessor_, std::forward<Args>(args)...);
    }

    template <auto ServiceMethod, typename ResultType,
              bool OptionalHandler = false, typename... Args>
    [[nodiscard]] std::vector<tl::expected<ResultType, ErrorCode>>
    invoke_batch_rpc(size_t input_size, Args&&... args) {
        auto pool = client_accessor_.GetClientPool();

        if (metrics_) {
            metrics_->rpc_count.inc({RpcNameTraits<ServiceMethod>::value});
        }

        if (!pool) {
            LOG(ERROR) << "P2P master RPC pool is not initialized: "
                       << RpcNameTraits<ServiceMethod>::value;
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
                    LOG(ERROR) << "Client not available";
                    co_return std::vector<tl::expected<ResultType, ErrorCode>>(
                        input_size, tl::make_unexpected(ErrorCode::RPC_FAIL));
                }
                auto result = co_await std::move(ret.value());
                if (!result) {
                    if constexpr (OptionalHandler) {
                        if (result.error().code ==
                            coro_rpc::errc::function_not_registered) {
                            co_return std::vector<
                                tl::expected<ResultType, ErrorCode>>(
                                input_size, tl::make_unexpected(
                                                ErrorCode::NOT_IMPLEMENTED));
                        }
                    }
                    LOG(ERROR)
                        << "Batch RPC call failed: " << result.error().msg;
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
        void SetClientPool(
            std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>>
                client_pool) {
            std::lock_guard<std::shared_mutex> lock(client_mutex_);
            client_pool_ = client_pool;
        }

        std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>>
        GetClientPool() {
            std::shared_lock<std::shared_mutex> lock(client_mutex_);
            return client_pool_;
        }

       private:
        mutable std::shared_mutex client_mutex_;
        std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>>
            client_pool_;
    };

    template <auto ServiceMethod, typename ReturnType, typename... Args>
    [[nodiscard]] tl::expected<ReturnType, ErrorCode> invoke_rpc_via(
        RpcClientAccessor& accessor, Args&&... args) {
        return invoke_rpc_via_config<ServiceMethod, ReturnType>(
            accessor, coro_rpc::request_config_t{},
            std::forward<Args>(args)...);
    }

    template <auto ServiceMethod, typename ReturnType, typename... Args>
    [[nodiscard]] tl::expected<ReturnType, ErrorCode> invoke_rpc_via_config(
        RpcClientAccessor& accessor, coro_rpc::request_config_t config,
        Args&&... args) {
        try {
            return async_simple::coro::syncAwait(
                invoke_rpc_async_with_pool_config<ServiceMethod, ReturnType>(
                    accessor.GetClientPool(), config,
                    std::forward<Args>(args)...));
        } catch (const std::exception& e) {
            LOG(ERROR) << "P2P master RPC threw: "
                       << RpcNameTraits<ServiceMethod>::value
                       << ", what=" << e.what();
        } catch (...) {
            LOG(ERROR) << "P2P master RPC threw unknown: "
                       << RpcNameTraits<ServiceMethod>::value;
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
