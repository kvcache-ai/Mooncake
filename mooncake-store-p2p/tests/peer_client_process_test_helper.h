#pragma once

#include <cstdint>
#include <cstdlib>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <async_simple/coro/SyncAwait.h>
#include <glog/logging.h>
#include <json/json.h>
#include <ylt/coro_io/client_pool.hpp>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <ylt/coro_rpc/coro_rpc_server.hpp>

#include "client/client_rpc_service.h"
#include "client/data_manager.h"
#include "client/tiered_cache/tiered_backend.h"
#include "client/data_manager/v1/data_manager_v1.h"
#include "test_subprocess_lifecycle.h"
#include "transfer_engine.h"
#include "common/types.h"
#include "common/utils.h"

namespace mooncake::testing {

inline constexpr char kPeerRpcServerChildMode[] =
    "--mooncake-child-mode=rpc-server";

inline bool ParseJsonString(const std::string& json_str, Json::Value& value) {
    Json::CharReaderBuilder builder;
    std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    std::string errs;
    return reader->parse(json_str.data(), json_str.data() + json_str.size(),
                         &value, &errs);
}

class PeerClientTestControlRpcService {
   public:
    explicit PeerClientTestControlRpcService(DataManagerV1& data_manager)
        : data_manager_(data_manager) {}

    tl::expected<void, ErrorCode> PutKey(const std::string& key,
                                         const std::string& data) {
        std::vector<Slice> slices{
            {const_cast<char*>(data.data()), data.size()}};
        auto put_result = data_manager_.Put(key, slices);
        if (!put_result.has_value()) {
            return tl::make_unexpected(put_result.error());
        }
        return put_result.value()->Wait();
    }

    tl::expected<void, ErrorCode> DeleteKey(const std::string& key) {
        auto delete_result = data_manager_.Delete(key, /*tier_id=*/std::nullopt,
                                                  /*notify_master=*/false);
        if (!delete_result.has_value() &&
            delete_result.error() != ErrorCode::OBJECT_NOT_FOUND) {
            return tl::make_unexpected(delete_result.error());
        }
        return {};
    }

   private:
    DataManagerV1& data_manager_;
};

inline void RegisterPeerClientTestControlRpcService(
    coro_rpc::coro_rpc_server& server,
    PeerClientTestControlRpcService& service) {
    server.register_handler<&PeerClientTestControlRpcService::PutKey>(&service);
    server.register_handler<&PeerClientTestControlRpcService::DeleteKey>(
        &service);
}

class PeerClientTestControlClient {
   public:
    tl::expected<void, ErrorCode> Connect(const std::string& endpoint) {
        endpoint_ = endpoint;
        coro_io::client_pool<coro_rpc::coro_rpc_client>::pool_config
            pool_conf{};
        const char* value = std::getenv("MC_RPC_PROTOCOL");
        if (value && std::string_view(value) == "rdma") {
            pool_conf.client_config.socket_config =
                coro_io::ib_socket_t::config_t{};
        }

        client_pools_ =
            std::make_shared<coro_io::client_pools<coro_rpc::coro_rpc_client>>(
                pool_conf);
        client_pool_ = client_pools_->at(endpoint);
        return {};
    }

    void Reset() {
        client_pool_.reset();
        client_pools_.reset();
        endpoint_.clear();
    }

    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> PutKey(
        const std::string& key, const std::string& data) {
        if (!client_pool_) {
            co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }

        auto ret = co_await client_pool_->send_request(
            [&](coro_io::client_reuse_hint, coro_rpc::coro_rpc_client& client) {
                return client
                    .send_request<&PeerClientTestControlRpcService::PutKey>(
                        key, data);
            });
        if (!ret.has_value()) {
            co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }

        auto rpc_result = co_await ret.value();
        if (!rpc_result) {
            co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        co_return rpc_result->result();
    }

    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> DeleteKey(
        const std::string& key) {
        if (!client_pool_) {
            co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }

        auto ret = co_await client_pool_->send_request(
            [&](coro_io::client_reuse_hint, coro_rpc::coro_rpc_client& client) {
                return client
                    .send_request<&PeerClientTestControlRpcService::DeleteKey>(
                        key);
            });
        if (!ret.has_value()) {
            co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }

        auto rpc_result = co_await ret.value();
        if (!rpc_result) {
            co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        co_return rpc_result->result();
    }

   private:
    std::shared_ptr<coro_io::client_pools<coro_rpc::coro_rpc_client>>
        client_pools_;
    std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>>
        client_pool_;
    std::string endpoint_;
};

class PeerClientRpcServerStack {
   public:
    ~PeerClientRpcServerStack() { Stop(); }

    bool Start() {
        transfer_engine_ = std::make_shared<TransferEngine>(false);

        const std::string json_config_str = R"({
            "tiers": [
                {
                    "type": "DRAM",
                    "capacity": 1073741824,
                    "priority": 10,
                    "tags": ["fast", "local"],
                    "allocator_type": "OFFSET"
                }
            ]
        })";
        Json::Value config;
        if (!ParseJsonString(json_config_str, config)) {
            LOG(ERROR) << "Could not parse the peer test tier configuration";
            return false;
        }

        auto tiered_backend = std::make_unique<TieredBackend>();
        auto init_result =
            tiered_backend->Init(config, nullptr, nullptr, nullptr, nullptr);
        if (!init_result.has_value()) {
            LOG(ERROR) << "Could not initialize the peer test tier: "
                       << init_result.error();
            return false;
        }

        LocalTransferConfig local_transfer_config;
        local_transfer_config.mode = LocalTransferMode::MEMCPY;
        local_transfer_config.local_io_worker_num = 32;
        data_manager_ = std::make_unique<DataManagerV1>(
            std::move(tiered_backend), transfer_engine_,
            /*lock_shard_count=*/1024, local_transfer_config);
        rpc_service_ =
            std::make_unique<ClientRpcService>(*data_manager_, generate_uuid());
        rpc_service_->SetReady();
        control_service_ =
            std::make_unique<PeerClientTestControlRpcService>(*data_manager_);

        server_ = std::make_unique<coro_rpc::coro_rpc_server>(
            /*thread_num=*/1, /*port=*/0, "127.0.0.1");
        RegisterClientRpcService(*server_, *rpc_service_);
        RegisterPeerClientTestControlRpcService(*server_, *control_service_);

        auto started = server_->async_start();
        if (started.hasResult() || server_->port() == 0) {
            LOG(ERROR) << "Peer RPC server failed to bind";
            return false;
        }
        return true;
    }

    uint16_t port() const { return server_->port(); }

    std::optional<UUID> GetFirstTierId() const {
        if (!data_manager_) {
            return std::nullopt;
        }
        auto tier_views = data_manager_->GetTierViews();
        if (tier_views.empty()) {
            return std::nullopt;
        }
        return tier_views[0].id;
    }

    void Stop() {
        if (rpc_service_) {
            rpc_service_->Stop();
        }
        if (server_) {
            server_->stop();
        }
        server_.reset();
        control_service_.reset();
        rpc_service_.reset();
        data_manager_.reset();
        transfer_engine_.reset();
    }

   private:
    std::shared_ptr<TransferEngine> transfer_engine_;
    std::unique_ptr<DataManagerV1> data_manager_;
    std::unique_ptr<ClientRpcService> rpc_service_;
    std::unique_ptr<PeerClientTestControlRpcService> control_service_;
    std::unique_ptr<coro_rpc::coro_rpc_server> server_;
};

inline int RunPeerRpcServerTestChild() {
    if (!SetUpTestChild()) return 1;

    PeerClientRpcServerStack stack;
    if (!stack.Start()) return 1;
    const auto tier_id = stack.GetFirstTierId();
    if (!tier_id) {
        LOG(ERROR) << "Peer RPC server has no configured tier";
        return 1;
    }
    return SignalReadyAndWaitForParent({.port = stack.port(),
                                        .tier_id_first = tier_id->first,
                                        .tier_id_second = tier_id->second})
               ? 0
               : 1;
}

class ScopedPeerClientRpcServerProcess {
   public:
    bool Start() {
        const auto ready = process_.Start(kPeerRpcServerChildMode);
        if (!ready) return false;
        port_ = static_cast<uint16_t>(ready->port);
        tier_id_ = {ready->tier_id_first, ready->tier_id_second};
        auto connect_result = control_client_.Connect(endpoint());
        if (!connect_result) {
            LOG(ERROR) << "Could not initialize peer RPC test control client: "
                       << connect_result.error();
            Stop();
            return false;
        }
        return true;
    }

    bool Stop() {
        control_client_.Reset();
        return process_.Stop();
    }

    UUID tier_id() const { return tier_id_; }

    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> PutKey(
        const std::string& key, const std::string& data) {
        co_return co_await control_client_.PutKey(key, data);
    }

    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> DeleteKey(
        const std::string& key) {
        co_return co_await control_client_.DeleteKey(key);
    }

    std::string endpoint() const {
        return "127.0.0.1:" + std::to_string(port_);
    }

   private:
    ScopedTestProcess process_;
    PeerClientTestControlClient control_client_;
    uint16_t port_ = 0;
    UUID tier_id_{};
};

}  // namespace mooncake::testing
