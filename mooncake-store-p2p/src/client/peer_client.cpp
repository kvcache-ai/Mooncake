#include "client/peer_client.h"

#include <cstdlib>
#include <glog/logging.h>

#include "client/client_rpc_service.h"
#include "common/types.h"

namespace mooncake {

tl::expected<void, ErrorCode> PeerClient::connect(const std::string& endpoint) {
    endpoint_ = endpoint;

    coro_io::client_pool<coro_rpc::coro_rpc_client>::pool_config pool_conf{};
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

async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
PeerClient::async_read_remote_data(const RemoteReadRequest& request) {
    if (!client_pool_) {
        LOG_EVERY_N(ERROR, 100)
            << __func__ << ": peer pool unavailable, endpoint=" << endpoint_
            << ", key=" << request.key << ", error=" << ErrorCode::RPC_FAIL;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    auto ret = co_await client_pool_->send_request(
        [&](coro_io::client_reuse_hint, coro_rpc::coro_rpc_client& client) {
            return client.send_request<&ClientRpcService::read_remote_data>(
                request);
        });
    if (!ret.has_value()) {
        LOG(ERROR) << "AsyncReadRemoteData: client not available";
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    auto result = co_await std::move(ret.value());
    if (!result) {
        LOG(ERROR) << "AsyncReadRemoteData: RPC call failed: "
                   << result.error().msg;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    co_return result->result();
}

async_simple::coro::Lazy<tl::expected<UUID, ErrorCode>>
PeerClient::async_write_remote_data(const RemoteWriteRequest& request) {
    if (!client_pool_) {
        LOG_EVERY_N(ERROR, 100)
            << __func__ << ": peer pool unavailable, endpoint=" << endpoint_
            << ", key=" << request.key << ", error=" << ErrorCode::RPC_FAIL;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    auto ret = co_await client_pool_->send_request(
        [&](coro_io::client_reuse_hint, coro_rpc::coro_rpc_client& client) {
            return client.send_request<&ClientRpcService::write_remote_data>(
                request);
        });
    if (!ret.has_value()) {
        LOG(ERROR) << "AsyncWriteRemoteData: client not available";
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    auto result = co_await std::move(ret.value());
    if (!result) {
        LOG(ERROR) << "AsyncWriteRemoteData: RPC call failed: "
                   << result.error().msg;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    co_return result->result();
}

async_simple::coro::Lazy<tl::expected<PreWriteResponse, ErrorCode>>
PeerClient::async_pre_write(const PreWriteRequest& request) {
    if (!client_pool_) {
        LOG_EVERY_N(ERROR, 100)
            << __func__ << ": peer pool unavailable, endpoint=" << endpoint_
            << ", key=" << request.key << ", error=" << ErrorCode::RPC_FAIL;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    auto ret = co_await client_pool_->send_request(
        [&](coro_io::client_reuse_hint, coro_rpc::coro_rpc_client& client) {
            return client.send_request<&ClientRpcService::pre_write>(request);
        });
    if (!ret.has_value()) {
        LOG(ERROR) << "AsyncPreWrite: client not available";
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    auto result = co_await std::move(ret.value());
    if (!result) {
        LOG(ERROR) << "AsyncPreWrite: RPC call failed: " << result.error().msg;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    co_return result->result();
}

async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
PeerClient::async_write_commit(const WriteCommitRequest& request) {
    if (!client_pool_) {
        LOG_EVERY_N(ERROR, 100)
            << __func__ << ": peer pool unavailable, endpoint=" << endpoint_
            << ", key=" << request.key << ", error=" << ErrorCode::RPC_FAIL;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    auto ret = co_await client_pool_->send_request(
        [&](coro_io::client_reuse_hint, coro_rpc::coro_rpc_client& client) {
            return client.send_request<&ClientRpcService::write_commit>(
                request);
        });
    if (!ret.has_value()) {
        LOG(ERROR) << "AsyncWriteCommit: client not available";
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    auto result = co_await std::move(ret.value());
    if (!result) {
        LOG(ERROR) << "AsyncWriteCommit: RPC call failed: "
                   << result.error().msg;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    co_return result->result();
}

async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
PeerClient::async_write_revoke(const WriteRevokeRequest& request) {
    if (!client_pool_) {
        LOG_EVERY_N(ERROR, 100)
            << __func__ << ": peer pool unavailable, endpoint=" << endpoint_
            << ", key=" << request.key << ", error=" << ErrorCode::RPC_FAIL;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    auto ret = co_await client_pool_->send_request(
        [&](coro_io::client_reuse_hint, coro_rpc::coro_rpc_client& client) {
            return client.send_request<&ClientRpcService::write_revoke>(
                request);
        });
    if (!ret.has_value()) {
        LOG(ERROR) << "AsyncWriteRevoke: client not available";
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    auto result = co_await std::move(ret.value());
    if (!result) {
        LOG(ERROR) << "AsyncWriteRevoke: RPC call failed: "
                   << result.error().msg;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    co_return result->result();
}

async_simple::coro::Lazy<tl::expected<PinKeyResponse, ErrorCode>>
PeerClient::async_pin_key(const PinKeyRequest& request) {
    if (!client_pool_) {
        LOG_EVERY_N(ERROR, 100)
            << __func__ << ": peer pool unavailable, endpoint=" << endpoint_
            << ", key=" << request.key << ", error=" << ErrorCode::RPC_FAIL;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    auto ret = co_await client_pool_->send_request(
        [&](coro_io::client_reuse_hint, coro_rpc::coro_rpc_client& client) {
            return client.send_request<&ClientRpcService::pin_key>(request);
        });
    if (!ret.has_value()) {
        LOG(ERROR) << "AsyncPinKey: client not available";
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    auto result = co_await std::move(ret.value());
    if (!result) {
        LOG(ERROR) << "AsyncPinKey: RPC call failed: " << result.error().msg;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    co_return result->result();
}

async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
PeerClient::async_un_pin_key(const UnPinKeyRequest& request) {
    if (!client_pool_) {
        LOG_EVERY_N(ERROR, 100)
            << __func__ << ": peer pool unavailable, endpoint=" << endpoint_
            << ", key=" << request.key << ", error=" << ErrorCode::RPC_FAIL;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    auto ret = co_await client_pool_->send_request(
        [&](coro_io::client_reuse_hint, coro_rpc::coro_rpc_client& client) {
            return client.send_request<&ClientRpcService::un_pin_key>(request);
        });
    if (!ret.has_value()) {
        LOG(ERROR) << "AsyncUnPinKey: client not available";
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    auto result = co_await std::move(ret.value());
    if (!result) {
        LOG(ERROR) << "AsyncUnPinKey: RPC call failed: " << result.error().msg;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }

    co_return result->result();
}

async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
PeerClient::async_remove_remote_data(const RemoteRemoveRequest& request) {
    if (!client_pool_) {
        LOG(ERROR) << "AsyncRemoveRemoteData: client pool is not initialized";
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    auto ret = co_await client_pool_->send_request(
        [&](coro_io::client_reuse_hint, coro_rpc::coro_rpc_client& client) {
            return client.send_request<&ClientRpcService::remove_remote_data>(
                request);
        });
    if (!ret.has_value()) {
        LOG(ERROR) << "AsyncRemoveRemoteData: client not available";
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    auto result = co_await std::move(ret.value());
    if (!result) {
        LOG(ERROR) << "AsyncRemoveRemoteData: RPC failed: "
                   << result.error().msg;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    co_return result->result();
}

async_simple::coro::Lazy<tl::expected<long, ErrorCode>>
PeerClient::async_remove_all_remote_data(
    const RemoteRemoveAllRequest& request) {
    if (!client_pool_) {
        LOG(ERROR)
            << "AsyncRemoveAllRemoteData: client pool is not initialized";
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    auto ret = co_await client_pool_->send_request(
        [&](coro_io::client_reuse_hint, coro_rpc::coro_rpc_client& client) {
            return client
                .send_request<&ClientRpcService::remove_all_remote_data>(
                    request);
        });
    if (!ret.has_value()) {
        LOG(ERROR) << "AsyncRemoveAllRemoteData: client not available";
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    auto result = co_await std::move(ret.value());
    if (!result) {
        LOG(ERROR) << "AsyncRemoveAllRemoteData: RPC failed: "
                   << result.error().msg;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    co_return result->result();
}

async_simple::coro::Lazy<tl::expected<long, ErrorCode>>
PeerClient::async_remove_by_regex_remote_data(
    const RemoteRemoveByRegexRequest& request) {
    if (!client_pool_) {
        LOG(ERROR) << "AsyncRemoveByRegexRemoteData: no client pool";
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    auto ret = co_await client_pool_->send_request(
        [&](coro_io::client_reuse_hint, coro_rpc::coro_rpc_client& client) {
            return client
                .send_request<&ClientRpcService::remove_by_regex_remote_data>(
                    request);
        });
    if (!ret.has_value()) {
        LOG(ERROR) << "AsyncRemoveByRegexRemoteData: client not available";
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    auto result = co_await std::move(ret.value());
    if (!result) {
        LOG(ERROR) << "AsyncRemoveByRegexRemoteData: RPC failed: "
                   << result.error().msg;
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    co_return result->result();
}

tl::expected<void, ErrorCode> PeerClient::read_remote_data(
    const RemoteReadRequest& request) {
    return async_simple::coro::syncAwait(async_read_remote_data(request));
}

tl::expected<UUID, ErrorCode> PeerClient::write_remote_data(
    const RemoteWriteRequest& request) {
    return async_simple::coro::syncAwait(async_write_remote_data(request));
}

tl::expected<void, ErrorCode> PeerClient::remove_remote_data(
    const RemoteRemoveRequest& request) {
    return async_simple::coro::syncAwait(async_remove_remote_data(request));
}

tl::expected<PreWriteResponse, ErrorCode> PeerClient::pre_write(
    const PreWriteRequest& request) {
    return async_simple::coro::syncAwait(async_pre_write(request));
}

tl::expected<void, ErrorCode> PeerClient::write_commit(
    const WriteCommitRequest& request) {
    return async_simple::coro::syncAwait(async_write_commit(request));
}

tl::expected<void, ErrorCode> PeerClient::write_revoke(
    const WriteRevokeRequest& request) {
    return async_simple::coro::syncAwait(async_write_revoke(request));
}

tl::expected<PinKeyResponse, ErrorCode> PeerClient::pin_key(
    const PinKeyRequest& request) {
    return async_simple::coro::syncAwait(async_pin_key(request));
}

tl::expected<void, ErrorCode> PeerClient::un_pin_key(
    const UnPinKeyRequest& request) {
    return async_simple::coro::syncAwait(async_un_pin_key(request));
}

}  // namespace mooncake
