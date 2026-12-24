#pragma once

#include "client/client_rpc_types.h"
#include "common/types.h"
#include <csignal>
#include <vector>
#include <string>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <ylt/coro_io/client_pool.hpp>
#include <ylt/util/tl/expected.hpp>
#include <async_simple/coro/Lazy.h>
#include <async_simple/coro/SyncAwait.h>

namespace mooncake {

class PeerClient {
   public:
    tl::expected<void, ErrorCode> connect(const std::string& endpoint);

    // --- Async single-key interfaces ---
    // LIFETIME: `request` of sync read and write must remain valid
    // until the returned Lazy coroutine completes.
    // Otherwise, the string_view of `request` might be UAF.

    async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
    async_read_remote_data(const RemoteReadRequest& request);

    async_simple::coro::Lazy<tl::expected<UUID, ErrorCode>>
    async_write_remote_data(const RemoteWriteRequest& request);

    async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
    async_remove_remote_data(const RemoteRemoveRequest& request);
    async_simple::coro::Lazy<tl::expected<long, ErrorCode>>
    async_remove_all_remote_data(const RemoteRemoveAllRequest& request);
    async_simple::coro::Lazy<tl::expected<long, ErrorCode>>
    async_remove_by_regex_remote_data(
        const RemoteRemoveByRegexRequest& request);

    async_simple::coro::Lazy<tl::expected<PreWriteResponse, ErrorCode>>
    async_pre_write(const PreWriteRequest& request);

    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> async_write_commit(
        const WriteCommitRequest& request);

    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> async_write_revoke(
        const WriteRevokeRequest& request);

    async_simple::coro::Lazy<tl::expected<PinKeyResponse, ErrorCode>>
    async_pin_key(const PinKeyRequest& request);

    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> async_un_pin_key(
        const UnPinKeyRequest& request);

    // --- Sync single-key interfaces ---
    tl::expected<void, ErrorCode> read_remote_data(
        const RemoteReadRequest& request);
    tl::expected<UUID, ErrorCode> write_remote_data(
        const RemoteWriteRequest& request);
    tl::expected<void, ErrorCode> remove_remote_data(
        const RemoteRemoveRequest& request);
    tl::expected<PreWriteResponse, ErrorCode> pre_write(
        const PreWriteRequest& request);
    tl::expected<void, ErrorCode> write_commit(
        const WriteCommitRequest& request);
    tl::expected<void, ErrorCode> write_revoke(
        const WriteRevokeRequest& request);
    tl::expected<PinKeyResponse, ErrorCode> pin_key(
        const PinKeyRequest& request);
    tl::expected<void, ErrorCode> un_pin_key(const UnPinKeyRequest& request);

   private:
    std::shared_ptr<coro_io::client_pools<coro_rpc::coro_rpc_client>>
        client_pools_;
    std::shared_ptr<coro_io::client_pool<coro_rpc::coro_rpc_client>>
        client_pool_;
    std::string endpoint_;
};

}  // namespace mooncake
