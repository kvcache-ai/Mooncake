#pragma once

#include <atomic>
#include <chrono>
#include <csignal>
#include <memory>
#include <async_simple/coro/Lazy.h>
#include <ylt/util/tl/expected.hpp>
#include "client/client_rpc_types.h"
#include "common/inflight_tracker.h"
#include "client/p2p_client_metric.h"
#include "common/types.h"
#include <ylt/coro_rpc/coro_rpc_server.hpp>

namespace mooncake {

class DataManager;

/**
 * @class ClientRpcService
 * @brief RPC service for handling remote data read/write requests from peer
 * clients
 *
 * This service receives RPC requests from other clients (e.g., Client A) to
 * read/write data stored locally (on Client B). DataManager coordinates local
 * access and peer transfers through TransferEngine.
 */
class ClientRpcService {
   public:
    /**
     * @brief Constructor
     * @param data_manager Reference to DataManager instance (must outlive this
     * object)
     * @param client_id Identity published with this service's endpoint
     * @param metrics Optional pointer to P2PClientMetric for recording peer
     * request metrics
     */
    explicit ClientRpcService(
        DataManager& data_manager, const UUID& client_id,
        std::shared_ptr<P2PClientMetric> metrics = nullptr);

    // After local callers have drained, wait for peer handlers and leases,
    // then close and drain the completion handlers. The listener stays alive
    // throughout this call so peers can return their operation tokens.
    void stop();

    // Enable peer requests after local resources and runtime config are ready.
    void set_ready() { ready_.store(true, std::memory_order_release); }

    bool is_ready() const {
        return ready_.load(std::memory_order_acquire) &&
               normal_op_tracker_.is_running();
    }

    /**
     * @brief Read remote data: Client A requests Client B to read data and
     * transfer to A
     * @param request RemoteReadRequest containing key and destination buffers
     * @return ErrorCode indicating success or failure
     *
     * Flow:
     * 1. DataManager.ReadRemoteDataAsync (TE wait may yield via te_poll)
     * 2. Look up the local replica and retain its block
     * 3. TransferEngine.submitTransfer(WRITE) to transfer data from B to A
     */
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> read_remote_data(
        const RemoteReadRequest& request);

    /**
     * @brief Write remote data: Client A requests Client B to write data from A
     * @param request RemoteWriteRequest containing key, source buffers, and
     * target_tier_id
     * @return UUID containing the route descriptor of the
     *         written replica, or ErrorCode
     */
    async_simple::coro::Lazy<tl::expected<UUID, ErrorCode>> write_remote_data(
        const RemoteWriteRequest& request);

    // Completion acknowledges local deletion, not asynchronous route delivery.
    async_simple::coro::Lazy<tl::expected<void, ErrorCode>> remove_remote_data(
        const RemoteRemoveRequest& request);
    async_simple::coro::Lazy<tl::expected<long, ErrorCode>>
    remove_all_remote_data(const RemoteRemoveAllRequest& request);
    async_simple::coro::Lazy<tl::expected<long, ErrorCode>>
    remove_by_regex_remote_data(const RemoteRemoveByRegexRequest& request);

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
    void record_peer_inflight_(bool entering);

   private:
    DataManager& data_manager_;  // Reference: owned by Client, same lifetime
    const UUID client_id_;
    std::shared_ptr<P2PClientMetric>
        metrics_;  // Optional: shared from P2PClientService

    std::atomic<bool> ready_{false};
    // Reads, writes, deletes, PreWrite and PinKey.
    InflightTracker normal_op_tracker_;
    // RPCs that complete or release existing leases: WriteCommit, WriteRevoke
    // and UnPinKey. Keep accepting them while new operations are draining,
    // then wait for their handlers after the lease records have drained.
    InflightTracker finish_op_tracker_;
};

/**
 * @brief Register ClientRpcService methods with coro_rpc_server
 * @param server coro_rpc_server instance
 * @param service ClientRpcService instance
 */
void RegisterClientRpcService(coro_rpc::coro_rpc_server& server,
                              ClientRpcService& service);

}  // namespace mooncake
