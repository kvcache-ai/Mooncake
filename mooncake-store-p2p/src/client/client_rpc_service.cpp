#include "client/client_rpc_service.h"
#include "client/data_manager.h"
#include "util/metric_util.h"

#include <utility>
#include <exception>
#include <regex>

#include <glog/logging.h>
#include <async_simple/coro/Dispatch.h>
#include <async_simple/coro/Lazy.h>
#include <ylt/coro_rpc/coro_rpc_server.hpp>
#include "common/utils.h"
#include "common/scoped_vlog_timer.h"

namespace mooncake {

namespace {

bool IsValidRequest(const RemoteReadRequest& request) {
    if (request.key.empty()) {
        LOG(ERROR) << "RemoteReadRequest: empty key";
        return false;
    }
    if (request.dest_buffers.empty()) {
        LOG(ERROR) << "RemoteReadRequest: empty buffers";
        return false;
    }
    for (const auto& buf : request.dest_buffers) {
        if (buf.size == 0 || buf.addr == 0) {
            LOG(ERROR) << "RemoteReadRequest: invalid buffer (zero size or "
                          "null address)";
            return false;
        }
    }
    return true;
}

bool IsValidRequest(const RemoteWriteRequest& request) {
    if (request.key.empty()) {
        LOG(ERROR) << "RemoteWriteRequest: empty key";
        return false;
    }
    if (request.src_buffers.empty()) {
        LOG(ERROR) << "RemoteWriteRequest: empty buffers";
        return false;
    }
    for (const auto& buf : request.src_buffers) {
        if (buf.size == 0 || buf.addr == 0) {
            LOG(ERROR) << "RemoteWriteRequest: invalid buffer (zero size or "
                          "null address)";
            return false;
        }
    }
    return true;
}

}  // anonymous namespace

ClientRpcService::ClientRpcService(DataManager& data_manager,
                                   const UUID& client_id,
                                   std::shared_ptr<P2PClientMetric> metrics)
    : data_manager_(data_manager),
      client_id_(client_id),
      metrics_(metrics),
      normal_op_tracker_(
          "new peer operations", [this] { RecordPeerInflight(true); },
          [this] { RecordPeerInflight(false); }),
      finish_op_tracker_(
          "peer lease completion RPCs", [this] { RecordPeerInflight(true); },
          [this] { RecordPeerInflight(false); }) {}

void ClientRpcService::Stop() {
    normal_op_tracker_.Close();
    normal_op_tracker_.Wait();
    // Forward transfers outlive PreWrite/PinKey handlers. Keep their tokens
    // and buffers until completion or lease expiry, with the scanner running.
    data_manager_.WaitForLeaseDrain();
    finish_op_tracker_.Close();
    finish_op_tracker_.Wait();
    ready_.store(false, std::memory_order_release);
}

void ClientRpcService::RecordPeerInflight(bool entering) {
    if (!metrics_) return;
    if (entering) {
        metrics_->peer_request_metrics.inflight.inc();
    } else {
        metrics_->peer_request_metrics.inflight.dec();
    }
}

async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
ClientRpcService::ReadRemoteData(const RemoteReadRequest& request) {
    ScopedVLogTimer timer(1, "ClientRpcService::ReadRemoteData");
    timer.LogRequest("key=", request.key,
                     "buffer_count=", request.dest_buffers.size());

    auto inflight_handle = normal_op_tracker_.Enter();
    if (!inflight_handle.is_valid() ||
        !ready_.load(std::memory_order_acquire)) {
        LOG(WARNING) << "Rejecting peer RPC for key=" << request.key
                     << ": client is not ready or is shutting down";
        co_return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    if (metrics_) {
        metrics_->peer_request_metrics.read_remote_data.requests.inc();
    }
    p2p::metric_util::Stopwatch sw;

    if (!IsValidRequest(request)) {
        timer.LogResponse("error_code=", ErrorCode::INVALID_PARAMS);
        if (metrics_) {
            metrics_->peer_request_metrics.read_remote_data.failures.inc();
            metrics_->peer_request_metrics.read_remote_data.latency_failure
                .observe(sw.elapsed_us());
        }
        co_return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    try {
        auto result = co_await data_manager_.ReadRemoteDataAsync(
            request.key, request.dest_buffers);

        if (!result.has_value()) {
            LOG(ERROR) << "ReadRemoteData failed for key: " << request.key
                       << ", error: " << toString(result.error());
            timer.LogResponse("error_code=", result.error());
            if (result.error() == ErrorCode::OBJECT_NOT_FOUND) {
                data_manager_.RectifyReadRoute(request.key);
            }
            if (metrics_) {
                if (result.error() == ErrorCode::OBJECT_NOT_FOUND) {
                    metrics_->peer_request_metrics.read_remote_data.misses
                        .inc();
                } else {
                    metrics_->peer_request_metrics.read_remote_data.failures
                        .inc();
                }
                metrics_->peer_request_metrics.read_remote_data.latency_failure
                    .observe(sw.elapsed_us());
            }
            co_return result;
        }

        if (metrics_) {
            metrics_->peer_request_metrics.read_remote_data.hits.inc();
            metrics_->peer_request_metrics.read_remote_data.latency_success
                .observe(sw.elapsed_us());
        }

        timer.LogResponse("error_code=", ErrorCode::OK);
        co_return result;
    } catch (const std::exception& e) {
        LOG(ERROR) << "ReadRemoteData exception for key=" << request.key
                   << ", what=" << e.what();
        timer.LogResponse("error_code=", ErrorCode::INTERNAL_ERROR);
        if (metrics_) {
            metrics_->peer_request_metrics.read_remote_data.failures.inc();
            metrics_->peer_request_metrics.read_remote_data.latency_failure
                .observe(sw.elapsed_us());
        }
        co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    } catch (...) {
        LOG(ERROR) << "ReadRemoteData unknown exception for key="
                   << request.key;
        timer.LogResponse("error_code=", ErrorCode::INTERNAL_ERROR);
        if (metrics_) {
            metrics_->peer_request_metrics.read_remote_data.failures.inc();
            metrics_->peer_request_metrics.read_remote_data.latency_failure
                .observe(sw.elapsed_us());
        }
        co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
}

async_simple::coro::Lazy<tl::expected<UUID, ErrorCode>>
ClientRpcService::WriteRemoteData(const RemoteWriteRequest& request) {
    ScopedVLogTimer timer(1, "ClientRpcService::WriteRemoteData");
    timer.LogRequest("key=", request.key,
                     "buffer_count=", request.src_buffers.size());

    auto inflight_handle = normal_op_tracker_.Enter();
    if (!inflight_handle.is_valid() ||
        !ready_.load(std::memory_order_acquire)) {
        LOG(WARNING) << "Rejecting peer RPC for key=" << request.key
                     << ": client is not ready or is shutting down";
        co_return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    if (metrics_) {
        metrics_->peer_request_metrics.write_remote_data.requests.inc();
    }
    p2p::metric_util::Stopwatch sw;

    if (!IsValidRequest(request)) {
        timer.LogResponse("error_code=", ErrorCode::INVALID_PARAMS);
        if (metrics_) {
            metrics_->peer_request_metrics.write_remote_data.failures.inc();
            metrics_->peer_request_metrics.write_remote_data.latency_failure
                .observe(sw.elapsed_us());
        }
        co_return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    try {
        auto result = co_await data_manager_.WriteRemoteDataAsync(
            request.key, request.src_buffers, request.target_tier_id);

        if (!result.has_value()) {
            LOG(ERROR) << "WriteRemoteData failed for key: " << request.key
                       << ", error: " << toString(result.error());
            timer.LogResponse("error_code=", result.error());
            if (metrics_) {
                metrics_->peer_request_metrics.write_remote_data.failures.inc();
                metrics_->peer_request_metrics.write_remote_data.latency_failure
                    .observe(sw.elapsed_us());
            }
            co_return result;
        }

        if (metrics_) {
            metrics_->peer_request_metrics.write_remote_data.latency_success
                .observe(sw.elapsed_us());
        }

        timer.LogResponse("error_code=", ErrorCode::OK);
        co_return result;
    } catch (const std::exception& e) {
        LOG(ERROR) << "WriteRemoteData exception for key=" << request.key
                   << ", what=" << e.what();
        timer.LogResponse("error_code=", ErrorCode::INTERNAL_ERROR);
        if (metrics_) {
            metrics_->peer_request_metrics.write_remote_data.failures.inc();
            metrics_->peer_request_metrics.write_remote_data.latency_failure
                .observe(sw.elapsed_us());
        }
        co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    } catch (...) {
        LOG(ERROR) << "WriteRemoteData unknown exception for key="
                   << request.key;
        timer.LogResponse("error_code=", ErrorCode::INTERNAL_ERROR);
        if (metrics_) {
            metrics_->peer_request_metrics.write_remote_data.failures.inc();
            metrics_->peer_request_metrics.write_remote_data.latency_failure
                .observe(sw.elapsed_us());
        }
        co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
}

tl::expected<PreWriteResponse, ErrorCode> ClientRpcService::PreWrite(
    const PreWriteRequest& request) {
    ScopedVLogTimer timer(1, "ClientRpcService::PreWrite");
    timer.LogRequest("key=", request.key, "size_bytes=", request.size_bytes);

    auto inflight_handle = normal_op_tracker_.Enter();
    if (!inflight_handle.is_valid() ||
        !ready_.load(std::memory_order_acquire)) {
        LOG(WARNING) << "Rejecting peer RPC for key=" << request.key
                     << ": client is not ready or is shutting down";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    if (metrics_) {
        metrics_->peer_request_metrics.prewrite.requests.inc();
    }
    p2p::metric_util::Stopwatch sw;

    if (request.key.empty() || request.size_bytes == 0) {
        LOG(ERROR) << "PreWriteRequest: invalid key or size";
        timer.LogResponse("error_code=", ErrorCode::INVALID_PARAMS);
        if (metrics_) {
            metrics_->peer_request_metrics.prewrite.failures.inc();
            metrics_->peer_request_metrics.prewrite.latency_failure.observe(
                sw.elapsed_us());
        }
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto result = data_manager_.PreWrite(request.key, request.size_bytes,
                                         request.target_tier_id);
    if (!result) {
        LOG(ERROR) << "PreWrite failed for key: " << request.key
                   << ", error: " << toString(result.error());
        timer.LogResponse("error_code=", result.error());
        if (metrics_) {
            metrics_->peer_request_metrics.prewrite.failures.inc();
            metrics_->peer_request_metrics.prewrite.latency_failure.observe(
                sw.elapsed_us());
        }
        return tl::make_unexpected(result.error());
    }

    if (metrics_) {
        metrics_->peer_request_metrics.prewrite.latency_success.observe(
            sw.elapsed_us());
    }

    timer.LogResponse("error_code=", ErrorCode::OK);
    return std::move(*result);
}

tl::expected<void, ErrorCode> ClientRpcService::WriteCommit(
    const WriteCommitRequest& request) {
    ScopedVLogTimer timer(1, "ClientRpcService::WriteCommit");
    timer.LogRequest("key=", request.key);

    auto inflight_handle = finish_op_tracker_.Enter();
    if (!inflight_handle.is_valid() ||
        !ready_.load(std::memory_order_acquire)) {
        LOG(WARNING) << "Rejecting peer RPC for key=" << request.key
                     << ": client is not ready or is shutting down";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    if (metrics_) {
        metrics_->peer_request_metrics.write_commit.requests.inc();
    }
    p2p::metric_util::Stopwatch sw;

    if (request.key.empty() || IsZeroUUID(request.write_operation_id)) {
        LOG(ERROR) << "WriteCommitRequest: invalid key or token";
        timer.LogResponse("error_code=", ErrorCode::INVALID_PARAMS);
        if (metrics_) {
            metrics_->peer_request_metrics.write_commit.failures.inc();
            metrics_->peer_request_metrics.write_commit.latency_failure.observe(
                sw.elapsed_us());
        }
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto result =
        data_manager_.WriteCommit(request.key, request.write_operation_id);
    if (!result) {
        LOG(ERROR) << "WriteCommit failed for key: " << request.key
                   << ", error: " << toString(result.error());
        timer.LogResponse("error_code=", result.error());
        if (metrics_) {
            metrics_->peer_request_metrics.write_commit.failures.inc();
            metrics_->peer_request_metrics.write_commit.latency_failure.observe(
                sw.elapsed_us());
        }
        return result;
    }

    if (metrics_) {
        metrics_->peer_request_metrics.write_commit.latency_success.observe(
            sw.elapsed_us());
    }

    timer.LogResponse("error_code=", ErrorCode::OK);
    return {};
}

tl::expected<void, ErrorCode> ClientRpcService::WriteRevoke(
    const WriteRevokeRequest& request) {
    ScopedVLogTimer timer(1, "ClientRpcService::WriteRevoke");
    timer.LogRequest("key=", request.key);

    auto inflight_handle = finish_op_tracker_.Enter();
    if (!inflight_handle.is_valid() ||
        !ready_.load(std::memory_order_acquire)) {
        LOG(WARNING) << "Rejecting peer RPC for key=" << request.key
                     << ": client is not ready or is shutting down";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    if (metrics_) {
        metrics_->peer_request_metrics.write_revoke.requests.inc();
    }
    p2p::metric_util::Stopwatch sw;

    if (request.key.empty() || IsZeroUUID(request.write_operation_id)) {
        LOG(ERROR) << "WriteRevokeRequest: invalid key or token";
        timer.LogResponse("error_code=", ErrorCode::INVALID_PARAMS);
        if (metrics_) {
            metrics_->peer_request_metrics.write_revoke.failures.inc();
            metrics_->peer_request_metrics.write_revoke.latency_failure.observe(
                sw.elapsed_us());
        }
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto result =
        data_manager_.WriteRevoke(request.key, request.write_operation_id);
    if (!result) {
        LOG(ERROR) << "WriteRevoke failed for key: " << request.key
                   << ", error: " << toString(result.error());
        timer.LogResponse("error_code=", result.error());
        if (metrics_) {
            metrics_->peer_request_metrics.write_revoke.failures.inc();
            metrics_->peer_request_metrics.write_revoke.latency_failure.observe(
                sw.elapsed_us());
        }
        return result;
    }

    if (metrics_) {
        metrics_->peer_request_metrics.write_revoke.latency_success.observe(
            sw.elapsed_us());
    }

    timer.LogResponse("error_code=", ErrorCode::OK);
    return {};
}

tl::expected<PinKeyResponse, ErrorCode> ClientRpcService::PinKey(
    const PinKeyRequest& request) {
    ScopedVLogTimer timer(1, "ClientRpcService::PinKey");
    timer.LogRequest("key=", request.key);

    auto inflight_handle = normal_op_tracker_.Enter();
    if (!inflight_handle.is_valid() ||
        !ready_.load(std::memory_order_acquire)) {
        LOG(WARNING) << "Rejecting peer RPC for key=" << request.key
                     << ": client is not ready or is shutting down";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    if (metrics_) {
        metrics_->peer_request_metrics.pin_key.requests.inc();
    }
    p2p::metric_util::Stopwatch sw;

    if (request.key.empty()) {
        LOG(ERROR) << "PinKeyRequest: empty key";
        timer.LogResponse("error_code=", ErrorCode::INVALID_PARAMS);
        if (metrics_) {
            metrics_->peer_request_metrics.pin_key.failures.inc();
            metrics_->peer_request_metrics.pin_key.latency_failure.observe(
                sw.elapsed_us());
        }
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto result = data_manager_.PinKey(request.key, request.target_tier_id);
    if (!result) {
        LOG(ERROR) << "PinKey failed for key: " << request.key
                   << ", error: " << toString(result.error());
        timer.LogResponse("error_code=", result.error());
        if (metrics_) {
            if (result.error() == ErrorCode::OBJECT_NOT_FOUND) {
                metrics_->peer_request_metrics.pin_key.misses.inc();
            } else {
                metrics_->peer_request_metrics.pin_key.failures.inc();
            }
            metrics_->peer_request_metrics.pin_key.latency_failure.observe(
                sw.elapsed_us());
        }
        return tl::make_unexpected(result.error());
    }

    if (metrics_) {
        metrics_->peer_request_metrics.pin_key.hits.inc();
        metrics_->peer_request_metrics.pin_key.latency_success.observe(
            sw.elapsed_us());
    }

    timer.LogResponse("error_code=", ErrorCode::OK);
    return std::move(*result);
}

tl::expected<void, ErrorCode> ClientRpcService::UnPinKey(
    const UnPinKeyRequest& request) {
    ScopedVLogTimer timer(1, "ClientRpcService::UnPinKey");
    timer.LogRequest("key=", request.key);

    auto inflight_handle = finish_op_tracker_.Enter();
    if (!inflight_handle.is_valid() ||
        !ready_.load(std::memory_order_acquire)) {
        LOG(WARNING) << "Rejecting peer RPC for key=" << request.key
                     << ": client is not ready or is shutting down";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    if (metrics_) {
        metrics_->peer_request_metrics.unpin_key.requests.inc();
    }
    p2p::metric_util::Stopwatch sw;

    if (request.key.empty() || IsZeroUUID(request.read_operation_id)) {
        LOG(ERROR) << "UnPinKeyRequest: invalid key or token";
        timer.LogResponse("error_code=", ErrorCode::INVALID_PARAMS);
        if (metrics_) {
            metrics_->peer_request_metrics.unpin_key.failures.inc();
            metrics_->peer_request_metrics.unpin_key.latency_failure.observe(
                sw.elapsed_us());
        }
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto result =
        data_manager_.UnPinKey(request.key, request.read_operation_id);
    if (!result) {
        LOG(ERROR) << "UnPinKey failed for key: " << request.key
                   << ", error: " << toString(result.error());
        timer.LogResponse("error_code=", result.error());
        if (metrics_) {
            metrics_->peer_request_metrics.unpin_key.failures.inc();
            metrics_->peer_request_metrics.unpin_key.latency_failure.observe(
                sw.elapsed_us());
        }
        return result;
    }

    if (metrics_) {
        metrics_->peer_request_metrics.unpin_key.latency_success.observe(
            sw.elapsed_us());
    }

    timer.LogResponse("error_code=", ErrorCode::OK);
    return {};
}

async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
ClientRpcService::RemoveRemoteData(const RemoteRemoveRequest& request) {
    auto inflight_handle = normal_op_tracker_.Enter();
    if (!inflight_handle.is_valid() ||
        !ready_.load(std::memory_order_acquire)) {
        LOG(ERROR) << "RemoveRemoteData: client is not ready or is stopping";
        co_return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (request.client_id != client_id_) {
        LOG(ERROR) << "RemoveRemoteData: client identity mismatch, expected="
                   << request.client_id << ", actual=" << client_id_;
        co_return tl::make_unexpected(ErrorCode::CLIENT_NOT_FOUND);
    }
    if (request.key.empty()) {
        LOG(ERROR) << "RemoveRemoteData: empty key";
        co_return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    try {
        // Delete may wait for metadata queue space. Keep the request guard
        // across the handoff and do this work on the business executor.
        co_await async_simple::coro::dispatch(data_manager_.GetCoroExecutor());
        auto result = data_manager_.Delete(request.key);
        if (!result && result.error() == ErrorCode::OBJECT_NOT_FOUND) {
            data_manager_.RectifyReadRoute(request.key);
            co_return tl::expected<void, ErrorCode>{};
        }
        if (!result) {
            LOG(ERROR) << "RemoveRemoteData failed, key=" << request.key
                       << ", error=" << result.error();
        }
        co_return result;
    } catch (const std::exception& e) {
        LOG(ERROR) << "RemoveRemoteData exception, key=" << request.key
                   << ", what=" << e.what();
    } catch (...) {
        LOG(ERROR) << "RemoveRemoteData unknown exception, key=" << request.key;
    }
    co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
}

async_simple::coro::Lazy<tl::expected<long, ErrorCode>>
ClientRpcService::RemoveAllRemoteData(const RemoteRemoveAllRequest& request) {
    auto inflight_handle = normal_op_tracker_.Enter();
    if (!inflight_handle.is_valid() ||
        !ready_.load(std::memory_order_acquire)) {
        LOG(ERROR) << "RemoveAllRemoteData: client is not ready or is stopping";
        co_return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (request.client_id != client_id_) {
        LOG(ERROR) << "RemoveAllRemoteData: client identity mismatch, expected="
                   << request.client_id << ", actual=" << client_id_;
        co_return tl::make_unexpected(ErrorCode::CLIENT_NOT_FOUND);
    }

    try {
        co_await async_simple::coro::dispatch(data_manager_.GetCoroExecutor());
        auto result = data_manager_.RemoveAll();
        if (!result) {
            LOG(ERROR) << "RemoveAllRemoteData failed, error="
                       << result.error();
        }
        co_return result;
    } catch (const std::exception& e) {
        LOG(ERROR) << "RemoveAllRemoteData exception: " << e.what();
    } catch (...) {
        LOG(ERROR) << "RemoveAllRemoteData unknown exception";
    }
    co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
}

async_simple::coro::Lazy<tl::expected<long, ErrorCode>>
ClientRpcService::RemoveByRegexRemoteData(
    const RemoteRemoveByRegexRequest& request) {
    auto inflight_handle = normal_op_tracker_.Enter();
    if (!inflight_handle.is_valid() ||
        !ready_.load(std::memory_order_acquire)) {
        LOG(ERROR) << "RemoveByRegexRemoteData: client not ready or stopping";
        co_return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (request.client_id != client_id_) {
        LOG(ERROR) << "RemoveByRegexRemoteData: client mismatch, expected="
                   << request.client_id << ", actual=" << client_id_;
        co_return tl::make_unexpected(ErrorCode::CLIENT_NOT_FOUND);
    }

    try {
        co_await async_simple::coro::dispatch(data_manager_.GetCoroExecutor());
        const std::regex regex(request.pattern.begin(), request.pattern.end(),
                               std::regex::ECMAScript);
        auto result = data_manager_.RemoveByRegex(regex);
        if (!result) {
            LOG(ERROR) << "RemoveByRegexRemoteData failed, error="
                       << result.error();
        }
        co_return result;
    } catch (const std::regex_error& e) {
        LOG(ERROR) << "RemoveByRegexRemoteData: regex error: " << e.what();
        co_return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    } catch (const std::exception& e) {
        LOG(ERROR) << "RemoveByRegexRemoteData exception: " << e.what();
    } catch (...) {
        LOG(ERROR) << "RemoveByRegexRemoteData unknown exception";
    }
    co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
}

void RegisterClientRpcService(coro_rpc::coro_rpc_server& server,
                              ClientRpcService& service) {
    server.register_handler<&ClientRpcService::ReadRemoteData>(&service);
    server.register_handler<&ClientRpcService::WriteRemoteData>(&service);
    server.register_handler<&ClientRpcService::RemoveRemoteData>(&service);
    server.register_handler<&ClientRpcService::RemoveAllRemoteData>(&service);
    server.register_handler<&ClientRpcService::RemoveByRegexRemoteData>(
        &service);
    server.register_handler<&ClientRpcService::PreWrite>(&service);
    server.register_handler<&ClientRpcService::WriteCommit>(&service);
    server.register_handler<&ClientRpcService::WriteRevoke>(&service);
    server.register_handler<&ClientRpcService::PinKey>(&service);
    server.register_handler<&ClientRpcService::UnPinKey>(&service);
}

}  // namespace mooncake
