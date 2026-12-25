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
          "new peer operations", [this] { record_peer_inflight_(true); },
          [this] { record_peer_inflight_(false); }),
      finish_op_tracker_(
          "peer lease completion RPCs", [this] { record_peer_inflight_(true); },
          [this] { record_peer_inflight_(false); }) {}

void ClientRpcService::stop() {
    normal_op_tracker_.close();
    normal_op_tracker_.wait();
    // Forward transfers outlive PreWrite/PinKey handlers. Keep their tokens
    // and buffers until completion or lease expiry, with the scanner running.
    data_manager_.wait_for_lease_drain();
    finish_op_tracker_.close();
    finish_op_tracker_.wait();
    ready_.store(false, std::memory_order_release);
}

void ClientRpcService::record_peer_inflight_(bool entering) {
    if (!metrics_) return;
    if (entering) {
        metrics_->peer_request_metrics.inflight.inc();
    } else {
        metrics_->peer_request_metrics.inflight.dec();
    }
}

async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
ClientRpcService::read_remote_data(const RemoteReadRequest& request) {
    ScopedVLogTimer timer(1, "ClientRpcService::ReadRemoteData");
    timer.log_request("key=", request.key,
                      "buffer_count=", request.dest_buffers.size());

    auto inflight_handle = normal_op_tracker_.enter();
    if (!inflight_handle.is_valid() ||
        !ready_.load(std::memory_order_acquire)) {
        LOG(WARNING) << "Rejecting peer RPC for key=" << request.key
                     << ": client is not ready or is shutting down";
        co_return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    if (metrics_) {
        metrics_->peer_request_metrics.read_remote_data.requests.inc();
    }
    metric_util::Stopwatch sw;

    if (!IsValidRequest(request)) {
        timer.log_response("error_code=", ErrorCode::INVALID_PARAMS);
        if (metrics_) {
            metrics_->peer_request_metrics.read_remote_data.failures.inc();
            metrics_->peer_request_metrics.read_remote_data.latency_failure
                .observe(sw.elapsed_us());
        }
        co_return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    try {
        auto result = co_await data_manager_.read_remote_data_async(
            request.key, request.dest_buffers);

        if (!result.has_value()) {
            timer.log_response("error_code=", result.error());
            if (result.error() == ErrorCode::OBJECT_NOT_FOUND) {
                LOG_EVERY_N(WARNING, 100)
                    << "ReadRemoteData: routed object missing on peer, key="
                    << request.key << ", error=" << result.error();
                data_manager_.rectify_read_route(request.key);
            } else {
                LOG(ERROR) << "ReadRemoteData failed for key: " << request.key
                           << ", error: " << ToString(result.error());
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

        timer.log_response("error_code=", ErrorCode::OK);
        co_return result;
    } catch (const std::exception& e) {
        LOG_EVERY_N(ERROR, 100)
            << "ReadRemoteData exception for key=" << request.key
            << ", what=" << e.what() << ", error=" << ErrorCode::INTERNAL_ERROR;
        timer.log_response("error_code=", ErrorCode::INTERNAL_ERROR);
        if (metrics_) {
            metrics_->peer_request_metrics.read_remote_data.failures.inc();
            metrics_->peer_request_metrics.read_remote_data.latency_failure
                .observe(sw.elapsed_us());
        }
        co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    } catch (...) {
        LOG_EVERY_N(ERROR, 100)
            << "ReadRemoteData unknown exception for key=" << request.key
            << ", error=" << ErrorCode::INTERNAL_ERROR;
        timer.log_response("error_code=", ErrorCode::INTERNAL_ERROR);
        if (metrics_) {
            metrics_->peer_request_metrics.read_remote_data.failures.inc();
            metrics_->peer_request_metrics.read_remote_data.latency_failure
                .observe(sw.elapsed_us());
        }
        co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
}

async_simple::coro::Lazy<tl::expected<UUID, ErrorCode>>
ClientRpcService::write_remote_data(const RemoteWriteRequest& request) {
    ScopedVLogTimer timer(1, "ClientRpcService::WriteRemoteData");
    timer.log_request("key=", request.key,
                      "buffer_count=", request.src_buffers.size());

    auto inflight_handle = normal_op_tracker_.enter();
    if (!inflight_handle.is_valid() ||
        !ready_.load(std::memory_order_acquire)) {
        LOG(WARNING) << "Rejecting peer RPC for key=" << request.key
                     << ": client is not ready or is shutting down";
        co_return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    if (metrics_) {
        metrics_->peer_request_metrics.write_remote_data.requests.inc();
    }
    metric_util::Stopwatch sw;

    if (!IsValidRequest(request)) {
        timer.log_response("error_code=", ErrorCode::INVALID_PARAMS);
        if (metrics_) {
            metrics_->peer_request_metrics.write_remote_data.failures.inc();
            metrics_->peer_request_metrics.write_remote_data.latency_failure
                .observe(sw.elapsed_us());
        }
        co_return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    try {
        auto result = co_await data_manager_.write_remote_data_async(
            request.key, request.src_buffers, request.target_tier_id);

        if (!result.has_value()) {
            LOG(ERROR) << "WriteRemoteData failed for key: " << request.key
                       << ", error: " << ToString(result.error());
            timer.log_response("error_code=", result.error());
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

        timer.log_response("error_code=", ErrorCode::OK);
        co_return result;
    } catch (const std::exception& e) {
        LOG_EVERY_N(ERROR, 100)
            << "WriteRemoteData exception for key=" << request.key
            << ", what=" << e.what() << ", error=" << ErrorCode::INTERNAL_ERROR;
        timer.log_response("error_code=", ErrorCode::INTERNAL_ERROR);
        if (metrics_) {
            metrics_->peer_request_metrics.write_remote_data.failures.inc();
            metrics_->peer_request_metrics.write_remote_data.latency_failure
                .observe(sw.elapsed_us());
        }
        co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    } catch (...) {
        LOG_EVERY_N(ERROR, 100)
            << "WriteRemoteData unknown exception for key=" << request.key
            << ", error=" << ErrorCode::INTERNAL_ERROR;
        timer.log_response("error_code=", ErrorCode::INTERNAL_ERROR);
        if (metrics_) {
            metrics_->peer_request_metrics.write_remote_data.failures.inc();
            metrics_->peer_request_metrics.write_remote_data.latency_failure
                .observe(sw.elapsed_us());
        }
        co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
}

tl::expected<PreWriteResponse, ErrorCode> ClientRpcService::pre_write(
    const PreWriteRequest& request) {
    ScopedVLogTimer timer(1, "ClientRpcService::PreWrite");
    timer.log_request("key=", request.key, "size_bytes=", request.size_bytes);

    auto inflight_handle = normal_op_tracker_.enter();
    if (!inflight_handle.is_valid() ||
        !ready_.load(std::memory_order_acquire)) {
        LOG(WARNING) << "Rejecting peer RPC for key=" << request.key
                     << ": client is not ready or is shutting down";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    if (metrics_) {
        metrics_->peer_request_metrics.prewrite.requests.inc();
    }
    metric_util::Stopwatch sw;

    if (request.key.empty() || request.size_bytes == 0) {
        LOG(ERROR) << "PreWriteRequest: invalid key or size";
        timer.log_response("error_code=", ErrorCode::INVALID_PARAMS);
        if (metrics_) {
            metrics_->peer_request_metrics.prewrite.failures.inc();
            metrics_->peer_request_metrics.prewrite.latency_failure.observe(
                sw.elapsed_us());
        }
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto result = data_manager_.pre_write(request.key, request.size_bytes,
                                          request.target_tier_id);
    if (!result) {
        LOG(ERROR) << "PreWrite failed for key: " << request.key
                   << ", error: " << ToString(result.error());
        timer.log_response("error_code=", result.error());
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

    timer.log_response("error_code=", ErrorCode::OK);
    return std::move(*result);
}

tl::expected<void, ErrorCode> ClientRpcService::write_commit(
    const WriteCommitRequest& request) {
    ScopedVLogTimer timer(1, "ClientRpcService::WriteCommit");
    timer.log_request("key=", request.key);

    auto inflight_handle = finish_op_tracker_.enter();
    if (!inflight_handle.is_valid() ||
        !ready_.load(std::memory_order_acquire)) {
        LOG(WARNING) << "Rejecting peer RPC for key=" << request.key
                     << ": client is not ready or is shutting down";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    if (metrics_) {
        metrics_->peer_request_metrics.write_commit.requests.inc();
    }
    metric_util::Stopwatch sw;

    if (request.key.empty() || IsZeroUUID(request.write_operation_id)) {
        LOG(ERROR) << "WriteCommitRequest: invalid key or token";
        timer.log_response("error_code=", ErrorCode::INVALID_PARAMS);
        if (metrics_) {
            metrics_->peer_request_metrics.write_commit.failures.inc();
            metrics_->peer_request_metrics.write_commit.latency_failure.observe(
                sw.elapsed_us());
        }
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto result =
        data_manager_.write_commit(request.key, request.write_operation_id);
    if (!result) {
        LOG(ERROR) << "WriteCommit failed for key: " << request.key
                   << ", error: " << ToString(result.error());
        timer.log_response("error_code=", result.error());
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

    timer.log_response("error_code=", ErrorCode::OK);
    return {};
}

tl::expected<void, ErrorCode> ClientRpcService::write_revoke(
    const WriteRevokeRequest& request) {
    ScopedVLogTimer timer(1, "ClientRpcService::WriteRevoke");
    timer.log_request("key=", request.key);

    auto inflight_handle = finish_op_tracker_.enter();
    if (!inflight_handle.is_valid() ||
        !ready_.load(std::memory_order_acquire)) {
        LOG(WARNING) << "Rejecting peer RPC for key=" << request.key
                     << ": client is not ready or is shutting down";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    if (metrics_) {
        metrics_->peer_request_metrics.write_revoke.requests.inc();
    }
    metric_util::Stopwatch sw;

    if (request.key.empty() || IsZeroUUID(request.write_operation_id)) {
        LOG(ERROR) << "WriteRevokeRequest: invalid key or token";
        timer.log_response("error_code=", ErrorCode::INVALID_PARAMS);
        if (metrics_) {
            metrics_->peer_request_metrics.write_revoke.failures.inc();
            metrics_->peer_request_metrics.write_revoke.latency_failure.observe(
                sw.elapsed_us());
        }
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto result =
        data_manager_.write_revoke(request.key, request.write_operation_id);
    if (!result) {
        LOG(ERROR) << "WriteRevoke failed for key: " << request.key
                   << ", error: " << ToString(result.error());
        timer.log_response("error_code=", result.error());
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

    timer.log_response("error_code=", ErrorCode::OK);
    return {};
}

tl::expected<PinKeyResponse, ErrorCode> ClientRpcService::pin_key(
    const PinKeyRequest& request) {
    ScopedVLogTimer timer(1, "ClientRpcService::PinKey");
    timer.log_request("key=", request.key);

    auto inflight_handle = normal_op_tracker_.enter();
    if (!inflight_handle.is_valid() ||
        !ready_.load(std::memory_order_acquire)) {
        LOG(WARNING) << "Rejecting peer RPC for key=" << request.key
                     << ": client is not ready or is shutting down";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    if (metrics_) {
        metrics_->peer_request_metrics.pin_key.requests.inc();
    }
    metric_util::Stopwatch sw;

    if (request.key.empty()) {
        LOG(ERROR) << "PinKeyRequest: empty key";
        timer.log_response("error_code=", ErrorCode::INVALID_PARAMS);
        if (metrics_) {
            metrics_->peer_request_metrics.pin_key.failures.inc();
            metrics_->peer_request_metrics.pin_key.latency_failure.observe(
                sw.elapsed_us());
        }
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto result = data_manager_.pin_key(request.key, request.target_tier_id);
    if (!result) {
        if (result.error() == ErrorCode::OBJECT_NOT_FOUND) {
            LOG_EVERY_N(WARNING, 100)
                << "PinKey: routed object missing on peer, key=" << request.key
                << ", error=" << result.error();
        } else {
            LOG(ERROR) << "PinKey failed for key: " << request.key
                       << ", error: " << ToString(result.error());
        }
        timer.log_response("error_code=", result.error());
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

    timer.log_response("error_code=", ErrorCode::OK);
    return std::move(*result);
}

tl::expected<void, ErrorCode> ClientRpcService::un_pin_key(
    const UnPinKeyRequest& request) {
    ScopedVLogTimer timer(1, "ClientRpcService::UnPinKey");
    timer.log_request("key=", request.key);

    auto inflight_handle = finish_op_tracker_.enter();
    if (!inflight_handle.is_valid() ||
        !ready_.load(std::memory_order_acquire)) {
        LOG(WARNING) << "Rejecting peer RPC for key=" << request.key
                     << ": client is not ready or is shutting down";
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    if (metrics_) {
        metrics_->peer_request_metrics.unpin_key.requests.inc();
    }
    metric_util::Stopwatch sw;

    if (request.key.empty() || IsZeroUUID(request.read_operation_id)) {
        LOG(ERROR) << "UnPinKeyRequest: invalid key or token";
        timer.log_response("error_code=", ErrorCode::INVALID_PARAMS);
        if (metrics_) {
            metrics_->peer_request_metrics.unpin_key.failures.inc();
            metrics_->peer_request_metrics.unpin_key.latency_failure.observe(
                sw.elapsed_us());
        }
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto result =
        data_manager_.un_pin_key(request.key, request.read_operation_id);
    if (!result) {
        LOG(ERROR) << "UnPinKey failed for key: " << request.key
                   << ", error: " << ToString(result.error());
        timer.log_response("error_code=", result.error());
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

    timer.log_response("error_code=", ErrorCode::OK);
    return {};
}

async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
ClientRpcService::remove_remote_data(const RemoteRemoveRequest& request) {
    auto inflight_handle = normal_op_tracker_.enter();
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
        co_await async_simple::coro::dispatch(
            data_manager_.get_coro_executor());
        auto result = data_manager_.delete_key(request.key);
        if (!result && result.error() == ErrorCode::OBJECT_NOT_FOUND) {
            data_manager_.rectify_read_route(request.key);
            co_return tl::expected<void, ErrorCode>{};
        }
        if (!result) {
            LOG(ERROR) << "RemoveRemoteData failed, key=" << request.key
                       << ", error=" << result.error();
        }
        co_return result;
    } catch (const std::exception& e) {
        LOG_EVERY_N(ERROR, 100)
            << "RemoveRemoteData exception, key=" << request.key
            << ", what=" << e.what() << ", error=" << ErrorCode::INTERNAL_ERROR;
    } catch (...) {
        LOG_EVERY_N(ERROR, 100)
            << "RemoveRemoteData unknown exception, key=" << request.key
            << ", error=" << ErrorCode::INTERNAL_ERROR;
    }
    co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
}

async_simple::coro::Lazy<tl::expected<long, ErrorCode>>
ClientRpcService::remove_all_remote_data(
    const RemoteRemoveAllRequest& request) {
    auto inflight_handle = normal_op_tracker_.enter();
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
        co_await async_simple::coro::dispatch(
            data_manager_.get_coro_executor());
        auto result = data_manager_.remove_all();
        if (!result) {
            LOG(ERROR) << "RemoveAllRemoteData failed, error="
                       << result.error();
        }
        co_return result;
    } catch (const std::exception& e) {
        LOG_EVERY_N(ERROR, 100) << "RemoveAllRemoteData exception: " << e.what()
                                << ", error=" << ErrorCode::INTERNAL_ERROR;
    } catch (...) {
        LOG_EVERY_N(ERROR, 100)
            << "RemoveAllRemoteData unknown exception, error="
            << ErrorCode::INTERNAL_ERROR;
    }
    co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
}

async_simple::coro::Lazy<tl::expected<long, ErrorCode>>
ClientRpcService::remove_by_regex_remote_data(
    const RemoteRemoveByRegexRequest& request) {
    auto inflight_handle = normal_op_tracker_.enter();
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
        co_await async_simple::coro::dispatch(
            data_manager_.get_coro_executor());
        const std::regex regex(request.pattern.begin(), request.pattern.end(),
                               std::regex::ECMAScript);
        auto result = data_manager_.remove_by_regex(regex);
        if (!result) {
            LOG(ERROR) << "RemoveByRegexRemoteData failed, error="
                       << result.error();
        }
        co_return result;
    } catch (const std::regex_error& e) {
        LOG(ERROR) << "RemoveByRegexRemoteData: regex error: " << e.what()
                   << ", error=" << ErrorCode::INVALID_PARAMS;
        co_return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    } catch (const std::exception& e) {
        LOG_EVERY_N(ERROR, 100)
            << "RemoveByRegexRemoteData exception: " << e.what()
            << ", error=" << ErrorCode::INTERNAL_ERROR;
    } catch (...) {
        LOG_EVERY_N(ERROR, 100)
            << "RemoveByRegexRemoteData unknown exception, error="
            << ErrorCode::INTERNAL_ERROR;
    }
    co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
}

void RegisterClientRpcService(coro_rpc::coro_rpc_server& server,
                              ClientRpcService& service) {
    server.register_handler<&ClientRpcService::read_remote_data>(&service);
    server.register_handler<&ClientRpcService::write_remote_data>(&service);
    server.register_handler<&ClientRpcService::remove_remote_data>(&service);
    server.register_handler<&ClientRpcService::remove_all_remote_data>(
        &service);
    server.register_handler<&ClientRpcService::remove_by_regex_remote_data>(
        &service);
    server.register_handler<&ClientRpcService::pre_write>(&service);
    server.register_handler<&ClientRpcService::write_commit>(&service);
    server.register_handler<&ClientRpcService::write_revoke>(&service);
    server.register_handler<&ClientRpcService::pin_key>(&service);
    server.register_handler<&ClientRpcService::un_pin_key>(&service);
}

}  // namespace mooncake
