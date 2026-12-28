#pragma once

#include <ylt/coro_rpc/impl/errno.h>
#include <ylt/struct_json/json_writer.h>

#include <string_view>
#include <type_traits>
#include <ylt/reflection/user_reflect_macro.hpp>
#include <ylt/util/tl/expected.hpp>

#include "types.h"
#include "common/scoped_vlog_timer.h"

namespace mooncake {

/**
 * @brief Map a coro_rpc client error code to a Store ErrorCode.
 *
 * Separates deterministic peer-version mismatches (RPC_NOT_SUPPORTED for an
 * unregistered method, RPC_INCOMPATIBLE for argument/result layout mismatch)
 * and request deadlines (RPC_TIMEOUT) from generic transport failures
 * (RPC_FAIL).
 */
inline constexpr ErrorCode map_coro_rpc_error(
    coro_rpc::err_code code) noexcept {
    switch (code.ec) {
        case coro_rpc::errc::timed_out:
            return ErrorCode::RPC_TIMEOUT;
        case coro_rpc::errc::function_not_registered:
            return ErrorCode::RPC_NOT_SUPPORTED;
        case coro_rpc::errc::invalid_rpc_arguments:
        case coro_rpc::errc::invalid_rpc_result:
            return ErrorCode::RPC_INCOMPATIBLE;
        default:
            return ErrorCode::RPC_FAIL;
    }
}

template <typename T>
struct is_tl_expected : std::false_type {};

template <typename T>
struct is_tl_expected<tl::expected<T, ErrorCode>> : std::true_type {};

template <typename T>
concept TlExpected = is_tl_expected<std::decay_t<T>>::value;

/**
 * @brief A helper function to execute a single RPC call, handling common tasks
 * like logging, metrics, and error handling.
 *
 * @tparam RpcCallable A callable object that executes the RPC and returns a
 * tl::expected.
 * @tparam LogRequestCallable A callable object that logs the request
 * parameters.
 * @param rpc_name The name of the RPC function for logging.
 * @param rpc_call The callable that performs the actual RPC call.
 * @param log_request The callable that logs the request details.
 * @param inc_req_metric A function to increment the request counter metric.
 * @param inc_fail_metric A function to increment the failure counter metric.
 * @return The result of the RPC call, a tl::expected object.
 */
template <typename RpcCallable, typename LogRequestCallable,
          typename IncReqMetric, typename IncFailMetric>
auto execute_rpc(std::string_view rpc_name, RpcCallable&& rpc_call,
                 LogRequestCallable&& log_request,
                 IncReqMetric&& inc_req_metric, IncFailMetric&& inc_fail_metric)
    requires TlExpected<std::invoke_result_t<RpcCallable>>
{
    ScopedVLogTimer timer(1, rpc_name.data());
    log_request(timer);

    inc_req_metric();

    auto result = rpc_call();
    if (!result.has_value()) {
        inc_fail_metric();
    }
    timer.LogResponseExpected(result);

    return result;
}

}  // namespace mooncake
