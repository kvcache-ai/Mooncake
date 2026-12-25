#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <optional>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include <asio/thread_pool.hpp>
#include <async_simple/coro/Lazy.h>
#include <ylt/coro_io/coro_io.hpp>
#include <ylt/coro_rpc/coro_rpc_server.hpp>
#include <ylt/util/type_traits.h>
#include <ylt/util/utils.hpp>

#include "ha/leadership/leadership_lease.h"

namespace mooncake {

namespace rpc_worker_pool_detail {

inline constexpr std::string_view kLeaseExpiredError =
    "leadership lease expired";

// ylt reports the parameters of a function that takes none as void.
template <auto Method>
using HandlerParams = std::conditional_t<
    std::is_void_v<::util::function_parameters_t<decltype(Method)>>,
    std::tuple<>, ::util::function_parameters_t<decltype(Method)>>;

// A coroutine handler that runs Method on the pool's worker threads. Its
// parameters are the decayed parameters of Method, which is what coro_rpc
// deserializes the request into, so the coroutine frame owns them.
template <auto Method, typename Service,
          typename Params = HandlerParams<Method>>
class PooledHandler;

template <auto Method, typename Service, typename... Params>
class PooledHandler<Method, Service, std::tuple<Params...>> {
    using Result = ::util::function_return_type_t<decltype(Method)>;

   public:
    PooledHandler(Service& service, asio::thread_pool::executor_type executor)
        : service_(service), executor_(executor) {}

    async_simple::coro::Lazy<Result> Handle(Params... params) {
        auto result = co_await coro_io::post(
            [&]() -> Result {
                return (service_.*Method)(std::move(params)...);
            },
            executor_);
        co_return std::move(result).value();
    }

   private:
    Service& service_;
    asio::thread_pool::executor_type executor_;
};

// Leased handlers stay under coro_rpc::router so reply serialization errors,
// rpc_error, and processing counts match router semantics with one response.
template <auto Method, typename Service,
          typename Params = HandlerParams<Method>>
class FencedPooledHandler;

template <auto Method, typename Service, typename... Params>
class FencedPooledHandler<Method, Service, std::tuple<Params...>> {
    using Result = ::util::function_return_type_t<decltype(Method)>;
    using StoredResult =
        std::conditional_t<std::is_void_v<Result>, char, std::optional<Result>>;

   public:
    FencedPooledHandler(Service& service,
                        asio::thread_pool::executor_type executor,
                        std::shared_ptr<const ha::LeadershipLease> lease)
        : service_(service), executor_(executor), lease_(std::move(lease)) {}

    async_simple::coro::Lazy<Result> Handle(Params... params) {
        if (!lease_->Valid()) {
            throw coro_rpc::rpc_error{coro_rpc::errc::operation_canceled,
                                      kLeaseExpiredError};
        }
        std::exception_ptr thrown;
        StoredResult out{};
        bool fenced = false;
        // Catch everything inside the noexcept worker lambda so no exception
        // can escape into asio::thread_pool; rethrow on the coroutine frame.
        co_await coro_io::post(
            [&]() noexcept {
                if (!lease_->Valid()) {
                    fenced = true;
                    return;
                }
                try {
                    if constexpr (std::is_void_v<Result>) {
                        (service_.*Method)(std::move(params)...);
                    } else {
                        out.emplace((service_.*Method)(std::move(params)...));
                    }
                } catch (...) {
                    thrown = std::current_exception();
                }
            },
            executor_);
        if (fenced || !lease_->Valid()) {
            throw coro_rpc::rpc_error{coro_rpc::errc::operation_canceled,
                                      kLeaseExpiredError};
        }
        if (thrown) {
            std::rethrow_exception(thrown);
        }
        if constexpr (std::is_void_v<Result>) {
            co_return;
        } else {
            co_return std::move(*out);
        }
    }

   private:
    Service& service_;
    asio::thread_pool::executor_type executor_;
    std::shared_ptr<const ha::LeadershipLease> lease_;
};

template <auto Method, typename Service,
          typename Params = HandlerParams<Method>>
class FencedInlineHandler;

template <auto Method, typename Service, typename... Params>
class FencedInlineHandler<Method, Service, std::tuple<Params...>> {
    using Result = ::util::function_return_type_t<decltype(Method)>;

   public:
    FencedInlineHandler(Service& service,
                        std::shared_ptr<const ha::LeadershipLease> lease)
        : service_(service), lease_(std::move(lease)) {}

    Result Handle(Params... params) {
        if (!lease_->Valid()) {
            throw coro_rpc::rpc_error{coro_rpc::errc::operation_canceled,
                                      kLeaseExpiredError};
        }
        if constexpr (std::is_void_v<Result>) {
            (service_.*Method)(std::move(params)...);
            if (!lease_->Valid()) {
                throw coro_rpc::rpc_error{coro_rpc::errc::operation_canceled,
                                          kLeaseExpiredError};
            }
        } else {
            auto result = (service_.*Method)(std::move(params)...);
            if (!lease_->Valid()) {
                throw coro_rpc::rpc_error{coro_rpc::errc::operation_canceled,
                                          kLeaseExpiredError};
            }
            return result;
        }
    }

   private:
    Service& service_;
    std::shared_ptr<const ha::LeadershipLease> lease_;
};

}  // namespace rpc_worker_pool_detail

// Runs RPC handlers on worker threads, apart from the server's io threads.
// coro_rpc binds every connection to one io thread and runs a plain handler
// inline on it, so a slow handler stops that thread from reading any other
// connection bound to it -- the Ping of a healthy client included. A handler
// registered here only queues the call on a worker thread, and the io thread
// goes back to reading.
class RpcWorkerPool {
   public:
    // asio starts no threads for a count of 0, which would leave every
    // pooled call queued forever, so at least one worker is started.
    explicit RpcWorkerPool(
        size_t thread_count,
        std::shared_ptr<const ha::LeadershipLease> leadership_lease = nullptr)
        : threads_(std::max<size_t>(thread_count, 1)),
          leadership_lease_(std::move(leadership_lease)) {}
    // Waits for the calls already queued. Destroy it after the server has
    // stopped and before the service the handlers call into.
    ~RpcWorkerPool() { threads_.join(); }

    RpcWorkerPool(const RpcWorkerPool&) = delete;
    RpcWorkerPool& operator=(const RpcWorkerPool&) = delete;

    // Registers Method under route_key (defaults to the route key coro_rpc
    // derives from Method's name; pass an explicit contract route key to bind
    // an adapter method without changing wire IDs).
    template <auto Method, typename Service>
    void Register(coro_rpc::coro_rpc_server& server, Service& service,
                  uint32_t route_key = coro_rpc::func_id<Method>()) {
        if (!leadership_lease_) {
            AddHandler<rpc_worker_pool_detail::PooledHandler<Method, Service>>(
                server, route_key, service, threads_.get_executor());
            return;
        }
        AddHandler<
            rpc_worker_pool_detail::FencedPooledHandler<Method, Service>>(
            server, route_key, service, threads_.get_executor(),
            leadership_lease_);
    }

    // Registers Method inline on the IO thread, wrapping it with the
    // leadership lease gate when this pool carries one.
    template <auto Method, typename Service>
    void RegisterInline(coro_rpc::coro_rpc_server& server, Service& service,
                        uint32_t route_key = coro_rpc::func_id<Method>()) {
        if (!leadership_lease_) {
            server.register_handler<Method>(&service, route_key);
            return;
        }
        AddHandler<
            rpc_worker_pool_detail::FencedInlineHandler<Method, Service>>(
            server, route_key, service, leadership_lease_);
    }

   private:
    template <typename Handler, typename... Args>
    void AddHandler(coro_rpc::coro_rpc_server& server, uint32_t route_key,
                    Args&&... args) {
        auto handler = std::make_shared<Handler>(std::forward<Args>(args)...);
        server.register_handler<&Handler::Handle>(handler.get(), route_key);
        handlers_.push_back(std::move(handler));
    }

    asio::thread_pool threads_;
    std::shared_ptr<const ha::LeadershipLease> leadership_lease_;
    std::vector<std::shared_ptr<void>> handlers_;
};

}  // namespace mooncake
