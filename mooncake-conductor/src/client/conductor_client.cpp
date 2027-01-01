#include "conductor/client/conductor_client.h"

// <csignal> must precede the ylt headers: coro_io.hpp relies on a transitive
// include that disappears under ASIO_SEPARATE_COMPILATION (top-level build).
#include <csignal>

#include <asio/as_tuple.hpp>
#include <asio/bind_executor.hpp>
#include <asio/use_future.hpp>
#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_rpc/impl/coro_rpc_client.hpp>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

#include "conductor/kvevent/conductor_service.h"
#include "integer_parser.h"

namespace mooncake::conductor {

namespace {
bool IsTransportDisconnect(coro_rpc::errc ec) noexcept {
    return ec == coro_rpc::errc::io_error ||
           ec == coro_rpc::errc::not_connected;
}

template <typename LazyType>
auto RunOnClientExecutor(coro_rpc::coro_rpc_client& c, LazyType&& lazy) {
    auto& ex = c.get_executor();
    if (ex.currentThreadInExecutor()) {
        return async_simple::coro::syncAwait(std::forward<LazyType>(lazy));
    }
    return async_simple::coro::syncAwait(std::forward<LazyType>(lazy), &ex);
}

using Tcp = asio::ip::tcp;
using RpcClient = coro_rpc::coro_rpc_client;

ErrorCode TransportError(coro_rpc::errc ec) {
    return ec == coro_rpc::errc::timed_out ? ErrorCode::RPC_TIMEOUT
                                           : ErrorCode::RPC_FAIL;
}

coro_rpc::err_code ResolveHost(RpcClient& client, const std::string& host,
                               const std::string& port,
                               std::chrono::milliseconds& remaining,
                               std::vector<Tcp::endpoint>& endpoints) {
    using namespace std::chrono;
    // Resolve every attempt, including retries. A running getaddrinfo may
    // outlive cancellation, so its completion owns only the result promise.
    const auto start = steady_clock::now();
    Tcp::resolver resolver(client.get_executor().get_asio_executor());
    auto result = resolver.async_resolve(
        host, port,
        asio::bind_executor(resolver.get_executor(),
                            asio::as_tuple(asio::use_future)));
    const auto timeout = remaining;
    constexpr auto slice = milliseconds(20);
    for (;;) {
        if (client.has_closed()) return coro_rpc::errc::not_connected;
        const auto status = result.wait_for(
            timeout.count() < 0 ? slice : std::min(slice, remaining));
        if (timeout.count() >= 0) {
            remaining = timeout - duration_cast<milliseconds>(
                                      steady_clock::now() - start);
            if (remaining.count() <= 0) return coro_rpc::errc::timed_out;
        }
        if (status == std::future_status::ready) break;
    }
    auto [ec, addresses] = result.get();
    if (ec || addresses.empty()) return coro_rpc::errc::not_connected;
    for (const auto& entry : addresses) endpoints.push_back(entry.endpoint());
    return {};
}

coro_rpc::err_code ConnectFresh(RpcClient& client, const std::string& host,
                                const std::string& port,
                                const std::optional<Tcp::endpoint>& literal,
                                std::chrono::milliseconds remaining) {
    std::vector<Tcp::endpoint> endpoints;
    if (literal) {
        endpoints.push_back(*literal);
    } else if (auto ec =
                   ResolveHost(client, host, port, remaining, endpoints)) {
        return ec;
    }

    // YLT clears has_closed on entry and can reopen a closed socket after
    // its own async_resolve. Check and start connect on the close executor
    // with a nonempty endpoint list so there is no suspension between them.
    auto connect = [&]() -> async_simple::coro::Lazy<coro_rpc::err_code> {
        if (client.has_closed()) co_return coro_rpc::errc::not_connected;
        co_return co_await client.connect(host, port, remaining, &endpoints);
    };
    return RunOnClientExecutor(client, connect());
}

// Wait on cv with an overflow-safe timeout budget in milliseconds.
// Negative timeout waits indefinitely until pred() holds.
template <typename Pred>
bool WaitWithTimeoutMs(std::condition_variable& cv,
                       std::unique_lock<std::mutex>& lock, int64_t timeout_ms,
                       Pred pred) {
    if (timeout_ms < 0) {
        cv.wait(lock, pred);
        return true;
    }
    using namespace std::chrono;
    const auto now = steady_clock::now();
    const auto limit = steady_clock::time_point::max() - now;
    const auto budget =
        std::min(milliseconds(timeout_ms), duration_cast<milliseconds>(limit));
    return cv.wait_until(lock, now + budget, pred);
}
}  // namespace

struct ConductorClient::Impl {
    static constexpr size_t kMaxIdleClients = 32;
    static constexpr size_t kMaxActiveClients = 64;

    struct PooledClient {
        std::shared_ptr<RpcClient> client;
        uint64_t epoch = 0;
    };

    std::mutex lifecycle_mu;  // serializes Setup() and Close()
    std::mutex mu;            // guards pool state and active call tracking
    std::condition_variable cv;
    std::vector<PooledClient> idle_clients;
    std::vector<std::shared_ptr<RpcClient>> active_clients;
    // Setup replaces these only after all active calls drain.
    std::string host;
    std::string port;
    std::optional<Tcp::endpoint> literal;
    int64_t connect_timeout_ms = 1000;
    int64_t request_timeout_ms = 3000;
    uint64_t generation = 0;
    uint64_t pool_epoch = 0;
    size_t active_calls = 0;
    size_t waiting_calls = 0;
    bool connected = false;

    Impl() {
        idle_clients.reserve(kMaxIdleClients);
        active_clients.reserve(kMaxActiveClients);
    }

    static void DrainClient(coro_rpc::coro_rpc_client& c) {
        // Run close() on the client's single-threaded I/O executor so it is
        // serialized with socket work and completes before short-lived callers
        // release the client and exit.
        auto executor = c.get_executor().get_asio_executor();
        if (executor.running_in_this_thread()) {
            c.close();
            return;
        }
        async_simple::coro::syncAwait(
            coro_io::post([&c] { c.close(); }, executor));
    }

    static void DrainClientNoexcept(coro_rpc::coro_rpc_client& c) noexcept {
        try {
            DrainClient(c);
        } catch (...) {
        }
    }

    struct Call {
        Impl& pool;
        std::shared_ptr<RpcClient> client;
        uint64_t generation = 0;
        uint64_t epoch = 0;
        bool admitted = false;
        bool borrowed = false;
        bool reusable = false;

        explicit Call(Impl& pool) : pool(pool) {}
        Call(const Call&) = delete;
        ~Call() {
            if (admitted) pool.FinishCall(*this);
        }
    };

    ErrorCode ConnectTracked(Call& call) {
        auto fresh = std::make_shared<RpcClient>();
        {
            std::lock_guard lock(mu);
            if (!connected || generation != call.generation) {
                return ErrorCode::CONDUCTOR_UNAVAILABLE;
            }
            call.epoch = pool_epoch;
            call.client = std::move(fresh);
            active_clients.push_back(call.client);
        }
        auto ec = ConnectFresh(*call.client, host, port, literal,
                               std::chrono::milliseconds(connect_timeout_ms));
        return ec ? TransportError(ec) : ErrorCode::OK;
    }

    ErrorCode Acquire(Call& call) {
        std::vector<PooledClient> stale;
        std::unique_lock lock(mu);
        if (!connected) return ErrorCode::CONDUCTOR_UNAVAILABLE;
        call.generation = generation;
        if (active_calls >= kMaxActiveClients) {
            ++waiting_calls;
            struct WaitGuard {
                size_t& count;
                ~WaitGuard() { --count; }
            } guard{waiting_calls};
            if (!WaitWithTimeoutMs(cv, lock, request_timeout_ms, [&] {
                    return !connected || generation != call.generation ||
                           active_calls < kMaxActiveClients;
                })) {
                return ErrorCode::RPC_TIMEOUT;
            }
            if (!connected || generation != call.generation) {
                return ErrorCode::CONDUCTOR_UNAVAILABLE;
            }
        }

        ++active_calls;
        call.admitted = true;
        while (!idle_clients.empty()) {
            auto entry = std::move(idle_clients.back());
            idle_clients.pop_back();
            if (!entry.client->has_closed()) {
                call.client = std::move(entry.client);
                call.epoch = entry.epoch;
                call.borrowed = true;
                active_clients.push_back(call.client);
                break;
            }
            stale.push_back(std::move(entry));
        }
        lock.unlock();
        for (auto& entry : stale) DrainClientNoexcept(*entry.client);
        return call.client ? ErrorCode::OK : ConnectTracked(call);
    }

    ErrorCode HandleDisconnect(Call& call, bool retry) {
        std::vector<PooledClient> stale;
        stale.reserve(kMaxIdleClients);
        {
            std::lock_guard lock(mu);
            if (connected && generation == call.generation &&
                pool_epoch == call.epoch) {
                // Only clients from the current epoch can return to idle.
                ++pool_epoch;
                stale.swap(idle_clients);
            }
            if (retry) std::erase(active_clients, call.client);
        }
        for (auto& entry : stale) DrainClientNoexcept(*entry.client);
        if (!retry) return ErrorCode::OK;
        DrainClientNoexcept(*call.client);
        call.client.reset();
        return ConnectTracked(call);
    }

    // Caller holds lifecycle_mu.
    void CloseLocked() {
        std::vector<PooledClient> idle_to_close;
        std::vector<std::shared_ptr<RpcClient>> active_to_cancel;
        {
            std::lock_guard lock(mu);
            connected = false;
            ++generation;
            idle_to_close.swap(idle_clients);
            active_to_cancel = active_clients;
            cv.notify_all();
        }
        for (auto& entry : idle_to_close) {
            if (entry.client) DrainClientNoexcept(*entry.client);
        }
        // Both checkout and fresh registration check the generation under
        // mu. No more clients can join this snapshot after disconnection.
        for (auto& c : active_to_cancel) DrainClientNoexcept(*c);
        std::unique_lock lock(mu);
        cv.wait(lock, [this] { return active_calls == 0; });
    }

    void FinishCall(Call& call) noexcept {
        std::unique_lock lock(mu);
        auto& c = call.client;
        if (c) {
            std::erase(active_clients, c);
            if (call.reusable && !c->has_closed() && connected &&
                generation == call.generation && call.epoch == pool_epoch &&
                idle_clients.size() < kMaxIdleClients) {
                idle_clients.push_back({std::move(c), call.epoch});
            } else {
                lock.unlock();
                DrainClientNoexcept(*c);
                c.reset();
                lock.lock();
            }
        }
        if (--active_calls == 0) {
            cv.notify_all();
        } else if (waiting_calls > 0) {
            cv.notify_one();
        }
    }
};

ConductorClient::ConductorClient() : impl_(std::make_unique<Impl>()) {}
ConductorClient::~ConductorClient() {
    try {
        Close();
    } catch (...) {
        // Destruction must not propagate allocation/executor failures. The
        // native RPC members still perform their own socket cleanup.
    }
}

tl::expected<void, ErrorCode> ConductorClient::Setup(
    const ConductorClientConfig& config) {
    std::lock_guard lifecycle_lock(impl_->lifecycle_mu);
    // Every setup attempt replaces the previous connection, even if the new
    // address is invalid or the connection fails.
    impl_->CloseLocked();
    // A negative timeout disables the ylt timer. Zero would expire at once,
    // and larger values overflow ylt's nanosecond conversion.
    constexpr int64_t max_timeout_ms =
        std::numeric_limits<int64_t>::max() / 1000000;
    if (config.connect_timeout_ms == 0 || config.request_timeout_ms == 0 ||
        config.connect_timeout_ms > max_timeout_ms ||
        config.request_timeout_ms > max_timeout_ms) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    // Clamp negatives to -1 so the nanosecond conversion cannot overflow.
    const int64_t connect_timeout_ms =
        std::max<int64_t>(config.connect_timeout_ms, -1);
    const int64_t request_timeout_ms =
        std::max<int64_t>(config.request_timeout_ms, -1);
    // Split "host:port" for coro_rpc_client::connect(host, port).
    const auto colon = config.conductor_addr.rfind(':');
    if (colon == std::string::npos) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::string host = config.conductor_addr.substr(0, colon);
    std::string port = config.conductor_addr.substr(colon + 1);

    // Pre-reserve pool capacity before connecting so FinishCall push_back is
    // allocation-free and noexcept for the entire generation.
    std::vector<Impl::PooledClient> seeded;
    seeded.reserve(Impl::kMaxIdleClients);
    auto primary = std::make_shared<RpcClient>();
    // Parse literals once per setup. A named service still needs its initial
    // port lookup, but subsequent literal connects can reuse the endpoint.
    std::string_view ip = host;
    if (ip.starts_with('[') && ip.ends_with(']')) {
        ip = ip.substr(1, ip.size() - 2);
    }
    std::error_code address_error;
    auto address = asio::ip::make_address(ip, address_error);
    std::vector<Tcp::endpoint> endpoints;
    if (auto number = TryParseInteger<uint16_t>(port);
        number && !address_error) {
        endpoints.emplace_back(address, *number);
    }
    auto ec = RunOnClientExecutor(
        *primary, primary->connect(
                      host, port, std::chrono::milliseconds(connect_timeout_ms),
                      &endpoints));
    if (ec) {
        Impl::DrainClientNoexcept(*primary);
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    seeded.push_back(Impl::PooledClient{std::move(primary), /*epoch=*/0});

    {
        std::lock_guard lock(impl_->mu);
        // Use YLT's normalized host (notably for bracketed IPv6).
        impl_->host = seeded.front().client->get_host();
        impl_->port = std::move(port);
        impl_->literal =
            address_error ? std::nullopt : std::optional{endpoints.front()};
        impl_->connect_timeout_ms = connect_timeout_ms;
        impl_->request_timeout_ms = request_timeout_ms;
        impl_->pool_epoch = 0;
        impl_->idle_clients = std::move(seeded);
        impl_->connected = true;
    }
    return {};
}

void ConductorClient::Close() {
    std::lock_guard lifecycle_lock(impl_->lifecycle_mu);
    impl_->CloseLocked();
}

bool ConductorClient::HealthCheck() {
    auto result = ListServices();
    return result.has_value();
}

namespace {
// Shared call-and-error-mapping template, following the master_client.cpp
// convention: timed_out -> RPC_TIMEOUT, other transport errors -> RPC_FAIL.
// ImplT is deduced so the private nested type ConductorClient::Impl never has
// to be named outside the class.
template <auto Method, typename Ret, bool kIdempotent, typename ImplT,
          typename... Args>
tl::expected<Ret, ErrorCode> Invoke(ImplT& impl, const Args&... args) {
    typename ImplT::Call call(impl);
    auto ec = impl.Acquire(call);
    if (ec != ErrorCode::OK) return tl::make_unexpected(ec);

    auto invoke = [&] {
        return RunOnClientExecutor(
            *call.client,
            call.client->template call_for<Method>(
                std::chrono::milliseconds(impl.request_timeout_ms), args...));
    };
    auto rpc = invoke();
    if (!rpc && call.borrowed && IsTransportDisconnect(rpc.error().code)) {
        ec = impl.HandleDisconnect(call, kIdempotent);
        if (ec != ErrorCode::OK) return tl::make_unexpected(ec);
        if constexpr (kIdempotent) rpc = invoke();
    }
    if (!rpc) return tl::make_unexpected(TransportError(rpc.error().code));
    call.reusable = true;
    return std::move(rpc.value());
}
}  // namespace

tl::expected<QueryResult, ErrorCode> ConductorClient::Query(
    const QueryRequest& request) {
    return Invoke<&kvevent::ConductorService::Query, QueryResult, true>(
        *impl_, request);
}

tl::expected<RegisterResult, ErrorCode> ConductorClient::Register(
    const common::ServiceConfig& config) {
    return Invoke<&kvevent::ConductorService::Register, RegisterResult, false>(
        *impl_, config);
}

tl::expected<UnregisterResult, ErrorCode> ConductorClient::Unregister(
    const std::string& instance_id, const std::string& tenant_id, int dp_rank) {
    return Invoke<&kvevent::ConductorService::Unregister, UnregisterResult,
                  false>(*impl_, instance_id, tenant_id, dp_rank);
}

tl::expected<prefixindex::GlobalView, ErrorCode>
ConductorClient::GetGlobalView() {
    return Invoke<&kvevent::ConductorService::GetGlobalView,
                  prefixindex::GlobalView, true>(*impl_);
}

tl::expected<std::vector<common::ServiceConfig>, ErrorCode>
ConductorClient::ListServices() {
    return Invoke<&kvevent::ConductorService::ListServices,
                  std::vector<common::ServiceConfig>, true>(*impl_);
}

}  // namespace mooncake::conductor
