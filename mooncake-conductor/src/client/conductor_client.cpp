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
#include <utility>
#include <vector>

#include "conductor/kvevent/conductor_service.h"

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

coro_rpc::err_code ConnectFresh(coro_rpc::coro_rpc_client& client,
                                const std::string& host,
                                const std::string& port,
                                std::chrono::milliseconds timeout) {
    using namespace std::chrono;
    using Tcp = asio::ip::tcp;
    // Resolve every attempt, including retries. A running getaddrinfo may
    // outlive cancellation, so its completion owns only the result promise.
    const auto start = steady_clock::now();
    Tcp::resolver resolver(client.get_executor().get_asio_executor());
    auto result = resolver.async_resolve(
        host, port,
        asio::bind_executor(resolver.get_executor(),
                            asio::as_tuple(asio::use_future)));
    auto remaining = timeout;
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
    std::vector<Tcp::endpoint> endpoints;
    for (const auto& entry : addresses) endpoints.push_back(entry.endpoint());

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
    // Chunk waits to <= 10 years so steady_clock::now() + chunk never
    // overflows steady_clock::duration (int64_t nanoseconds, ~292 years).
    constexpr int64_t kMaxChunkMs = int64_t{10} * 365 * 24 * 3600 * 1000;
    int64_t remaining_ms = timeout_ms;
    while (!pred()) {
        if (remaining_ms <= 0) {
            return false;
        }
        const int64_t chunk_ms = std::min(remaining_ms, kMaxChunkMs);
        const auto start = std::chrono::steady_clock::now();
        if (cv.wait_until(lock, start + std::chrono::milliseconds(chunk_ms),
                          pred)) {
            return true;
        }
        const auto elapsed_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - start)
                .count();
        remaining_ms -= std::max<int64_t>(elapsed_ms, chunk_ms);
    }
    return true;
}
}  // namespace

struct ConductorClient::Impl {
    static constexpr size_t kMaxIdleClients = 32;
    static constexpr size_t kMaxActiveClients = 64;

    struct PooledClient {
        std::shared_ptr<coro_rpc::coro_rpc_client> client;
        uint64_t epoch = 0;
    };

    std::mutex lifecycle_mu;  // serializes Setup() and Close()
    std::mutex mu;            // guards pool state and active call tracking
    std::condition_variable cv;
    std::vector<PooledClient> idle_clients;
    std::vector<std::shared_ptr<coro_rpc::coro_rpc_client>> active_clients;
    std::string host;
    std::string port;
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

    void RemoveActiveClientLocked(
        const coro_rpc::coro_rpc_client* ptr) noexcept {
        for (size_t i = 0; i < active_clients.size(); ++i) {
            if (active_clients[i].get() == ptr) {
                if (i + 1 < active_clients.size()) {
                    active_clients[i] = std::move(active_clients.back());
                }
                active_clients.pop_back();
                return;
            }
        }
    }

    void InvalidateIdleEpoch(uint64_t gen, uint64_t stale_epoch) {
        std::vector<PooledClient> evicted;
        evicted.reserve(kMaxIdleClients);
        {
            std::lock_guard lock(mu);
            if (!connected || generation != gen) return;
            if (pool_epoch == stale_epoch) {
                ++pool_epoch;
            }
            for (size_t i = 0; i < idle_clients.size();) {
                if (idle_clients[i].epoch <= stale_epoch) {
                    evicted.push_back(std::move(idle_clients[i]));
                    if (i + 1 < idle_clients.size()) {
                        idle_clients[i] = std::move(idle_clients.back());
                    }
                    idle_clients.pop_back();
                } else {
                    ++i;
                }
            }
        }
        for (auto& entry : evicted) {
            if (entry.client) DrainClientNoexcept(*entry.client);
        }
    }

    // Caller holds lifecycle_mu.
    void CloseLocked() {
        std::vector<PooledClient> idle_to_close;
        std::vector<std::shared_ptr<coro_rpc::coro_rpc_client>>
            active_to_cancel;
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

    void FinishCall(std::shared_ptr<coro_rpc::coro_rpc_client> c, uint64_t gen,
                    uint64_t conn_epoch, bool reusable) noexcept {
        if (c) {
            std::lock_guard lock(mu);
            RemoveActiveClientLocked(c.get());
            if (reusable && !c->has_closed() && connected &&
                generation == gen && conn_epoch == pool_epoch &&
                idle_clients.size() < kMaxIdleClients) {
                idle_clients.push_back(PooledClient{std::move(c), conn_epoch});
                --active_calls;
                if (active_calls == 0) {
                    cv.notify_all();
                } else if (waiting_calls > 0) {
                    cv.notify_one();
                }
                return;
            }
        }
        if (c) {
            DrainClientNoexcept(*c);
            c.reset();
        }
        std::lock_guard lock(mu);
        --active_calls;
        if (active_calls == 0) {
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
    auto primary = std::make_shared<coro_rpc::coro_rpc_client>();
    auto ec = RunOnClientExecutor(
        *primary,
        primary->connect(host, port,
                         std::chrono::milliseconds(connect_timeout_ms)));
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
    std::shared_ptr<coro_rpc::coro_rpc_client> client;
    std::vector<typename ImplT::PooledClient> stale_idle;
    std::string host;
    std::string port;
    int64_t connect_timeout_ms = 0;
    int64_t request_timeout_ms = 0;
    uint64_t gen = 0;
    uint64_t conn_epoch = 0;
    bool borrowed_from_pool = false;
    {
        std::unique_lock lock(impl.mu);
        if (!impl.connected) {
            return tl::make_unexpected(ErrorCode::CONDUCTOR_UNAVAILABLE);
        }
        gen = impl.generation;
        if (impl.active_calls >= ImplT::kMaxActiveClients) {
            ++impl.waiting_calls;
            struct WaitGuard {
                size_t& count;
                ~WaitGuard() { --count; }
            } wait_guard{impl.waiting_calls};
            auto can_proceed = [&] {
                return !impl.connected || impl.generation != gen ||
                       impl.active_calls < ImplT::kMaxActiveClients;
            };
            if (!WaitWithTimeoutMs(impl.cv, lock, impl.request_timeout_ms,
                                   can_proceed)) {
                return tl::make_unexpected(ErrorCode::RPC_TIMEOUT);
            }
            if (!impl.connected || impl.generation != gen) {
                return tl::make_unexpected(ErrorCode::CONDUCTOR_UNAVAILABLE);
            }
        }

        request_timeout_ms = impl.request_timeout_ms;
        host = impl.host;
        port = impl.port;
        connect_timeout_ms = impl.connect_timeout_ms;

        while (!impl.idle_clients.empty()) {
            auto entry = std::move(impl.idle_clients.back());
            impl.idle_clients.pop_back();
            if (entry.client && !entry.client->has_closed()) {
                client = std::move(entry.client);
                conn_epoch = entry.epoch;
                borrowed_from_pool = true;
                break;
            }
            if (entry.client) {
                stale_idle.push_back(std::move(entry));
            }
        }
        if (client) {
            impl.active_clients.push_back(client);
        } else {
            conn_epoch = impl.pool_epoch;
        }
        ++impl.active_calls;
    }

    bool reusable = false;
    struct CallGuard {
        ImplT& impl_ref;
        std::shared_ptr<coro_rpc::coro_rpc_client>& client_ref;
        uint64_t call_gen;
        uint64_t& epoch_ref;
        bool& reusable_ref;
        ~CallGuard() {
            impl_ref.FinishCall(std::move(client_ref), call_gen, epoch_ref,
                                reusable_ref);
        }
    } guard{impl, client, gen, conn_epoch, reusable};

    for (auto& entry : stale_idle) {
        if (entry.client) ImplT::DrainClientNoexcept(*entry.client);
    }
    stale_idle.clear();

    auto connect_fresh = [&]() -> tl::expected<void, ErrorCode> {
        auto fresh = std::make_shared<coro_rpc::coro_rpc_client>();
        {
            std::lock_guard lock(impl.mu);
            if (!impl.connected || impl.generation != gen) {
                return tl::make_unexpected(ErrorCode::CONDUCTOR_UNAVAILABLE);
            }
            conn_epoch = impl.pool_epoch;
            client = std::move(fresh);
            impl.active_clients.push_back(client);
        }
        auto ec = ConnectFresh(*client, host, port,
                               std::chrono::milliseconds(connect_timeout_ms));
        if (ec) {
            return tl::make_unexpected(ec == coro_rpc::errc::timed_out
                                           ? ErrorCode::RPC_TIMEOUT
                                           : ErrorCode::RPC_FAIL);
        }
        return {};
    };

    if (!client) {
        auto connected_res = connect_fresh();
        if (!connected_res) {
            return tl::make_unexpected(connected_res.error());
        }
    }

    auto call_rpc = [&](coro_rpc::coro_rpc_client& c) {
        return RunOnClientExecutor(
            c, c.template call_for<Method>(
                   std::chrono::milliseconds(request_timeout_ms), args...));
    };

    auto rpc = call_rpc(*client);
    if (!rpc && borrowed_from_pool && IsTransportDisconnect(rpc.error().code)) {
        impl.InvalidateIdleEpoch(gen, conn_epoch);
        if constexpr (kIdempotent) {
            {
                std::lock_guard lock(impl.mu);
                impl.RemoveActiveClientLocked(client.get());
                if (!impl.connected || impl.generation != gen) {
                    return tl::make_unexpected(
                        ErrorCode::CONDUCTOR_UNAVAILABLE);
                }
            }
            ImplT::DrainClientNoexcept(*client);
            client.reset();

            auto connected_res = connect_fresh();
            if (!connected_res) {
                return tl::make_unexpected(connected_res.error());
            }
            rpc = call_rpc(*client);
        }
    }
    if (!rpc) {
        return tl::make_unexpected(rpc.error().code == coro_rpc::errc::timed_out
                                       ? ErrorCode::RPC_TIMEOUT
                                       : ErrorCode::RPC_FAIL);
    }
    reusable = true;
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
