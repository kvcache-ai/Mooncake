#include "conductor/client/conductor_client.h"

// <csignal> must precede the ylt headers: coro_io.hpp relies on a transitive
// include that disappears under ASIO_SEPARATE_COMPILATION (top-level build).
#include <csignal>

#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_rpc/impl/coro_rpc_client.hpp>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <limits>
#include <mutex>
#include <utility>

#include "conductor/kvevent/conductor_service.h"

namespace mooncake::conductor {

struct ConductorClient::Impl {
    static constexpr size_t kMaxIdleClients = 32;

    std::mutex lifecycle_mu;  // serializes Setup/Close transitions
    std::mutex mu;            // guards pool state and active_calls
    std::condition_variable cv;
    std::vector<std::unique_ptr<coro_rpc::coro_rpc_client>> idle_clients;
    std::string host;
    std::string port;
    int64_t connect_timeout_ms = 1000;
    int64_t request_timeout_ms = 3000;
    uint64_t generation = 0;
    size_t active_calls = 0;
    bool connected = false;

    static void DrainClient(coro_rpc::coro_rpc_client& c) {
        // ylt close() dispatches socket cleanup asynchronously. Complete it
        // before short-lived callers release the client and exit.
        c.close();
        auto executor = c.get_executor().get_asio_executor();
        if (!executor.running_in_this_thread()) {
            async_simple::coro::syncAwait(coro_io::post([] {}, executor));
        }
    }

    // Caller holds lifecycle_mu.
    void CloseLocked() {
        std::vector<std::unique_ptr<coro_rpc::coro_rpc_client>> to_close;
        {
            std::unique_lock lock(mu);
            connected = false;
            ++generation;
            to_close.swap(idle_clients);
            cv.wait(lock, [this] { return active_calls == 0; });
        }
        for (auto& c : to_close) {
            if (c) DrainClient(*c);
        }
    }

    void FinishCall(std::unique_ptr<coro_rpc::coro_rpc_client> c, uint64_t gen,
                    bool reusable) noexcept {
        if (c && reusable) {
            std::lock_guard lock(mu);
            if (connected && generation == gen &&
                idle_clients.size() < kMaxIdleClients) {
                idle_clients.push_back(std::move(c));
                if (--active_calls == 0) {
                    cv.notify_all();
                }
                return;
            }
        }
        if (c) {
            try {
                DrainClient(*c);
            } catch (...) {
            }
            c.reset();
        }
        std::lock_guard lock(mu);
        if (--active_calls == 0) {
            cv.notify_all();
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
    std::vector<std::unique_ptr<coro_rpc::coro_rpc_client>> seeded;
    seeded.reserve(Impl::kMaxIdleClients);
    auto primary = std::make_unique<coro_rpc::coro_rpc_client>();
    auto ec = async_simple::coro::syncAwait(primary->connect(
        host, port, std::chrono::milliseconds(connect_timeout_ms)));
    if (ec) {
        Impl::DrainClient(*primary);
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    seeded.push_back(std::move(primary));

    {
        std::lock_guard lock(impl_->mu);
        impl_->host = std::move(host);
        impl_->port = std::move(port);
        impl_->connect_timeout_ms = connect_timeout_ms;
        impl_->request_timeout_ms = request_timeout_ms;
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
template <auto Method, typename Ret, typename ImplT, typename... Args>
tl::expected<Ret, ErrorCode> Invoke(ImplT& impl, Args&&... args) {
    std::unique_ptr<coro_rpc::coro_rpc_client> client;
    std::string host;
    std::string port;
    int64_t connect_timeout_ms = 0;
    int64_t request_timeout_ms = 0;
    uint64_t gen = 0;
    {
        std::lock_guard lock(impl.mu);
        if (!impl.connected) {
            return tl::make_unexpected(ErrorCode::CONDUCTOR_UNAVAILABLE);
        }
        gen = impl.generation;
        request_timeout_ms = impl.request_timeout_ms;
        if (!impl.idle_clients.empty()) {
            client = std::move(impl.idle_clients.back());
            impl.idle_clients.pop_back();
        } else {
            host = impl.host;
            port = impl.port;
            connect_timeout_ms = impl.connect_timeout_ms;
        }
        ++impl.active_calls;
    }

    bool reusable = false;
    struct CallGuard {
        ImplT& impl_ref;
        std::unique_ptr<coro_rpc::coro_rpc_client>& client_ref;
        uint64_t call_gen;
        bool& reusable_ref;
        ~CallGuard() {
            impl_ref.FinishCall(std::move(client_ref), call_gen, reusable_ref);
        }
    } guard{impl, client, gen, reusable};

    if (!client) {
        client = std::make_unique<coro_rpc::coro_rpc_client>();
        auto ec = async_simple::coro::syncAwait(client->connect(
            host, port, std::chrono::milliseconds(connect_timeout_ms)));
        if (ec) {
            return tl::make_unexpected(ec == coro_rpc::errc::timed_out
                                           ? ErrorCode::RPC_TIMEOUT
                                           : ErrorCode::RPC_FAIL);
        }
    }

    auto rpc = async_simple::coro::syncAwait(client->template call_for<Method>(
        std::chrono::milliseconds(request_timeout_ms),
        std::forward<Args>(args)...));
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
    return Invoke<&kvevent::ConductorService::Query, QueryResult>(*impl_,
                                                                  request);
}

tl::expected<RegisterResult, ErrorCode> ConductorClient::Register(
    const common::ServiceConfig& config) {
    return Invoke<&kvevent::ConductorService::Register, RegisterResult>(*impl_,
                                                                        config);
}

tl::expected<UnregisterResult, ErrorCode> ConductorClient::Unregister(
    const std::string& instance_id, const std::string& tenant_id, int dp_rank) {
    return Invoke<&kvevent::ConductorService::Unregister, UnregisterResult>(
        *impl_, instance_id, tenant_id, dp_rank);
}

tl::expected<prefixindex::GlobalView, ErrorCode>
ConductorClient::GetGlobalView() {
    return Invoke<&kvevent::ConductorService::GetGlobalView,
                  prefixindex::GlobalView>(*impl_);
}

tl::expected<std::vector<common::ServiceConfig>, ErrorCode>
ConductorClient::ListServices() {
    return Invoke<&kvevent::ConductorService::ListServices,
                  std::vector<common::ServiceConfig>>(*impl_);
}

}  // namespace mooncake::conductor
