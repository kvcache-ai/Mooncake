#include "master_client.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include <brpc/channel.h>
#include <brpc/controller.h>
#include <brpc/errno.pb.h>
#include <brpc/retry_policy.h>
#include <brpc/serialized_request.h>
#include <brpc/serialized_response.h>
#include <bthread/mutex.h>
#include <butil/object_pool.h>
#include <gflags/gflags.h>
#include <glog/logging.h>

#include <unordered_map>

#include "cluster_service.fast.h"
#include "common/scoped_vlog_timer.h"
#include "config/rpc_protocol_config.h"
#include "kv_service.fast.h"
#include "master_proto_convert.h"
#include "master_rpc_fast_views.h"
#include "offload_service.fast.h"
#include "task_drain_service.fast.h"
#include "version.h"
#include "weight_service.fast.h"

namespace brpc {
DECLARE_uint64(max_body_size);
}  // namespace brpc

namespace mooncake {

namespace detail {

MasterRpcChannelConfig MakeMasterRpcChannelConfig(bool ha_enabled) {
    MasterRpcChannelConfig cfg;
    if (ha_enabled) {
        // HA monitor and heartbeat loops own the retry schedule. Keep each
        // attempt bounded so a deleted pod IP that silently drops SYNs cannot
        // block failover on the foreground retry budget.
        cfg.connect_timeout_ms = 1000;
        cfg.max_retry = 0;
        cfg.retry_backoff_ms = 0;
    }

    const RpcTimeoutConfig env = RpcTimeoutConfig::FromEnvironment();
    if (env.request_timeout.has_value()) {
        const auto ms = env.request_timeout->count();
        cfg.request_timeout_ms =
            ms < 0 ? -1
                   : static_cast<int32_t>(std::min<int64_t>(
                         ms, std::numeric_limits<int32_t>::max()));
    }
    if (env.connect_timeout.has_value()) {
        const auto ms = env.connect_timeout->count();
        // bRPC treats connect_timeout_ms == 0 as disabled; clamp explicit 0ms
        // overrides to 1ms while preserving negative values as disabled (-1).
        cfg.connect_timeout_ms =
            ms < 0 ? -1
                   : static_cast<int32_t>(std::clamp<int64_t>(
                         ms, 1, std::numeric_limits<int32_t>::max()));
    }
    return cfg;
}

}  // namespace detail

namespace {

namespace pb = ::brpc_fast_pb::mooncake::master::rpc;
using ::brpc_fast::RpcStatus;
using namespace mooncake::master_rpc;

void EnsureMasterRpcMaxBodySize() {
    static std::once_flag once;
    std::call_once(once, [] {
        constexpr uint64_t kBrpcDefaultMaxBodySize = 64ULL * 1024 * 1024;
        constexpr uint64_t kMooncakeDefaultMaxBodySize = 512ULL * 1024 * 1024;
        if (::brpc::FLAGS_max_body_size == kBrpcDefaultMaxBodySize) {
            ::brpc::FLAGS_max_body_size = kMooncakeDefaultMaxBodySize;
        }
    });
}

// Retries only pre-request connection failures on the foreground data channel
// with a fixed backoff so transient master restarts are absorbed without
// risking duplicate execution of non-idempotent mutations after send.
class ConnectErrorRetryPolicy final : public ::brpc::RetryPolicy {
   public:
    explicit ConnectErrorRetryPolicy(int32_t backoff_ms)
        : backoff_ms_(backoff_ms) {}

    bool DoRetry(const ::brpc::Controller* controller) const override {
        const int ec = controller->ErrorCode();
        if (ec == 0) {
            return false;
        }
        return ec == ECONNREFUSED || ec == EHOSTDOWN || ec == EHOSTUNREACH ||
               ec == ENETUNREACH || ec == ETIMEDOUT;
    }

    int32_t GetBackoffTimeMs(const ::brpc::Controller*) const override {
        return backoff_ms_;
    }

    bool CanRetryBackoffInPthread() const override { return true; }

   private:
    int32_t backoff_ms_;
};

// Process-lifetime policy pointer required by
// brpc::ChannelOptions::retry_policy.
const ::brpc::RetryPolicy* ConnectRetryPolicyForBackoff(int32_t backoff_ms) {
    if (backoff_ms == 1000) {
        static const auto* kDefaultPolicy = new ConnectErrorRetryPolicy(1000);
        return kDefaultPolicy;
    }
    static std::mutex mu;
    static auto* policies =
        new std::unordered_map<int32_t, const ConnectErrorRetryPolicy*>();
    std::lock_guard<std::mutex> lock(mu);
    auto& entry = (*policies)[backoff_ms];
    if (entry == nullptr) {
        entry = new ConnectErrorRetryPolicy(backoff_ms);
    }
    return entry;
}

// Tracks in-flight synchronous RPC calls so ~MasterClient() waits for active
// calls to finish before tearing down channel state (#3909). Owned via
// shared_ptr so even if DrainFor() times out, in-flight ScopedCall destructors
// never dereference destroyed MasterClient state.
class InFlightDrainGuard {
   public:
    class ScopedCall {
       public:
        explicit ScopedCall(std::shared_ptr<InFlightDrainGuard> guard)
            : guard_(std::move(guard)) {
            if (!guard_) {
                return;
            }
            std::lock_guard<std::mutex> lock(guard_->mu_);
            if (!guard_->draining_) {
                ++guard_->inflight_;
                entered_ = true;
            }
        }

        ~ScopedCall() {
            if (!entered_ || !guard_) {
                return;
            }
            bool notify = false;
            {
                std::lock_guard<std::mutex> lock(guard_->mu_);
                --guard_->inflight_;
                notify = guard_->draining_ && guard_->inflight_ == 0;
            }
            if (notify) {
                guard_->cv_.notify_all();
            }
        }

        ScopedCall(const ScopedCall&) = delete;
        ScopedCall& operator=(const ScopedCall&) = delete;

        [[nodiscard]] bool ok() const noexcept { return entered_; }

       private:
        std::shared_ptr<InFlightDrainGuard> guard_;
        bool entered_{false};
    };

    template <typename Rep, typename Period>
    bool DrainFor(std::chrono::duration<Rep, Period> timeout) {
        std::unique_lock<std::mutex> lock(mu_);
        draining_ = true;
        return cv_.wait_for(lock, timeout, [this] { return inflight_ == 0; });
    }

   private:
    std::mutex mu_;
    std::condition_variable cv_;
    size_t inflight_{0};
    bool draining_{false};
};

ErrorCode MapRpcStatusToErrorCode(const RpcStatus& status) noexcept {
    if (status.code == ::brpc::ERPCTIMEDOUT || status.code == ETIMEDOUT) {
        return ErrorCode::RPC_TIMEOUT;
    }
    return ErrorCode::RPC_FAIL;
}

inline bool HasValidReplicaBackend(const pb::ReplicaDescriptor& rep) noexcept {
    return rep.backend_case() != pb::ReplicaDescriptor::BackendCase::kNotSet;
}

std::shared_ptr<::brpc::Channel> CreateChannel(
    const std::string& server_addr, const detail::MasterRpcChannelConfig& cfg,
    ::brpc::ConnectionType conn_type, const std::string& conn_group) {
    auto channel = std::make_shared<::brpc::Channel>();
    ::brpc::ChannelOptions opts;
    opts.protocol = ::brpc::PROTOCOL_BAIDU_STD;
    opts.connection_type = conn_type;
    opts.connection_group = conn_group;
    opts.connect_timeout_ms = cfg.connect_timeout_ms;
    opts.timeout_ms = cfg.request_timeout_ms;
    opts.max_retry = cfg.max_retry;
    if (cfg.max_retry > 0 && cfg.retry_backoff_ms > 0) {
        opts.retry_policy = ConnectRetryPolicyForBackoff(cfg.retry_backoff_ms);
    }
    if (channel->Init(server_addr.c_str(), &opts) != 0) {
        LOG(ERROR) << "MasterClient: failed to init bRPC channel to "
                   << server_addr << " (group=" << conn_group << ")";
        return nullptr;
    }
    return channel;
}

template <typename T>
std::vector<tl::expected<T, ErrorCode>> MakeUniformErrorBatch(size_t count,
                                                              ErrorCode err) {
    std::vector<tl::expected<T, ErrorCode>> out;
    out.reserve(count);
    for (size_t i = 0; i < count; ++i) {
        out.emplace_back(tl::make_unexpected(err));
    }
    return out;
}

std::vector<tl::expected<void, ErrorCode>> ParseBatchStatusResponse(
    size_t expected_size, const pb::BatchStatusResponse& resp) {
    if (resp.error_codes.size() != expected_size) {
        return MakeUniformErrorBatch<void>(expected_size, ErrorCode::RPC_FAIL);
    }
    std::vector<tl::expected<void, ErrorCode>> out;
    out.reserve(expected_size);
    for (int32_t code : resp.error_codes) {
        const ErrorCode ec = FromProtoError(code);
        if (ec == ErrorCode::OK) {
            out.emplace_back();
        } else {
            out.emplace_back(tl::make_unexpected(ec));
        }
    }
    return out;
}

const ::google::protobuf::MethodDescriptor* FindKvMethodDescriptor(
    std::string_view name) {
    for (const auto* md : pb::KvService::MethodDescriptors()) {
        if (md != nullptr && md->name() == name) {
            return md;
        }
    }
    LOG(FATAL) << "KvService method descriptor not found: " << name;
    return nullptr;
}

inline constexpr size_t kMaxPooledClientBatchCap = 8192;

inline bool IsOversizedClientResp(const pb::BatchExistKeyResponse& r) noexcept {
    return r.results.capacity() > kMaxPooledClientBatchCap;
}
inline bool IsOversizedClientResp(
    const pb::BatchGetReplicaListResponse& r) noexcept {
    return r.results.capacity() > kMaxPooledClientBatchCap;
}
inline bool IsOversizedClientResp(const pb::BatchPutStartResponse& r) noexcept {
    return r.results.capacity() > kMaxPooledClientBatchCap;
}
inline bool IsOversizedClientResp(const pb::BatchStatusResponse& r) noexcept {
    return r.error_codes.capacity() > kMaxPooledClientBatchCap;
}
inline bool IsOversizedClientResp(
    const pb::BatchReplicaClearResponse& r) noexcept {
    return r.cleared_keys.capacity() > kMaxPooledClientBatchCap;
}

template <typename RespT>
class PooledClientRespGuard {
   public:
    PooledClientRespGuard() : resp_(::butil::get_object<RespT>()) {}
    ~PooledClientRespGuard() {
        if (resp_ != nullptr) {
            if (reset_ || IsOversizedClientResp(*resp_)) [[unlikely]] {
                *resp_ = RespT{};
            }
            ::butil::return_object(resp_);
        }
    }

    PooledClientRespGuard(const PooledClientRespGuard&) = delete;
    PooledClientRespGuard& operator=(const PooledClientRespGuard&) = delete;

    RespT& get() noexcept { return *resp_; }
    void MarkReset() noexcept { reset_ = true; }

   private:
    RespT* resp_;
    bool reset_{false};
};

}  // namespace

struct MasterClient::Impl {
    Impl()
        : data_cfg(detail::MakeMasterRpcChannelConfig(/*ha_enabled=*/false)),
          ha_cfg(detail::MakeMasterRpcChannelConfig(/*ha_enabled=*/true)),
          rpc_drain(std::make_shared<InFlightDrainGuard>()) {
        EnsureMasterRpcMaxBodySize();
        if (RpcProtocolConfig::FromEnvironment().use_rdma) {
            LOG_FIRST_N(WARNING, 1)
                << "RDMA RPC is not supported by Master bRPC client; "
                   "using TCP RPC";
        }
    }

    std::shared_ptr<::brpc::Channel> GetDataChannel() {
        std::lock_guard<std::mutex> lock(channel_mu);
        return data_channel;
    }

    std::shared_ptr<::brpc::Channel> GetPingChannel() {
        std::lock_guard<std::mutex> lock(channel_mu);
        if (ha_policy_enabled.load(std::memory_order_acquire) &&
            ha_control_channel) {
            return ha_control_channel;
        }
        return data_channel;
    }

    // Invokes a synchronous brpc-fast stub method on `channel`, handling
    // InFlightDrainGuard, metrics, and transport error mapping.
    template <typename StubT, typename ReqT, typename RespT, typename CallFn>
    tl::expected<RespT, ErrorCode> InvokeOnChannel(
        const std::shared_ptr<::brpc::Channel>& channel, const char* rpc_name,
        MasterClientMetric* metrics, const ReqT& req, CallFn&& call_fn) {
        InFlightDrainGuard::ScopedCall inflight(rpc_drain);
        if (!inflight.ok()) {
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        if (!channel) {
            LOG(ERROR) << "MasterClient::" << rpc_name
                       << ": channel not connected";
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        if (metrics) {
            metrics->rpc_count.inc({rpc_name});
        }
        const auto start_time = std::chrono::steady_clock::now();
        StubT stub(channel.get());
        RespT resp;
        const RpcStatus status = call_fn(stub, req, resp);
        if (!status.ok()) {
            const ErrorCode ec = MapRpcStatusToErrorCode(status);
            if (ec == ErrorCode::RPC_TIMEOUT) {
                LOG(ERROR) << "RPC call " << rpc_name
                           << " timed out: " << status.message;
            } else {
                LOG(ERROR) << "RPC call " << rpc_name
                           << " failed (code=" << status.code
                           << "): " << status.message;
            }
            return tl::make_unexpected(ec);
        }
        if (metrics) {
            const auto latency =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - start_time);
            metrics->rpc_latency.observe({rpc_name}, latency.count());
        }
        return resp;
    }

    template <typename StubT, typename ReqT, typename RespT, typename CallFn>
    tl::expected<RespT, ErrorCode> InvokeData(const char* rpc_name,
                                              MasterClientMetric* metrics,
                                              const ReqT& req,
                                              CallFn&& call_fn) {
        return InvokeOnChannel<StubT, ReqT, RespT>(
            GetDataChannel(), rpc_name, metrics, req,
            std::forward<CallFn>(call_fn));
    }

    // Hot-path synchronous invocation: encodes a zero-copy borrow view directly
    // into an IOBuf and decodes the reply into a pooled RespT so callers can
    // move strings out without intermediate copies or per-call container
    // allocs.
    template <typename ViewT, typename RespT, typename ConsumeFn>
    auto InvokeDataViewPooled(
        const ::google::protobuf::MethodDescriptor* method,
        const char* rpc_name, MasterClientMetric* metrics, const ViewT& view,
        ConsumeFn&& consume_fn)
        -> tl::expected<std::invoke_result_t<ConsumeFn, RespT&>, ErrorCode> {
        using OutT = std::invoke_result_t<ConsumeFn, RespT&>;
        InFlightDrainGuard::ScopedCall inflight(rpc_drain);
        if (!inflight.ok()) {
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        auto channel = GetDataChannel();
        if (!channel) {
            LOG(ERROR) << "MasterClient::" << rpc_name
                       << ": channel not connected";
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        if (metrics) {
            metrics->rpc_count.inc({rpc_name});
        }
        const auto start_time = std::chrono::steady_clock::now();

        ::brpc::Controller cntl;
        ::brpc::SerializedRequest raw_req;
        ::brpc::SerializedResponse raw_resp;
        if (!EncodeViewToIOBuf(view, &raw_req.serialized_data())) {
            LOG(ERROR) << "RPC call " << rpc_name
                       << " failed: encoded request exceeds size limit";
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        channel->CallMethod(method, &cntl, &raw_req, &raw_resp, nullptr);
        if (cntl.Failed()) {
            const RpcStatus status =
                RpcStatus::Error(cntl.ErrorCode(), cntl.ErrorText());
            const ErrorCode ec = MapRpcStatusToErrorCode(status);
            if (ec == ErrorCode::RPC_TIMEOUT) {
                LOG(ERROR) << "RPC call " << rpc_name
                           << " timed out: " << status.message;
            } else {
                LOG(ERROR) << "RPC call " << rpc_name
                           << " failed (code=" << status.code
                           << "): " << status.message;
            }
            return tl::make_unexpected(ec);
        }

        PooledClientRespGuard<RespT> resp_guard;
        constexpr size_t kMaxRetainedClientRespWireBytes = 1u * 1024u * 1024u;
        if (raw_resp.serialized_data().size() > kMaxRetainedClientRespWireBytes)
            [[unlikely]] {
            resp_guard.MarkReset();
        }
        if (!::brpc_fast::DecodeFromIOBuf(raw_resp.serialized_data(),
                                          resp_guard.get())) {
            resp_guard.MarkReset();
            LOG(ERROR) << "RPC call " << rpc_name
                       << " failed: brpc_fast failed to decode response";
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }

        if (metrics) {
            const auto latency =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - start_time);
            metrics->rpc_latency.observe({rpc_name}, latency.count());
        }
        return tl::expected<OutT, ErrorCode>(consume_fn(resp_guard.get()));
    }

    const detail::MasterRpcChannelConfig data_cfg;
    const detail::MasterRpcChannelConfig ha_cfg;

    ::bthread::Mutex connect_mu;
    std::mutex channel_mu;
    std::shared_ptr<::brpc::Channel> data_channel;
    std::shared_ptr<::brpc::Channel> ha_control_channel;
    std::string connected_addr;
    uint64_t next_connect_epoch{0};
    uint64_t committed_connect_epoch{0};
    std::atomic<bool> ha_policy_enabled{false};

    std::shared_ptr<InFlightDrainGuard> rpc_drain;
};

MasterClient::MasterClient(const UUID& client_id, MasterClientMetric* metrics,
                           std::string tenant_id)
    : impl_(std::make_unique<Impl>()),
      client_id_(client_id),
      tenant_id_(std::move(tenant_id)),
      metrics_(metrics) {}

MasterClient::~MasterClient() {
    // Wait for in-flight RPCs to complete before releasing channels (#3909).
    if (!impl_->rpc_drain->DrainFor(std::chrono::seconds(30))) {
        LOG(ERROR) << "MasterClient teardown: RPCs still in flight after "
                      "30s drain; releasing channels regardless";
    }
}

void MasterClient::EnableHaConnectionPolicy() {
    std::string addr;
    {
        std::lock_guard<::bthread::Mutex> lock(impl_->connect_mu);
        impl_->ha_policy_enabled.store(true, std::memory_order_release);
        addr = impl_->connected_addr;
    }
    if (addr.empty()) {
        return;
    }
    auto ctrl = CreateChannel(addr, impl_->ha_cfg,
                              ::brpc::CONNECTION_TYPE_SINGLE, "mc_control");
    if (!ctrl) {
        LOG(WARNING) << "MasterClient::EnableHaConnectionPolicy: failed to "
                        "create control channel to "
                     << addr << "; Ping will fall back to data channel";
        return;
    }
    std::lock_guard<::bthread::Mutex> lock(impl_->connect_mu);
    if (impl_->connected_addr == addr) {
        std::lock_guard<std::mutex> ch_lock(impl_->channel_mu);
        impl_->ha_control_channel = std::move(ctrl);
    }
}

// ============================================================================
// ClusterService
// ============================================================================

ErrorCode MasterClient::Connect(const std::string& master_addr) {
    ScopedVLogTimer timer(1, "MasterClient::Connect");
    timer.LogRequest("master_addr=", master_addr);

    bool use_ha = false;
    uint64_t my_epoch = 0;
    {
        std::lock_guard<::bthread::Mutex> lock(impl_->connect_mu);
        use_ha = impl_->ha_policy_enabled.load(std::memory_order_acquire);
        my_epoch = ++impl_->next_connect_epoch;
    }

    // Create channel and perform ServiceReady probe WITHOUT holding connect_mu
    // so bRPC CallMethod never suspends while holding a lock.
    std::shared_ptr<::brpc::Channel> probe_channel =
        use_ha ? CreateChannel(master_addr, impl_->ha_cfg,
                               ::brpc::CONNECTION_TYPE_SINGLE, "mc_ha_probe")
               : CreateChannel(master_addr, impl_->data_cfg,
                               ::brpc::CONNECTION_TYPE_POOLED, "mc_data");
    if (!probe_channel) {
        timer.LogResponse("error_code=", ErrorCode::RPC_FAIL);
        return ErrorCode::RPC_FAIL;
    }

    pb::ServiceReadyRequest req;
    auto rpc_res =
        impl_->InvokeOnChannel<pb::ClusterService_Stub, pb::ServiceReadyRequest,
                               pb::ServiceReadyResponse>(
            probe_channel, "ServiceReady", metrics_, req,
            [](pb::ClusterService_Stub& stub, const pb::ServiceReadyRequest& r,
               pb::ServiceReadyResponse& resp) {
                return stub.ServiceReady(r, resp);
            });
    if (!rpc_res) {
        if (!use_ha) {
            // Preserve non-HA initial-connect resilience: if no data channel
            // has been established yet, retain the foreground pooled channel so
            // subsequent RPCs still exercise the foreground retry policy.
            // Never overwrite an already-established healthy channel.
            std::lock_guard<::bthread::Mutex> lock(impl_->connect_mu);
            std::lock_guard<std::mutex> ch_lock(impl_->channel_mu);
            if (!impl_->data_channel &&
                my_epoch >= impl_->committed_connect_epoch) {
                impl_->data_channel = std::move(probe_channel);
            }
        }
        timer.LogResponse("error_code=", rpc_res.error());
        return rpc_res.error();
    }
    const ErrorCode service_err = FromProtoError(rpc_res->error_code);
    if (service_err != ErrorCode::OK) {
        timer.LogResponse("error_code=", service_err);
        return service_err;
    }

    const std::string& server_version = rpc_res->version;
    const std::string client_version = GetMooncakeStoreVersion();
    if (server_version != client_version) {
        LOG(ERROR) << "Version mismatch: server=" << server_version
                   << " client=" << client_version;
        timer.LogResponse("error_code=", ErrorCode::INVALID_VERSION);
        return ErrorCode::INVALID_VERSION;
    }

    const bool ha_now =
        impl_->ha_policy_enabled.load(std::memory_order_acquire);
    std::shared_ptr<::brpc::Channel> new_data =
        use_ha ? CreateChannel(master_addr, impl_->data_cfg,
                               ::brpc::CONNECTION_TYPE_POOLED, "mc_data")
               : std::move(probe_channel);
    std::shared_ptr<::brpc::Channel> new_ctrl;
    if (use_ha || ha_now) {
        new_ctrl = CreateChannel(master_addr, impl_->ha_cfg,
                                 ::brpc::CONNECTION_TYPE_SINGLE, "mc_control");
    }
    if (!new_data || ((use_ha || ha_now) && !new_ctrl)) {
        timer.LogResponse("error_code=", ErrorCode::RPC_FAIL);
        return ErrorCode::RPC_FAIL;
    }

    {
        std::lock_guard<::bthread::Mutex> lock(impl_->connect_mu);
        if (my_epoch >= impl_->committed_connect_epoch) {
            impl_->committed_connect_epoch = my_epoch;
            impl_->connected_addr = master_addr;
            std::lock_guard<std::mutex> ch_lock(impl_->channel_mu);
            impl_->data_channel = std::move(new_data);
            if (new_ctrl) {
                impl_->ha_control_channel = std::move(new_ctrl);
            }
        }
    }

    timer.LogResponse("error_code=", ErrorCode::OK);
    return ErrorCode::OK;
}

tl::expected<PingResponse, ErrorCode> MasterClient::Ping() {
    ScopedVLogTimer timer(1, "MasterClient::Ping");
    timer.LogRequest("client_id=", client_id_);

    pb::PingRequest req;
    req.client_id = ToProto(client_id_);
    auto rpc_res = impl_->InvokeOnChannel<pb::ClusterService_Stub,
                                          pb::PingRequest, pb::PingResponse>(
        impl_->GetPingChannel(), "Ping", metrics_, req,
        [](pb::ClusterService_Stub& stub, const pb::PingRequest& r,
           pb::PingResponse& resp) { return stub.Ping(r, resp); });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    tl::expected<PingResponse, ErrorCode> out(PingResponse(
        rpc_res->view_version_id, FromProto(rpc_res->client_status)));
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<void, ErrorCode> MasterClient::MountSegments(
    const std::vector<Segment>& segments, bool remount) {
    ScopedVLogTimer timer(1, "MasterClient::MountSegments");
    timer.LogRequest("segments_num=", segments.size(), ", remount=", remount,
                     ", client_id=", client_id_);

    pb::MountSegmentsRequest req;
    req.client_id = ToProto(client_id_);
    auto& mem = req.mutable_memory();
    mem.remount = remount;
    mem.segments.reserve(segments.size());
    for (const auto& s : segments) {
        mem.segments.push_back(ToProto(s));
    }
    auto rpc_res = impl_->InvokeData<
        pb::ClusterService_Stub, pb::MountSegmentsRequest, pb::StatusResponse>(
        "MountSegments", metrics_, req,
        [](pb::ClusterService_Stub& stub, const pb::MountSegmentsRequest& r,
           pb::StatusResponse& resp) { return stub.MountSegments(r, resp); });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    tl::expected<void, ErrorCode> out = ec == ErrorCode::OK
                                            ? tl::expected<void, ErrorCode>{}
                                            : tl::make_unexpected(ec);
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<void, ErrorCode> MasterClient::UnmountSegment(
    const UUID& segment_id, uint64_t grace_period_ms) {
    ScopedVLogTimer timer(1, "MasterClient::UnmountSegment");
    timer.LogRequest("segment_id=", segment_id, ", client_id=", client_id_,
                     ", grace_period_ms=", grace_period_ms);

    pb::UnmountSegmentRequest req;
    req.client_id = ToProto(client_id_);
    auto& mem = req.mutable_memory();
    mem.segment_id = ToProto(segment_id);
    mem.grace_period_ms = grace_period_ms;
    auto rpc_res = impl_->InvokeData<
        pb::ClusterService_Stub, pb::UnmountSegmentRequest, pb::StatusResponse>(
        "UnmountSegment", metrics_, req,
        [](pb::ClusterService_Stub& stub, const pb::UnmountSegmentRequest& r,
           pb::StatusResponse& resp) { return stub.UnmountSegment(r, resp); });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    tl::expected<void, ErrorCode> out = ec == ErrorCode::OK
                                            ? tl::expected<void, ErrorCode>{}
                                            : tl::make_unexpected(ec);
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<void, ErrorCode> MasterClient::MountNoFSegment(
    const NoFSegment& segment) {
    ScopedVLogTimer timer(1, "MasterClient::MountNoFSegment");
    timer.LogRequest("name=", segment.name, ", id=", segment.id,
                     ", client_id=", client_id_);

    pb::MountSegmentsRequest req;
    req.client_id = ToProto(client_id_);
    req.mutable_nof().segment = ToProto(segment);
    auto rpc_res = impl_->InvokeData<
        pb::ClusterService_Stub, pb::MountSegmentsRequest, pb::StatusResponse>(
        "MountNoFSegment", metrics_, req,
        [](pb::ClusterService_Stub& stub, const pb::MountSegmentsRequest& r,
           pb::StatusResponse& resp) { return stub.MountSegments(r, resp); });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    tl::expected<void, ErrorCode> out = ec == ErrorCode::OK
                                            ? tl::expected<void, ErrorCode>{}
                                            : tl::make_unexpected(ec);
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<void, ErrorCode> MasterClient::UnmountNoFSegment(
    const UUID& segment_id) {
    ScopedVLogTimer timer(1, "MasterClient::UnmountNoFSegment");
    timer.LogRequest("segment_id=", segment_id, ", client_id=", client_id_);

    pb::UnmountSegmentRequest req;
    req.client_id = ToProto(client_id_);
    req.mutable_nof().segment_id = ToProto(segment_id);
    auto rpc_res = impl_->InvokeData<
        pb::ClusterService_Stub, pb::UnmountSegmentRequest, pb::StatusResponse>(
        "UnmountNoFSegment", metrics_, req,
        [](pb::ClusterService_Stub& stub, const pb::UnmountSegmentRequest& r,
           pb::StatusResponse& resp) { return stub.UnmountSegment(r, resp); });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    tl::expected<void, ErrorCode> out = ec == ErrorCode::OK
                                            ? tl::expected<void, ErrorCode>{}
                                            : tl::make_unexpected(ec);
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode>
MasterClient::GetNoFSegmentsByName(const std::string& segment_name) {
    ScopedVLogTimer timer(1, "MasterClient::GetNoFSegmentsByName");
    timer.LogRequest("segment_name=", segment_name, ", client_id=", client_id_);

    pb::GetNoFSegmentsByNameRequest req;
    req.segment_name = segment_name;
    auto rpc_res = impl_->InvokeData<pb::ClusterService_Stub,
                                     pb::GetNoFSegmentsByNameRequest,
                                     pb::GetNoFSegmentsByNameResponse>(
        "GetNoFSegmentsByName", metrics_, req,
        [](pb::ClusterService_Stub& stub,
           const pb::GetNoFSegmentsByNameRequest& r,
           pb::GetNoFSegmentsByNameResponse& resp) {
            return stub.GetNoFSegmentsByName(r, resp);
        });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    std::vector<NoFSegmentOwnerInfo> owners;
    owners.reserve(rpc_res->owners.size());
    for (const auto& o : rpc_res->owners) {
        owners.push_back(FromProto(o));
    }
    tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode> out(
        std::move(owners));
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<SegmentStatus, ErrorCode> MasterClient::QuerySegmentStatusById(
    const UUID& segment_id) {
    ScopedVLogTimer timer(1, "MasterClient::QuerySegmentStatusById");
    timer.LogRequest("segment_id=", segment_id);

    pb::QuerySegmentStatusByIdRequest req;
    req.segment_id = ToProto(segment_id);
    auto rpc_res = impl_->InvokeData<pb::ClusterService_Stub,
                                     pb::QuerySegmentStatusByIdRequest,
                                     pb::QuerySegmentStatusResponse>(
        "QuerySegmentStatusById", metrics_, req,
        [](pb::ClusterService_Stub& stub,
           const pb::QuerySegmentStatusByIdRequest& r,
           pb::QuerySegmentStatusResponse& resp) {
            return stub.QuerySegmentStatusById(r, resp);
        });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    tl::expected<SegmentStatus, ErrorCode> out(FromProto(rpc_res->status));
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<GetStorageConfigResponse, ErrorCode>
MasterClient::GetStorageConfig() {
    ScopedVLogTimer timer(1, "MasterClient::GetStorageConfig");
    timer.LogRequest("action=get_storage_config");

    pb::GetStorageConfigRequest req;
    auto rpc_res =
        impl_->InvokeData<pb::ClusterService_Stub, pb::GetStorageConfigRequest,
                          pb::GetStorageConfigResponse>(
            "GetStorageConfig", metrics_, req,
            [](pb::ClusterService_Stub& stub,
               const pb::GetStorageConfigRequest& r,
               pb::GetStorageConfigResponse& resp) {
                return stub.GetStorageConfig(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    GetStorageConfigResponse cfg;
    cfg.fsdir = std::move(rpc_res->fsdir);
    cfg.enable_disk_eviction = rpc_res->enable_disk_eviction;
    cfg.quota_bytes = rpc_res->quota_bytes;
    tl::expected<GetStorageConfigResponse, ErrorCode> out(std::move(cfg));
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<
    std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
    ErrorCode>
MasterClient::BatchQueryIp(const std::vector<UUID>& client_ids) {
    ScopedVLogTimer timer(1, "MasterClient::BatchQueryIp");
    timer.LogRequest("client_ids_count=", client_ids.size());

    pb::BatchQueryIpRequest req;
    req.client_ids.reserve(client_ids.size());
    for (const auto& id : client_ids) {
        req.client_ids.push_back(ToProto(id));
    }
    auto rpc_res =
        impl_->InvokeData<pb::ClusterService_Stub, pb::BatchQueryIpRequest,
                          pb::BatchQueryIpResponse>(
            "BatchQueryIp", metrics_, req,
            [](pb::ClusterService_Stub& stub, const pb::BatchQueryIpRequest& r,
               pb::BatchQueryIpResponse& resp) {
                return stub.BatchQueryIp(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>> out;
    out.reserve(rpc_res->entries.size());
    for (auto& entry : rpc_res->entries) {
        out.emplace(FromProtoOpt(entry.client_id), std::move(entry.endpoints));
    }
    tl::expected<
        std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
        ErrorCode>
        wrapped(std::move(out));
    timer.LogResponseExpected(wrapped);
    return wrapped;
}

tl::expected<void, ErrorCode> MasterClient::PublishGatherEndpoint(
    const std::string& owner, const std::string& endpoint, bool remove) {
    pb::PublishGatherEndpointRequest req;
    req.owner = owner;
    req.endpoint = endpoint;
    req.remove = remove;
    auto rpc_res =
        impl_->InvokeData<pb::ClusterService_Stub,
                          pb::PublishGatherEndpointRequest, pb::StatusResponse>(
            "PublishGatherEndpoint", metrics_, req,
            [](pb::ClusterService_Stub& stub,
               const pb::PublishGatherEndpointRequest& r,
               pb::StatusResponse& resp) {
                return stub.PublishGatherEndpoint(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    return ec == ErrorCode::OK ? tl::expected<void, ErrorCode>{}
                               : tl::make_unexpected(ec);
}

tl::expected<std::string, ErrorCode> MasterClient::ResolveGatherEndpoint(
    const std::string& owner) {
    pb::ResolveGatherEndpointRequest req;
    req.owner = owner;
    auto rpc_res = impl_->InvokeData<pb::ClusterService_Stub,
                                     pb::ResolveGatherEndpointRequest,
                                     pb::ResolveGatherEndpointResponse>(
        "ResolveGatherEndpoint", metrics_, req,
        [](pb::ClusterService_Stub& stub,
           const pb::ResolveGatherEndpointRequest& r,
           pb::ResolveGatherEndpointResponse& resp) {
            return stub.ResolveGatherEndpoint(r, resp);
        });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    return std::move(rpc_res->endpoint);
}

tl::expected<EngramControlResponse, ErrorCode> MasterClient::EngramControl(
    const EngramControlRequest& request) {
    pb::EngramControlRequest req = ToProto(request);
    auto rpc_res =
        impl_->InvokeData<pb::ClusterService_Stub, pb::EngramControlRequest,
                          pb::EngramControlResponse>(
            "EngramControl", metrics_, req,
            [](pb::ClusterService_Stub& stub, const pb::EngramControlRequest& r,
               pb::EngramControlResponse& resp) {
                return stub.EngramControl(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    return FromProto(*rpc_res);
}

// ============================================================================
// KvService (batch-only, AoS)
// ============================================================================

std::vector<tl::expected<bool, ErrorCode>> MasterClient::BatchExistKey(
    const std::vector<std::string>& object_keys,
    const GrantLeasePolicy& lease_policy) {
    ScopedVLogTimer timer(1, "MasterClient::BatchExistKey");
    timer.LogRequest("keys_count=", object_keys.size());

    static const auto* kMethod = FindKvMethodDescriptor("BatchExistKey");
    const BatchExistKeyRequestView req_view{
        .tenant_id = tenant_id_.value(),
        .lease_policy = ToProto(lease_policy),
        .keys = object_keys,
    };
    auto res = impl_->InvokeDataViewPooled<BatchExistKeyRequestView,
                                           pb::BatchExistKeyResponse>(
        kMethod, "BatchExistKey", metrics_, req_view,
        [&object_keys](pb::BatchExistKeyResponse& resp) {
            if (resp.results.size() != object_keys.size()) {
                return MakeUniformErrorBatch<bool>(object_keys.size(),
                                                   ErrorCode::RPC_FAIL);
            }
            std::vector<tl::expected<bool, ErrorCode>> out;
            out.reserve(resp.results.size());
            for (const auto& item : resp.results) {
                const ErrorCode ec = FromProtoError(item.error_code);
                if (ec == ErrorCode::OK) {
                    out.emplace_back(item.exists);
                } else {
                    out.emplace_back(tl::make_unexpected(ec));
                }
            }
            return out;
        });
    if (!res) {
        return MakeUniformErrorBatch<bool>(object_keys.size(), res.error());
    }
    timer.LogResponse("result=", res->size(), " keys");
    return std::move(*res);
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
MasterClient::BatchGetReplicaList(const std::vector<std::string>& object_keys,
                                  bool read_only) {
    return BatchGetReplicaList(object_keys, tenant_id_.value(), read_only);
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
MasterClient::BatchGetReplicaList(const std::vector<std::string>& object_keys,
                                  const std::string& tenant_id,
                                  bool read_only) {
    ScopedVLogTimer timer(1, "MasterClient::BatchGetReplicaList");
    timer.LogRequest("keys_count=", object_keys.size(),
                     ", tenant_id=", tenant_id, ", read_only=", read_only);

    static const auto* kMethod = FindKvMethodDescriptor("BatchGetReplicaList");
    const BatchGetReplicaListRequestView req_view{
        .tenant_id = tenant_id,
        .read_only = read_only,
        .keys = object_keys,
    };
    auto res = impl_->InvokeDataViewPooled<BatchGetReplicaListRequestView,
                                           pb::BatchGetReplicaListResponse>(
        kMethod, "BatchGetReplicaList", metrics_, req_view,
        [&object_keys](pb::BatchGetReplicaListResponse& resp) {
            if (resp.results.size() != object_keys.size()) {
                return MakeUniformErrorBatch<GetReplicaListResponse>(
                    object_keys.size(), ErrorCode::RPC_FAIL);
            }
            std::vector<tl::expected<GetReplicaListResponse, ErrorCode>> out;
            out.reserve(resp.results.size());
            const bool has_resolved_tenant = !resp.resolved_tenant_id.empty();
            for (auto& item : resp.results) {
                const ErrorCode ec = FromProtoError(item.error_code);
                if (ec != ErrorCode::OK) {
                    out.emplace_back(tl::make_unexpected(ec));
                    continue;
                }
                std::vector<Replica::Descriptor> reps;
                reps.reserve(item.replicas.size());
                bool bad_replica = false;
                for (auto& rep : item.replicas) {
                    if (!HasValidReplicaBackend(rep)) {
                        bad_replica = true;
                        break;
                    }
                    reps.push_back(FromProto(std::move(rep)));
                }
                if (bad_replica) {
                    out.emplace_back(tl::make_unexpected(ErrorCode::RPC_FAIL));
                    continue;
                }
                GetReplicaListResponse entry(std::move(reps), item.lease_ttl_ms,
                                             item.object_checksum);
                if (has_resolved_tenant) {
                    entry.resolved_tenant_id = resp.resolved_tenant_id;
                }
                out.emplace_back(std::move(entry));
            }
            return out;
        });
    if (!res) {
        return MakeUniformErrorBatch<GetReplicaListResponse>(object_keys.size(),
                                                             res.error());
    }
    timer.LogResponse("result=", res->size(), " operations");
    return std::move(*res);
}

tl::expected<std::unordered_map<std::string, std::vector<Replica::Descriptor>>,
             ErrorCode>
MasterClient::GetReplicaListByRegex(const std::string& pattern) {
    ScopedVLogTimer timer(1, "MasterClient::GetReplicaListByRegex");
    timer.LogRequest("pattern=", pattern);

    pb::GetReplicaListByRegexRequest req;
    req.tenant_id = tenant_id_.value();
    req.pattern = pattern;
    auto rpc_res =
        impl_->InvokeData<pb::KvService_Stub, pb::GetReplicaListByRegexRequest,
                          pb::GetReplicaListByRegexResponse>(
            "GetReplicaListByRegex", metrics_, req,
            [](pb::KvService_Stub& stub,
               const pb::GetReplicaListByRegexRequest& r,
               pb::GetReplicaListByRegexResponse& resp) {
                return stub.GetReplicaListByRegex(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    std::unordered_map<std::string, std::vector<Replica::Descriptor>> map;
    map.reserve(rpc_res->entries.size());
    for (auto& entry : rpc_res->entries) {
        std::vector<Replica::Descriptor> reps;
        reps.reserve(entry.replicas.size());
        for (auto& rep : entry.replicas) {
            if (!HasValidReplicaBackend(rep)) {
                return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
            reps.push_back(FromProto(std::move(rep)));
        }
        map.emplace(std::move(entry.key), std::move(reps));
    }
    tl::expected<
        std::unordered_map<std::string, std::vector<Replica::Descriptor>>,
        ErrorCode>
        out(std::move(map));
    timer.LogResponseExpected(out);
    return out;
}

std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
MasterClient::BatchPutStart(const std::vector<PutStartItem>& items,
                            const ReplicateConfig& policy, bool upsert) {
    ScopedVLogTimer timer(1, "MasterClient::BatchPutStart");
    timer.LogRequest("items_count=", items.size(), ", upsert=", upsert);

    static const auto* kMethod = FindKvMethodDescriptor("BatchPutStart");
    const BatchPutStartRequestView req_view{
        .client_id = ToProto(client_id_),
        .tenant_id = tenant_id_.value(),
        .upsert = upsert,
        .policy = ToProtoPolicy(policy),
        .items = items,
    };
    auto res = impl_->InvokeDataViewPooled<BatchPutStartRequestView,
                                           pb::BatchPutStartResponse>(
        kMethod, "BatchPutStart", metrics_, req_view,
        [&items](pb::BatchPutStartResponse& resp) {
            if (resp.results.size() != items.size()) {
                return MakeUniformErrorBatch<std::vector<Replica::Descriptor>>(
                    items.size(), ErrorCode::RPC_FAIL);
            }
            std::vector<
                tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
                out;
            out.reserve(resp.results.size());
            for (auto& r : resp.results) {
                const ErrorCode ec = FromProtoError(r.error_code);
                if (ec != ErrorCode::OK) {
                    out.emplace_back(tl::make_unexpected(ec));
                    continue;
                }
                std::vector<Replica::Descriptor> reps;
                reps.reserve(r.replicas.size());
                bool bad_replica = false;
                for (auto& rep : r.replicas) {
                    if (!HasValidReplicaBackend(rep)) {
                        bad_replica = true;
                        break;
                    }
                    reps.push_back(FromProto(std::move(rep)));
                }
                if (bad_replica) {
                    out.emplace_back(tl::make_unexpected(ErrorCode::RPC_FAIL));
                    continue;
                }
                out.emplace_back(std::move(reps));
            }
            return out;
        });
    if (!res) {
        return MakeUniformErrorBatch<std::vector<Replica::Descriptor>>(
            items.size(), res.error());
    }
    timer.LogResponse("result=", res->size(), " operations");
    return std::move(*res);
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchPutEnd(
    const std::vector<ObjectMeta>& object_metas, ReplicaType replica_type,
    bool upsert) {
    ScopedVLogTimer timer(1, "MasterClient::BatchPutEnd");
    timer.LogRequest("keys_count=", object_metas.size(), ", upsert=", upsert);

    static const auto* kMethod = FindKvMethodDescriptor("BatchPutFinish");
    const BatchPutFinishEndRequestView req_view{
        .client_id = ToProto(client_id_),
        .tenant_id = tenant_id_.value(),
        .replica_type = ToProto(replica_type),
        .upsert = upsert,
        .action = pb::PutFinishAction::PUT_COMMIT,
        .items = object_metas,
    };
    auto res = impl_->InvokeDataViewPooled<BatchPutFinishEndRequestView,
                                           pb::BatchStatusResponse>(
        kMethod, "BatchPutEnd", metrics_, req_view,
        [&object_metas](pb::BatchStatusResponse& resp) {
            return ParseBatchStatusResponse(object_metas.size(), resp);
        });
    if (!res) {
        return MakeUniformErrorBatch<void>(object_metas.size(), res.error());
    }
    timer.LogResponse("result=", res->size(), " operations");
    return std::move(*res);
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchPutRevoke(
    const std::vector<PutRevokeItem>& items, ReplicaType replica_type,
    bool upsert) {
    ScopedVLogTimer timer(1, "MasterClient::BatchPutRevoke");
    timer.LogRequest("items_count=", items.size(), ", upsert=", upsert);

    static const auto* kMethod = FindKvMethodDescriptor("BatchPutFinish");
    const BatchPutFinishRevokeRequestView req_view{
        .client_id = ToProto(client_id_),
        .tenant_id = tenant_id_.value(),
        .replica_type = ToProto(replica_type),
        .upsert = upsert,
        .action = pb::PutFinishAction::PUT_REVOKE,
        .items = items,
    };
    auto res = impl_->InvokeDataViewPooled<BatchPutFinishRevokeRequestView,
                                           pb::BatchStatusResponse>(
        kMethod, "BatchPutRevoke", metrics_, req_view,
        [&items](pb::BatchStatusResponse& resp) {
            return ParseBatchStatusResponse(items.size(), resp);
        });
    if (!res) {
        return MakeUniformErrorBatch<void>(items.size(), res.error());
    }
    timer.LogResponse("result=", res->size(), " operations");
    return std::move(*res);
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchRemove(
    const std::vector<std::string>& keys, bool force) {
    ScopedVLogTimer timer(1, "MasterClient::BatchRemove");
    timer.LogRequest("keys_count=", keys.size(), ", force=", force);

    static const auto* kMethod = FindKvMethodDescriptor("BatchRemove");
    const BatchRemoveRequestView req_view{
        .tenant_id = tenant_id_.value(),
        .force = force,
        .keys = keys,
    };
    auto res = impl_->InvokeDataViewPooled<BatchRemoveRequestView,
                                           pb::BatchStatusResponse>(
        kMethod, "BatchRemove", metrics_, req_view,
        [&keys](pb::BatchStatusResponse& resp) {
            return ParseBatchStatusResponse(keys.size(), resp);
        });
    if (!res) {
        return MakeUniformErrorBatch<void>(keys.size(), res.error());
    }
    timer.LogResponse("result=", res->size(), " operations");
    return std::move(*res);
}

tl::expected<long, ErrorCode> MasterClient::RemoveByRegex(
    const std::string& pattern, bool force) {
    ScopedVLogTimer timer(1, "MasterClient::RemoveByRegex");
    timer.LogRequest("pattern=", pattern, ", force=", force);

    pb::RemoveMatchingRequest req;
    req.tenant_id = tenant_id_.value();
    req.force = force;
    req.pattern = pattern;
    auto rpc_res =
        impl_->InvokeData<pb::KvService_Stub, pb::RemoveMatchingRequest,
                          pb::RemoveCountResponse>(
            "RemoveByRegex", metrics_, req,
            [](pb::KvService_Stub& stub, const pb::RemoveMatchingRequest& r,
               pb::RemoveCountResponse& resp) {
                return stub.RemoveMatching(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    tl::expected<long, ErrorCode> out(
        static_cast<long>(rpc_res->removed_count));
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<long, ErrorCode> MasterClient::RemoveAll(bool force) {
    ScopedVLogTimer timer(1, "MasterClient::RemoveAll");
    timer.LogRequest("force=", force);

    pb::RemoveMatchingRequest req;
    req.tenant_id = tenant_id_.value();
    req.force = force;
    auto rpc_res =
        impl_->InvokeData<pb::KvService_Stub, pb::RemoveMatchingRequest,
                          pb::RemoveCountResponse>(
            "RemoveAll", metrics_, req,
            [](pb::KvService_Stub& stub, const pb::RemoveMatchingRequest& r,
               pb::RemoveCountResponse& resp) {
                return stub.RemoveMatching(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    tl::expected<long, ErrorCode> out(
        static_cast<long>(rpc_res->removed_count));
    timer.LogResponseExpected(out);
    return out;
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchUpdateSoftPin(
    const std::vector<std::string>& keys, uint64_t ttl_ms) {
    ScopedVLogTimer timer(1, "MasterClient::BatchUpdateSoftPin");
    timer.LogRequest("keys_count=", keys.size(), ", ttl_ms=", ttl_ms);

    static const auto* kMethod = FindKvMethodDescriptor("BatchUpdateSoftPin");
    const BatchUpdateSoftPinRequestView req_view{
        .tenant_id = tenant_id_.value(),
        .ttl_ms = ttl_ms,
        .keys = keys,
    };
    auto res = impl_->InvokeDataViewPooled<BatchUpdateSoftPinRequestView,
                                           pb::BatchStatusResponse>(
        kMethod, "BatchUpdateSoftPin", metrics_, req_view,
        [&keys](pb::BatchStatusResponse& resp) {
            return ParseBatchStatusResponse(keys.size(), resp);
        });
    if (!res) {
        return MakeUniformErrorBatch<void>(keys.size(), res.error());
    }
    timer.LogResponse("result=", res->size(), " operations");
    return std::move(*res);
}

tl::expected<std::vector<std::string>, ErrorCode>
MasterClient::BatchReplicaClear(const std::vector<std::string>& object_keys,
                                const UUID& client_id,
                                const std::string& segment_name) {
    ScopedVLogTimer timer(1, "MasterClient::BatchReplicaClear");
    timer.LogRequest("object_keys_count=", object_keys.size(),
                     ", client_id=", client_id,
                     ", segment_name=", segment_name);

    static const auto* kMethod = FindKvMethodDescriptor("BatchReplicaClear");
    const BatchReplicaClearRequestView req_view{
        .client_id = ToProto(client_id),
        .tenant_id = tenant_id_.value(),
        .segment_name = segment_name,
        .object_keys = object_keys,
    };
    auto res = impl_->InvokeDataViewPooled<BatchReplicaClearRequestView,
                                           pb::BatchReplicaClearResponse>(
        kMethod, "BatchReplicaClear", metrics_, req_view,
        [](pb::BatchReplicaClearResponse& resp)
            -> tl::expected<std::vector<std::string>, ErrorCode> {
            const ErrorCode ec = FromProtoError(resp.error_code);
            if (ec != ErrorCode::OK) {
                return tl::make_unexpected(ec);
            }
            return std::move(resp.cleared_keys);
        });
    if (!res) {
        return tl::make_unexpected(res.error());
    }
    timer.LogResponseExpected(*res);
    return std::move(*res);
}

std::vector<tl::expected<bool, ErrorCode>> MasterClient::BatchEvictDiskReplica(
    const std::vector<EvictDiskReplicaItem>& items, ReplicaType replica_type) {
    return BatchEvictDiskReplica(items, tenant_id_.value(), replica_type);
}

std::vector<tl::expected<bool, ErrorCode>> MasterClient::BatchEvictDiskReplica(
    const std::vector<EvictDiskReplicaItem>& items,
    const std::string& tenant_id, ReplicaType replica_type) {
    ScopedVLogTimer timer(1, "MasterClient::BatchEvictDiskReplica");
    timer.LogRequest("items_count=", items.size(), ", tenant_id=", tenant_id,
                     ", replica_type=", replica_type);

    pb::BatchEvictDiskReplicaRequest req;
    req.client_id = ToProto(client_id_);
    req.tenant_id = tenant_id;
    req.replica_type = ToProto(replica_type);
    req.items.reserve(items.size());
    for (const auto& item : items) {
        req.items.push_back(ToProto(item));
    }
    auto rpc_res =
        impl_->InvokeData<pb::KvService_Stub, pb::BatchEvictDiskReplicaRequest,
                          pb::BatchEvictDiskReplicaResponse>(
            "BatchEvictDiskReplica", metrics_, req,
            [](pb::KvService_Stub& stub,
               const pb::BatchEvictDiskReplicaRequest& r,
               pb::BatchEvictDiskReplicaResponse& resp) {
                return stub.BatchEvictDiskReplica(r, resp);
            });
    if (!rpc_res) {
        return MakeUniformErrorBatch<bool>(items.size(), rpc_res.error());
    }
    if (rpc_res->results.size() != items.size()) {
        return MakeUniformErrorBatch<bool>(items.size(), ErrorCode::RPC_FAIL);
    }
    std::vector<tl::expected<bool, ErrorCode>> out;
    out.reserve(rpc_res->results.size());
    for (const auto& r : rpc_res->results) {
        const ErrorCode ec = FromProtoError(r.error_code);
        if (ec == ErrorCode::OK) {
            out.emplace_back(r.evicted);
        } else {
            out.emplace_back(tl::make_unexpected(ec));
        }
    }
    timer.LogResponse("result=", out.size(), " operations");
    return out;
}

std::vector<tl::expected<void, ErrorCode>>
MasterClient::BatchInvalidateSharedKv(
    const std::vector<InvalidateSharedKvItem>& items) {
    ScopedVLogTimer timer(1, "MasterClient::BatchInvalidateSharedKv");
    timer.LogRequest("items_count=", items.size(),
                     ", tenant_id=", tenant_id_.value());

    pb::BatchInvalidateSharedKvRequest req;
    req.tenant_id = tenant_id_.value();
    req.items.reserve(items.size());
    for (const auto& item : items) {
        req.items.push_back(ToProto(item));
    }
    auto rpc_res =
        impl_
            ->InvokeData<pb::KvService_Stub, pb::BatchInvalidateSharedKvRequest,
                         pb::BatchStatusResponse>(
                "BatchInvalidateSharedKv", metrics_, req,
                [](pb::KvService_Stub& stub,
                   const pb::BatchInvalidateSharedKvRequest& r,
                   pb::BatchStatusResponse& resp) {
                    return stub.BatchInvalidateSharedKv(r, resp);
                });
    if (!rpc_res) {
        return MakeUniformErrorBatch<void>(items.size(), rpc_res.error());
    }
    auto out = ParseBatchStatusResponse(items.size(), *rpc_res);
    timer.LogResponse("result=", out.size(), " operations");
    return out;
}

// ============================================================================
// OffloadPromotionService
// ============================================================================

tl::expected<void, ErrorCode> MasterClient::MountLocalDiskSegment(
    const UUID& client_id, bool enable_offloading,
    std::optional<int64_t> ssd_total_capacity_bytes) {
    ScopedVLogTimer timer(1, "MasterClient::MountLocalDiskSegment");
    timer.LogRequest("client_id=", client_id,
                     ", enable_offloading=", enable_offloading);

    pb::MountSegmentsRequest req;
    req.client_id = ToProto(client_id);
    auto& ld = req.mutable_local_disk();
    ld.enable_offloading = enable_offloading;
    ld.ssd_total_capacity_bytes = ssd_total_capacity_bytes;
    auto rpc_res = impl_->InvokeData<
        pb::ClusterService_Stub, pb::MountSegmentsRequest, pb::StatusResponse>(
        "MountLocalDiskSegment", metrics_, req,
        [](pb::ClusterService_Stub& stub, const pb::MountSegmentsRequest& r,
           pb::StatusResponse& resp) { return stub.MountSegments(r, resp); });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    tl::expected<void, ErrorCode> out = ec == ErrorCode::OK
                                            ? tl::expected<void, ErrorCode>{}
                                            : tl::make_unexpected(ec);
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<void, ErrorCode> MasterClient::UnmountLocalDiskSegment(
    const UUID& client_id) {
    ScopedVLogTimer timer(1, "MasterClient::UnmountLocalDiskSegment");
    timer.LogRequest("client_id=", client_id);

    pb::UnmountSegmentRequest req;
    req.client_id = ToProto(client_id);
    req.mutable_local_disk();
    auto rpc_res = impl_->InvokeData<
        pb::ClusterService_Stub, pb::UnmountSegmentRequest, pb::StatusResponse>(
        "UnmountLocalDiskSegment", metrics_, req,
        [](pb::ClusterService_Stub& stub, const pb::UnmountSegmentRequest& r,
           pb::StatusResponse& resp) { return stub.UnmountSegment(r, resp); });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    tl::expected<void, ErrorCode> out = ec == ErrorCode::OK
                                            ? tl::expected<void, ErrorCode>{}
                                            : tl::make_unexpected(ec);
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<std::vector<OffloadTaskItem>, ErrorCode>
MasterClient::OffloadObjectHeartbeat(const UUID& client_id,
                                     bool enable_offloading) {
    ScopedVLogTimer timer(1, "MasterClient::OffloadObjectHeartbeat");
    timer.LogRequest("client_id=", client_id,
                     ", enable_offloading=", enable_offloading);

    pb::PollStorageTasksRequest req;
    req.client_id = ToProto(client_id);
    req.kind = pb::StorageTaskKind::STORAGE_TASK_OFFLOAD;
    req.enable_offloading = enable_offloading;
    auto rpc_res = impl_->InvokeData<pb::OffloadPromotionService_Stub,
                                     pb::PollStorageTasksRequest,
                                     pb::PollStorageTasksResponse>(
        "OffloadObjectHeartbeat", metrics_, req,
        [](pb::OffloadPromotionService_Stub& stub,
           const pb::PollStorageTasksRequest& r,
           pb::PollStorageTasksResponse& resp) {
            return stub.PollStorageTasks(r, resp);
        });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    std::vector<OffloadTaskItem> tasks;
    tasks.reserve(rpc_res->tasks.size());
    for (const auto& t : rpc_res->tasks) {
        tasks.push_back(FromProtoOffloadTask(t));
    }
    return tasks;
}

tl::expected<void, ErrorCode> MasterClient::NotifyOffloadSuccess(
    const UUID& client_id, const std::vector<OffloadSuccessItem>& items) {
    ScopedVLogTimer timer(1, "MasterClient::NotifyOffloadSuccess");
    timer.LogRequest("client_id=", client_id, ", items_count=", items.size());

    pb::NotifyOffloadSuccessRequest req;
    req.client_id = ToProto(client_id);
    req.items.reserve(items.size());
    for (const auto& item : items) {
        req.items.push_back(ToProto(item));
    }
    auto rpc_res =
        impl_->InvokeData<pb::OffloadPromotionService_Stub,
                          pb::NotifyOffloadSuccessRequest, pb::StatusResponse>(
            "NotifyOffloadSuccess", metrics_, req,
            [](pb::OffloadPromotionService_Stub& stub,
               const pb::NotifyOffloadSuccessRequest& r,
               pb::StatusResponse& resp) {
                return stub.NotifyOffloadSuccess(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    tl::expected<void, ErrorCode> out = ec == ErrorCode::OK
                                            ? tl::expected<void, ErrorCode>{}
                                            : tl::make_unexpected(ec);
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<std::vector<PromotionTaskItem>, ErrorCode>
MasterClient::PromotionObjectHeartbeat(const UUID& client_id) {
    ScopedVLogTimer timer(1, "MasterClient::PromotionObjectHeartbeat");
    timer.LogRequest("client_id=", client_id);

    pb::PollStorageTasksRequest req;
    req.client_id = ToProto(client_id);
    req.kind = pb::StorageTaskKind::STORAGE_TASK_PROMOTION;
    auto rpc_res = impl_->InvokeData<pb::OffloadPromotionService_Stub,
                                     pb::PollStorageTasksRequest,
                                     pb::PollStorageTasksResponse>(
        "PromotionObjectHeartbeat", metrics_, req,
        [](pb::OffloadPromotionService_Stub& stub,
           const pb::PollStorageTasksRequest& r,
           pb::PollStorageTasksResponse& resp) {
            return stub.PollStorageTasks(r, resp);
        });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    std::vector<PromotionTaskItem> tasks;
    tasks.reserve(rpc_res->tasks.size());
    for (const auto& t : rpc_res->tasks) {
        tasks.push_back(FromProtoPromotionTask(t));
    }
    return tasks;
}

tl::expected<void, ErrorCode> MasterClient::RegisterPrefetchTask(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "MasterClient::RegisterPrefetchTask");
    timer.LogRequest("client_id=", client_id, ", key=", key);

    pb::RegisterPrefetchTaskRequest req;
    req.client_id = ToProto(client_id);
    req.key = key;
    req.tenant_id = tenant_id;
    auto rpc_res =
        impl_->InvokeData<pb::OffloadPromotionService_Stub,
                          pb::RegisterPrefetchTaskRequest, pb::StatusResponse>(
            "RegisterPrefetchTask", metrics_, req,
            [](pb::OffloadPromotionService_Stub& stub,
               const pb::RegisterPrefetchTaskRequest& r,
               pb::StatusResponse& resp) {
                return stub.RegisterPrefetchTask(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    tl::expected<void, ErrorCode> out = ec == ErrorCode::OK
                                            ? tl::expected<void, ErrorCode>{}
                                            : tl::make_unexpected(ec);
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<PromotionAllocStartResponse, ErrorCode>
MasterClient::PromotionAllocStart(
    const UUID& client_id, const std::string& key, uint64_t size,
    const std::vector<std::string>& preferred_segments) {
    return PromotionAllocStart(client_id, key, tenant_id_.value(), size,
                               preferred_segments);
}

tl::expected<PromotionAllocStartResponse, ErrorCode>
MasterClient::PromotionAllocStart(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    uint64_t size, const std::vector<std::string>& preferred_segments) {
    ScopedVLogTimer timer(1, "MasterClient::PromotionAllocStart");
    timer.LogRequest("client_id=", client_id, ", key=", key,
                     ", tenant_id=", tenant_id, ", size=", size,
                     ", preferred_count=", preferred_segments.size());

    pb::PromotionAllocStartRequest req;
    req.client_id = ToProto(client_id);
    req.key = key;
    req.tenant_id = tenant_id;
    req.size = size;
    req.preferred_segments = preferred_segments;
    auto rpc_res = impl_->InvokeData<pb::OffloadPromotionService_Stub,
                                     pb::PromotionAllocStartRequest,
                                     pb::PromotionAllocStartResponse>(
        "PromotionAllocStart", metrics_, req,
        [](pb::OffloadPromotionService_Stub& stub,
           const pb::PromotionAllocStartRequest& r,
           pb::PromotionAllocStartResponse& resp) {
            return stub.PromotionAllocStart(r, resp);
        });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    if (!rpc_res->memory_descriptor ||
        !HasValidReplicaBackend(*rpc_res->memory_descriptor)) {
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    PromotionAllocStartResponse out;
    out.memory_descriptor = FromProto(*rpc_res->memory_descriptor);
    tl::expected<PromotionAllocStartResponse, ErrorCode> wrapped(
        std::move(out));
    timer.LogResponseExpected(wrapped);
    return wrapped;
}

tl::expected<void, ErrorCode> MasterClient::NotifyPromotionSuccess(
    const UUID& client_id, const std::string& key) {
    return NotifyPromotionSuccess(client_id, key, tenant_id_.value());
}

tl::expected<void, ErrorCode> MasterClient::NotifyPromotionSuccess(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "MasterClient::NotifyPromotionSuccess");
    timer.LogRequest("client_id=", client_id, ", key=", key,
                     ", tenant_id=", tenant_id);

    pb::NotifyPromotionResultRequest req;
    req.client_id = ToProto(client_id);
    req.key = key;
    req.tenant_id = tenant_id;
    req.success = true;
    auto rpc_res =
        impl_->InvokeData<pb::OffloadPromotionService_Stub,
                          pb::NotifyPromotionResultRequest, pb::StatusResponse>(
            "NotifyPromotionSuccess", metrics_, req,
            [](pb::OffloadPromotionService_Stub& stub,
               const pb::NotifyPromotionResultRequest& r,
               pb::StatusResponse& resp) {
                return stub.NotifyPromotionResult(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    tl::expected<void, ErrorCode> out = ec == ErrorCode::OK
                                            ? tl::expected<void, ErrorCode>{}
                                            : tl::make_unexpected(ec);
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<void, ErrorCode> MasterClient::NotifyPromotionFailure(
    const UUID& client_id, const std::string& key) {
    return NotifyPromotionFailure(client_id, key, tenant_id_.value());
}

tl::expected<void, ErrorCode> MasterClient::NotifyPromotionFailure(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "MasterClient::NotifyPromotionFailure");
    timer.LogRequest("client_id=", client_id, ", key=", key,
                     ", tenant_id=", tenant_id);

    pb::NotifyPromotionResultRequest req;
    req.client_id = ToProto(client_id);
    req.key = key;
    req.tenant_id = tenant_id;
    req.success = false;
    auto rpc_res =
        impl_->InvokeData<pb::OffloadPromotionService_Stub,
                          pb::NotifyPromotionResultRequest, pb::StatusResponse>(
            "NotifyPromotionFailure", metrics_, req,
            [](pb::OffloadPromotionService_Stub& stub,
               const pb::NotifyPromotionResultRequest& r,
               pb::StatusResponse& resp) {
                return stub.NotifyPromotionResult(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    tl::expected<void, ErrorCode> out = ec == ErrorCode::OK
                                            ? tl::expected<void, ErrorCode>{}
                                            : tl::make_unexpected(ec);
    timer.LogResponseExpected(out);
    return out;
}

// ============================================================================
// TaskDrainService
// ============================================================================

tl::expected<CopyStartResponse, ErrorCode> MasterClient::CopyStart(
    const std::string& key, const std::string& tenant_id,
    const std::string& src_segment,
    const std::vector<std::string>& tgt_segments,
    const std::optional<UUID>& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    ScopedVLogTimer timer(1, "MasterClient::CopyStart");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id,
                     ", src_segment=", src_segment,
                     ", tgt_segments_count=", tgt_segments.size());

    pb::TransferReplicaStartRequest req;
    req.client_id = ToProto(client_id_);
    req.op = pb::TaskType::TASK_TYPE_REPLICA_COPY;
    req.key = key;
    req.tenant_id = tenant_id;
    req.src_segment = src_segment;
    req.tgt_segments = tgt_segments;
    if (dynamic_replication_lease_id &&
        *dynamic_replication_lease_id != UUID{}) {
        pb::DynamicReplicationFence fence;
        fence.lease_id = ToProto(*dynamic_replication_lease_id);
        fence.version_epoch = dynamic_replication_version_epoch;
        req.dynamic_replication = fence;
    }
    auto rpc_res = impl_->InvokeData<pb::TaskDrainService_Stub,
                                     pb::TransferReplicaStartRequest,
                                     pb::TransferReplicaStartResponse>(
        "CopyStart", metrics_, req,
        [](pb::TaskDrainService_Stub& stub,
           const pb::TransferReplicaStartRequest& r,
           pb::TransferReplicaStartResponse& resp) {
            return stub.TransferReplicaStart(r, resp);
        });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    if (!rpc_res->source || !HasValidReplicaBackend(*rpc_res->source)) {
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    CopyStartResponse out;
    out.source = FromProto(*rpc_res->source);
    out.targets.reserve(rpc_res->targets.size());
    for (const auto& t : rpc_res->targets) {
        if (!HasValidReplicaBackend(t)) {
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        out.targets.push_back(FromProto(t));
    }
    tl::expected<CopyStartResponse, ErrorCode> wrapped(std::move(out));
    timer.LogResponseExpected(wrapped);
    return wrapped;
}

tl::expected<void, ErrorCode> MasterClient::CopyEnd(
    const std::string& key, const std::string& tenant_id,
    const std::optional<UUID>& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    ScopedVLogTimer timer(1, "MasterClient::CopyEnd");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id);

    pb::TransferReplicaFinishRequest req;
    req.client_id = ToProto(client_id_);
    req.op = pb::TaskType::TASK_TYPE_REPLICA_COPY;
    req.revoke = false;
    req.key = key;
    req.tenant_id = tenant_id;
    if (dynamic_replication_lease_id &&
        *dynamic_replication_lease_id != UUID{}) {
        pb::DynamicReplicationFence fence;
        fence.lease_id = ToProto(*dynamic_replication_lease_id);
        fence.version_epoch = dynamic_replication_version_epoch;
        req.dynamic_replication = fence;
    }
    auto rpc_res =
        impl_->InvokeData<pb::TaskDrainService_Stub,
                          pb::TransferReplicaFinishRequest, pb::StatusResponse>(
            "CopyEnd", metrics_, req,
            [](pb::TaskDrainService_Stub& stub,
               const pb::TransferReplicaFinishRequest& r,
               pb::StatusResponse& resp) {
                return stub.TransferReplicaFinish(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    tl::expected<void, ErrorCode> out = ec == ErrorCode::OK
                                            ? tl::expected<void, ErrorCode>{}
                                            : tl::make_unexpected(ec);
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<void, ErrorCode> MasterClient::CopyRevoke(
    const std::string& key, const std::string& tenant_id,
    const std::optional<UUID>& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    ScopedVLogTimer timer(1, "MasterClient::CopyRevoke");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id);

    pb::TransferReplicaFinishRequest req;
    req.client_id = ToProto(client_id_);
    req.op = pb::TaskType::TASK_TYPE_REPLICA_COPY;
    req.revoke = true;
    req.key = key;
    req.tenant_id = tenant_id;
    if (dynamic_replication_lease_id &&
        *dynamic_replication_lease_id != UUID{}) {
        pb::DynamicReplicationFence fence;
        fence.lease_id = ToProto(*dynamic_replication_lease_id);
        fence.version_epoch = dynamic_replication_version_epoch;
        req.dynamic_replication = fence;
    }
    auto rpc_res =
        impl_->InvokeData<pb::TaskDrainService_Stub,
                          pb::TransferReplicaFinishRequest, pb::StatusResponse>(
            "CopyRevoke", metrics_, req,
            [](pb::TaskDrainService_Stub& stub,
               const pb::TransferReplicaFinishRequest& r,
               pb::StatusResponse& resp) {
                return stub.TransferReplicaFinish(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    tl::expected<void, ErrorCode> out = ec == ErrorCode::OK
                                            ? tl::expected<void, ErrorCode>{}
                                            : tl::make_unexpected(ec);
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<MoveStartResponse, ErrorCode> MasterClient::MoveStart(
    const std::string& key, const std::string& tenant_id,
    const std::string& src_segment, const std::string& tgt_segment) {
    ScopedVLogTimer timer(1, "MasterClient::MoveStart");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id,
                     ", src_segment=", src_segment,
                     ", tgt_segment=", tgt_segment);

    pb::TransferReplicaStartRequest req;
    req.client_id = ToProto(client_id_);
    req.op = pb::TaskType::TASK_TYPE_REPLICA_MOVE;
    req.key = key;
    req.tenant_id = tenant_id;
    req.src_segment = src_segment;
    if (!tgt_segment.empty()) {
        req.tgt_segments.push_back(tgt_segment);
    }
    auto rpc_res = impl_->InvokeData<pb::TaskDrainService_Stub,
                                     pb::TransferReplicaStartRequest,
                                     pb::TransferReplicaStartResponse>(
        "MoveStart", metrics_, req,
        [](pb::TaskDrainService_Stub& stub,
           const pb::TransferReplicaStartRequest& r,
           pb::TransferReplicaStartResponse& resp) {
            return stub.TransferReplicaStart(r, resp);
        });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    if (!rpc_res->source || !HasValidReplicaBackend(*rpc_res->source)) {
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    MoveStartResponse out;
    out.source = FromProto(*rpc_res->source);
    if (!rpc_res->targets.empty()) {
        if (!HasValidReplicaBackend(rpc_res->targets.front())) {
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        out.target = FromProto(rpc_res->targets.front());
    }
    tl::expected<MoveStartResponse, ErrorCode> wrapped(std::move(out));
    timer.LogResponseExpected(wrapped);
    return wrapped;
}

tl::expected<void, ErrorCode> MasterClient::MoveEnd(
    const std::string& key, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "MasterClient::MoveEnd");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id);

    pb::TransferReplicaFinishRequest req;
    req.client_id = ToProto(client_id_);
    req.op = pb::TaskType::TASK_TYPE_REPLICA_MOVE;
    req.revoke = false;
    req.key = key;
    req.tenant_id = tenant_id;
    auto rpc_res =
        impl_->InvokeData<pb::TaskDrainService_Stub,
                          pb::TransferReplicaFinishRequest, pb::StatusResponse>(
            "MoveEnd", metrics_, req,
            [](pb::TaskDrainService_Stub& stub,
               const pb::TransferReplicaFinishRequest& r,
               pb::StatusResponse& resp) {
                return stub.TransferReplicaFinish(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    tl::expected<void, ErrorCode> out = ec == ErrorCode::OK
                                            ? tl::expected<void, ErrorCode>{}
                                            : tl::make_unexpected(ec);
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<void, ErrorCode> MasterClient::MoveRevoke(
    const std::string& key, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "MasterClient::MoveRevoke");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id);

    pb::TransferReplicaFinishRequest req;
    req.client_id = ToProto(client_id_);
    req.op = pb::TaskType::TASK_TYPE_REPLICA_MOVE;
    req.revoke = true;
    req.key = key;
    req.tenant_id = tenant_id;
    auto rpc_res =
        impl_->InvokeData<pb::TaskDrainService_Stub,
                          pb::TransferReplicaFinishRequest, pb::StatusResponse>(
            "MoveRevoke", metrics_, req,
            [](pb::TaskDrainService_Stub& stub,
               const pb::TransferReplicaFinishRequest& r,
               pb::StatusResponse& resp) {
                return stub.TransferReplicaFinish(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    tl::expected<void, ErrorCode> out = ec == ErrorCode::OK
                                            ? tl::expected<void, ErrorCode>{}
                                            : tl::make_unexpected(ec);
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<UUID, ErrorCode> MasterClient::CreateCopyTask(
    const std::string& key, const std::vector<std::string>& targets) {
    return CreateCopyTask(key, tenant_id_.value(), targets);
}

tl::expected<UUID, ErrorCode> MasterClient::CreateCopyTask(
    const std::string& key, const std::string& tenant_id,
    const std::vector<std::string>& targets) {
    ScopedVLogTimer timer(1, "MasterClient::CreateCopyTask");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id,
                     ", targets_size=", targets.size());

    pb::CreateTaskRequest req;
    req.key = key;
    req.tenant_id = tenant_id;
    req.mutable_copy().targets = targets;
    auto rpc_res = impl_->InvokeData<pb::TaskDrainService_Stub,
                                     pb::CreateTaskRequest, pb::UuidResponse>(
        "CreateCopyTask", metrics_, req,
        [](pb::TaskDrainService_Stub& stub, const pb::CreateTaskRequest& r,
           pb::UuidResponse& resp) { return stub.CreateTask(r, resp); });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    if (!rpc_res->value) {
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    tl::expected<UUID, ErrorCode> out(FromProto(*rpc_res->value));
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<UUID, ErrorCode> MasterClient::CreateMoveTask(
    const std::string& key, const std::string& source,
    const std::string& target) {
    return CreateMoveTask(key, tenant_id_.value(), source, target);
}

tl::expected<UUID, ErrorCode> MasterClient::CreateMoveTask(
    const std::string& key, const std::string& tenant_id,
    const std::string& source, const std::string& target) {
    ScopedVLogTimer timer(1, "MasterClient::CreateMoveTask");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id,
                     ", source=", source, ", target=", target);

    pb::CreateTaskRequest req;
    req.key = key;
    req.tenant_id = tenant_id;
    auto& move = req.mutable_move();
    move.source = source;
    move.target = target;
    auto rpc_res = impl_->InvokeData<pb::TaskDrainService_Stub,
                                     pb::CreateTaskRequest, pb::UuidResponse>(
        "CreateMoveTask", metrics_, req,
        [](pb::TaskDrainService_Stub& stub, const pb::CreateTaskRequest& r,
           pb::UuidResponse& resp) { return stub.CreateTask(r, resp); });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    if (!rpc_res->value) {
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    tl::expected<UUID, ErrorCode> out(FromProto(*rpc_res->value));
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<QueryTaskResponse, ErrorCode> MasterClient::QueryTask(
    const UUID& task_id) {
    ScopedVLogTimer timer(1, "MasterClient::QueryTask");
    timer.LogRequest("task_id=", task_id);

    pb::QueryTaskRequest req;
    req.task_id = ToProto(task_id);
    auto rpc_res = impl_->InvokeData<
        pb::TaskDrainService_Stub, pb::QueryTaskRequest, pb::QueryTaskResponse>(
        "QueryTask", metrics_, req,
        [](pb::TaskDrainService_Stub& stub, const pb::QueryTaskRequest& r,
           pb::QueryTaskResponse& resp) { return stub.QueryTask(r, resp); });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    if (!rpc_res->task) {
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    tl::expected<QueryTaskResponse, ErrorCode> out(FromProto(*rpc_res->task));
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<ListTasksResponse, ErrorCode> MasterClient::ListTasks(
    TaskListRequest request) {
    request.tenant_id = tenant_id_.value();
    ScopedVLogTimer timer(1, "MasterClient::ListTasks");
    timer.LogRequest("tenant_id=", request.tenant_id,
                     ", limit=", request.limit);

    pb::ListTasksRequest req = ToProto(request);
    auto rpc_res = impl_->InvokeData<
        pb::TaskDrainService_Stub, pb::ListTasksRequest, pb::ListTasksResponse>(
        "ListTasks", metrics_, req,
        [](pb::TaskDrainService_Stub& stub, const pb::ListTasksRequest& r,
           pb::ListTasksResponse& resp) { return stub.ListTasks(r, resp); });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    ListTasksResponse out;
    out.tasks.reserve(rpc_res->tasks.size());
    for (const auto& t : rpc_res->tasks) {
        out.tasks.push_back(FromProto(t));
    }
    out.next_page_token = std::move(rpc_res->next_page_token);
    tl::expected<ListTasksResponse, ErrorCode> wrapped(std::move(out));
    timer.LogResponseExpected(wrapped);
    return wrapped;
}

tl::expected<void, ErrorCode> MasterClient::CancelTask(const UUID& task_id) {
    pb::CancelTaskRequest req;
    req.task_id = ToProto(task_id);
    req.tenant_id = tenant_id_.value();
    auto rpc_res = impl_->InvokeData<pb::TaskDrainService_Stub,
                                     pb::CancelTaskRequest, pb::StatusResponse>(
        "CancelTask", metrics_, req,
        [](pb::TaskDrainService_Stub& stub, const pb::CancelTaskRequest& r,
           pb::StatusResponse& resp) { return stub.CancelTask(r, resp); });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    return ec == ErrorCode::OK ? tl::expected<void, ErrorCode>{}
                               : tl::make_unexpected(ec);
}

tl::expected<bool, ErrorCode> MasterClient::IsTaskCancellationRequested(
    const UUID& task_id) {
    pb::IsTaskCancellationRequestedRequest req;
    req.client_id = ToProto(client_id_);
    req.task_id = ToProto(task_id);
    auto rpc_res = impl_->InvokeData<pb::TaskDrainService_Stub,
                                     pb::IsTaskCancellationRequestedRequest,
                                     pb::BoolResponse>(
        "IsTaskCancellationRequested", metrics_, req,
        [](pb::TaskDrainService_Stub& stub,
           const pb::IsTaskCancellationRequestedRequest& r,
           pb::BoolResponse& resp) {
            return stub.IsTaskCancellationRequested(r, resp);
        });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    return rpc_res->value;
}

tl::expected<std::vector<TaskAssignment>, ErrorCode> MasterClient::FetchTasks(
    size_t batch_size) {
    ScopedVLogTimer timer(1, "MasterClient::FetchTasks");
    timer.LogRequest("client_id=", client_id_, ", batch_size=", batch_size);

    pb::FetchTasksRequest req;
    req.client_id = ToProto(client_id_);
    req.batch_size = static_cast<uint64_t>(batch_size);
    auto rpc_res =
        impl_->InvokeData<pb::TaskDrainService_Stub, pb::FetchTasksRequest,
                          pb::FetchTasksResponse>(
            "FetchTasks", metrics_, req,
            [](pb::TaskDrainService_Stub& stub, const pb::FetchTasksRequest& r,
               pb::FetchTasksResponse& resp) {
                return stub.FetchTasks(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    std::vector<TaskAssignment> tasks;
    tasks.reserve(rpc_res->tasks.size());
    for (const auto& t : rpc_res->tasks) {
        tasks.push_back(FromProto(t));
    }
    tl::expected<std::vector<TaskAssignment>, ErrorCode> out(std::move(tasks));
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<void, ErrorCode> MasterClient::MarkTaskToComplete(
    const TaskCompleteRequest& task_update) {
    ScopedVLogTimer timer(1, "MasterClient::MarkTaskToComplete");
    timer.LogRequest("client_id=", client_id_, ", task_id=", task_update.id);

    pb::MarkTaskToCompleteRequest req;
    req.client_id = ToProto(client_id_);
    req.id = ToProto(task_update.id);
    req.status = ToProto(task_update.status);
    req.message = task_update.message;
    req.target_allocation_failed =
        task_update.target_allocation_failed.value_or(false);
    auto rpc_res =
        impl_->InvokeData<pb::TaskDrainService_Stub,
                          pb::MarkTaskToCompleteRequest, pb::StatusResponse>(
            "MarkTaskToComplete", metrics_, req,
            [](pb::TaskDrainService_Stub& stub,
               const pb::MarkTaskToCompleteRequest& r,
               pb::StatusResponse& resp) {
                return stub.MarkTaskToComplete(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    tl::expected<void, ErrorCode> out = ec == ErrorCode::OK
                                            ? tl::expected<void, ErrorCode>{}
                                            : tl::make_unexpected(ec);
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<UUID, ErrorCode> MasterClient::CreateDrainJob(
    const CreateDrainJobRequest& request, uint64_t timeout_ms) {
    ScopedVLogTimer timer(1, "MasterClient::CreateDrainJob");
    timer.LogRequest("segments_count=", request.segments.size(),
                     ", target_segments_count=", request.target_segments.size(),
                     ", max_concurrency=", request.max_concurrency,
                     ", timeout_ms=", timeout_ms);

    pb::CreateDrainJobRequest req;
    req.segments = request.segments;
    req.target_segments = request.target_segments;
    req.max_concurrency = request.max_concurrency;
    req.timeout_ms = timeout_ms;
    auto rpc_res = impl_->InvokeData<
        pb::TaskDrainService_Stub, pb::CreateDrainJobRequest, pb::UuidResponse>(
        "CreateDrainJob", metrics_, req,
        [](pb::TaskDrainService_Stub& stub, const pb::CreateDrainJobRequest& r,
           pb::UuidResponse& resp) { return stub.CreateDrainJob(r, resp); });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    if (!rpc_res->value) {
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    tl::expected<UUID, ErrorCode> out(FromProto(*rpc_res->value));
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<QueryJobResponse, ErrorCode> MasterClient::QueryDrainJob(
    const UUID& job_id) {
    ScopedVLogTimer timer(1, "MasterClient::QueryDrainJob");
    timer.LogRequest("job_id=", job_id);

    pb::QueryDrainJobRequest req;
    req.job_id = ToProto(job_id);
    auto rpc_res =
        impl_->InvokeData<pb::TaskDrainService_Stub, pb::QueryDrainJobRequest,
                          pb::QueryDrainJobResponse>(
            "QueryDrainJob", metrics_, req,
            [](pb::TaskDrainService_Stub& stub,
               const pb::QueryDrainJobRequest& r,
               pb::QueryDrainJobResponse& resp) {
                return stub.QueryDrainJob(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    if (!rpc_res->job) {
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    tl::expected<QueryJobResponse, ErrorCode> out(FromProto(*rpc_res->job));
    timer.LogResponseExpected(out);
    return out;
}

tl::expected<ListDrainJobsResponse, ErrorCode> MasterClient::ListDrainJobs(
    const DrainJobListRequest& request) {
    pb::ListDrainJobsRequest req = ToProto(request);
    auto rpc_res =
        impl_->InvokeData<pb::TaskDrainService_Stub, pb::ListDrainJobsRequest,
                          pb::ListDrainJobsResponse>(
            "ListDrainJobs", metrics_, req,
            [](pb::TaskDrainService_Stub& stub,
               const pb::ListDrainJobsRequest& r,
               pb::ListDrainJobsResponse& resp) {
                return stub.ListDrainJobs(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    if (ec != ErrorCode::OK) {
        return tl::make_unexpected(ec);
    }
    ListDrainJobsResponse out;
    out.jobs.reserve(rpc_res->jobs.size());
    for (const auto& j : rpc_res->jobs) {
        out.jobs.push_back(FromProto(j));
    }
    out.next_page_token = std::move(rpc_res->next_page_token);
    return out;
}

tl::expected<void, ErrorCode> MasterClient::CancelDrainJob(const UUID& job_id) {
    ScopedVLogTimer timer(1, "MasterClient::CancelDrainJob");
    timer.LogRequest("job_id=", job_id);

    pb::CancelDrainJobRequest req;
    req.job_id = ToProto(job_id);
    auto rpc_res =
        impl_->InvokeData<pb::TaskDrainService_Stub, pb::CancelDrainJobRequest,
                          pb::StatusResponse>(
            "CancelDrainJob", metrics_, req,
            [](pb::TaskDrainService_Stub& stub,
               const pb::CancelDrainJobRequest& r, pb::StatusResponse& resp) {
                return stub.CancelDrainJob(r, resp);
            });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    const ErrorCode ec = FromProtoError(rpc_res->error_code);
    tl::expected<void, ErrorCode> out = ec == ErrorCode::OK
                                            ? tl::expected<void, ErrorCode>{}
                                            : tl::make_unexpected(ec);
    timer.LogResponseExpected(out);
    return out;
}

// ============================================================================
// WeightService
// ============================================================================

#define DEFINE_WEIGHT_VALUE_CLIENT_METHOD(method, rpc_method, DomainReq,    \
                                          ProtoReq, ProtoResp, DomainRes)   \
    WeightRpcResult<DomainRes> MasterClient::method(                        \
        const DomainReq& request) {                                         \
        ProtoReq req = ToProto(request, tenant_id_.value());                \
        auto rpc_res =                                                      \
            impl_->InvokeData<pb::WeightService_Stub, ProtoReq, ProtoResp>( \
                #method, metrics_, req,                                     \
                [](pb::WeightService_Stub& stub, const ProtoReq& r,         \
                   ProtoResp& resp) { return stub.rpc_method(r, resp); });  \
        if (!rpc_res) {                                                     \
            return tl::make_unexpected(rpc_res.error());                    \
        }                                                                   \
        if (rpc_res->weight_error !=                                        \
            pb::WeightManagementError::WEIGHT_ERROR_OK) {                   \
            return tl::expected<DomainRes, WeightManagementError>(          \
                tl::make_unexpected(FromProto(rpc_res->weight_error)));     \
        }                                                                   \
        if (!rpc_res->value) {                                              \
            return tl::make_unexpected(ErrorCode::RPC_FAIL);                \
        }                                                                   \
        return tl::expected<DomainRes, WeightManagementError>(              \
            FromProto(*rpc_res->value));                                    \
    }

DEFINE_WEIGHT_VALUE_CLIENT_METHOD(BeginWeightImport, BeginWeightImport,
                                  BeginWeightImportRequest,
                                  pb::BeginWeightImportRequest,
                                  pb::WeightRevisionMetadataResponse,
                                  WeightRevisionMetadata)
DEFINE_WEIGHT_VALUE_CLIENT_METHOD(CommitWeightImport, FinishWeightImport,
                                  CommitWeightImportRequest,
                                  pb::FinishWeightImportRequest,
                                  pb::WeightRevisionMetadataResponse,
                                  WeightRevisionMetadata)
DEFINE_WEIGHT_VALUE_CLIENT_METHOD(AbortWeightImport, FinishWeightImport,
                                  AbortWeightImportRequest,
                                  pb::FinishWeightImportRequest,
                                  pb::WeightRevisionMetadataResponse,
                                  WeightRevisionMetadata)
DEFINE_WEIGHT_VALUE_CLIENT_METHOD(GetWeightRevision, GetWeightRevision,
                                  GetWeightRevisionRequest,
                                  pb::GetWeightRevisionRequest,
                                  pb::WeightRevisionViewResponse,
                                  WeightRevisionView)
DEFINE_WEIGHT_VALUE_CLIENT_METHOD(UpdateWeightPolicy, UpdateWeightPolicy,
                                  UpdateWeightPolicyRequest,
                                  pb::UpdateWeightPolicyRequest,
                                  pb::WeightRevisionMetadataResponse,
                                  WeightRevisionMetadata)
DEFINE_WEIGHT_VALUE_CLIENT_METHOD(AcquireWeightRevisionLease,
                                  AcquireWeightRevisionLease,
                                  AcquireWeightRevisionLeaseRequest,
                                  pb::AcquireWeightRevisionLeaseRequest,
                                  pb::WeightRevisionLeaseResponse,
                                  WeightRevisionLease)
DEFINE_WEIGHT_VALUE_CLIENT_METHOD(RenewWeightRevisionLease,
                                  UpdateWeightRevisionLease,
                                  RenewWeightRevisionLeaseRequest,
                                  pb::UpdateWeightRevisionLeaseRequest,
                                  pb::WeightRevisionLeaseResponse,
                                  WeightRevisionLease)
DEFINE_WEIGHT_VALUE_CLIENT_METHOD(StartWeightResidencyOperation,
                                  StartWeightResidencyOperation,
                                  StartWeightResidencyOperationRequest,
                                  pb::StartWeightResidencyOperationRequest,
                                  pb::WeightResidencyOperationResponse,
                                  WeightResidencyOperation)
DEFINE_WEIGHT_VALUE_CLIENT_METHOD(QueryWeightOperation, QueryWeightOperation,
                                  QueryWeightOperationRequest,
                                  pb::QueryWeightOperationRequest,
                                  pb::WeightResidencyOperationResponse,
                                  WeightResidencyOperation)
DEFINE_WEIGHT_VALUE_CLIENT_METHOD(DeleteWeightRevision, DeleteWeightRevision,
                                  DeleteWeightRevisionRequest,
                                  pb::DeleteWeightRevisionRequest,
                                  pb::WeightRevisionMetadataResponse,
                                  WeightRevisionMetadata)

#undef DEFINE_WEIGHT_VALUE_CLIENT_METHOD

WeightRpcResult<ListWeightRevisionsResponse> MasterClient::ListWeightRevisions(
    const ListWeightRevisionsRequest& request) {
    pb::ListWeightRevisionsRequest req = ToProto(request, tenant_id_.value());
    auto rpc_res =
        impl_
            ->InvokeData<pb::WeightService_Stub, pb::ListWeightRevisionsRequest,
                         pb::ListWeightRevisionsResponse>(
                "ListWeightRevisions", metrics_, req,
                [](pb::WeightService_Stub& stub,
                   const pb::ListWeightRevisionsRequest& r,
                   pb::ListWeightRevisionsResponse& resp) {
                    return stub.ListWeightRevisions(r, resp);
                });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    if (rpc_res->weight_error != pb::WeightManagementError::WEIGHT_ERROR_OK) {
        return tl::expected<ListWeightRevisionsResponse, WeightManagementError>(
            tl::make_unexpected(FromProto(rpc_res->weight_error)));
    }
    ListWeightRevisionsResponse out;
    out.revisions.reserve(rpc_res->revisions.size());
    for (const auto& rev : rpc_res->revisions) {
        out.revisions.push_back(FromProto(rev));
    }
    out.next_page_token = std::move(rpc_res->next_page_token);
    return tl::expected<ListWeightRevisionsResponse, WeightManagementError>(
        std::move(out));
}

WeightRpcResult<void> MasterClient::ReleaseWeightRevisionLease(
    const ReleaseWeightRevisionLeaseRequest& request) {
    pb::UpdateWeightRevisionLeaseRequest req =
        ToProto(request, tenant_id_.value());
    auto rpc_res = impl_->InvokeData<pb::WeightService_Stub,
                                     pb::UpdateWeightRevisionLeaseRequest,
                                     pb::WeightRevisionLeaseResponse>(
        "ReleaseWeightRevisionLease", metrics_, req,
        [](pb::WeightService_Stub& stub,
           const pb::UpdateWeightRevisionLeaseRequest& r,
           pb::WeightRevisionLeaseResponse& resp) {
            return stub.UpdateWeightRevisionLease(r, resp);
        });
    if (!rpc_res) {
        return tl::make_unexpected(rpc_res.error());
    }
    if (rpc_res->weight_error != pb::WeightManagementError::WEIGHT_ERROR_OK) {
        return tl::expected<void, WeightManagementError>(
            tl::make_unexpected(FromProto(rpc_res->weight_error)));
    }
    return tl::expected<void, WeightManagementError>{};
}

}  // namespace mooncake
