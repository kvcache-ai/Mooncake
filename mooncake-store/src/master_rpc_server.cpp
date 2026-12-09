#include "master_rpc_server.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include <algorithm>
#include <atomic>
#include <mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <brpc/closure_guard.h>
#include <brpc/errno.pb.h>
#include <brpc/server.h>
#include <brpc_fast/service.h>
#include <bthread/bthread.h>
#include <bthread/condition_variable.h>
#include <bthread/mutex.h>
#include <butil/endpoint.h>
#include <butil/object_pool.h>
#include <gflags/gflags.h>
#include <glog/logging.h>

#include "cluster_service.fast.h"
#include "kv_service.fast.h"
#include "master_proto_convert.h"
#include "master_rpc_fast_views.h"
#include "offload_service.fast.h"
#include "rpc_service.h"
#include "task_drain_service.fast.h"
#include "weight_service.fast.h"

namespace brpc {
DECLARE_uint64(max_body_size);
}  // namespace brpc

namespace mooncake {
namespace {

namespace pb = ::brpc_fast_pb::mooncake::master::rpc;
using ::brpc_fast::RpcContext;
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

// Bounds concurrent non-health RPCs inside bRPC's bthread worker pool so
// pthread-blocking locks in MasterService (e.g. std::shared_mutex /
// std::condition_variable) cannot pin every OS worker thread and starve Ping
// or ServiceReady heartbeats. Fast path (below limit) is lock-free atomic CAS
// with zero thread hops; contended callers yield their bthread via
// bthread::ConditionVariable rather than blocking an OS pthread.
class NonHealthConcurrencyGate {
   public:
    void SetLimit(size_t limit) noexcept {
        limit_.store(std::max<size_t>(1, limit), std::memory_order_release);
    }

    class ScopedSlot {
       public:
        explicit ScopedSlot(NonHealthConcurrencyGate& gate) : gate_(gate) {
            gate_.Acquire();
        }
        ~ScopedSlot() { gate_.Release(); }

        ScopedSlot(const ScopedSlot&) = delete;
        ScopedSlot& operator=(const ScopedSlot&) = delete;

       private:
        NonHealthConcurrencyGate& gate_;
    };

   private:
    void Acquire() {
        const size_t limit = limit_.load(std::memory_order_acquire);
        size_t cur = active_.load(std::memory_order_relaxed);
        while (cur < limit) {
            if (active_.compare_exchange_weak(cur, cur + 1,
                                              std::memory_order_acq_rel,
                                              std::memory_order_relaxed)) {
                return;
            }
        }

        std::unique_lock<::bthread::Mutex> lock(mu_);
        waiters_.fetch_add(1, std::memory_order_seq_cst);
        for (;;) {
            cur = active_.load(std::memory_order_seq_cst);
            const size_t current_limit = limit_.load(std::memory_order_acquire);
            if (cur < current_limit) {
                if (active_.compare_exchange_weak(cur, cur + 1,
                                                  std::memory_order_seq_cst,
                                                  std::memory_order_seq_cst)) {
                    break;
                }
                continue;
            }
            cv_.wait(lock);
        }
        waiters_.fetch_sub(1, std::memory_order_release);
    }

    void Release() {
        active_.fetch_sub(1, std::memory_order_seq_cst);
        if (waiters_.load(std::memory_order_seq_cst) > 0) [[unlikely]] {
            std::unique_lock<::bthread::Mutex> lock(mu_);
            cv_.notify_one();
        }
    }

    std::atomic<size_t> limit_{1};
    std::atomic<size_t> active_{0};
    std::atomic<size_t> waiters_{0};
    ::bthread::Mutex mu_;
    ::bthread::ConditionVariable cv_;
};

bool IsHealthControlRpc(const ::brpc::Controller* cntl) noexcept {
    const auto* sampled = cntl->sampled_request();
    if (sampled == nullptr) {
        return false;
    }
    const std::string& method = sampled->meta.method_name();
    return method == "Ping" || method == "ServiceReady";
}

size_t ComputeNonHealthConcurrencyLimit(int configured_threads) noexcept {
    const int current_workers = bthread_getconcurrency();
    const int effective_workers =
        std::max({configured_threads, current_workers, 4});
    const int reserved_for_health = effective_workers >= 4 ? 2 : 1;
    return static_cast<size_t>(
        std::max(1, effective_workers - reserved_for_health));
}

// Thin forwarding proxy owned by brpc::Server so MasterRpcServer::Impl::server
// stops and joins all bthreads BEFORE master_service (and its registered
// FastServiceBase adapters) are destroyed.
class ForwardingMasterService final : public ::brpc::BaiduMasterService {
   public:
    ForwardingMasterService(::brpc_fast::FastMasterService* target,
                            NonHealthConcurrencyGate* gate) noexcept
        : target_(target), gate_(gate) {}

    void ProcessRpcRequest(::brpc::Controller* cntl,
                           const ::brpc::SerializedRequest* request,
                           ::brpc::SerializedResponse* response,
                           ::google::protobuf::Closure* done) override {
        if (gate_ != nullptr && !IsHealthControlRpc(cntl)) {
            NonHealthConcurrencyGate::ScopedSlot slot(*gate_);
            target_->ProcessRpcRequest(cntl, request, response, done);
            return;
        }
        target_->ProcessRpcRequest(cntl, request, response, done);
    }

    void Describe(std::ostream& os,
                  const ::brpc::DescribeOptions& options) const override {
        target_->Describe(os, options);
    }

   private:
    ::brpc_fast::FastMasterService* target_;
    NonHealthConcurrencyGate* gate_;
};

std::string StripBrackets(std::string_view addr) {
    if (addr.size() >= 2 && addr.front() == '[' && addr.back() == ']') {
        return std::string(addr.substr(1, addr.size() - 2));
    }
    return std::string(addr);
}

bool ResolveListenEndpoint(const std::string& raw_addr, int port,
                           butil::EndPoint* ep) {
    std::string addr = StripBrackets(raw_addr);
    if (addr.empty() || addr == "0.0.0.0") {
        *ep = butil::EndPoint(butil::IP_ANY, port);
        return true;
    }
    // Try literal IPv4 / IPv6 first.
    if (butil::str2endpoint(addr.c_str(), port, ep) == 0) {
        return true;
    }
    // IPv6 literals need brackets for str2endpoint(ip_port_str).
    if (addr.find(':') != std::string::npos) {
        std::string bracketed = "[" + addr + "]:" + std::to_string(port);
        if (butil::str2endpoint(bracketed.c_str(), ep) == 0) {
            return true;
        }
    }
    // Fallback to hostname resolution (e.g., "localhost").
    return butil::hostname2endpoint(addr.c_str(), port, ep) == 0;
}

int ExtractListenPort(const butil::EndPoint& ep) {
    // brpc::Server::StartInternal updates `_listen_addr.port` directly when
    // binding an ephemeral port (port == 0) without updating the
    // ExtendedEndPoint sockaddr_in6::sin6_port, so prefer ep.port when
    // positive.
    if (ep.port > 0) {
        return ep.port;
    }
    sockaddr_storage ss{};
    socklen_t len = sizeof(ss);
    if (butil::endpoint2sockaddr(ep, &ss, &len) == 0) {
        if (ss.ss_family == AF_INET) {
            return ntohs(reinterpret_cast<const sockaddr_in*>(&ss)->sin_port);
        }
        if (ss.ss_family == AF_INET6) {
            return ntohs(reinterpret_cast<const sockaddr_in6*>(&ss)->sin6_port);
        }
    }
    return ep.port;
}

inline constexpr size_t kMaxWarmRequestKeys = 128;
inline constexpr size_t kMaxRetainedPoolCapacity = 4096;

inline void TrimPooledRequestAfterReply(pb::BatchExistKeyRequest& req) {
    if (req.keys.capacity() > kMaxRetainedPoolCapacity) [[unlikely]] {
        req = pb::BatchExistKeyRequest{};
    } else if (req.keys.size() > kMaxWarmRequestKeys) {
        req.keys.resize(kMaxWarmRequestKeys);
    }
}

inline void TrimPooledRequestAfterReply(pb::BatchGetReplicaListRequest& req) {
    if (req.keys.capacity() > kMaxRetainedPoolCapacity) [[unlikely]] {
        req = pb::BatchGetReplicaListRequest{};
    } else if (req.keys.size() > kMaxWarmRequestKeys) {
        req.keys.resize(kMaxWarmRequestKeys);
    }
}

inline void TrimPooledRequestAfterReply(pb::BatchPutStartRequest& req) {
    if (req.items.capacity() > kMaxRetainedPoolCapacity) [[unlikely]] {
        req = pb::BatchPutStartRequest{};
    } else if (req.items.size() > kMaxWarmRequestKeys) {
        req.items.resize(kMaxWarmRequestKeys);
    }
}

inline void TrimPooledRequestAfterReply(pb::BatchPutFinishRequest& req) {
    if (req.items.capacity() > kMaxRetainedPoolCapacity) [[unlikely]] {
        req = pb::BatchPutFinishRequest{};
    } else if (req.items.size() > kMaxWarmRequestKeys) {
        req.items.resize(kMaxWarmRequestKeys);
    }
}

// Pooled server-side dispatch for hot KvService methods that encode domain
// results directly into raw_resp via zero-copy views, avoiding intermediate
// protobuf response containers and per-key vector/string allocations.
// `guard` is declared BEFORE `done_guard` so post-RPC request trimming/clearing
// runs AFTER bRPC has flushed the reply to the client, preventing large-batch
// string frees from spilling onto the next small-batch request's latency.
template <typename ReqT, typename Fn>
void DispatchFastServerMethod(::brpc::Controller* cntl,
                              const ::brpc::SerializedRequest* raw_req,
                              ::brpc::SerializedResponse* raw_resp,
                              ::google::protobuf::Closure* brpc_done, Fn&& fn) {
    constexpr size_t kMaxRetainedReqBytes = 8u * 1024u * 1024u;
    auto* req = ::butil::get_object<ReqT>();
    const size_t wire_req_bytes = raw_req->serialized_data().size();
    struct Guard {
        ReqT* r;
        bool reset;
        ~Guard() {
            if (reset) [[unlikely]] {
                *r = ReqT{};
            } else {
                TrimPooledRequestAfterReply(*r);
            }
            ::butil::return_object(r);
        }
    } guard{req, wire_req_bytes > kMaxRetainedReqBytes};
    ::brpc::ClosureGuard done_guard(brpc_done);

    size_t expanded_req_bytes = 0;
    if (!::brpc_fast::detail::DecodeFromIOBufWithStats(
            raw_req->serialized_data(), *req, expanded_req_bytes)) {
        cntl->SetFailed(::brpc::EREQUEST,
                        "brpc_fast: failed to decode request");
        return;
    }
    if (wire_req_bytes + expanded_req_bytes > kMaxRetainedReqBytes)
        [[unlikely]] {
        guard.reset = true;
    }

    if (!fn(*req, &raw_resp->serialized_data())) {
        cntl->SetFailed(::brpc::ERESPONSE,
                        "brpc_fast: encoded response exceeds size limit");
    }
}

// ============================================================================
// brpc-fast service implementations delegating to WrappedMasterService
// ============================================================================

class KvServiceImpl final : public pb::KvService {
   public:
    KvServiceImpl(WrappedMasterService& service, MasterRpcKvHooks hooks)
        : service_(service), hooks_(std::move(hooks)) {}

    void RegisterMethods(
        ::brpc_fast::detail::FastMethodRegistry& registry) override {
        pb::KvService::RegisterMethods(registry);

        registry.RegisterMethod(
            "BatchExistKey", [this](::brpc::Controller* cntl,
                                    const ::brpc::SerializedRequest* raw_req,
                                    ::brpc::SerializedResponse* raw_resp,
                                    ::google::protobuf::Closure* done) {
                DispatchFastServerMethod<pb::BatchExistKeyRequest>(
                    cntl, raw_req, raw_resp, done,
                    [this](pb::BatchExistKeyRequest& req, ::butil::IOBuf* out) {
                        const GrantLeasePolicy policy =
                            req.lease_policy
                                ? FromProto(*req.lease_policy)
                                : GrantLeasePolicy{ProbeLeaseMode::All, 1};
                        auto results = service_.BatchExistKey(req.keys, policy,
                                                              req.tenant_id);
                        auto* resp =
                            ::butil::get_object<pb::BatchExistKeyResponse>();
                        struct RespGuard {
                            pb::BatchExistKeyResponse* r;
                            ~RespGuard() {
                                if (r->results.capacity() >
                                    kMaxRetainedPoolCapacity) [[unlikely]] {
                                    *r = pb::BatchExistKeyResponse{};
                                } else {
                                    r->Clear();
                                }
                                ::butil::return_object(r);
                            }
                        } resp_guard{resp};
                        resp->results.reserve(results.size());
                        for (const auto& r : results) {
                            pb::ExistKeyResult item;
                            if (r.has_value()) {
                                item.error_code = ToProtoError(ErrorCode::OK);
                                item.exists = r.value();
                            } else {
                                item.error_code = ToProtoError(r.error());
                                item.exists = false;
                            }
                            resp->results.push_back(item);
                        }
                        return ::brpc_fast::EncodeToIOBuf(*resp, out);
                    });
            });

        registry.RegisterMethod(
            "BatchGetReplicaList",
            [this](::brpc::Controller* cntl,
                   const ::brpc::SerializedRequest* raw_req,
                   ::brpc::SerializedResponse* raw_resp,
                   ::google::protobuf::Closure* done) {
                DispatchFastServerMethod<pb::BatchGetReplicaListRequest>(
                    cntl, raw_req, raw_resp, done,
                    [this](pb::BatchGetReplicaListRequest& req,
                           ::butil::IOBuf* out) {
                        auto batch = service_.BatchGetReplicaList(
                            req.keys, req.tenant_id, req.read_only);
                        return EncodeViewToIOBuf(
                            BatchGetReplicaListResponseView{
                                batch.resolved_tenant_id, batch.results},
                            out);
                    });
            });

        registry.RegisterMethod(
            "BatchPutStart", [this](::brpc::Controller* cntl,
                                    const ::brpc::SerializedRequest* raw_req,
                                    ::brpc::SerializedResponse* raw_resp,
                                    ::google::protobuf::Closure* done) {
                DispatchFastServerMethod<pb::BatchPutStartRequest>(
                    cntl, raw_req, raw_resp, done,
                    [this](pb::BatchPutStartRequest& req, ::butil::IOBuf* out) {
                        const UUID client_id = FromProtoOpt(req.client_id);
                        const ReplicateConfig policy =
                            req.policy ? FromProtoPolicy(*req.policy)
                                       : ReplicateConfig{};
                        std::vector<PutStartItem> items;
                        items.reserve(req.items.size());
                        for (auto& pb_item : req.items) {
                            items.push_back(FromProto(std::move(pb_item)));
                        }
                        auto results = hooks_.batch_put_start
                                           ? hooks_.batch_put_start(
                                                 client_id, items, policy,
                                                 req.upsert, req.tenant_id)
                                           : service_.BatchPutStart(
                                                 client_id, items, policy,
                                                 req.upsert, req.tenant_id);
                        return EncodeViewToIOBuf(
                            BatchPutStartResponseView{results}, out);
                    });
            });

        registry.RegisterMethod(
            "BatchPutFinish", [this](::brpc::Controller* cntl,
                                     const ::brpc::SerializedRequest* raw_req,
                                     ::brpc::SerializedResponse* raw_resp,
                                     ::google::protobuf::Closure* done) {
                DispatchFastServerMethod<pb::BatchPutFinishRequest>(
                    cntl, raw_req, raw_resp, done,
                    [this](pb::BatchPutFinishRequest& req,
                           ::butil::IOBuf* out) {
                        const UUID client_id = FromProtoOpt(req.client_id);
                        const ReplicaType rtype = FromProto(req.replica_type);
                        std::vector<tl::expected<void, ErrorCode>> results;
                        switch (req.action) {
                            case pb::PutFinishAction::PUT_REVOKE: {
                                std::vector<PutRevokeItem> items;
                                items.reserve(req.items.size());
                                for (auto& item : req.items) {
                                    items.push_back(
                                        FromProtoRevoke(std::move(item)));
                                }
                                results = hooks_.batch_put_revoke
                                              ? hooks_.batch_put_revoke(
                                                    client_id, items, rtype,
                                                    req.upsert, req.tenant_id)
                                              : service_.BatchPutRevoke(
                                                    client_id, items, rtype,
                                                    req.upsert, req.tenant_id);
                                break;
                            }
                            case pb::PutFinishAction::PUT_COMMIT: {
                                std::vector<ObjectMeta> metas;
                                metas.reserve(req.items.size());
                                for (auto& item : req.items) {
                                    metas.push_back(
                                        FromProtoEnd(std::move(item)));
                                }
                                results = service_.BatchPutEnd(
                                    client_id, metas, rtype, req.upsert,
                                    req.tenant_id);
                                break;
                            }
                            default:
                                results.assign(req.items.size(),
                                               tl::make_unexpected(
                                                   ErrorCode::INVALID_PARAMS));
                                break;
                        }
                        auto* resp =
                            ::butil::get_object<pb::BatchStatusResponse>();
                        struct RespGuard {
                            pb::BatchStatusResponse* r;
                            ~RespGuard() {
                                if (r->error_codes.capacity() >
                                    kMaxRetainedPoolCapacity) [[unlikely]] {
                                    *r = pb::BatchStatusResponse{};
                                } else {
                                    r->Clear();
                                }
                                ::butil::return_object(r);
                            }
                        } resp_guard{resp};
                        resp->error_codes.reserve(results.size());
                        for (const auto& r : results) {
                            resp->error_codes.push_back(ToProtoError(
                                r.has_value() ? ErrorCode::OK : r.error()));
                        }
                        return ::brpc_fast::EncodeToIOBuf(*resp, out);
                    });
            });
    }

    // Dispatched directly via RegisterMethods() above.
    RpcStatus BatchExistKey(const RpcContext&, const pb::BatchExistKeyRequest&,
                            pb::BatchExistKeyResponse&) override {
        return RpcStatus::Error(::brpc::ENOMETHOD,
                                "BatchExistKey is served via fast dispatch");
    }

    RpcStatus BatchGetReplicaList(const RpcContext&,
                                  const pb::BatchGetReplicaListRequest&,
                                  pb::BatchGetReplicaListResponse&) override {
        return RpcStatus::Error(
            ::brpc::ENOMETHOD,
            "BatchGetReplicaList is served via fast dispatch");
    }

    RpcStatus GetReplicaListByRegex(
        const RpcContext&, const pb::GetReplicaListByRegexRequest& req,
        pb::GetReplicaListByRegexResponse& resp) override {
        auto res = service_.GetReplicaListByRegex(req.pattern, req.tenant_id);
        resp.entries.clear();
        if (!res) {
            resp.error_code = ToProtoError(res.error());
            return RpcStatus::Ok();
        }
        resp.error_code = ToProtoError(ErrorCode::OK);
        resp.entries.reserve(res->size());
        for (auto& [k, reps] : *res) {
            pb::KeyReplicaEntry entry;
            entry.key = k;
            entry.replicas.reserve(reps.size());
            for (auto& rep : reps) {
                entry.replicas.push_back(ToProto(std::move(rep)));
            }
            resp.entries.push_back(std::move(entry));
        }
        return RpcStatus::Ok();
    }

    // Dispatched directly via RegisterMethods() above.
    RpcStatus BatchPutStart(const RpcContext&, const pb::BatchPutStartRequest&,
                            pb::BatchPutStartResponse&) override {
        return RpcStatus::Error(::brpc::ENOMETHOD,
                                "BatchPutStart is served via fast dispatch");
    }

    RpcStatus BatchPutFinish(const RpcContext&,
                             const pb::BatchPutFinishRequest&,
                             pb::BatchStatusResponse&) override {
        return RpcStatus::Error(::brpc::ENOMETHOD,
                                "BatchPutFinish is served via fast dispatch");
    }

    RpcStatus BatchRemove(const RpcContext&, const pb::BatchRemoveRequest& req,
                          pb::BatchStatusResponse& resp) override {
        auto results = service_.BatchRemove(req.keys, req.force, req.tenant_id);
        resp.error_codes.clear();
        resp.error_codes.reserve(results.size());
        for (const auto& r : results) {
            resp.error_codes.push_back(
                ToProtoError(r.has_value() ? ErrorCode::OK : r.error()));
        }
        return RpcStatus::Ok();
    }

    RpcStatus RemoveMatching(const RpcContext&,
                             const pb::RemoveMatchingRequest& req,
                             pb::RemoveCountResponse& resp) override {
        if (req.pattern.has_value()) {
            auto res =
                service_.RemoveByRegex(*req.pattern, req.force, req.tenant_id);
            if (res) {
                resp.error_code = ToProtoError(ErrorCode::OK);
                resp.removed_count = static_cast<int64_t>(*res);
            } else {
                resp.error_code = ToProtoError(res.error());
                resp.removed_count = 0;
            }
        } else {
            resp.error_code = ToProtoError(ErrorCode::OK);
            resp.removed_count = static_cast<int64_t>(
                service_.RemoveAll(req.force, req.tenant_id));
        }
        return RpcStatus::Ok();
    }

    RpcStatus BatchUpdateSoftPin(const RpcContext&,
                                 const pb::BatchUpdateSoftPinRequest& req,
                                 pb::BatchStatusResponse& resp) override {
        auto results =
            service_.BatchUpdateSoftPin(req.keys, req.ttl_ms, req.tenant_id);
        resp.error_codes.clear();
        resp.error_codes.reserve(results.size());
        for (const auto& r : results) {
            resp.error_codes.push_back(
                ToProtoError(r.has_value() ? ErrorCode::OK : r.error()));
        }
        return RpcStatus::Ok();
    }

    RpcStatus BatchReplicaClear(const RpcContext&,
                                const pb::BatchReplicaClearRequest& req,
                                pb::BatchReplicaClearResponse& resp) override {
        auto res = service_.BatchReplicaClear(req.object_keys,
                                              FromProtoOpt(req.client_id),
                                              req.segment_name, req.tenant_id);
        resp.cleared_keys.clear();
        if (res) {
            resp.error_code = ToProtoError(ErrorCode::OK);
            resp.cleared_keys = std::move(*res);
        } else {
            resp.error_code = ToProtoError(res.error());
        }
        return RpcStatus::Ok();
    }

    RpcStatus BatchEvictDiskReplica(
        const RpcContext&, const pb::BatchEvictDiskReplicaRequest& req,
        pb::BatchEvictDiskReplicaResponse& resp) override {
        std::vector<EvictDiskReplicaItem> items;
        items.reserve(req.items.size());
        for (const auto& item : req.items) {
            items.push_back(FromProto(item));
        }
        auto results = service_.BatchEvictDiskReplica(
            FromProtoOpt(req.client_id), items, req.tenant_id,
            FromProto(req.replica_type));
        resp.results.clear();
        resp.results.reserve(results.size());
        for (const auto& r : results) {
            pb::EvictDiskResult out;
            if (r.has_value()) {
                out.error_code = ToProtoError(ErrorCode::OK);
                out.evicted = *r;
            } else {
                out.error_code = ToProtoError(r.error());
                out.evicted = false;
            }
            resp.results.push_back(out);
        }
        return RpcStatus::Ok();
    }

    RpcStatus BatchInvalidateSharedKv(
        const RpcContext&, const pb::BatchInvalidateSharedKvRequest& req,
        pb::BatchStatusResponse& resp) override {
        std::vector<InvalidateSharedKvItem> items;
        items.reserve(req.items.size());
        for (const auto& item : req.items) {
            items.push_back(FromProto(item));
        }
        auto results = service_.BatchInvalidateSharedKv(items, req.tenant_id);
        resp.error_codes.clear();
        resp.error_codes.reserve(results.size());
        for (const auto& r : results) {
            resp.error_codes.push_back(
                ToProtoError(r.has_value() ? ErrorCode::OK : r.error()));
        }
        return RpcStatus::Ok();
    }

   private:
    WrappedMasterService& service_;
    MasterRpcKvHooks hooks_;
};

class ClusterServiceImpl final : public pb::ClusterService {
   public:
    explicit ClusterServiceImpl(WrappedMasterService& service)
        : service_(service) {}

    RpcStatus Ping(const RpcContext&, const pb::PingRequest& req,
                   pb::PingResponse& resp) override {
        auto res = service_.Ping(FromProtoOpt(req.client_id));
        if (res) {
            resp.error_code = ToProtoError(ErrorCode::OK);
            resp.view_version_id = res->view_version_id;
            resp.client_status = ToProto(res->client_status);
        } else {
            resp.error_code = ToProtoError(res.error());
            resp.view_version_id = 0;
            resp.client_status = pb::ClientStatus::CLIENT_STATUS_UNDEFINED;
        }
        return RpcStatus::Ok();
    }

    RpcStatus ServiceReady(const RpcContext&, const pb::ServiceReadyRequest&,
                           pb::ServiceReadyResponse& resp) override {
        auto res = service_.ServiceReady();
        if (res) {
            resp.error_code = ToProtoError(ErrorCode::OK);
            resp.version = std::move(*res);
        } else {
            resp.error_code = ToProtoError(res.error());
            resp.version.clear();
        }
        return RpcStatus::Ok();
    }

    RpcStatus MountSegments(const RpcContext&,
                            const pb::MountSegmentsRequest& req,
                            pb::StatusResponse& resp) override {
        const UUID client_id = FromProtoOpt(req.client_id);
        tl::expected<void, ErrorCode> res;
        switch (req.target_case()) {
            case pb::MountSegmentsRequest::TargetCase::kMemory: {
                const auto& mem = req.memory();
                std::vector<Segment> segments;
                segments.reserve(mem.segments.size());
                for (const auto& seg : mem.segments) {
                    segments.push_back(FromProto(seg));
                }
                res = service_.MountSegments(segments, client_id, mem.remount);
                break;
            }
            case pb::MountSegmentsRequest::TargetCase::kNof: {
                const auto& nof = req.nof();
                NoFSegment seg =
                    nof.segment ? FromProtoNoF(*nof.segment) : NoFSegment{};
                res = service_.MountNoFSegment(seg, client_id);
                break;
            }
            case pb::MountSegmentsRequest::TargetCase::kLocalDisk: {
                const auto& ld = req.local_disk();
                res = service_.MountLocalDiskSegment(client_id,
                                                     ld.enable_offloading);
                if (res && ld.ssd_total_capacity_bytes.has_value()) {
                    auto cap_res = service_.ReportSsdCapacity(
                        client_id, *ld.ssd_total_capacity_bytes);
                    if (!cap_res) {
                        LOG(WARNING) << "ReportSsdCapacity failed during "
                                        "MountLocalDiskSegment for client_id="
                                     << UuidToString(client_id) << ": "
                                     << toString(cap_res.error());
                    }
                }
                break;
            }
            case pb::MountSegmentsRequest::TargetCase::kNotSet:
                res = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                break;
        }
        resp.error_code = ToProtoError(res ? ErrorCode::OK : res.error());
        return RpcStatus::Ok();
    }

    RpcStatus UnmountSegment(const RpcContext&,
                             const pb::UnmountSegmentRequest& req,
                             pb::StatusResponse& resp) override {
        const UUID client_id = FromProtoOpt(req.client_id);
        tl::expected<void, ErrorCode> res;
        switch (req.target_case()) {
            case pb::UnmountSegmentRequest::TargetCase::kMemory: {
                const auto& mem = req.memory();
                res = service_.UnmountSegment(FromProtoOpt(mem.segment_id),
                                              client_id, mem.grace_period_ms);
                break;
            }
            case pb::UnmountSegmentRequest::TargetCase::kNof: {
                const auto& nof = req.nof();
                res = service_.UnmountNoFSegment(FromProtoOpt(nof.segment_id),
                                                 client_id);
                break;
            }
            case pb::UnmountSegmentRequest::TargetCase::kLocalDisk:
                res = service_.UnmountLocalDiskSegment(client_id);
                break;
            case pb::UnmountSegmentRequest::TargetCase::kNotSet:
                res = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                break;
        }
        resp.error_code = ToProtoError(res ? ErrorCode::OK : res.error());
        return RpcStatus::Ok();
    }

    RpcStatus GetNoFSegmentsByName(
        const RpcContext&, const pb::GetNoFSegmentsByNameRequest& req,
        pb::GetNoFSegmentsByNameResponse& resp) override {
        auto res = service_.GetNoFSegmentsByName(req.segment_name);
        resp.owners.clear();
        if (res) {
            resp.error_code = ToProtoError(ErrorCode::OK);
            resp.owners.reserve(res->size());
            for (const auto& info : *res) {
                resp.owners.push_back(ToProto(info));
            }
        } else {
            resp.error_code = ToProtoError(res.error());
        }
        return RpcStatus::Ok();
    }

    RpcStatus QuerySegmentStatusById(
        const RpcContext&, const pb::QuerySegmentStatusByIdRequest& req,
        pb::QuerySegmentStatusResponse& resp) override {
        auto res =
            service_.QuerySegmentStatusById(FromProtoOpt(req.segment_id));
        if (res) {
            resp.error_code = ToProtoError(ErrorCode::OK);
            resp.status = ToProto(*res);
        } else {
            resp.error_code = ToProtoError(res.error());
            resp.status = pb::SegmentStatus::SEGMENT_STATUS_UNDEFINED;
        }
        return RpcStatus::Ok();
    }

    RpcStatus GetStorageConfig(const RpcContext&,
                               const pb::GetStorageConfigRequest&,
                               pb::GetStorageConfigResponse& resp) override {
        auto res = service_.GetStorageConfig();
        if (res) {
            resp.error_code = ToProtoError(ErrorCode::OK);
            resp.fsdir = res->fsdir;
            resp.enable_disk_eviction = res->enable_disk_eviction;
            resp.quota_bytes = res->quota_bytes;
        } else {
            resp.error_code = ToProtoError(res.error());
        }
        return RpcStatus::Ok();
    }

    RpcStatus BatchQueryIp(const RpcContext&,
                           const pb::BatchQueryIpRequest& req,
                           pb::BatchQueryIpResponse& resp) override {
        std::vector<UUID> ids;
        ids.reserve(req.client_ids.size());
        for (const auto& id : req.client_ids) {
            ids.push_back(FromProto(id));
        }
        auto res = service_.BatchQueryIp(ids);
        resp.entries.clear();
        if (!res) {
            resp.error_code = ToProtoError(res.error());
            return RpcStatus::Ok();
        }
        resp.error_code = ToProtoError(ErrorCode::OK);
        resp.entries.reserve(res->size());
        for (const auto& [cid, eps] : *res) {
            pb::ClientIpEntry entry;
            entry.client_id = ToProto(cid);
            entry.endpoints = eps;
            resp.entries.push_back(std::move(entry));
        }
        return RpcStatus::Ok();
    }

    RpcStatus PublishGatherEndpoint(const RpcContext&,
                                    const pb::PublishGatherEndpointRequest& req,
                                    pb::StatusResponse& resp) override {
        auto res = service_.gather_directory.Publish(req.owner, req.endpoint,
                                                     req.remove);
        resp.error_code = ToProtoError(res ? ErrorCode::OK : res.error());
        return RpcStatus::Ok();
    }

    RpcStatus ResolveGatherEndpoint(
        const RpcContext&, const pb::ResolveGatherEndpointRequest& req,
        pb::ResolveGatherEndpointResponse& resp) override {
        auto res = service_.gather_directory.Resolve(req.owner);
        if (res) {
            resp.error_code = ToProtoError(ErrorCode::OK);
            resp.endpoint = std::move(*res);
        } else {
            resp.error_code = ToProtoError(res.error());
            resp.endpoint.clear();
        }
        return RpcStatus::Ok();
    }

    RpcStatus EngramControl(const RpcContext&,
                            const pb::EngramControlRequest& req,
                            pb::EngramControlResponse& resp) override {
        resp = ToProto(service_.EngramControl(FromProto(req)));
        return RpcStatus::Ok();
    }

   private:
    WrappedMasterService& service_;
};

class OffloadPromotionServiceImpl final : public pb::OffloadPromotionService {
   public:
    explicit OffloadPromotionServiceImpl(WrappedMasterService& service)
        : service_(service) {}

    RpcStatus PollStorageTasks(const RpcContext&,
                               const pb::PollStorageTasksRequest& req,
                               pb::PollStorageTasksResponse& resp) override {
        const UUID client_id = FromProtoOpt(req.client_id);
        resp.tasks.clear();
        switch (req.kind) {
            case pb::StorageTaskKind::STORAGE_TASK_PROMOTION: {
                auto res = service_.PromotionObjectHeartbeat(client_id);
                if (res) {
                    resp.error_code = ToProtoError(ErrorCode::OK);
                    resp.tasks.reserve(res->size());
                    for (const auto& t : *res) {
                        resp.tasks.push_back(ToProto(t));
                    }
                } else {
                    resp.error_code = ToProtoError(res.error());
                }
                break;
            }
            case pb::StorageTaskKind::STORAGE_TASK_OFFLOAD: {
                auto res = service_.OffloadObjectHeartbeat(
                    client_id, req.enable_offloading.value_or(true));
                if (res) {
                    resp.error_code = ToProtoError(ErrorCode::OK);
                    resp.tasks.reserve(res->size());
                    for (const auto& t : *res) {
                        resp.tasks.push_back(ToProto(t));
                    }
                } else {
                    resp.error_code = ToProtoError(res.error());
                }
                break;
            }
            default:
                resp.error_code = ToProtoError(ErrorCode::INVALID_PARAMS);
                break;
        }
        return RpcStatus::Ok();
    }

    RpcStatus NotifyOffloadSuccess(const RpcContext&,
                                   const pb::NotifyOffloadSuccessRequest& req,
                                   pb::StatusResponse& resp) override {
        std::vector<OffloadSuccessItem> items;
        items.reserve(req.items.size());
        for (const auto& item : req.items) {
            items.push_back(FromProto(item));
        }
        auto res =
            service_.NotifyOffloadSuccess(FromProtoOpt(req.client_id), items);
        resp.error_code = ToProtoError(res ? ErrorCode::OK : res.error());
        return RpcStatus::Ok();
    }

    RpcStatus RegisterPrefetchTask(const RpcContext&,
                                   const pb::RegisterPrefetchTaskRequest& req,
                                   pb::StatusResponse& resp) override {
        auto res = service_.RegisterPrefetchTask(FromProtoOpt(req.client_id),
                                                 req.key, req.tenant_id);
        resp.error_code = ToProtoError(res ? ErrorCode::OK : res.error());
        return RpcStatus::Ok();
    }

    RpcStatus PromotionAllocStart(
        const RpcContext&, const pb::PromotionAllocStartRequest& req,
        pb::PromotionAllocStartResponse& resp) override {
        auto res = service_.PromotionAllocStart(
            FromProtoOpt(req.client_id), req.key, req.tenant_id, req.size,
            req.preferred_segments);
        if (res) {
            resp.error_code = ToProtoError(ErrorCode::OK);
            resp.memory_descriptor = ToProto(res->memory_descriptor);
        } else {
            resp.error_code = ToProtoError(res.error());
            resp.memory_descriptor.reset();
        }
        return RpcStatus::Ok();
    }

    RpcStatus NotifyPromotionResult(const RpcContext&,
                                    const pb::NotifyPromotionResultRequest& req,
                                    pb::StatusResponse& resp) override {
        const UUID client_id = FromProtoOpt(req.client_id);
        auto res = req.success ? service_.NotifyPromotionSuccess(
                                     client_id, req.key, req.tenant_id)
                               : service_.NotifyPromotionFailure(
                                     client_id, req.key, req.tenant_id);
        resp.error_code = ToProtoError(res ? ErrorCode::OK : res.error());
        return RpcStatus::Ok();
    }

   private:
    WrappedMasterService& service_;
};

class TaskDrainServiceImpl final : public pb::TaskDrainService {
   public:
    explicit TaskDrainServiceImpl(WrappedMasterService& service)
        : service_(service) {}

    RpcStatus TransferReplicaStart(
        const RpcContext&, const pb::TransferReplicaStartRequest& req,
        pb::TransferReplicaStartResponse& resp) override {
        const UUID client_id = FromProtoOpt(req.client_id);
        resp.targets.clear();
        if (req.op == pb::TaskType::TASK_TYPE_REPLICA_MOVE) {
            if (req.tgt_segments.size() > 1) {
                resp.error_code = ToProtoError(ErrorCode::INVALID_PARAMS);
                resp.source.reset();
                return RpcStatus::Ok();
            }
            const std::string tgt_segment = req.tgt_segments.empty()
                                                ? std::string{}
                                                : req.tgt_segments.front();
            auto res = service_.MoveStart(client_id, req.key, req.tenant_id,
                                          req.src_segment, tgt_segment);
            if (res) {
                resp.error_code = ToProtoError(ErrorCode::OK);
                resp.source = ToProto(res->source);
                if (res->target) {
                    resp.targets.push_back(ToProto(*res->target));
                }
            } else {
                resp.error_code = ToProtoError(res.error());
                resp.source.reset();
            }
            return RpcStatus::Ok();
        }
        if (req.op != pb::TaskType::TASK_TYPE_REPLICA_COPY) {
            resp.error_code = ToProtoError(ErrorCode::INVALID_PARAMS);
            resp.source.reset();
            return RpcStatus::Ok();
        }

        const UUID lease_id =
            req.dynamic_replication
                ? FromProtoOpt(req.dynamic_replication->lease_id)
                : UUID{0, 0};
        const uint64_t version_epoch =
            req.dynamic_replication ? req.dynamic_replication->version_epoch
                                    : 0;
        auto res = service_.CopyStart(client_id, req.key, req.tenant_id,
                                      req.src_segment, req.tgt_segments,
                                      lease_id, version_epoch);
        if (res) {
            resp.error_code = ToProtoError(ErrorCode::OK);
            resp.source = ToProto(res->source);
            resp.targets.reserve(res->targets.size());
            for (const auto& t : res->targets) {
                resp.targets.push_back(ToProto(t));
            }
        } else {
            resp.error_code = ToProtoError(res.error());
            resp.source.reset();
        }
        return RpcStatus::Ok();
    }

    RpcStatus TransferReplicaFinish(const RpcContext&,
                                    const pb::TransferReplicaFinishRequest& req,
                                    pb::StatusResponse& resp) override {
        const UUID client_id = FromProtoOpt(req.client_id);
        tl::expected<void, ErrorCode> res;
        if (req.op == pb::TaskType::TASK_TYPE_REPLICA_MOVE) {
            res = req.revoke
                      ? service_.MoveRevoke(client_id, req.key, req.tenant_id)
                      : service_.MoveEnd(client_id, req.key, req.tenant_id);
        } else if (req.op == pb::TaskType::TASK_TYPE_REPLICA_COPY) {
            const UUID lease_id =
                req.dynamic_replication
                    ? FromProtoOpt(req.dynamic_replication->lease_id)
                    : UUID{0, 0};
            const uint64_t version_epoch =
                req.dynamic_replication ? req.dynamic_replication->version_epoch
                                        : 0;
            res = req.revoke
                      ? service_.CopyRevoke(client_id, req.key, req.tenant_id,
                                            lease_id, version_epoch)
                      : service_.CopyEnd(client_id, req.key, req.tenant_id,
                                         lease_id, version_epoch);
        } else {
            res = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        resp.error_code = ToProtoError(res ? ErrorCode::OK : res.error());
        return RpcStatus::Ok();
    }

    RpcStatus CreateTask(const RpcContext&, const pb::CreateTaskRequest& req,
                         pb::UuidResponse& resp) override {
        tl::expected<UUID, ErrorCode> res;
        switch (req.spec_case()) {
            case pb::CreateTaskRequest::SpecCase::kCopy:
                res = service_.CreateCopyTask(req.key, req.tenant_id,
                                              req.copy().targets);
                break;
            case pb::CreateTaskRequest::SpecCase::kMove:
                res = service_.CreateMoveTask(req.key, req.tenant_id,
                                              req.move().source,
                                              req.move().target);
                break;
            case pb::CreateTaskRequest::SpecCase::kNotSet:
                res = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                break;
        }
        if (res) {
            resp.error_code = ToProtoError(ErrorCode::OK);
            resp.value = ToProto(*res);
        } else {
            resp.error_code = ToProtoError(res.error());
            resp.value.reset();
        }
        return RpcStatus::Ok();
    }

    RpcStatus QueryTask(const RpcContext&, const pb::QueryTaskRequest& req,
                        pb::QueryTaskResponse& resp) override {
        auto res = service_.QueryTask(FromProtoOpt(req.task_id));
        if (res) {
            resp.error_code = ToProtoError(ErrorCode::OK);
            resp.task = ToProto(*res);
        } else {
            resp.error_code = ToProtoError(res.error());
            resp.task.reset();
        }
        return RpcStatus::Ok();
    }

    RpcStatus ListTasks(const RpcContext&, const pb::ListTasksRequest& req,
                        pb::ListTasksResponse& resp) override {
        auto res = service_.ListTasks(FromProto(req));
        resp.tasks.clear();
        if (res) {
            resp.error_code = ToProtoError(ErrorCode::OK);
            resp.tasks.reserve(res->tasks.size());
            for (const auto& t : res->tasks) {
                resp.tasks.push_back(ToProto(t));
            }
            resp.next_page_token = res->next_page_token;
        } else {
            resp.error_code = ToProtoError(res.error());
            resp.next_page_token.clear();
        }
        return RpcStatus::Ok();
    }

    RpcStatus CancelTask(const RpcContext&, const pb::CancelTaskRequest& req,
                         pb::StatusResponse& resp) override {
        auto res =
            service_.CancelTask(FromProtoOpt(req.task_id), req.tenant_id);
        resp.error_code = ToProtoError(res ? ErrorCode::OK : res.error());
        return RpcStatus::Ok();
    }

    RpcStatus IsTaskCancellationRequested(
        const RpcContext&, const pb::IsTaskCancellationRequestedRequest& req,
        pb::BoolResponse& resp) override {
        auto res = service_.IsTaskCancellationRequested(
            FromProtoOpt(req.client_id), FromProtoOpt(req.task_id));
        if (res) {
            resp.error_code = ToProtoError(ErrorCode::OK);
            resp.value = *res;
        } else {
            resp.error_code = ToProtoError(res.error());
            resp.value = false;
        }
        return RpcStatus::Ok();
    }

    RpcStatus FetchTasks(const RpcContext&, const pb::FetchTasksRequest& req,
                         pb::FetchTasksResponse& resp) override {
        auto res = service_.FetchTasks(FromProtoOpt(req.client_id),
                                       static_cast<size_t>(req.batch_size));
        resp.tasks.clear();
        if (res) {
            resp.error_code = ToProtoError(ErrorCode::OK);
            resp.tasks.reserve(res->size());
            for (const auto& a : *res) {
                resp.tasks.push_back(ToProto(a));
            }
        } else {
            resp.error_code = ToProtoError(res.error());
        }
        return RpcStatus::Ok();
    }

    RpcStatus MarkTaskToComplete(const RpcContext&,
                                 const pb::MarkTaskToCompleteRequest& req,
                                 pb::StatusResponse& resp) override {
        TaskCompleteRequest tc;
        tc.id = FromProtoOpt(req.id);
        tc.status = FromProto(req.status);
        tc.message = req.message;
        if (req.target_allocation_failed) {
            tc.target_allocation_failed = true;
        }
        auto res = service_.MarkTaskToComplete(FromProtoOpt(req.client_id), tc);
        resp.error_code = ToProtoError(res ? ErrorCode::OK : res.error());
        return RpcStatus::Ok();
    }

    RpcStatus CreateDrainJob(const RpcContext&,
                             const pb::CreateDrainJobRequest& req,
                             pb::UuidResponse& resp) override {
        CreateDrainJobRequest dj;
        dj.segments = req.segments;
        dj.target_segments = req.target_segments;
        dj.max_concurrency = req.max_concurrency;
        auto res = service_.CreateDrainJob(dj, req.timeout_ms);
        if (res) {
            resp.error_code = ToProtoError(ErrorCode::OK);
            resp.value = ToProto(*res);
        } else {
            resp.error_code = ToProtoError(res.error());
            resp.value.reset();
        }
        return RpcStatus::Ok();
    }

    RpcStatus QueryDrainJob(const RpcContext&,
                            const pb::QueryDrainJobRequest& req,
                            pb::QueryDrainJobResponse& resp) override {
        auto res = service_.QueryDrainJob(FromProtoOpt(req.job_id));
        if (res) {
            resp.error_code = ToProtoError(ErrorCode::OK);
            resp.job = ToProto(*res);
        } else {
            resp.error_code = ToProtoError(res.error());
            resp.job.reset();
        }
        return RpcStatus::Ok();
    }

    RpcStatus ListDrainJobs(const RpcContext&,
                            const pb::ListDrainJobsRequest& req,
                            pb::ListDrainJobsResponse& resp) override {
        auto res = service_.ListDrainJobs(FromProto(req));
        resp.jobs.clear();
        if (res) {
            resp.error_code = ToProtoError(ErrorCode::OK);
            resp.jobs.reserve(res->jobs.size());
            for (const auto& j : res->jobs) {
                resp.jobs.push_back(ToProto(j));
            }
            resp.next_page_token = res->next_page_token;
        } else {
            resp.error_code = ToProtoError(res.error());
            resp.next_page_token.clear();
        }
        return RpcStatus::Ok();
    }

    RpcStatus CancelDrainJob(const RpcContext&,
                             const pb::CancelDrainJobRequest& req,
                             pb::StatusResponse& resp) override {
        auto res = service_.CancelDrainJob(FromProtoOpt(req.job_id));
        resp.error_code = ToProtoError(res ? ErrorCode::OK : res.error());
        return RpcStatus::Ok();
    }

   private:
    WrappedMasterService& service_;
};

class WeightServiceImpl final : public pb::WeightService {
   public:
    explicit WeightServiceImpl(WrappedMasterService& service)
        : service_(service) {}

    RpcStatus BeginWeightImport(
        const RpcContext&, const pb::BeginWeightImportRequest& req,
        pb::WeightRevisionMetadataResponse& resp) override {
        auto res = service_.BeginWeightImport(FromProto(req), req.tenant_id);
        FillWeightResult(res, resp);
        return RpcStatus::Ok();
    }

    RpcStatus FinishWeightImport(
        const RpcContext&, const pb::FinishWeightImportRequest& req,
        pb::WeightRevisionMetadataResponse& resp) override {
        auto res = req.abort ? service_.AbortWeightImport(FromProtoAbort(req),
                                                          req.tenant_id)
                             : service_.CommitWeightImport(FromProtoCommit(req),
                                                           req.tenant_id);
        FillWeightResult(res, resp);
        return RpcStatus::Ok();
    }

    RpcStatus GetWeightRevision(const RpcContext&,
                                const pb::GetWeightRevisionRequest& req,
                                pb::WeightRevisionViewResponse& resp) override {
        auto res = service_.GetWeightRevision(FromProto(req), req.tenant_id);
        FillWeightResult(res, resp);
        return RpcStatus::Ok();
    }

    RpcStatus ListWeightRevisions(
        const RpcContext&, const pb::ListWeightRevisionsRequest& req,
        pb::ListWeightRevisionsResponse& resp) override {
        auto res = service_.ListWeightRevisions(FromProto(req), req.tenant_id);
        resp.revisions.clear();
        if (res) {
            resp.weight_error = pb::WeightManagementError::WEIGHT_ERROR_OK;
            resp.revisions.reserve(res->revisions.size());
            for (const auto& v : res->revisions) {
                resp.revisions.push_back(ToProto(v));
            }
            resp.next_page_token = res->next_page_token;
        } else {
            resp.weight_error = ToProto(res.error());
            resp.next_page_token.clear();
        }
        return RpcStatus::Ok();
    }

    RpcStatus UpdateWeightPolicy(
        const RpcContext&, const pb::UpdateWeightPolicyRequest& req,
        pb::WeightRevisionMetadataResponse& resp) override {
        auto res = service_.UpdateWeightPolicy(FromProto(req), req.tenant_id);
        FillWeightResult(res, resp);
        return RpcStatus::Ok();
    }

    RpcStatus AcquireWeightRevisionLease(
        const RpcContext&, const pb::AcquireWeightRevisionLeaseRequest& req,
        pb::WeightRevisionLeaseResponse& resp) override {
        auto res =
            service_.AcquireWeightRevisionLease(FromProto(req), req.tenant_id);
        FillWeightResult(res, resp);
        return RpcStatus::Ok();
    }

    RpcStatus UpdateWeightRevisionLease(
        const RpcContext&, const pb::UpdateWeightRevisionLeaseRequest& req,
        pb::WeightRevisionLeaseResponse& resp) override {
        if (req.release) {
            auto res = service_.ReleaseWeightRevisionLease(
                FromProtoRelease(req), req.tenant_id);
            resp.weight_error = res ? pb::WeightManagementError::WEIGHT_ERROR_OK
                                    : ToProto(res.error());
            resp.value.reset();
        } else {
            auto res = service_.RenewWeightRevisionLease(FromProtoRenew(req),
                                                         req.tenant_id);
            FillWeightResult(res, resp);
        }
        return RpcStatus::Ok();
    }

    RpcStatus StartWeightResidencyOperation(
        const RpcContext&, const pb::StartWeightResidencyOperationRequest& req,
        pb::WeightResidencyOperationResponse& resp) override {
        auto res = service_.StartWeightResidencyOperation(FromProto(req),
                                                          req.tenant_id);
        FillWeightResult(res, resp);
        return RpcStatus::Ok();
    }

    RpcStatus QueryWeightOperation(
        const RpcContext&, const pb::QueryWeightOperationRequest& req,
        pb::WeightResidencyOperationResponse& resp) override {
        auto res = service_.QueryWeightOperation(FromProto(req), req.tenant_id);
        FillWeightResult(res, resp);
        return RpcStatus::Ok();
    }

    RpcStatus DeleteWeightRevision(
        const RpcContext&, const pb::DeleteWeightRevisionRequest& req,
        pb::WeightRevisionMetadataResponse& resp) override {
        auto res = service_.DeleteWeightRevision(FromProto(req), req.tenant_id);
        FillWeightResult(res, resp);
        return RpcStatus::Ok();
    }

   private:
    template <typename DomainT, typename ProtoRespT>
    static void FillWeightResult(
        const WeightMetadataStore::Result<DomainT>& res, ProtoRespT& resp) {
        if (res) {
            resp.weight_error = pb::WeightManagementError::WEIGHT_ERROR_OK;
            resp.value = ToProto(*res);
        } else {
            resp.weight_error = ToProto(res.error());
            resp.value.reset();
        }
    }

    WrappedMasterService& service_;
};

}  // namespace

struct MasterRpcServer::Impl {
    // Declared BEFORE server so server stops/joins all bthreads before
    // master_service, concurrency_gate, and registered adapters are destroyed.
    NonHealthConcurrencyGate concurrency_gate;
    ::brpc_fast::FastMasterService master_service;
    ::brpc::Server server;
    std::mutex state_mu;
    std::mutex join_mu;
    std::atomic<bool> started{false};
    bool stop_requested{false};
    bool joined{false};
    int bound_port{0};
};

MasterRpcServer::MasterRpcServer() : impl_(std::make_unique<Impl>()) {}

MasterRpcServer::~MasterRpcServer() {
    RequestStop(0);
    Join();
}

bool MasterRpcServer::RegisterService(WrappedMasterService& service,
                                      MasterRpcKvHooks hooks) {
    std::lock_guard<std::mutex> lock(impl_->state_mu);
    if (impl_->started.load(std::memory_order_acquire)) {
        LOG(ERROR) << "MasterRpcServer: cannot RegisterService after Start()";
        return false;
    }
    if (impl_->master_service.AddService(
            std::make_unique<KvServiceImpl>(service, std::move(hooks))) != 0 ||
        impl_->master_service.AddService(
            std::make_unique<ClusterServiceImpl>(service)) != 0 ||
        impl_->master_service.AddService(
            std::make_unique<OffloadPromotionServiceImpl>(service)) != 0 ||
        impl_->master_service.AddService(
            std::make_unique<TaskDrainServiceImpl>(service)) != 0 ||
        impl_->master_service.AddService(
            std::make_unique<WeightServiceImpl>(service)) != 0) {
        LOG(ERROR) << "MasterRpcServer: failed to register brpc-fast services";
        return false;
    }
    return true;
}

bool MasterRpcServer::Start(const Options& options) {
    std::lock_guard<std::mutex> lock(impl_->state_mu);
    if (impl_->started.load(std::memory_order_acquire)) {
        LOG(ERROR) << "MasterRpcServer: already started";
        return false;
    }
    if (impl_->stop_requested) {
        LOG(WARNING)
            << "MasterRpcServer: stop already requested before Start()";
        return false;
    }

    butil::EndPoint ep;
    if (!ResolveListenEndpoint(options.address, options.port, &ep)) {
        LOG(ERROR) << "MasterRpcServer: invalid listen address "
                   << options.address << ":" << options.port;
        return false;
    }

    EnsureMasterRpcMaxBodySize();

    ::brpc::ServerOptions brpc_opts;
    if (options.num_threads > 0) {
        brpc_opts.num_threads = options.num_threads;
    }
    brpc_opts.idle_timeout_sec =
        options.idle_timeout_seconds > 0 ? options.idle_timeout_seconds : -1;
    brpc_opts.max_concurrency = options.max_concurrency;
    brpc_opts.has_builtin_services = options.enable_builtin_services;

    impl_->concurrency_gate.SetLimit(
        ComputeNonHealthConcurrencyLimit(options.num_threads));
    auto* forwarder = new ForwardingMasterService(&impl_->master_service,
                                                  &impl_->concurrency_gate);
    brpc_opts.baidu_master_service = forwarder;

    if (impl_->server.Start(ep, &brpc_opts) != 0) {
        if (impl_->server.options().baidu_master_service != forwarder) {
            delete forwarder;
        }
        LOG(ERROR) << "MasterRpcServer: failed to start bRPC server on "
                   << options.address << ":" << options.port;
        return false;
    }

    impl_->concurrency_gate.SetLimit(
        ComputeNonHealthConcurrencyLimit(options.num_threads));
    impl_->bound_port = ExtractListenPort(impl_->server.listen_address());
    impl_->joined = false;
    impl_->started.store(true, std::memory_order_release);
    return true;
}

void MasterRpcServer::RequestStop(int closewait_ms) {
    std::lock_guard<std::mutex> lock(impl_->state_mu);
    if (impl_->stop_requested) {
        return;
    }
    impl_->stop_requested = true;
    if (impl_->started.load(std::memory_order_acquire)) {
        impl_->server.Stop(closewait_ms);
    }
}

void MasterRpcServer::Join() {
    std::lock_guard<std::mutex> join_lock(impl_->join_mu);
    {
        std::lock_guard<std::mutex> lock(impl_->state_mu);
        if (!impl_->started.load(std::memory_order_acquire) || impl_->joined) {
            return;
        }
    }
    impl_->server.Join();
    std::lock_guard<std::mutex> lock(impl_->state_mu);
    impl_->joined = true;
    impl_->started.store(false, std::memory_order_release);
}

int MasterRpcServer::port() const {
    std::lock_guard<std::mutex> lock(impl_->state_mu);
    return impl_->bound_port;
}

bool MasterRpcServer::is_running() const {
    return impl_->started.load(std::memory_order_acquire);
}

}  // namespace mooncake
