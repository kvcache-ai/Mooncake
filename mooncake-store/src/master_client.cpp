#include "master_client.h"

#include <async_simple/coro/Collect.h>
#include <async_simple/coro/FutureAwaiter.h>
#include <async_simple/coro/Lazy.h>
#include <async_simple/coro/SyncAwait.h>

#include <gflags/gflags.h>

#include <algorithm>
#include <atomic>
#include <csignal>
#include <functional>
#include <string>
#include <vector>
#include <ylt/coro_rpc/impl/coro_rpc_client.hpp>
#include <ylt/util/tl/expected.hpp>

#include "environ.h"
#include "environment_variables.h"
#include "mutex.h"
#include "gather_read_directory.h"
#include "master_rpc_contract.h"
#include "rpc_helper.h"
#include "types.h"
#include "common/prefix_matcher.h"
#include "common/scoped_vlog_timer.h"
#include "master_metric_manager.h"
#include "version.h"

namespace mooncake {

template <auto Method>
struct RpcNameTraits;

template <>
struct RpcNameTraits<&store::GatherReadDirectory::Publish> {
    static constexpr const char* value = "PublishGatherEndpoint";
};
template <>
struct RpcNameTraits<&store::GatherReadDirectory::Resolve> {
    static constexpr const char* value = "ResolveGatherEndpoint";
};

template <>
struct RpcNameTraits<&MasterRpcContract::ExistKey> {
    static constexpr const char* value = "ExistKey";
};

template <>
struct RpcNameTraits<&MasterRpcContract::ProbeKey> {
    static constexpr const char* value = "ProbeKey";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchExistKey> {
    static constexpr const char* value = "BatchExistKey";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchProbeKey> {
    static constexpr const char* value = "BatchProbeKey";
};

template <>
struct RpcNameTraits<&MasterRpcContract::GetReplicaList> {
    static constexpr const char* value = "GetReplicaList";
};

template <>
struct RpcNameTraits<&MasterRpcContract::GetReplicaListForAdmin> {
    static constexpr const char* value = "GetReplicaListForAdmin";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchGetReplicaListForAdmin> {
    static constexpr const char* value = "BatchGetReplicaListForAdmin";
};

template <>
struct RpcNameTraits<&MasterRpcContract::CalcCacheStats> {
    static constexpr const char* value = "CalcCacheStats";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchQueryIp> {
    static constexpr const char* value = "BatchQueryIp";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchReplicaClear> {
    static constexpr const char* value = "BatchReplicaClear";
};

template <>
struct RpcNameTraits<&MasterRpcContract::GetReplicaListByRegex> {
    static constexpr const char* value = "GetReplicaListByRegex";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchGetReplicaList> {
    static constexpr const char* value = "BatchGetReplicaList";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchPiecePutStart> {
    static constexpr const char* value = "BatchPiecePutStart";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchPiecePutFinish> {
    static constexpr const char* value = "BatchPiecePutFinish";
};

template <>
struct RpcNameTraits<&MasterRpcContract::PutStart> {
    static constexpr const char* value = "PutStart";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchPutStart> {
    static constexpr const char* value = "BatchPutStart";
};

template <>
struct RpcNameTraits<&MasterRpcContract::PutEnd> {
    static constexpr const char* value = "PutEnd";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchPutEnd> {
    static constexpr const char* value = "BatchPutEnd";
};

template <>
struct RpcNameTraits<&MasterRpcContract::PutRevoke> {
    static constexpr const char* value = "PutRevoke";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchPutRevoke> {
    static constexpr const char* value = "BatchPutRevoke";
};

template <>
struct RpcNameTraits<&MasterRpcContract::UpsertStart> {
    static constexpr const char* value = "UpsertStart";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchUpsertStart> {
    static constexpr const char* value = "BatchUpsertStart";
};

template <>
struct RpcNameTraits<&MasterRpcContract::UpsertEnd> {
    static constexpr const char* value = "UpsertEnd";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchUpsertEnd> {
    static constexpr const char* value = "BatchUpsertEnd";
};

template <>
struct RpcNameTraits<&MasterRpcContract::UpsertRevoke> {
    static constexpr const char* value = "UpsertRevoke";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchUpsertRevoke> {
    static constexpr const char* value = "BatchUpsertRevoke";
};

template <>
struct RpcNameTraits<&MasterRpcContract::Remove> {
    static constexpr const char* value = "Remove";
};

template <>
struct RpcNameTraits<&MasterRpcContract::RemoveByPrefixes> {
    static constexpr const char* value = "RemoveByPrefixes";
};

template <>
struct RpcNameTraits<&MasterRpcContract::RemoveByRegex> {
    static constexpr const char* value = "RemoveByRegex";
};

template <>
struct RpcNameTraits<&MasterRpcContract::RemoveAll> {
    static constexpr const char* value = "RemoveAll";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchUpdateSoftPin> {
    static constexpr const char* value = "BatchUpdateSoftPin";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchRemove> {
    static constexpr const char* value = "BatchRemove";
};

template <>
struct RpcNameTraits<&MasterRpcContract::MountSegment> {
    static constexpr const char* value = "MountSegment";
};

template <>
struct RpcNameTraits<&MasterRpcContract::MountNoFSegment> {
    static constexpr const char* value = "MountNoFSegment";
};

template <>
struct RpcNameTraits<&MasterRpcContract::ReMountSegment> {
    static constexpr const char* value = "ReMountSegment";
};

template <>
struct RpcNameTraits<&MasterRpcContract::ReMountNoFSegment> {
    static constexpr const char* value = "ReMountNoFSegment";
};

template <>
struct RpcNameTraits<&MasterRpcContract::UnmountSegment> {
    static constexpr const char* value = "UnmountSegment";
};

template <>
struct RpcNameTraits<&MasterRpcContract::GracefulUnmountSegment> {
    static constexpr const char* value = "GracefulUnmountSegment";
};

template <>
struct RpcNameTraits<&MasterRpcContract::UnmountNoFSegment> {
    static constexpr const char* value = "UnmountNoFSegment";
};

template <>
struct RpcNameTraits<&MasterRpcContract::GetAllNoFSegments> {
    static constexpr const char* value = "GetAllNoFSegments";
};

template <>
struct RpcNameTraits<&MasterRpcContract::GetNoFSegmentsByName> {
    static constexpr const char* value = "GetNoFSegmentsByName";
};

template <>
struct RpcNameTraits<&MasterRpcContract::Ping> {
    static constexpr const char* value = "Ping";
};

template <>
struct RpcNameTraits<&MasterRpcContract::GetFsdir> {
    static constexpr const char* value = "GetFsdir";
};

template <>
struct RpcNameTraits<&MasterRpcContract::QuerySegmentStatusById> {
    static constexpr const char* value = "QuerySegmentStatusById";
};

template <>
struct RpcNameTraits<&MasterRpcContract::GetStorageConfig> {
    static constexpr const char* value = "GetStorageConfig";
};

template <>
struct RpcNameTraits<&MasterRpcContract::ServiceReady> {
    static constexpr const char* value = "ServiceReady";
};

template <>
struct RpcNameTraits<&MasterRpcContract::ValidateColdWrite> {
    static constexpr const char* value = "ValidateColdWrite";
};
template <>
struct RpcNameTraits<&MasterRpcContract::ReattachColdWrite> {
    static constexpr const char* value = "ReattachColdWrite";
};
template <>
struct RpcNameTraits<&MasterRpcContract::FinishColdWrite> {
    static constexpr const char* value = "FinishColdWrite";
};

template <>
struct RpcNameTraits<&MasterRpcContract::MountLocalDiskSegment> {
    static constexpr const char* value = "MountLocalDiskSegment";
};

template <>
struct RpcNameTraits<&MasterRpcContract::UnmountLocalDiskSegment> {
    static constexpr const char* value = "UnmountLocalDiskSegment";
};

template <>
struct RpcNameTraits<&MasterRpcContract::OffloadObjectHeartbeat> {
    static constexpr const char* value = "OffloadObjectHeartbeat";
};

template <>
struct RpcNameTraits<&MasterRpcContract::ReportSsdCapacity> {
    static constexpr const char* value = "ReportSsdCapacity";
};

template <>
struct RpcNameTraits<&MasterRpcContract::NotifyOffloadSuccess> {
    static constexpr const char* value = "NotifyOffloadSuccess";
};

template <>
struct RpcNameTraits<&MasterRpcContract::PromotionObjectHeartbeat> {
    static constexpr const char* value = "PromotionObjectHeartbeat";
};

template <>
struct RpcNameTraits<&MasterRpcContract::PromotionAllocStart> {
    static constexpr const char* value = "PromotionAllocStart";
};

template <>
struct RpcNameTraits<&MasterRpcContract::RegisterPrefetchTask> {
    static constexpr const char* value = "RegisterPrefetchTask";
};

template <>
struct RpcNameTraits<&MasterRpcContract::NotifyPromotionSuccess> {
    static constexpr const char* value = "NotifyPromotionSuccess";
};

template <>
struct RpcNameTraits<&MasterRpcContract::NotifyPromotionFailure> {
    static constexpr const char* value = "NotifyPromotionFailure";
};

template <>
struct RpcNameTraits<&MasterRpcContract::CopyStart> {
    static constexpr const char* value = "CopyStart";
};
template <>
struct RpcNameTraits<&MasterRpcContract::DynamicReplicaCopyStart> {
    static constexpr const char* value = "DynamicReplicaCopyStart";
};

template <>
struct RpcNameTraits<&MasterRpcContract::CopyEnd> {
    static constexpr const char* value = "CopyEnd";
};
template <>
struct RpcNameTraits<&MasterRpcContract::DynamicReplicaCopyEnd> {
    static constexpr const char* value = "DynamicReplicaCopyEnd";
};

template <>
struct RpcNameTraits<&MasterRpcContract::CopyRevoke> {
    static constexpr const char* value = "CopyRevoke";
};
template <>
struct RpcNameTraits<&MasterRpcContract::DynamicReplicaCopyRevoke> {
    static constexpr const char* value = "DynamicReplicaCopyRevoke";
};

template <>
struct RpcNameTraits<&MasterRpcContract::MoveStart> {
    static constexpr const char* value = "MoveStart";
};

template <>
struct RpcNameTraits<&MasterRpcContract::MoveEnd> {
    static constexpr const char* value = "MoveEnd";
};

template <>
struct RpcNameTraits<&MasterRpcContract::MoveRevoke> {
    static constexpr const char* value = "MoveRevoke";
};

template <>
struct RpcNameTraits<&MasterRpcContract::CreateCopyTask> {
    static constexpr const char* value = "CreateCopyTask";
};

template <>
struct RpcNameTraits<&MasterRpcContract::CreateMoveTask> {
    static constexpr const char* value = "CreateMoveTask";
};

template <>
struct RpcNameTraits<&MasterRpcContract::QueryTask> {
    static constexpr const char* value = "QueryTask";
};

template <>
struct RpcNameTraits<&MasterRpcContract::ListTasks> {
    static constexpr const char* value = "ListTasks";
};

template <>
struct RpcNameTraits<&MasterRpcContract::CreateDrainJob> {
    static constexpr const char* value = "CreateDrainJob";
};

template <>
struct RpcNameTraits<&MasterRpcContract::CreateTimedDrainJob> {
    static constexpr const char* value = "CreateTimedDrainJob";
};

template <>
struct RpcNameTraits<&MasterRpcContract::QueryDrainJob> {
    static constexpr const char* value = "QueryDrainJob";
};

template <>
struct RpcNameTraits<&MasterRpcContract::CancelDrainJob> {
    static constexpr const char* value = "CancelDrainJob";
};

template <>
struct RpcNameTraits<&MasterRpcContract::ListDrainJobs> {
    static constexpr const char* value = "ListDrainJobs";
};

template <>
struct RpcNameTraits<&MasterRpcContract::CancelTask> {
    static constexpr const char* value = "CancelTask";
};

template <>
struct RpcNameTraits<&MasterRpcContract::IsTaskCancellationRequested> {
    static constexpr const char* value = "IsTaskCancellationRequested";
};

template <>
struct RpcNameTraits<&MasterRpcContract::FetchTasks> {
    static constexpr const char* value = "FetchTasks";
};

template <>
struct RpcNameTraits<&MasterRpcContract::MarkTaskToComplete> {
    static constexpr const char* value = "MarkTaskToComplete";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchRevokeSharedKv> {
    static constexpr const char* value = "BatchRevokeSharedKv";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchFinishLocalDiskPut> {
    static constexpr const char* value = "BatchFinishLocalDiskPut";
};

template <>
struct RpcNameTraits<&MasterRpcContract::InvalidateSharedKv> {
    static constexpr const char* value = "InvalidateSharedKv";
};

template <>
struct RpcNameTraits<&MasterRpcContract::EvictDiskReplica> {
    static constexpr const char* value = "EvictDiskReplica";
};

template <>
struct RpcNameTraits<&MasterRpcContract::EvictDiskReplicaIfCurrent> {
    static constexpr const char* value = "EvictDiskReplicaIfCurrent";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchEvictDiskReplica> {
    static constexpr const char* value = "BatchEvictDiskReplica";
};

template <>
struct RpcNameTraits<&MasterRpcContract::BatchEvictLocalDiskBuckets> {
    static constexpr const char* value = "BatchEvictLocalDiskBuckets";
};

template <>
struct RpcNameTraits<&MasterRpcContract::PollRemoveAll> {
    static constexpr const char* value = "PollRemoveAll";
};

#define DEFINE_WEIGHT_RPC_NAME(method)                 \
    template <>                                        \
    struct RpcNameTraits<&MasterRpcContract::method> { \
        static constexpr const char* value = #method;  \
    }

DEFINE_WEIGHT_RPC_NAME(BeginWeightImport);
DEFINE_WEIGHT_RPC_NAME(CommitWeightImport);
DEFINE_WEIGHT_RPC_NAME(AbortWeightImport);
DEFINE_WEIGHT_RPC_NAME(GetWeightRevision);
DEFINE_WEIGHT_RPC_NAME(ListWeightRevisions);
DEFINE_WEIGHT_RPC_NAME(UpdateWeightPolicy);
DEFINE_WEIGHT_RPC_NAME(BeginWeightUpsert);
DEFINE_WEIGHT_RPC_NAME(CommitWeightUpsert);
DEFINE_WEIGHT_RPC_NAME(AbortWeightUpsert);
DEFINE_WEIGHT_RPC_NAME(GetWeightLineage);
DEFINE_WEIGHT_RPC_NAME(AcquireWeightRevisionLease);
DEFINE_WEIGHT_RPC_NAME(RenewWeightRevisionLease);
DEFINE_WEIGHT_RPC_NAME(ReleaseWeightRevisionLease);
DEFINE_WEIGHT_RPC_NAME(StartWeightResidencyOperation);
DEFINE_WEIGHT_RPC_NAME(QueryWeightOperation);
DEFINE_WEIGHT_RPC_NAME(DeleteWeightRevision);

#undef DEFINE_WEIGHT_RPC_NAME

template <>
struct RpcNameTraits<&EngramCoordinator::EngramControl> {
    static constexpr const char* value = "EngramControl";
};

template <auto ServiceMethod, typename ReturnType, typename... Args>
tl::expected<ReturnType, ErrorCode> MasterClient::invoke_rpc_with_client_pool(
    const std::shared_ptr<RpcClientPool::ClientPool>& client_pool,
    Args&&... args) {
    RpcDrainGuard::ScopedCall inflight(rpc_drain_);
    if (!inflight.ok()) {
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    // Increment RPC counter
    if (metrics_) {
        metrics_->rpc_count.inc({RpcNameTraits<ServiceMethod>::value});
    }

    auto start_time = std::chrono::steady_clock::now();
    return async_simple::coro::syncAwait(
        [&]() -> async_simple::coro::Lazy<tl::expected<ReturnType, ErrorCode>> {
            auto ret = co_await client_pool->send_request(
                [&](coro_io::client_reuse_hint,
                    coro_rpc::coro_rpc_client& client) {
                    return client.send_request<ServiceMethod>(
                        std::forward<Args>(args)...);
                });
            if (!ret.has_value()) {
                LOG(ERROR) << "Client not available";
                co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
            auto result = co_await std::move(ret.value());
            if (!result) {
                const ErrorCode err_code =
                    map_coro_rpc_error(result.error().code);
                LOG(ERROR) << "RPC call failed: method="
                           << RpcNameTraits<ServiceMethod>::value
                           << ", error=" << toString(err_code)
                           << ", detail=" << result.error().msg;
                co_return tl::make_unexpected(err_code);
            }
            if (metrics_) {
                auto end_time = std::chrono::steady_clock::now();
                auto latency =
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        end_time - start_time);
                metrics_->rpc_latency.observe(
                    {RpcNameTraits<ServiceMethod>::value}, latency.count());
            }
            co_return std::move(result->result());
        }());
}

template <auto ServiceMethod, typename ReturnType, typename... Args>
tl::expected<ReturnType, ErrorCode> MasterClient::invoke_rpc_with_pool(
    RpcClientPool& client_accessor, Args&&... args) {
    return invoke_rpc_with_client_pool<ServiceMethod, ReturnType>(
        client_accessor.GetClientPool(), std::forward<Args>(args)...);
}

template <auto ServiceMethod, typename ReturnType, typename... Args>
tl::expected<ReturnType, ErrorCode> MasterClient::invoke_rpc(Args&&... args) {
    return invoke_rpc_with_pool<ServiceMethod, ReturnType>(
        client_accessor_, std::forward<Args>(args)...);
}

namespace {

template <typename T>
using BatchReply = std::vector<tl::expected<T, ErrorCode>>;

// Callers keep the drain guard, pool and RPC arguments alive until syncAwait
// returns, including when several requests share a single pool snapshot.
template <auto ServiceMethod, typename ResultType, typename... Args>
async_simple::coro::Lazy<tl::expected<BatchReply<ResultType>, ErrorCode>>
SendBatchRpc(const std::shared_ptr<RpcClientPool::ClientPool>& pool,
             MasterClientMetric* metrics, Args&&... args) {
    if (metrics) {
        metrics->rpc_count.inc({RpcNameTraits<ServiceMethod>::value});
    }
    const auto start_time = std::chrono::steady_clock::now();
    auto ret = co_await pool->send_request(
        [&](coro_io::client_reuse_hint, coro_rpc::coro_rpc_client& client) {
            return client.send_request<ServiceMethod>(
                std::forward<Args>(args)...);
        });
    if (!ret.has_value()) {
        LOG(ERROR) << "Client not available";
        co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    auto result = co_await std::move(ret.value());
    if (!result) {
        const ErrorCode err_code = map_coro_rpc_error(result.error().code);
        LOG(ERROR) << "Batch RPC call failed: method="
                   << RpcNameTraits<ServiceMethod>::value
                   << ", error=" << toString(err_code)
                   << ", detail=" << result.error().msg;
        co_return tl::make_unexpected(err_code);
    }
    if (metrics) {
        auto latency = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - start_time);
        metrics->rpc_latency.observe({RpcNameTraits<ServiceMethod>::value},
                                     latency.count());
    }
    co_return std::move(result->result());
}

}  // namespace

template <auto ServiceMethod, typename ResultType, typename... Args>
std::vector<tl::expected<ResultType, ErrorCode>> MasterClient::invoke_batch_rpc(
    size_t input_size, Args&&... args) {
    RpcDrainGuard::ScopedCall inflight(rpc_drain_);
    if (!inflight.ok()) {
        return BatchReply<ResultType>(input_size,
                                      tl::make_unexpected(ErrorCode::RPC_FAIL));
    }
    auto pool = client_accessor_.GetClientPool();
    auto reply =
        async_simple::coro::syncAwait(SendBatchRpc<ServiceMethod, ResultType>(
            pool, metrics_, std::forward<Args>(args)...));
    if (!reply) {
        return BatchReply<ResultType>(input_size,
                                      tl::make_unexpected(reply.error()));
    }
    return std::move(*reply);
}

MasterClient::~MasterClient() {
    // Never release the pool under a suspended request coroutine (#3909).
    // 30s is generous: every request carries its own RPC timeout.
    if (!rpc_drain_.drain_for(std::chrono::seconds(30))) {
        LOG(ERROR) << "MasterClient teardown: RPCs still in flight after "
                      "30s drain; releasing the pool regardless";
    }
}

void MasterClient::EnableHaConnectionPolicy() {
    MutexLocker lock(&connect_mutex_);
    if (!client_addr_param_.empty()) {
        ha_control_client_accessor_.GetOrCreateClientPool(client_addr_param_);
    }
    ha_connection_policy_enabled_.store(true, std::memory_order_release);
}

#define DEFINE_WEIGHT_CLIENT_METHOD(method, request_type, result_type)       \
    WeightRpcResult<result_type> MasterClient::method(                       \
        const request_type& request) {                                       \
        return invoke_rpc<&MasterRpcContract::method,                        \
                          tl::expected<result_type, WeightManagementError>>( \
            request, tenant_id_.value());                                    \
    }

DEFINE_WEIGHT_CLIENT_METHOD(BeginWeightImport, BeginWeightImportRequest,
                            WeightRevisionMetadata)
DEFINE_WEIGHT_CLIENT_METHOD(CommitWeightImport, CommitWeightImportRequest,
                            WeightRevisionMetadata)
DEFINE_WEIGHT_CLIENT_METHOD(AbortWeightImport, AbortWeightImportRequest,
                            WeightRevisionMetadata)
DEFINE_WEIGHT_CLIENT_METHOD(GetWeightRevision, GetWeightRevisionRequest,
                            WeightRevisionView)
DEFINE_WEIGHT_CLIENT_METHOD(ListWeightRevisions, ListWeightRevisionsRequest,
                            ListWeightRevisionsResponse)
DEFINE_WEIGHT_CLIENT_METHOD(UpdateWeightPolicy, UpdateWeightPolicyRequest,
                            WeightRevisionMetadata)
DEFINE_WEIGHT_CLIENT_METHOD(BeginWeightUpsert, BeginWeightUpsertRequest,
                            WeightRevisionMetadata)
DEFINE_WEIGHT_CLIENT_METHOD(CommitWeightUpsert, CommitWeightUpsertRequest,
                            WeightLineageMetadata)
DEFINE_WEIGHT_CLIENT_METHOD(AbortWeightUpsert, AbortWeightUpsertRequest,
                            WeightLineageMetadata)
DEFINE_WEIGHT_CLIENT_METHOD(GetWeightLineage, GetWeightLineageRequest,
                            WeightLineageMetadata)
DEFINE_WEIGHT_CLIENT_METHOD(AcquireWeightRevisionLease,
                            AcquireWeightRevisionLeaseRequest,
                            WeightRevisionLease)
DEFINE_WEIGHT_CLIENT_METHOD(RenewWeightRevisionLease,
                            RenewWeightRevisionLeaseRequest,
                            WeightRevisionLease)
DEFINE_WEIGHT_CLIENT_METHOD(StartWeightResidencyOperation,
                            StartWeightResidencyOperationRequest,
                            WeightResidencyOperation)
DEFINE_WEIGHT_CLIENT_METHOD(QueryWeightOperation, QueryWeightOperationRequest,
                            WeightResidencyOperation)
DEFINE_WEIGHT_CLIENT_METHOD(DeleteWeightRevision, DeleteWeightRevisionRequest,
                            WeightRevisionMetadata)

#undef DEFINE_WEIGHT_CLIENT_METHOD

WeightRpcResult<void> MasterClient::ReleaseWeightRevisionLease(
    const ReleaseWeightRevisionLeaseRequest& request) {
    return invoke_rpc<&MasterRpcContract::ReleaseWeightRevisionLease,
                      tl::expected<void, WeightManagementError>>(
        request, tenant_id_.value());
}

ErrorCode MasterClient::Connect(const std::string& master_addr) {
    ScopedVLogTimer timer(1, "MasterClient::Connect");
    timer.LogRequest("master_addr=", master_addr);

    MutexLocker lock(&connect_mutex_);
    const bool use_ha_control_pool =
        ha_connection_policy_enabled_.load(std::memory_order_acquire);
    if (use_ha_control_pool) {
        ha_probe_client_accessor_.GetOrCreateClientPool(master_addr);
    } else {
        client_accessor_.GetOrCreateClientPool(master_addr);
    }
    // The client pool does not have native connection check method, so we need
    // to use custom ServiceReady API.
    auto result =
        use_ha_control_pool
            ? invoke_rpc_with_pool<&MasterRpcContract::ServiceReady,
                                   std::string>(ha_probe_client_accessor_)
            : invoke_rpc_with_pool<&MasterRpcContract::ServiceReady,
                                   std::string>(client_accessor_);
    if (!result.has_value()) {
        timer.LogResponse("error_code=", result.error());
        return result.error();
    }
    // Check if server version matches client version
    std::string server_version = result.value();
    std::string client_version = GetMooncakeStoreVersion();
    if (server_version != client_version) {
        LOG(ERROR) << "Version mismatch: server=" << server_version
                   << " client=" << client_version;
        timer.LogResponse("error_code=", ErrorCode::INVALID_VERSION);
        return ErrorCode::INVALID_VERSION;
    }
    if (use_ha_control_pool) {
        // Only move foreground traffic after the fast control-plane probe has
        // established that the new leader is ready and version-compatible.
        client_accessor_.GetOrCreateClientPool(master_addr);
        ha_control_client_accessor_.GetOrCreateClientPool(master_addr);
    }
    client_addr_param_ = master_addr;
    timer.LogResponse("error_code=", ErrorCode::OK);
    return ErrorCode::OK;
}

tl::expected<bool, ErrorCode> MasterClient::ExistKey(
    const std::string& object_key) {
    ScopedVLogTimer timer(1, "MasterClient::ExistKey");
    timer.LogRequest("object_key=", object_key);

    auto result = invoke_rpc<&MasterRpcContract::ExistKey, bool>(
        object_key, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<bool, ErrorCode>> MasterClient::BatchExistKey(
    const std::vector<std::string>& object_keys) {
    ScopedVLogTimer timer(1, "MasterClient::BatchExistKey");
    timer.LogRequest("keys_count=", object_keys.size());

    auto result = invoke_batch_rpc<&MasterRpcContract::BatchExistKey, bool>(
        object_keys.size(), object_keys, tenant_id_.value());
    timer.LogResponse("result=", result.size(), " keys");
    return result;
}

tl::expected<bool, ErrorCode> MasterClient::ProbeKey(
    const std::string& object_key) {
    ScopedVLogTimer timer(1, "MasterClient::ProbeKey");
    timer.LogRequest("object_key=", object_key);

    auto result = invoke_rpc<&MasterRpcContract::ProbeKey, bool>(
        object_key, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<bool, ErrorCode>> MasterClient::BatchProbeKey(
    const std::vector<std::string>& object_keys,
    const GrantLeasePolicy& policy) {
    ScopedVLogTimer timer(1, "MasterClient::BatchProbeKey");
    timer.LogRequest("keys_count=", object_keys.size());

    auto result = invoke_batch_rpc<&MasterRpcContract::BatchProbeKey, bool>(
        object_keys.size(), policy, object_keys, tenant_id_.value());
    timer.LogResponse("result=", result.size(), " keys");
    return result;
}

tl::expected<MasterMetricManager::CacheHitStatDict, ErrorCode>
MasterClient::CalcCacheStats() {
    return invoke_rpc<&MasterRpcContract::CalcCacheStats,
                      MasterMetricManager::CacheHitStatDict>();
}

tl::expected<
    std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
    ErrorCode>
MasterClient::BatchQueryIp(const std::vector<UUID>& client_ids) {
    ScopedVLogTimer timer(1, "MasterClient::BatchQueryIp");
    timer.LogRequest("client_ids_count=", client_ids.size());

    auto result = invoke_rpc<
        &MasterRpcContract::BatchQueryIp,
        std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>>(
        client_ids);

    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::vector<std::string>, ErrorCode>
MasterClient::BatchReplicaClear(const std::vector<std::string>& object_keys,
                                const UUID& client_id,
                                const std::string& segment_name) {
    ScopedVLogTimer timer(1, "MasterClient::BatchReplicaClear");
    timer.LogRequest("object_keys_count=", object_keys.size(),
                     ", client_id=", client_id,
                     ", segment_name=", segment_name);
    auto result = invoke_rpc<&MasterRpcContract::BatchReplicaClear,
                             std::vector<std::string>>(
        object_keys, client_id, segment_name, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::unordered_map<std::string, std::vector<Replica::Descriptor>>,
             ErrorCode>
MasterClient::GetReplicaListByRegex(const std::string& str) {
    ScopedVLogTimer timer(1, "MasterClient::GetReplicaListByRegex");
    timer.LogRequest("Regex=", str);

    auto result = invoke_rpc<
        &MasterRpcContract::GetReplicaListByRegex,
        std::unordered_map<std::string, std::vector<Replica::Descriptor>>>(
        str, tenant_id_.value());

    timer.LogResponseExpected(result);
    return result;
}

tl::expected<GetReplicaListResponse, ErrorCode> MasterClient::GetReplicaList(
    const std::string& object_key) {
    return GetReplicaList(object_key, tenant_id_.value());
}

tl::expected<GetReplicaListResponse, ErrorCode> MasterClient::GetReplicaList(
    const std::string& object_key, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "MasterClient::GetReplicaList");
    timer.LogRequest("object_key=", object_key, ", tenant_id=", tenant_id);

    auto result =
        invoke_rpc<&MasterRpcContract::GetReplicaList, GetReplicaListResponse>(
            object_key, tenant_id);
    timer.LogResponseExpected(result);
    return result;
}

namespace {

constexpr uint32_t kMaxBatchGetFanout = 4;
constexpr size_t kMinKeysPerRpc = 512;

uint32_t DefaultBatchGetFanout() {
    const auto value = Environ::Process().GetTypedOr(
        RpcClientIoEnvironmentVariables::MC_STORE_BATCH_GET_FANOUT, 1);
    return value >= 1 && value <= static_cast<int>(kMaxBatchGetFanout) ? value
                                                                       : 1;
}

using ReplicaBatch = BatchReply<GetReplicaListResponse>;

ReplicaBatch QueryReplicaShards(
    const std::shared_ptr<RpcClientPool::ClientPool>& pool,
    MasterClientMetric* metrics, const std::vector<std::string>& keys,
    const std::string& tenant, size_t width) {
    struct Shard {
        std::vector<std::string> keys;
        std::vector<size_t> indices;
    };
    std::vector<Shard> shards(width);
    for (auto& shard : shards) {
        shard.keys.reserve(keys.size() / width);
        shard.indices.reserve(keys.size() / width);
    }
    // The Master counts a key once per RPC for dynamic replication. Keep all
    // occurrences together, in their original order, even across shard
    // boundaries.
    for (size_t i = 0; i < keys.size(); ++i) {
        auto& shard = shards[std::hash<std::string>{}(keys[i]) % width];
        shard.keys.push_back(keys[i]);
        shard.indices.push_back(i);
    }
    std::erase_if(shards,
                  [](const Shard& shard) { return shard.keys.empty(); });
    using Request =
        async_simple::coro::Lazy<tl::expected<ReplicaBatch, ErrorCode>>;
    std::vector<Request> requests;
    requests.reserve(shards.size());
    for (const auto& shard : shards) {
        requests.push_back(SendBatchRpc<&MasterRpcContract::BatchGetReplicaList,
                                        GetReplicaListResponse>(
            pool, metrics, shard.keys, tenant));
    }
    auto replies = async_simple::coro::syncAwait(
        async_simple::coro::collectAll(std::move(requests)));
    // Drain all requests before propagating a transport or framing error to
    // the whole logical batch. Application errors remain per key.
    for (size_t i = 0; i < replies.size(); ++i) {
        if (replies[i].hasError()) {
            LOG(ERROR) << "BatchGetReplicaList shard failed: shard=" << i;
            return ReplicaBatch(keys.size(),
                                tl::make_unexpected(ErrorCode::RPC_FAIL));
        }
        const auto& reply = replies[i].value();
        if (!reply) {
            return ReplicaBatch(keys.size(),
                                tl::make_unexpected(reply.error()));
        }
        if (reply->size() != shards[i].indices.size()) {
            LOG(ERROR)
                << "BatchGetReplicaList response size mismatch: expected="
                << shards[i].indices.size() << " got=" << reply->size();
            return ReplicaBatch(keys.size(),
                                tl::make_unexpected(ErrorCode::RPC_FAIL));
        }
    }
    ReplicaBatch results(keys.size(), tl::make_unexpected(ErrorCode::RPC_FAIL));
    for (size_t i = 0; i < replies.size(); ++i) {
        auto& reply = *replies[i].value();
        for (size_t j = 0; j < reply.size(); ++j) {
            results[shards[i].indices[j]] = std::move(reply[j]);
        }
    }
    return results;
}

}  // namespace

DEFINE_uint32(
    store_batch_get_fanout, DefaultBatchGetFanout(),
    "Maximum parallel replica lookup RPCs for large batches (1-4, default 1)");
DEFINE_validator(store_batch_get_fanout, [](const char*, uint32_t value) {
    return value >= 1 && value <= kMaxBatchGetFanout;
});

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
MasterClient::BatchGetReplicaList(const std::vector<std::string>& object_keys) {
    return BatchGetReplicaList(object_keys, tenant_id_.value());
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
MasterClient::BatchGetReplicaList(const std::vector<std::string>& object_keys,
                                  const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "MasterClient::BatchGetReplicaList");
    timer.LogRequest("keys_count=", object_keys.size(),
                     ", tenant_id=", tenant_id);

    // Only one logical query may amplify RPC traffic per process. Other
    // callers keep the ordinary single RPC rather than waiting for a permit.
    static std::atomic_flag splitting = ATOMIC_FLAG_INIT;
    const auto width = std::min<size_t>(FLAGS_store_batch_get_fanout,
                                        object_keys.size() / kMinKeysPerRpc);
    if (width > 1 &&
        !ha_connection_policy_enabled_.load(std::memory_order_acquire) &&
        !splitting.test_and_set(std::memory_order_acquire)) {
        struct Release {
            ~Release() { splitting.clear(std::memory_order_release); }
        } release;
        RpcDrainGuard::ScopedCall inflight(rpc_drain_);
        if (!inflight.ok()) {
            return ReplicaBatch(object_keys.size(),
                                tl::make_unexpected(ErrorCode::RPC_FAIL));
        }
        auto result =
            QueryReplicaShards(client_accessor_.GetClientPool(), metrics_,
                               object_keys, tenant_id, width);
        timer.LogResponse("result=", result.size(), " operations");
        return result;
    }
    auto result = invoke_batch_rpc<&MasterRpcContract::BatchGetReplicaList,
                                   GetReplicaListResponse>(
        object_keys.size(), object_keys, tenant_id);
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

tl::expected<GetReplicaListResponse, ErrorCode>
MasterClient::GetReplicaListReadOnly(const std::string& object_key) {
    return GetReplicaListReadOnly(object_key, tenant_id_.value());
}

tl::expected<GetReplicaListResponse, ErrorCode>
MasterClient::GetReplicaListReadOnly(const std::string& object_key,
                                     const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "MasterClient::GetReplicaListReadOnly");
    timer.LogRequest("object_key=", object_key, ", tenant_id=", tenant_id);

    auto result = invoke_rpc<&MasterRpcContract::GetReplicaListForAdmin,
                             GetReplicaListResponse>(object_key, tenant_id);
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
MasterClient::BatchGetReplicaListReadOnly(
    const std::vector<std::string>& object_keys) {
    return BatchGetReplicaListReadOnly(object_keys, tenant_id_.value());
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
MasterClient::BatchGetReplicaListReadOnly(
    const std::vector<std::string>& object_keys, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "MasterClient::BatchGetReplicaListReadOnly");
    timer.LogRequest("keys_count=", object_keys.size(),
                     ", tenant_id=", tenant_id);

    auto result =
        invoke_batch_rpc<&MasterRpcContract::BatchGetReplicaListForAdmin,
                         GetReplicaListResponse>(object_keys.size(),
                                                 object_keys, tenant_id);
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

std::vector<tl::expected<PiecePutStartResponse, ErrorCode>>
MasterClient::BatchPiecePutStart(const std::vector<PiecePutStartItem>& items,
                                 const ReplicateConfig& config) {
    ScopedVLogTimer timer(1, "MasterClient::BatchPiecePutStart");
    timer.LogRequest("items_count=", items.size());

    auto result = invoke_batch_rpc<&MasterRpcContract::BatchPiecePutStart,
                                   PiecePutStartResponse>(
        items.size(), client_id_, tenant_id_.value(), items, config);
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchPiecePutFinish(
    const std::vector<PiecePutFinishRequest>& items) {
    ScopedVLogTimer timer(1, "MasterClient::BatchPiecePutFinish");
    timer.LogRequest("items_count=", items.size());

    auto result =
        invoke_batch_rpc<&MasterRpcContract::BatchPiecePutFinish, void>(
            items.size(), client_id_, tenant_id_.value(), items);
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

tl::expected<std::vector<Replica::Descriptor>, ErrorCode>
MasterClient::PutStart(const std::string& key,
                       const std::vector<size_t>& slice_lengths,
                       const ReplicateConfig& config) {
    ScopedVLogTimer timer(1, "MasterClient::PutStart");
    timer.LogRequest("key=", key, ", slice_count=", slice_lengths.size());

    uint64_t total_slice_length = 0;
    for (const auto& slice_length : slice_lengths) {
        total_slice_length += slice_length;
    }

    auto result = invoke_rpc<&MasterRpcContract::PutStart,
                             std::vector<Replica::Descriptor>>(
        client_id_, key, total_slice_length, config, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
MasterClient::BatchPutStart(
    const std::vector<std::string>& keys,
    const std::vector<std::vector<uint64_t>>& slice_lengths,
    const ReplicateConfig& config) {
    ScopedVLogTimer timer(1, "MasterClient::BatchPutStart");
    timer.LogRequest("keys_count=", keys.size());

    std::vector<uint64_t> total_slice_lengths;
    total_slice_lengths.reserve(slice_lengths.size());
    for (const auto& slice_lengths : slice_lengths) {
        uint64_t total_slice_length = 0;
        for (const auto& slice_length : slice_lengths) {
            total_slice_length += slice_length;
        }
        total_slice_lengths.emplace_back(total_slice_length);
    }

    auto result = invoke_batch_rpc<&MasterRpcContract::BatchPutStart,
                                   std::vector<Replica::Descriptor>>(
        keys.size(), client_id_, keys, total_slice_lengths, config,
        tenant_id_.value());
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

tl::expected<std::string, ErrorCode> MasterClient::ValidateColdWrite(
    const ColdWriteRequest& request) {
    return invoke_rpc<&MasterRpcContract::ValidateColdWrite, std::string>(
        request);
}
tl::expected<void, ErrorCode> MasterClient::ReattachColdWrite(
    const UUID& owner, const ColdWriteRequest& request) {
    return invoke_rpc<&MasterRpcContract::ReattachColdWrite, void>(owner,
                                                                   request);
}
tl::expected<void, ErrorCode> MasterClient::FinishColdWrite(
    const ColdWriteRequest& request) {
    return invoke_rpc<&MasterRpcContract::FinishColdWrite, void>(request);
}

tl::expected<void, ErrorCode> MasterClient::PutEnd(
    const ObjectMeta& object_meta, ReplicaType replica_type) {
    ScopedVLogTimer timer(1, "MasterClient::PutEnd");
    timer.LogRequest("key=", object_meta.key);

    auto result = invoke_rpc<&MasterRpcContract::PutEnd, void>(
        client_id_, object_meta, replica_type, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchPutEnd(
    const std::vector<ObjectMeta>& object_metas, ReplicaType replica_type) {
    ScopedVLogTimer timer(1, "MasterClient::BatchPutEnd");
    timer.LogRequest("keys_count=", object_metas.size());

    auto result = invoke_batch_rpc<&MasterRpcContract::BatchPutEnd, void>(
        object_metas.size(), client_id_, object_metas, replica_type,
        tenant_id_.value());
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

tl::expected<void, ErrorCode> MasterClient::PutRevoke(
    const std::string& key, ReplicaType replica_type,
    uint64_t shared_allocation_id) {
    if (shared_allocation_id != 0) {
        auto results =
            BatchPutRevoke({key}, replica_type, {shared_allocation_id});
        if (results.size() != 1) {
            return tl::unexpected(ErrorCode::RPC_FAIL);
        }

        return results[0];
    }
    ScopedVLogTimer timer(1, "MasterClient::PutRevoke");
    timer.LogRequest("key=", key);

    auto result = invoke_rpc<&MasterRpcContract::PutRevoke, void>(
        client_id_, key, replica_type, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchPutRevoke(
    const std::vector<std::string>& keys, ReplicaType replica_type,
    const std::vector<uint64_t>& shared_allocation_ids) {
    ScopedVLogTimer timer(1, "MasterClient::BatchPutRevoke");
    timer.LogRequest("keys_count=", keys.size());

    if (!shared_allocation_ids.empty()) {
        if (shared_allocation_ids.size() != keys.size())
            return std::vector<tl::expected<void, ErrorCode>>(
                keys.size(), tl::make_unexpected(ErrorCode::INVALID_PARAMS));
        std::vector<SharedKvObjectRef> objects;
        objects.reserve(keys.size());
        for (size_t i = 0; i < keys.size(); ++i)
            objects.push_back({keys[i], shared_allocation_ids[i]});
        auto result =
            invoke_batch_rpc<&MasterRpcContract::BatchRevokeSharedKv, void>(
                keys.size(), client_id_, objects, replica_type,
                tenant_id_.value());
        timer.LogResponse("result=", result.size(), " operations");
        return result;
    }

    auto result = invoke_batch_rpc<&MasterRpcContract::BatchPutRevoke, void>(
        keys.size(), client_id_, keys, replica_type, tenant_id_.value());
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

std::vector<tl::expected<void, ErrorCode>>
MasterClient::BatchFinishLocalDiskPut(
    const std::vector<LocalDiskObjectRef>& objects, bool commit) {
    if (objects.empty()) {
        return {};
    }
    ScopedVLogTimer timer(1, "MasterClient::BatchFinishLocalDiskPut");
    timer.LogRequest("keys_count=", objects.size(), ", commit=", commit);

    auto result =
        invoke_batch_rpc<&MasterRpcContract::BatchFinishLocalDiskPut, void>(
            objects.size(), client_id_, objects, commit, tenant_id_.value());
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

tl::expected<std::vector<Replica::Descriptor>, ErrorCode>
MasterClient::UpsertStart(const std::string& key,
                          const std::vector<size_t>& slice_lengths,
                          const ReplicateConfig& config) {
    ScopedVLogTimer timer(1, "MasterClient::UpsertStart");
    timer.LogRequest("key=", key, ", slice_count=", slice_lengths.size());

    uint64_t total_slice_length = 0;
    for (const auto& slice_length : slice_lengths) {
        total_slice_length += slice_length;
    }

    auto result = invoke_rpc<&MasterRpcContract::UpsertStart,
                             std::vector<Replica::Descriptor>>(
        client_id_, key, total_slice_length, config, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
MasterClient::BatchUpsertStart(
    const std::vector<std::string>& keys,
    const std::vector<std::vector<uint64_t>>& slice_lengths,
    const ReplicateConfig& config) {
    ScopedVLogTimer timer(1, "MasterClient::BatchUpsertStart");
    timer.LogRequest("keys_count=", keys.size());

    std::vector<uint64_t> total_slice_lengths;
    total_slice_lengths.reserve(slice_lengths.size());
    for (const auto& key_slices : slice_lengths) {
        uint64_t total = 0;
        for (const auto& sl : key_slices) {
            total += sl;
        }
        total_slice_lengths.emplace_back(total);
    }

    auto result = invoke_batch_rpc<&MasterRpcContract::BatchUpsertStart,
                                   std::vector<Replica::Descriptor>>(
        keys.size(), client_id_, keys, total_slice_lengths, config,
        tenant_id_.value());
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

tl::expected<void, ErrorCode> MasterClient::UpsertEnd(
    const ObjectMeta& object_meta, ReplicaType replica_type) {
    ScopedVLogTimer timer(1, "MasterClient::UpsertEnd");
    timer.LogRequest("key=", object_meta.key);

    auto result = invoke_rpc<&MasterRpcContract::UpsertEnd, void>(
        client_id_, object_meta, replica_type, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchUpsertEnd(
    const std::vector<ObjectMeta>& object_metas) {
    ScopedVLogTimer timer(1, "MasterClient::BatchUpsertEnd");
    timer.LogRequest("keys_count=", object_metas.size());

    auto result = invoke_batch_rpc<&MasterRpcContract::BatchUpsertEnd, void>(
        object_metas.size(), client_id_, object_metas, tenant_id_.value());
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

tl::expected<void, ErrorCode> MasterClient::UpsertRevoke(
    const std::string& key, ReplicaType replica_type) {
    ScopedVLogTimer timer(1, "MasterClient::UpsertRevoke");
    timer.LogRequest("key=", key);

    auto result = invoke_rpc<&MasterRpcContract::UpsertRevoke, void>(
        client_id_, key, replica_type, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchUpsertRevoke(
    const std::vector<std::string>& keys) {
    ScopedVLogTimer timer(1, "MasterClient::BatchUpsertRevoke");
    timer.LogRequest("keys_count=", keys.size());

    auto result = invoke_batch_rpc<&MasterRpcContract::BatchUpsertRevoke, void>(
        keys.size(), client_id_, keys, tenant_id_.value());
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

tl::expected<void, ErrorCode> MasterClient::Remove(const std::string& key,
                                                   bool force) {
    ScopedVLogTimer timer(1, "MasterClient::Remove");
    timer.LogRequest("key=", key, ", force=", force);

    auto result = invoke_rpc<&MasterRpcContract::Remove, void>(
        key, force, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<long, ErrorCode> MasterClient::RemoveByPrefixes(
    const std::vector<std::string>& prefixes, bool force) {
    ScopedVLogTimer timer(1, "MasterClient::RemoveByPrefixes");
    timer.LogRequest("prefix_count=", prefixes.size(), ", force=", force);
    if (!PrefixMatcher::IsValid(prefixes)) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto result = invoke_rpc<&MasterRpcContract::RemoveByPrefixes, long>(
        prefixes, force, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<long, ErrorCode> MasterClient::RemoveByRegex(
    const std::string& str, bool force) {
    ScopedVLogTimer timer(1, "MasterClient::RemoveByRegex");
    timer.LogRequest("key=", str, ", force=", force);

    auto result = invoke_rpc<&MasterRpcContract::RemoveByRegex, long>(
        str, force, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<long, ErrorCode> MasterClient::RemoveAll(bool force) {
    ScopedVLogTimer timer(1, "MasterClient::RemoveAll");
    timer.LogRequest("action=remove_all_objects, force=", force);

    auto result = invoke_rpc<&MasterRpcContract::RemoveAll, long>(
        force, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchUpdateSoftPin(
    const std::vector<std::string>& keys, uint64_t ttl_ms) {
    ScopedVLogTimer timer(1, "MasterClient::BatchUpdateSoftPin");
    timer.LogRequest("keys_count=", keys.size(), ", ttl_ms=", ttl_ms);
    auto result =
        invoke_batch_rpc<&MasterRpcContract::BatchUpdateSoftPin, void>(
            keys.size(), keys, ttl_ms, tenant_id_.value());
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchRemove(
    const std::vector<std::string>& keys, bool force) {
    ScopedVLogTimer timer(1, "MasterClient::BatchRemove");
    timer.LogRequest("keys_count=", keys.size(), ", force=", force);

    auto result = invoke_batch_rpc<&MasterRpcContract::BatchRemove, void>(
        keys.size(), keys, force, tenant_id_.value());
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

tl::expected<void, ErrorCode> MasterClient::MountSegment(
    const Segment& segment) {
    ScopedVLogTimer timer(1, "MasterClient::MountSegment");
    timer.LogRequest("base=", segment.base, ", size=", segment.size,
                     ", name=", segment.name, ", id=", segment.id,
                     ", client_id=", client_id_);

    auto result =
        invoke_rpc<&MasterRpcContract::MountSegment, void>(segment, client_id_);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::MountNoFSegment(
    const NoFSegment& segment) {
    ScopedVLogTimer timer(1, "MasterClient::MountNofSegment");
    timer.LogRequest("NoF segment mount: ", "base=", segment.base,
                     ", size=", segment.size, ", name=", segment.name,
                     ", id=", segment.id, ", client_id=", client_id_);

    auto result = invoke_rpc<&MasterRpcContract::MountNoFSegment, void>(
        segment, client_id_);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::ReMountSegment(
    const std::vector<Segment>& segments) {
    ScopedVLogTimer timer(1, "MasterClient::ReMountSegment");
    timer.LogRequest("segments_num=", segments.size(),
                     ", client_id=", client_id_);

    auto result = invoke_rpc<&MasterRpcContract::ReMountSegment, void>(
        segments, client_id_);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::ReMountNoFSegment(
    const std::vector<NoFSegment>& segments) {
    ScopedVLogTimer timer(1, "MasterClient::ReMountNofSegment");
    timer.LogRequest("NoF segment remount: ", "segments_num=", segments.size(),
                     ", client_id=", client_id_);

    auto result = invoke_rpc<&MasterRpcContract::ReMountNoFSegment, void>(
        segments, client_id_);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::UnmountSegment(
    const UUID& segment_id) {
    ScopedVLogTimer timer(1, "MasterClient::UnmountSegment");
    timer.LogRequest("segment_id=", segment_id, ", client_id=", client_id_);

    auto result = invoke_rpc<&MasterRpcContract::UnmountSegment, void>(
        segment_id, client_id_);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::GracefulUnmountSegment(
    const UUID& segment_id, uint64_t grace_period_ms) {
    ScopedVLogTimer timer(1, "MasterClient::GracefulUnmountSegment");
    timer.LogRequest("segment_id=", segment_id, ", client_id=", client_id_,
                     ", grace_period_ms=", grace_period_ms);

    auto result = invoke_rpc<&MasterRpcContract::GracefulUnmountSegment, void>(
        segment_id, client_id_, grace_period_ms);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::UnmountNoFSegment(
    const UUID& segment_id) {
    ScopedVLogTimer timer(1, "MasterClient::UnmountNoFSegment");
    timer.LogRequest("NoF segment unmount: ", "segment_id=", segment_id,
                     ", client_id=", client_id_);

    auto result = invoke_rpc<&MasterRpcContract::UnmountNoFSegment, void>(
        segment_id, client_id_);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::vector<NoFSegment>, ErrorCode>
MasterClient::GetAllNoFSegments() {
    ScopedVLogTimer timer(1, "MasterClient::GetAllNoFSegments");
    timer.LogRequest("Get all NoF segments, client_id=", client_id_);

    auto result = invoke_rpc<&MasterRpcContract::GetAllNoFSegments,
                             std::vector<NoFSegment>>();
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode>
MasterClient::GetNoFSegmentsByName(const std::string& segment_name) {
    ScopedVLogTimer timer(1, "MasterClient::GetNoFSegmentsByName");
    timer.LogRequest("segment_name=", segment_name, ", client_id=", client_id_);

    auto result = invoke_rpc<&MasterRpcContract::GetNoFSegmentsByName,
                             std::vector<NoFSegmentOwnerInfo>>(segment_name);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<PingResponse, ErrorCode> MasterClient::Ping() {
    ScopedVLogTimer timer(1, "MasterClient::Ping");
    timer.LogRequest("client_id=", client_id_);

    std::shared_ptr<RpcClientPool::ClientPool> ping_pool;
    {
        MutexLocker lock(&connect_mutex_);
        ping_pool =
            ha_connection_policy_enabled_.load(std::memory_order_acquire)
                ? ha_control_client_accessor_.GetClientPool()
                : client_accessor_.GetClientPool();
    }
    auto result =
        invoke_rpc_with_client_pool<&MasterRpcContract::Ping, PingResponse>(
            ping_pool, client_id_);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::string, ErrorCode> MasterClient::GetFsdir() {
    ScopedVLogTimer timer(1, "MasterClient::GetFsdir");
    timer.LogRequest("action=get_fsdir");

    auto result = invoke_rpc<&MasterRpcContract::GetFsdir, std::string>();
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<SegmentStatus, ErrorCode> MasterClient::QuerySegmentStatusById(
    const UUID& segment_id) {
    ScopedVLogTimer timer(1, "MasterClient::QuerySegmentStatusById");
    timer.LogRequest("segment_id=", segment_id);

    auto result =
        invoke_rpc<&MasterRpcContract::QuerySegmentStatusById, SegmentStatus>(
            segment_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<GetStorageConfigResponse, ErrorCode>
MasterClient::GetStorageConfig() {
    ScopedVLogTimer timer(1, "MasterClient::GetStorageConfig");
    timer.LogRequest("action=get_storage_config");

    auto result = invoke_rpc<&MasterRpcContract::GetStorageConfig,
                             GetStorageConfigResponse>();
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::MountLocalDiskSegment(
    const UUID& client_id, bool enable_offloading,
    const std::string& write_endpoint) {
    ScopedVLogTimer timer(1, "MasterClient::MountLocalDiskSegment");
    timer.LogRequest("client_id=", client_id,
                     ", enable_offloading=", enable_offloading);

    auto result = invoke_rpc<&MasterRpcContract::MountLocalDiskSegment, void>(
        client_id, enable_offloading, write_endpoint);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::UnmountLocalDiskSegment(
    const UUID& client_id) {
    ScopedVLogTimer timer(1, "MasterClient::UnmountLocalDiskSegment");
    timer.LogRequest("client_id=", client_id);

    auto result = invoke_rpc<&MasterRpcContract::UnmountLocalDiskSegment, void>(
        client_id);
    timer.LogResponseExpected(result);
    return result;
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

    auto result = invoke_rpc<&MasterRpcContract::CreateCopyTask, UUID>(
        key, tenant_id, targets);
    timer.LogResponseExpected(result);
    return result;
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

    auto result = invoke_rpc<&MasterRpcContract::CreateMoveTask, UUID>(
        key, tenant_id, source, target);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::vector<OffloadTaskItem>, ErrorCode>
MasterClient::OffloadObjectHeartbeat(const UUID& client_id,
                                     bool enable_offloading) {
    ScopedVLogTimer timer(1, "MasterClient::OffloadObjectHeartbeat");
    timer.LogRequest("client_id=", client_id,
                     ", enable_offloading=", enable_offloading);

    auto result =
        invoke_rpc<&MasterRpcContract::OffloadObjectHeartbeat,
                   std::vector<OffloadTaskItem>>(client_id, enable_offloading);
    return result;
}

tl::expected<bool, ErrorCode> MasterClient::PollRemoveAll() {
    ScopedVLogTimer timer(1, "MasterClient::PollRemoveAll");
    timer.LogRequest("client_id=", client_id_);

    auto result =
        invoke_rpc<&MasterRpcContract::PollRemoveAll, bool>(client_id_);
    timer.LogResponse("should_remove_all=",
                      result.has_value() ? result.value() : false);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::ReportSsdCapacity(
    const UUID& client_id, int64_t ssd_total_capacity_bytes) {
    ScopedVLogTimer timer(1, "MasterClient::ReportSsdCapacity");
    timer.LogRequest("client_id=", client_id,
                     ", ssd_total_capacity_bytes=", ssd_total_capacity_bytes);
    return invoke_rpc<&MasterRpcContract::ReportSsdCapacity, void>(
        client_id, ssd_total_capacity_bytes);
}

tl::expected<void, ErrorCode> MasterClient::NotifyOffloadSuccess(
    const UUID& client_id, const std::vector<std::string>& keys,
    const std::vector<StorageObjectMetadata>& metadatas) {
    std::vector<OffloadTaskItem> tasks;
    tasks.reserve(keys.size());
    for (const auto& key : keys) {
        tasks.push_back(OffloadTaskItem{.tenant_id = tenant_id_.value(),
                                        .key = key,
                                        .size = 0,
                                        .token = {}});
    }
    return NotifyOffloadSuccess(client_id, tasks, metadatas);
}

tl::expected<void, ErrorCode> MasterClient::NotifyOffloadSuccess(
    const UUID& client_id, const std::vector<OffloadTaskItem>& tasks,
    const std::vector<StorageObjectMetadata>& metadatas) {
    ScopedVLogTimer timer(1, "MasterClient::NotifyOffloadSuccess");
    timer.LogRequest("client_id=", client_id, ", tasks_count=", tasks.size(),
                     ", metadatas_count=", metadatas.size());

    auto result = invoke_rpc<&MasterRpcContract::NotifyOffloadSuccess, void>(
        client_id, tasks, metadatas);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::vector<PromotionTaskItem>, ErrorCode>
MasterClient::PromotionObjectHeartbeat(const UUID& client_id) {
    ScopedVLogTimer timer(1, "MasterClient::PromotionObjectHeartbeat");
    timer.LogRequest("client_id=", client_id);
    return invoke_rpc<&MasterRpcContract::PromotionObjectHeartbeat,
                      std::vector<PromotionTaskItem>>(client_id);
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
    auto result = invoke_rpc<&MasterRpcContract::PromotionAllocStart,
                             PromotionAllocStartResponse>(
        client_id, key, tenant_id, size, preferred_segments);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::NotifyPromotionSuccess(
    const UUID& client_id, const std::string& key) {
    return NotifyPromotionSuccess(client_id, key, tenant_id_.value());
}

tl::expected<void, ErrorCode> MasterClient::RegisterPrefetchTask(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "MasterClient::RegisterPrefetchTask");
    timer.LogRequest("client_id=", client_id, ", key=", key);
    auto result = invoke_rpc<&MasterRpcContract::RegisterPrefetchTask, void>(
        client_id, key, tenant_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::NotifyPromotionSuccess(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "MasterClient::NotifyPromotionSuccess");
    timer.LogRequest("client_id=", client_id, ", key=", key,
                     ", tenant_id=", tenant_id);
    auto result = invoke_rpc<&MasterRpcContract::NotifyPromotionSuccess, void>(
        client_id, key, tenant_id);
    timer.LogResponseExpected(result);
    return result;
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
    auto result = invoke_rpc<&MasterRpcContract::NotifyPromotionFailure, void>(
        client_id, key, tenant_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<CopyStartResponse, ErrorCode> MasterClient::CopyStart(
    const std::string& key, const std::string& src_segment,
    const std::vector<std::string>& tgt_segments) {
    return CopyStart(key, tenant_id_.value(), src_segment, tgt_segments);
}

tl::expected<CopyStartResponse, ErrorCode> MasterClient::CopyStart(
    const std::string& key, const std::string& tenant_id,
    const std::string& src_segment,
    const std::vector<std::string>& tgt_segments) {
    ScopedVLogTimer timer(1, "MasterClient::CopyStart");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id,
                     ", src_segment=", src_segment,
                     ", tgt_segments_count=", tgt_segments.size());

    auto result = invoke_rpc<&MasterRpcContract::CopyStart, CopyStartResponse>(
        client_id_, key, tenant_id, src_segment, tgt_segments);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<CopyStartResponse, ErrorCode>
MasterClient::DynamicReplicaCopyStart(
    const std::string& key, const std::string& tenant_id,
    const std::string& src_segment,
    const std::vector<std::string>& tgt_segments,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    ScopedVLogTimer timer(1, "MasterClient::DynamicReplicaCopyStart");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id,
                     ", src_segment=", src_segment,
                     ", tgt_segments_count=", tgt_segments.size());

    auto result = invoke_rpc<&MasterRpcContract::DynamicReplicaCopyStart,
                             CopyStartResponse>(
        client_id_, key, tenant_id, src_segment, tgt_segments,
        dynamic_replication_lease_id, dynamic_replication_version_epoch);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<QueryTaskResponse, ErrorCode> MasterClient::QueryTask(
    const UUID& task_id) {
    ScopedVLogTimer timer(1, "MasterClient::QueryTask");
    timer.LogRequest("task_id=", task_id);

    auto result =
        invoke_rpc<&MasterRpcContract::QueryTask, QueryTaskResponse>(task_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<ListTasksResponse, ErrorCode> MasterClient::ListTasks(
    TaskListRequest request) {
    request.tenant_id = tenant_id_.value();
    ScopedVLogTimer timer(1, "MasterClient::ListTasks");
    timer.LogRequest("tenant_id=", request.tenant_id,
                     ", limit=", request.limit);
    auto result =
        invoke_rpc<&MasterRpcContract::ListTasks, ListTasksResponse>(request);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<UUID, ErrorCode> MasterClient::CreateDrainJob(
    const CreateDrainJobRequest& request) {
    ScopedVLogTimer timer(1, "MasterClient::CreateDrainJob");
    timer.LogRequest("segments_count=", request.segments.size(),
                     ", target_segments_count=", request.target_segments.size(),
                     ", max_concurrency=", request.max_concurrency);
    auto result = invoke_rpc<&MasterRpcContract::CreateDrainJob, UUID>(request);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<UUID, ErrorCode> MasterClient::CreateTimedDrainJob(
    const CreateDrainJobRequest& request, uint64_t timeout_ms) {
    if (timeout_ms == 0) {
        return CreateDrainJob(request);
    }
    return invoke_rpc<&MasterRpcContract::CreateTimedDrainJob, UUID>(
        request, timeout_ms);
}

tl::expected<QueryJobResponse, ErrorCode> MasterClient::QueryDrainJob(
    const UUID& job_id) {
    ScopedVLogTimer timer(1, "MasterClient::QueryDrainJob");
    timer.LogRequest("job_id=", job_id);
    auto result =
        invoke_rpc<&MasterRpcContract::QueryDrainJob, QueryJobResponse>(job_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::CancelDrainJob(const UUID& job_id) {
    ScopedVLogTimer timer(1, "MasterClient::CancelDrainJob");
    timer.LogRequest("job_id=", job_id);
    auto result = invoke_rpc<&MasterRpcContract::CancelDrainJob, void>(job_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<ListDrainJobsResponse, ErrorCode> MasterClient::ListDrainJobs(
    const DrainJobListRequest& request) {
    return invoke_rpc<&MasterRpcContract::ListDrainJobs, ListDrainJobsResponse>(
        request);
}

tl::expected<void, ErrorCode> MasterClient::CancelTask(const UUID& task_id) {
    return invoke_rpc<&MasterRpcContract::CancelTask, void>(task_id,
                                                            tenant_id_.value());
}

tl::expected<bool, ErrorCode> MasterClient::IsTaskCancellationRequested(
    const UUID& task_id) {
    return invoke_rpc<&MasterRpcContract::IsTaskCancellationRequested, bool>(
        client_id_, task_id);
}

tl::expected<void, ErrorCode> MasterClient::CopyEnd(const std::string& key) {
    return CopyEnd(key, tenant_id_.value());
}

tl::expected<void, ErrorCode> MasterClient::CopyEnd(
    const std::string& key, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "MasterClient::CopyEnd");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id);

    auto result = invoke_rpc<&MasterRpcContract::CopyEnd, void>(client_id_, key,
                                                                tenant_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::DynamicReplicaCopyEnd(
    const std::string& key, const std::string& tenant_id,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    ScopedVLogTimer timer(1, "MasterClient::DynamicReplicaCopyEnd");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id);

    auto result = invoke_rpc<&MasterRpcContract::DynamicReplicaCopyEnd, void>(
        client_id_, key, tenant_id, dynamic_replication_lease_id,
        dynamic_replication_version_epoch);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::vector<TaskAssignment>, ErrorCode> MasterClient::FetchTasks(
    size_t batch_size) {
    ScopedVLogTimer timer(1, "MasterClient::FetchTasks");
    timer.LogRequest("client_id=", client_id_, ", batch_size=", batch_size);
    auto result =
        invoke_rpc<&MasterRpcContract::FetchTasks, std::vector<TaskAssignment>>(
            client_id_, batch_size);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::CopyRevoke(const std::string& key) {
    return CopyRevoke(key, tenant_id_.value());
}

tl::expected<void, ErrorCode> MasterClient::CopyRevoke(
    const std::string& key, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "MasterClient::CopyRevoke");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id);

    auto result = invoke_rpc<&MasterRpcContract::CopyRevoke, void>(
        client_id_, key, tenant_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::DynamicReplicaCopyRevoke(
    const std::string& key, const std::string& tenant_id,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    ScopedVLogTimer timer(1, "MasterClient::DynamicReplicaCopyRevoke");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id);

    auto result =
        invoke_rpc<&MasterRpcContract::DynamicReplicaCopyRevoke, void>(
            client_id_, key, tenant_id, dynamic_replication_lease_id,
            dynamic_replication_version_epoch);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<MoveStartResponse, ErrorCode> MasterClient::MoveStart(
    const std::string& key, const std::string& src_segment,
    const std::string& tgt_segment) {
    return MoveStart(key, tenant_id_.value(), src_segment, tgt_segment);
}

tl::expected<MoveStartResponse, ErrorCode> MasterClient::MoveStart(
    const std::string& key, const std::string& tenant_id,
    const std::string& src_segment, const std::string& tgt_segment) {
    ScopedVLogTimer timer(1, "MasterClient::MoveStart");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id,
                     ", src_segment=", src_segment,
                     ", tgt_segment=", tgt_segment);

    auto result = invoke_rpc<&MasterRpcContract::MoveStart, MoveStartResponse>(
        client_id_, key, tenant_id, src_segment, tgt_segment);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::MoveEnd(const std::string& key) {
    return MoveEnd(key, tenant_id_.value());
}

tl::expected<void, ErrorCode> MasterClient::MoveEnd(
    const std::string& key, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "MasterClient::MoveEnd");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id);

    auto result = invoke_rpc<&MasterRpcContract::MoveEnd, void>(client_id_, key,
                                                                tenant_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::MoveRevoke(const std::string& key) {
    return MoveRevoke(key, tenant_id_.value());
}

tl::expected<void, ErrorCode> MasterClient::MoveRevoke(
    const std::string& key, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "MasterClient::MoveRevoke");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id);

    auto result = invoke_rpc<&MasterRpcContract::MoveRevoke, void>(
        client_id_, key, tenant_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::MarkTaskToComplete(
    const TaskCompleteRequest& task_update) {
    ScopedVLogTimer timer(1, "MasterClient::MarkTaskToComplete");
    timer.LogRequest("client_id=", client_id_, ", task_id=", task_update.id);
    auto result = invoke_rpc<&MasterRpcContract::MarkTaskToComplete, void>(
        client_id_, task_update);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::InvalidateSharedKv(
    const std::string& key, uint64_t expected_allocation_id) {
    ScopedVLogTimer timer(1, "MasterClient::InvalidateSharedKv");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id_.value(),
                     ", allocation_id=", expected_allocation_id);

    auto result = invoke_rpc<&MasterRpcContract::InvalidateSharedKv, void>(
        key, tenant_id_.value(), expected_allocation_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::EvictDiskReplica(
    const std::string& key, ReplicaType replica_type) {
    return EvictDiskReplica(key, tenant_id_.value(), replica_type);
}

tl::expected<void, ErrorCode> MasterClient::EvictDiskReplica(
    const std::string& key, const std::string& tenant_id,
    ReplicaType replica_type) {
    ScopedVLogTimer timer(1, "MasterClient::EvictDiskReplica");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id,
                     ", replica_type=", replica_type);

    auto result = invoke_rpc<&MasterRpcContract::EvictDiskReplica, void>(
        client_id_, key, tenant_id, replica_type);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<bool, ErrorCode> MasterClient::EvictDiskReplicaIfCurrent(
    const std::string& key, const std::string& tenant_id,
    ReplicaType replica_type, ReplicaID expected_replica_id) {
    ScopedVLogTimer timer(1, "MasterClient::EvictDiskReplicaIfCurrent");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id,
                     ", replica_type=", replica_type,
                     ", expected_replica_id=", expected_replica_id);

    auto result =
        invoke_rpc<&MasterRpcContract::EvictDiskReplicaIfCurrent, bool>(
            client_id_, key, tenant_id, replica_type, expected_replica_id);
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchEvictDiskReplica(
    const std::vector<std::string>& keys, ReplicaType replica_type) {
    return BatchEvictDiskReplica(keys, tenant_id_.value(), replica_type);
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchEvictDiskReplica(
    const std::vector<std::string>& keys, const std::string& tenant_id,
    ReplicaType replica_type) {
    ScopedVLogTimer timer(1, "MasterClient::BatchEvictDiskReplica");
    timer.LogRequest("keys_count=", keys.size(), ", tenant_id=", tenant_id,
                     ", replica_type=", replica_type);

    auto result =
        invoke_batch_rpc<&MasterRpcContract::BatchEvictDiskReplica, void>(
            keys.size(), client_id_, keys, tenant_id, replica_type);
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

std::vector<tl::expected<void, ErrorCode>>
MasterClient::BatchEvictLocalDiskBuckets(
    const std::vector<std::string>& scoped_keys,
    const std::vector<uint32_t>& bucket_ends) {
    return invoke_batch_rpc<&MasterRpcContract::BatchEvictLocalDiskBuckets,
                            void>(bucket_ends.size(), client_id_, scoped_keys,
                                  bucket_ends);
}

tl::expected<void, ErrorCode> MasterClient::PublishGatherEndpoint(
    const std::string& owner, const std::string& endpoint, bool remove) {
    return invoke_rpc<&store::GatherReadDirectory::Publish, void>(
        owner, endpoint, remove);
}
tl::expected<std::string, ErrorCode> MasterClient::ResolveGatherEndpoint(
    const std::string& owner) {
    return invoke_rpc<&store::GatherReadDirectory::Resolve, std::string>(owner);
}
tl::expected<EngramControlResponse, ErrorCode> MasterClient::EngramControl(
    const EngramControlRequest& request) {
    return invoke_rpc<&EngramCoordinator::EngramControl, EngramControlResponse>(
        request);
}

}  // namespace mooncake
