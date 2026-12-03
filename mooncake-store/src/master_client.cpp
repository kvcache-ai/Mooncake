#include "master_client.h"

#include <async_simple/coro/FutureAwaiter.h>
#include <async_simple/coro/Lazy.h>
#include <async_simple/coro/SyncAwait.h>

#include <csignal>
#include <string>
#include <vector>
#include <ylt/coro_rpc/impl/coro_rpc_client.hpp>
#include <ylt/util/tl/expected.hpp>

#include "mutex.h"
#include "rpc_service.h"
#include "types.h"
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
struct RpcNameTraits<&WrappedMasterService::ExistKey> {
    static constexpr const char* value = "ExistKey";
};

template <>
struct RpcNameTraits<&WrappedMasterService::ProbeKey> {
    static constexpr const char* value = "ProbeKey";
};

template <>
struct RpcNameTraits<&WrappedMasterService::BatchExistKey> {
    static constexpr const char* value = "BatchExistKey";
};

template <>
struct RpcNameTraits<&WrappedMasterService::BatchProbeKey> {
    static constexpr const char* value = "BatchProbeKey";
};

template <>
struct RpcNameTraits<&WrappedMasterService::GetReplicaList> {
    static constexpr const char* value = "GetReplicaList";
};

template <>
struct RpcNameTraits<&WrappedMasterService::GetReplicaListForAdmin> {
    static constexpr const char* value = "GetReplicaListForAdmin";
};

template <>
struct RpcNameTraits<&WrappedMasterService::BatchGetReplicaListForAdmin> {
    static constexpr const char* value = "BatchGetReplicaListForAdmin";
};

template <>
struct RpcNameTraits<&WrappedMasterService::CalcCacheStats> {
    static constexpr const char* value = "CalcCacheStats";
};

template <>
struct RpcNameTraits<&WrappedMasterService::BatchQueryIp> {
    static constexpr const char* value = "BatchQueryIp";
};

template <>
struct RpcNameTraits<&WrappedMasterService::BatchReplicaClear> {
    static constexpr const char* value = "BatchReplicaClear";
};

template <>
struct RpcNameTraits<&WrappedMasterService::GetReplicaListByRegex> {
    static constexpr const char* value = "GetReplicaListByRegex";
};

template <>
struct RpcNameTraits<&WrappedMasterService::BatchGetReplicaList> {
    static constexpr const char* value = "BatchGetReplicaList";
};

template <>
struct RpcNameTraits<&WrappedMasterService::PutStart> {
    static constexpr const char* value = "PutStart";
};

template <>
struct RpcNameTraits<&WrappedMasterService::BatchPutStart> {
    static constexpr const char* value = "BatchPutStart";
};

template <>
struct RpcNameTraits<&WrappedMasterService::PutEnd> {
    static constexpr const char* value = "PutEnd";
};

template <>
struct RpcNameTraits<&WrappedMasterService::BatchPutEnd> {
    static constexpr const char* value = "BatchPutEnd";
};

template <>
struct RpcNameTraits<&WrappedMasterService::PutRevoke> {
    static constexpr const char* value = "PutRevoke";
};

template <>
struct RpcNameTraits<&WrappedMasterService::PutRevokeV2> {
    static constexpr const char* value = "PutRevokeV2";
};

template <>
struct RpcNameTraits<&WrappedMasterService::BatchPutRevoke> {
    static constexpr const char* value = "BatchPutRevoke";
};

template <>
struct RpcNameTraits<&WrappedMasterService::BatchPutRevokeV2> {
    static constexpr const char* value = "BatchPutRevokeV2";
};

template <>
struct RpcNameTraits<&WrappedMasterService::UpsertStart> {
    static constexpr const char* value = "UpsertStart";
};

template <>
struct RpcNameTraits<&WrappedMasterService::BatchUpsertStart> {
    static constexpr const char* value = "BatchUpsertStart";
};

template <>
struct RpcNameTraits<&WrappedMasterService::UpsertEnd> {
    static constexpr const char* value = "UpsertEnd";
};

template <>
struct RpcNameTraits<&WrappedMasterService::BatchUpsertEnd> {
    static constexpr const char* value = "BatchUpsertEnd";
};

template <>
struct RpcNameTraits<&WrappedMasterService::UpsertRevoke> {
    static constexpr const char* value = "UpsertRevoke";
};

template <>
struct RpcNameTraits<&WrappedMasterService::UpsertRevokeV2> {
    static constexpr const char* value = "UpsertRevokeV2";
};

template <>
struct RpcNameTraits<&WrappedMasterService::BatchUpsertRevoke> {
    static constexpr const char* value = "BatchUpsertRevoke";
};

template <>
struct RpcNameTraits<&WrappedMasterService::BatchUpsertRevokeV2> {
    static constexpr const char* value = "BatchUpsertRevokeV2";
};

template <>
struct RpcNameTraits<&WrappedMasterService::Remove> {
    static constexpr const char* value = "Remove";
};

template <>
struct RpcNameTraits<&WrappedMasterService::RemoveByRegex> {
    static constexpr const char* value = "RemoveByRegex";
};

template <>
struct RpcNameTraits<&WrappedMasterService::RemoveAll> {
    static constexpr const char* value = "RemoveAll";
};

template <>
struct RpcNameTraits<&WrappedMasterService::BatchUpdateSoftPin> {
    static constexpr const char* value = "BatchUpdateSoftPin";
};

template <>
struct RpcNameTraits<&WrappedMasterService::BatchRemove> {
    static constexpr const char* value = "BatchRemove";
};

template <>
struct RpcNameTraits<&WrappedMasterService::MountSegment> {
    static constexpr const char* value = "MountSegment";
};

template <>
struct RpcNameTraits<&WrappedMasterService::MountNoFSegment> {
    static constexpr const char* value = "MountNoFSegment";
};

template <>
struct RpcNameTraits<&WrappedMasterService::ReMountSegment> {
    static constexpr const char* value = "ReMountSegment";
};

template <>
struct RpcNameTraits<&WrappedMasterService::ReMountNoFSegment> {
    static constexpr const char* value = "ReMountNoFSegment";
};

template <>
struct RpcNameTraits<&WrappedMasterService::UnmountSegment> {
    static constexpr const char* value = "UnmountSegment";
};

template <>
struct RpcNameTraits<&WrappedMasterService::GracefulUnmountSegment> {
    static constexpr const char* value = "GracefulUnmountSegment";
};

template <>
struct RpcNameTraits<&WrappedMasterService::UnmountNoFSegment> {
    static constexpr const char* value = "UnmountNoFSegment";
};

template <>
struct RpcNameTraits<&WrappedMasterService::GetAllNoFSegments> {
    static constexpr const char* value = "GetAllNoFSegments";
};

template <>
struct RpcNameTraits<&WrappedMasterService::GetNoFSegmentsByName> {
    static constexpr const char* value = "GetNoFSegmentsByName";
};

template <>
struct RpcNameTraits<&WrappedMasterService::Ping> {
    static constexpr const char* value = "Ping";
};

template <>
struct RpcNameTraits<&WrappedMasterService::GetFsdir> {
    static constexpr const char* value = "GetFsdir";
};

template <>
struct RpcNameTraits<&WrappedMasterService::QuerySegmentStatusById> {
    static constexpr const char* value = "QuerySegmentStatusById";
};

template <>
struct RpcNameTraits<&WrappedMasterService::GetStorageConfig> {
    static constexpr const char* value = "GetStorageConfig";
};

template <>
struct RpcNameTraits<&WrappedMasterService::ServiceReady> {
    static constexpr const char* value = "ServiceReady";
};

template <>
struct RpcNameTraits<&WrappedMasterService::MountLocalDiskSegment> {
    static constexpr const char* value = "MountLocalDiskSegment";
};

template <>
struct RpcNameTraits<&WrappedMasterService::UnmountLocalDiskSegment> {
    static constexpr const char* value = "UnmountLocalDiskSegment";
};

template <>
struct RpcNameTraits<&WrappedMasterService::OffloadObjectHeartbeat> {
    static constexpr const char* value = "OffloadObjectHeartbeat";
};

template <>
struct RpcNameTraits<&WrappedMasterService::ReportSsdCapacity> {
    static constexpr const char* value = "ReportSsdCapacity";
};

template <>
struct RpcNameTraits<&WrappedMasterService::NotifyOffloadSuccess> {
    static constexpr const char* value = "NotifyOffloadSuccess";
};

template <>
struct RpcNameTraits<&WrappedMasterService::PromotionObjectHeartbeat> {
    static constexpr const char* value = "PromotionObjectHeartbeat";
};

template <>
struct RpcNameTraits<&WrappedMasterService::PromotionAllocStart> {
    static constexpr const char* value = "PromotionAllocStart";
};

template <>
struct RpcNameTraits<&WrappedMasterService::PromotionAllocStartV2> {
    static constexpr const char* value = "PromotionAllocStartV2";
};

template <>
struct RpcNameTraits<&WrappedMasterService::RegisterPrefetchTask> {
    static constexpr const char* value = "RegisterPrefetchTask";
};

template <>
struct RpcNameTraits<&WrappedMasterService::NotifyPromotionSuccess> {
    static constexpr const char* value = "NotifyPromotionSuccess";
};

template <>
struct RpcNameTraits<&WrappedMasterService::NotifyPromotionSuccessV2> {
    static constexpr const char* value = "NotifyPromotionSuccessV2";
};

template <>
struct RpcNameTraits<&WrappedMasterService::NotifyPromotionFailure> {
    static constexpr const char* value = "NotifyPromotionFailure";
};

template <>
struct RpcNameTraits<&WrappedMasterService::NotifyPromotionFailureV2> {
    static constexpr const char* value = "NotifyPromotionFailureV2";
};

template <>
struct RpcNameTraits<&WrappedMasterService::CopyStart> {
    static constexpr const char* value = "CopyStart";
};
template <>
struct RpcNameTraits<&WrappedMasterService::DynamicReplicaCopyStart> {
    static constexpr const char* value = "DynamicReplicaCopyStart";
};

template <>
struct RpcNameTraits<&WrappedMasterService::CopyEnd> {
    static constexpr const char* value = "CopyEnd";
};
template <>
struct RpcNameTraits<&WrappedMasterService::DynamicReplicaCopyEnd> {
    static constexpr const char* value = "DynamicReplicaCopyEnd";
};

template <>
struct RpcNameTraits<&WrappedMasterService::CopyRevoke> {
    static constexpr const char* value = "CopyRevoke";
};
template <>
struct RpcNameTraits<&WrappedMasterService::DynamicReplicaCopyRevoke> {
    static constexpr const char* value = "DynamicReplicaCopyRevoke";
};

template <>
struct RpcNameTraits<&WrappedMasterService::MoveStart> {
    static constexpr const char* value = "MoveStart";
};

template <>
struct RpcNameTraits<&WrappedMasterService::MoveEnd> {
    static constexpr const char* value = "MoveEnd";
};

template <>
struct RpcNameTraits<&WrappedMasterService::MoveRevoke> {
    static constexpr const char* value = "MoveRevoke";
};

template <>
struct RpcNameTraits<&WrappedMasterService::CreateCopyTask> {
    static constexpr const char* value = "CreateCopyTask";
};

template <>
struct RpcNameTraits<&WrappedMasterService::CreateMoveTask> {
    static constexpr const char* value = "CreateMoveTask";
};

template <>
struct RpcNameTraits<&WrappedMasterService::QueryTask> {
    static constexpr const char* value = "QueryTask";
};

template <>
struct RpcNameTraits<&WrappedMasterService::ListTasks> {
    static constexpr const char* value = "ListTasks";
};

template <>
struct RpcNameTraits<&WrappedMasterService::CreateDrainJob> {
    static constexpr const char* value = "CreateDrainJob";
};

template <>
struct RpcNameTraits<&WrappedMasterService::CreateTimedDrainJob> {
    static constexpr const char* value = "CreateTimedDrainJob";
};

template <>
struct RpcNameTraits<&WrappedMasterService::QueryDrainJob> {
    static constexpr const char* value = "QueryDrainJob";
};

template <>
struct RpcNameTraits<&WrappedMasterService::CancelDrainJob> {
    static constexpr const char* value = "CancelDrainJob";
};

template <>
struct RpcNameTraits<&WrappedMasterService::ListDrainJobs> {
    static constexpr const char* value = "ListDrainJobs";
};

template <>
struct RpcNameTraits<&WrappedMasterService::CancelTask> {
    static constexpr const char* value = "CancelTask";
};

template <>
struct RpcNameTraits<&WrappedMasterService::IsTaskCancellationRequested> {
    static constexpr const char* value = "IsTaskCancellationRequested";
};

template <>
struct RpcNameTraits<&WrappedMasterService::FetchTasks> {
    static constexpr const char* value = "FetchTasks";
};

template <>
struct RpcNameTraits<&WrappedMasterService::MarkTaskToComplete> {
    static constexpr const char* value = "MarkTaskToComplete";
};

template <>
struct RpcNameTraits<&WrappedMasterService::BatchRevokeSharedKv> {
    static constexpr const char* value = "BatchRevokeSharedKv";
};

template <>
struct RpcNameTraits<&WrappedMasterService::InvalidateSharedKv> {
    static constexpr const char* value = "InvalidateSharedKv";
};

template <>
struct RpcNameTraits<&WrappedMasterService::EvictDiskReplica> {
    static constexpr const char* value = "EvictDiskReplica";
};

template <>
struct RpcNameTraits<&WrappedMasterService::EvictDiskReplicaV2> {
    static constexpr const char* value = "EvictDiskReplicaV2";
};

template <>
struct RpcNameTraits<&WrappedMasterService::EvictDiskReplicaIfCurrent> {
    static constexpr const char* value = "EvictDiskReplicaIfCurrent";
};

template <>
struct RpcNameTraits<&WrappedMasterService::BatchEvictDiskReplica> {
    static constexpr const char* value = "BatchEvictDiskReplica";
};

template <>
struct RpcNameTraits<&WrappedMasterService::BatchEvictDiskReplicaV2> {
    static constexpr const char* value = "BatchEvictDiskReplicaV2";
};

template <>
struct RpcNameTraits<&WrappedMasterService::PollRemoveAll> {
    static constexpr const char* value = "PollRemoveAll";
};

#define DEFINE_WEIGHT_RPC_NAME(method)                    \
    template <>                                           \
    struct RpcNameTraits<&WrappedMasterService::method> { \
        static constexpr const char* value = #method;     \
    }

DEFINE_WEIGHT_RPC_NAME(BeginWeightImport);
DEFINE_WEIGHT_RPC_NAME(CommitWeightImport);
DEFINE_WEIGHT_RPC_NAME(AbortWeightImport);
DEFINE_WEIGHT_RPC_NAME(GetWeightRevision);
DEFINE_WEIGHT_RPC_NAME(ListWeightRevisions);
DEFINE_WEIGHT_RPC_NAME(UpdateWeightPolicy);
DEFINE_WEIGHT_RPC_NAME(AcquireWeightRevisionLease);
DEFINE_WEIGHT_RPC_NAME(RenewWeightRevisionLease);
DEFINE_WEIGHT_RPC_NAME(ReleaseWeightRevisionLease);
DEFINE_WEIGHT_RPC_NAME(StartWeightResidencyOperation);
DEFINE_WEIGHT_RPC_NAME(QueryWeightOperation);
DEFINE_WEIGHT_RPC_NAME(DeleteWeightRevision);

#undef DEFINE_WEIGHT_RPC_NAME

template <>
struct RpcNameTraits<&WrappedMasterService::EngramControl> {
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
                if (result.error().code == coro_rpc::errc::timed_out) {
                    LOG(ERROR) << "RPC call timed out: " << result.error().msg;
                    co_return tl::make_unexpected(ErrorCode::RPC_TIMEOUT);
                }
                LOG(ERROR) << "RPC call failed: " << result.error().msg;
                co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
            if (metrics_) {
                auto end_time = std::chrono::steady_clock::now();
                auto latency =
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        end_time - start_time);
                metrics_->rpc_latency.observe(
                    {RpcNameTraits<ServiceMethod>::value}, latency.count());
            }
            co_return result->result();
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

template <auto ServiceMethod, typename ResultType, typename... Args>
std::vector<tl::expected<ResultType, ErrorCode>> MasterClient::invoke_batch_rpc(
    size_t input_size, Args&&... args) {
    RpcDrainGuard::ScopedCall inflight(rpc_drain_);
    if (!inflight.ok()) {
        return std::vector<tl::expected<ResultType, ErrorCode>>(
            input_size, tl::make_unexpected(ErrorCode::RPC_FAIL));
    }
    auto pool = client_accessor_.GetClientPool();

    // Increment RPC counter
    if (metrics_) {
        metrics_->rpc_count.inc({RpcNameTraits<ServiceMethod>::value});
    }

    auto start_time = std::chrono::steady_clock::now();
    return async_simple::coro::syncAwait(
        [&]() -> async_simple::coro::Lazy<
                  std::vector<tl::expected<ResultType, ErrorCode>>> {
            auto ret = co_await pool->send_request(
                [&](coro_io::client_reuse_hint,
                    coro_rpc::coro_rpc_client& client) {
                    return client.send_request<ServiceMethod>(
                        std::forward<Args>(args)...);
                });
            if (!ret.has_value()) {
                LOG(ERROR) << "Client not available";
                co_return std::vector<tl::expected<ResultType, ErrorCode>>(
                    input_size, tl::make_unexpected(ErrorCode::RPC_FAIL));
            }
            auto result = co_await std::move(ret.value());
            if (!result) {
                const ErrorCode err_code =
                    (result.error().code == coro_rpc::errc::timed_out)
                        ? ErrorCode::RPC_TIMEOUT
                        : ErrorCode::RPC_FAIL;
                LOG(ERROR) << "Batch RPC call failed: " << result.error().msg;
                std::vector<tl::expected<ResultType, ErrorCode>> error_results;
                error_results.reserve(input_size);
                for (size_t i = 0; i < input_size; ++i) {
                    error_results.emplace_back(tl::make_unexpected(err_code));
                }
                co_return error_results;
            }
            if (metrics_) {
                auto end_time = std::chrono::steady_clock::now();
                auto latency =
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        end_time - start_time);
                metrics_->rpc_latency.observe(
                    {RpcNameTraits<ServiceMethod>::value}, latency.count());
            }
            co_return result->result();
        }());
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
        return invoke_rpc<&WrappedMasterService::method,                     \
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
    return invoke_rpc<&WrappedMasterService::ReleaseWeightRevisionLease,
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
            ? invoke_rpc_with_pool<&WrappedMasterService::ServiceReady,
                                   std::string>(ha_probe_client_accessor_)
            : invoke_rpc_with_pool<&WrappedMasterService::ServiceReady,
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

    auto result = invoke_rpc<&WrappedMasterService::ExistKey, bool>(
        object_key, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<bool, ErrorCode>> MasterClient::BatchExistKey(
    const std::vector<std::string>& object_keys) {
    ScopedVLogTimer timer(1, "MasterClient::BatchExistKey");
    timer.LogRequest("keys_count=", object_keys.size());

    auto result = invoke_batch_rpc<&WrappedMasterService::BatchExistKey, bool>(
        object_keys.size(), object_keys, tenant_id_.value());
    timer.LogResponse("result=", result.size(), " keys");
    return result;
}

tl::expected<bool, ErrorCode> MasterClient::ProbeKey(
    const std::string& object_key) {
    ScopedVLogTimer timer(1, "MasterClient::ProbeKey");
    timer.LogRequest("object_key=", object_key);

    auto result = invoke_rpc<&WrappedMasterService::ProbeKey, bool>(
        object_key, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<bool, ErrorCode>> MasterClient::BatchProbeKey(
    const std::vector<std::string>& object_keys,
    const GrantLeasePolicy& policy) {
    ScopedVLogTimer timer(1, "MasterClient::BatchProbeKey");
    timer.LogRequest("keys_count=", object_keys.size());

    auto result = invoke_batch_rpc<&WrappedMasterService::BatchProbeKey, bool>(
        object_keys.size(), policy, object_keys, tenant_id_.value());
    timer.LogResponse("result=", result.size(), " keys");
    return result;
}

tl::expected<MasterMetricManager::CacheHitStatDict, ErrorCode>
MasterClient::CalcCacheStats() {
    return invoke_rpc<&WrappedMasterService::CalcCacheStats,
                      MasterMetricManager::CacheHitStatDict>();
}

tl::expected<
    std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
    ErrorCode>
MasterClient::BatchQueryIp(const std::vector<UUID>& client_ids) {
    ScopedVLogTimer timer(1, "MasterClient::BatchQueryIp");
    timer.LogRequest("client_ids_count=", client_ids.size());

    auto result = invoke_rpc<
        &WrappedMasterService::BatchQueryIp,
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
    auto result = invoke_rpc<&WrappedMasterService::BatchReplicaClear,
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
        &WrappedMasterService::GetReplicaListByRegex,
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

    auto result = invoke_rpc<&WrappedMasterService::GetReplicaList,
                             GetReplicaListResponse>(object_key, tenant_id);
    timer.LogResponseExpected(result);
    return result;
}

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

    auto result = invoke_batch_rpc<&WrappedMasterService::BatchGetReplicaList,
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

    auto result = invoke_rpc<&WrappedMasterService::GetReplicaListForAdmin,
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
        invoke_batch_rpc<&WrappedMasterService::BatchGetReplicaListForAdmin,
                         GetReplicaListResponse>(object_keys.size(),
                                                 object_keys, tenant_id);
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

    auto result = invoke_rpc<&WrappedMasterService::PutStart,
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

    auto result = invoke_batch_rpc<&WrappedMasterService::BatchPutStart,
                                   std::vector<Replica::Descriptor>>(
        keys.size(), client_id_, keys, total_slice_lengths, config,
        tenant_id_.value());
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

tl::expected<void, ErrorCode> MasterClient::PutEnd(
    const ObjectMeta& object_meta, ReplicaType replica_type) {
    ScopedVLogTimer timer(1, "MasterClient::PutEnd");
    timer.LogRequest("key=", object_meta.key);

    auto result = invoke_rpc<&WrappedMasterService::PutEnd, void>(
        client_id_, object_meta, replica_type, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchPutEnd(
    const std::vector<ObjectMeta>& object_metas, ReplicaType replica_type) {
    ScopedVLogTimer timer(1, "MasterClient::BatchPutEnd");
    timer.LogRequest("keys_count=", object_metas.size());

    auto result = invoke_batch_rpc<&WrappedMasterService::BatchPutEnd, void>(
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

    auto result = invoke_rpc<&WrappedMasterService::PutRevoke, void>(
        client_id_, key, replica_type, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::PutRevoke(
    const ObjectMeta& object_meta, ReplicaType replica_type) {
    if (!object_meta.write_generation ||
        object_meta.write_generation->empty()) {
        return PutRevoke(object_meta.key, replica_type,
                         object_meta.shared_kv_allocation_id);
    }
    ScopedVLogTimer timer(1, "MasterClient::PutRevoke");
    timer.LogRequest("key=", object_meta.key);

    auto result = invoke_rpc<&WrappedMasterService::PutRevokeV2, void>(
        client_id_, object_meta, replica_type, tenant_id_.value());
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
            invoke_batch_rpc<&WrappedMasterService::BatchRevokeSharedKv, void>(
                keys.size(), client_id_, objects, replica_type,
                tenant_id_.value());
        timer.LogResponse("result=", result.size(), " operations");
        return result;
    }

    auto result = invoke_batch_rpc<&WrappedMasterService::BatchPutRevoke, void>(
        keys.size(), client_id_, keys, replica_type, tenant_id_.value());
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchPutRevoke(
    const std::vector<ObjectMeta>& object_metas, ReplicaType replica_type) {
    const bool has_generation = std::any_of(
        object_metas.begin(), object_metas.end(), [](const ObjectMeta& meta) {
            return meta.write_generation && !meta.write_generation->empty();
        });
    if (!has_generation) {
        std::vector<std::string> keys;
        std::vector<uint64_t> shared_allocation_ids;
        keys.reserve(object_metas.size());
        shared_allocation_ids.reserve(object_metas.size());
        bool has_shared = false;
        for (const auto& meta : object_metas) {
            keys.push_back(meta.key);
            shared_allocation_ids.push_back(meta.shared_kv_allocation_id);
            has_shared |= meta.shared_kv_allocation_id != 0;
        }
        if (!has_shared) {
            shared_allocation_ids.clear();
        }
        return BatchPutRevoke(keys, replica_type, shared_allocation_ids);
    }
    ScopedVLogTimer timer(1, "MasterClient::BatchPutRevoke");
    timer.LogRequest("keys_count=", object_metas.size());

    auto result =
        invoke_batch_rpc<&WrappedMasterService::BatchPutRevokeV2, void>(
            object_metas.size(), client_id_, object_metas, replica_type,
            tenant_id_.value());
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

    auto result = invoke_rpc<&WrappedMasterService::UpsertStart,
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

    auto result = invoke_batch_rpc<&WrappedMasterService::BatchUpsertStart,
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

    auto result = invoke_rpc<&WrappedMasterService::UpsertEnd, void>(
        client_id_, object_meta, replica_type, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchUpsertEnd(
    const std::vector<ObjectMeta>& object_metas) {
    ScopedVLogTimer timer(1, "MasterClient::BatchUpsertEnd");
    timer.LogRequest("keys_count=", object_metas.size());

    auto result = invoke_batch_rpc<&WrappedMasterService::BatchUpsertEnd, void>(
        object_metas.size(), client_id_, object_metas, tenant_id_.value());
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

tl::expected<void, ErrorCode> MasterClient::UpsertRevoke(
    const std::string& key, ReplicaType replica_type) {
    ScopedVLogTimer timer(1, "MasterClient::UpsertRevoke");
    timer.LogRequest("key=", key);

    auto result = invoke_rpc<&WrappedMasterService::UpsertRevoke, void>(
        client_id_, key, replica_type, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::UpsertRevoke(
    const ObjectMeta& object_meta, ReplicaType replica_type) {
    if (!object_meta.write_generation ||
        object_meta.write_generation->empty()) {
        return UpsertRevoke(object_meta.key, replica_type);
    }
    ScopedVLogTimer timer(1, "MasterClient::UpsertRevoke");
    timer.LogRequest("key=", object_meta.key);

    auto result = invoke_rpc<&WrappedMasterService::UpsertRevokeV2, void>(
        client_id_, object_meta, replica_type, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchUpsertRevoke(
    const std::vector<std::string>& keys) {
    ScopedVLogTimer timer(1, "MasterClient::BatchUpsertRevoke");
    timer.LogRequest("keys_count=", keys.size());

    auto result =
        invoke_batch_rpc<&WrappedMasterService::BatchUpsertRevoke, void>(
            keys.size(), client_id_, keys, tenant_id_.value());
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchUpsertRevoke(
    const std::vector<ObjectMeta>& object_metas) {
    const bool has_generation = std::any_of(
        object_metas.begin(), object_metas.end(), [](const ObjectMeta& meta) {
            return meta.write_generation && !meta.write_generation->empty();
        });
    if (!has_generation) {
        std::vector<std::string> keys;
        keys.reserve(object_metas.size());
        for (const auto& meta : object_metas) {
            keys.push_back(meta.key);
        }
        return BatchUpsertRevoke(keys);
    }
    ScopedVLogTimer timer(1, "MasterClient::BatchUpsertRevoke");
    timer.LogRequest("keys_count=", object_metas.size());

    auto result =
        invoke_batch_rpc<&WrappedMasterService::BatchUpsertRevokeV2, void>(
            object_metas.size(), client_id_, object_metas, tenant_id_.value());
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

tl::expected<void, ErrorCode> MasterClient::Remove(const std::string& key,
                                                   bool force) {
    ScopedVLogTimer timer(1, "MasterClient::Remove");
    timer.LogRequest("key=", key, ", force=", force);

    auto result = invoke_rpc<&WrappedMasterService::Remove, void>(
        key, force, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<long, ErrorCode> MasterClient::RemoveByRegex(
    const std::string& str, bool force) {
    ScopedVLogTimer timer(1, "MasterClient::RemoveByRegex");
    timer.LogRequest("key=", str, ", force=", force);

    auto result = invoke_rpc<&WrappedMasterService::RemoveByRegex, long>(
        str, force, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<long, ErrorCode> MasterClient::RemoveAll(bool force) {
    ScopedVLogTimer timer(1, "MasterClient::RemoveAll");
    timer.LogRequest("action=remove_all_objects, force=", force);

    auto result = invoke_rpc<&WrappedMasterService::RemoveAll, long>(
        force, tenant_id_.value());
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchUpdateSoftPin(
    const std::vector<std::string>& keys, uint64_t ttl_ms) {
    ScopedVLogTimer timer(1, "MasterClient::BatchUpdateSoftPin");
    timer.LogRequest("keys_count=", keys.size(), ", ttl_ms=", ttl_ms);
    auto result =
        invoke_batch_rpc<&WrappedMasterService::BatchUpdateSoftPin, void>(
            keys.size(), keys, ttl_ms, tenant_id_.value());
    timer.LogResponse("result=", result.size(), " operations");
    return result;
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchRemove(
    const std::vector<std::string>& keys, bool force) {
    ScopedVLogTimer timer(1, "MasterClient::BatchRemove");
    timer.LogRequest("keys_count=", keys.size(), ", force=", force);

    auto result = invoke_batch_rpc<&WrappedMasterService::BatchRemove, void>(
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

    auto result = invoke_rpc<&WrappedMasterService::MountSegment, void>(
        segment, client_id_);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::MountNoFSegment(
    const NoFSegment& segment) {
    ScopedVLogTimer timer(1, "MasterClient::MountNofSegment");
    timer.LogRequest("NoF segment mount: ", "base=", segment.base,
                     ", size=", segment.size, ", name=", segment.name,
                     ", id=", segment.id, ", client_id=", client_id_);

    auto result = invoke_rpc<&WrappedMasterService::MountNoFSegment, void>(
        segment, client_id_);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::ReMountSegment(
    const std::vector<Segment>& segments) {
    ScopedVLogTimer timer(1, "MasterClient::ReMountSegment");
    timer.LogRequest("segments_num=", segments.size(),
                     ", client_id=", client_id_);

    auto result = invoke_rpc<&WrappedMasterService::ReMountSegment, void>(
        segments, client_id_);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::ReMountNoFSegment(
    const std::vector<NoFSegment>& segments) {
    ScopedVLogTimer timer(1, "MasterClient::ReMountNofSegment");
    timer.LogRequest("NoF segment remount: ", "segments_num=", segments.size(),
                     ", client_id=", client_id_);

    auto result = invoke_rpc<&WrappedMasterService::ReMountNoFSegment, void>(
        segments, client_id_);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::UnmountSegment(
    const UUID& segment_id) {
    ScopedVLogTimer timer(1, "MasterClient::UnmountSegment");
    timer.LogRequest("segment_id=", segment_id, ", client_id=", client_id_);

    auto result = invoke_rpc<&WrappedMasterService::UnmountSegment, void>(
        segment_id, client_id_);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::GracefulUnmountSegment(
    const UUID& segment_id, uint64_t grace_period_ms) {
    ScopedVLogTimer timer(1, "MasterClient::GracefulUnmountSegment");
    timer.LogRequest("segment_id=", segment_id, ", client_id=", client_id_,
                     ", grace_period_ms=", grace_period_ms);

    auto result =
        invoke_rpc<&WrappedMasterService::GracefulUnmountSegment, void>(
            segment_id, client_id_, grace_period_ms);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::UnmountNoFSegment(
    const UUID& segment_id) {
    ScopedVLogTimer timer(1, "MasterClient::UnmountNoFSegment");
    timer.LogRequest("NoF segment unmount: ", "segment_id=", segment_id,
                     ", client_id=", client_id_);

    auto result = invoke_rpc<&WrappedMasterService::UnmountNoFSegment, void>(
        segment_id, client_id_);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::vector<NoFSegment>, ErrorCode>
MasterClient::GetAllNoFSegments() {
    ScopedVLogTimer timer(1, "MasterClient::GetAllNoFSegments");
    timer.LogRequest("Get all NoF segments, client_id=", client_id_);

    auto result = invoke_rpc<&WrappedMasterService::GetAllNoFSegments,
                             std::vector<NoFSegment>>();
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode>
MasterClient::GetNoFSegmentsByName(const std::string& segment_name) {
    ScopedVLogTimer timer(1, "MasterClient::GetNoFSegmentsByName");
    timer.LogRequest("segment_name=", segment_name, ", client_id=", client_id_);

    auto result = invoke_rpc<&WrappedMasterService::GetNoFSegmentsByName,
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
        invoke_rpc_with_client_pool<&WrappedMasterService::Ping, PingResponse>(
            ping_pool, client_id_);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::string, ErrorCode> MasterClient::GetFsdir() {
    ScopedVLogTimer timer(1, "MasterClient::GetFsdir");
    timer.LogRequest("action=get_fsdir");

    auto result = invoke_rpc<&WrappedMasterService::GetFsdir, std::string>();
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<SegmentStatus, ErrorCode> MasterClient::QuerySegmentStatusById(
    const UUID& segment_id) {
    ScopedVLogTimer timer(1, "MasterClient::QuerySegmentStatusById");
    timer.LogRequest("segment_id=", segment_id);

    auto result = invoke_rpc<&WrappedMasterService::QuerySegmentStatusById,
                             SegmentStatus>(segment_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<GetStorageConfigResponse, ErrorCode>
MasterClient::GetStorageConfig() {
    ScopedVLogTimer timer(1, "MasterClient::GetStorageConfig");
    timer.LogRequest("action=get_storage_config");

    auto result = invoke_rpc<&WrappedMasterService::GetStorageConfig,
                             GetStorageConfigResponse>();
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::MountLocalDiskSegment(
    const UUID& client_id, bool enable_offloading) {
    ScopedVLogTimer timer(1, "MasterClient::MountLocalDiskSegment");
    timer.LogRequest("client_id=", client_id,
                     ", enable_offloading=", enable_offloading);

    auto result =
        invoke_rpc<&WrappedMasterService::MountLocalDiskSegment, void>(
            client_id, enable_offloading);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::UnmountLocalDiskSegment(
    const UUID& client_id) {
    ScopedVLogTimer timer(1, "MasterClient::UnmountLocalDiskSegment");
    timer.LogRequest("client_id=", client_id);

    auto result =
        invoke_rpc<&WrappedMasterService::UnmountLocalDiskSegment, void>(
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

    auto result = invoke_rpc<&WrappedMasterService::CreateCopyTask, UUID>(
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

    auto result = invoke_rpc<&WrappedMasterService::CreateMoveTask, UUID>(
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
        invoke_rpc<&WrappedMasterService::OffloadObjectHeartbeat,
                   std::vector<OffloadTaskItem>>(client_id, enable_offloading);
    return result;
}

tl::expected<bool, ErrorCode> MasterClient::PollRemoveAll() {
    ScopedVLogTimer timer(1, "MasterClient::PollRemoveAll");
    timer.LogRequest("client_id=", client_id_);

    auto result =
        invoke_rpc<&WrappedMasterService::PollRemoveAll, bool>(client_id_);
    timer.LogResponse("should_remove_all=",
                      result.has_value() ? result.value() : false);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::ReportSsdCapacity(
    const UUID& client_id, int64_t ssd_total_capacity_bytes) {
    ScopedVLogTimer timer(1, "MasterClient::ReportSsdCapacity");
    timer.LogRequest("client_id=", client_id,
                     ", ssd_total_capacity_bytes=", ssd_total_capacity_bytes);
    return invoke_rpc<&WrappedMasterService::ReportSsdCapacity, void>(
        client_id, ssd_total_capacity_bytes);
}

tl::expected<void, ErrorCode> MasterClient::NotifyOffloadSuccess(
    const UUID& client_id, const std::vector<std::string>& keys,
    const std::vector<StorageObjectMetadata>& metadatas) {
    std::vector<OffloadTaskItem> tasks;
    tasks.reserve(keys.size());
    for (const auto& key : keys) {
        tasks.push_back(OffloadTaskItem{
            .tenant_id = tenant_id_.value(), .key = key, .size = 0});
    }
    return NotifyOffloadSuccess(client_id, tasks, metadatas);
}

tl::expected<void, ErrorCode> MasterClient::NotifyOffloadSuccess(
    const UUID& client_id, const std::vector<OffloadTaskItem>& tasks,
    const std::vector<StorageObjectMetadata>& metadatas) {
    ScopedVLogTimer timer(1, "MasterClient::NotifyOffloadSuccess");
    timer.LogRequest("client_id=", client_id, ", tasks_count=", tasks.size(),
                     ", metadatas_count=", metadatas.size());

    auto result = invoke_rpc<&WrappedMasterService::NotifyOffloadSuccess, void>(
        client_id, tasks, metadatas);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::vector<PromotionTaskItem>, ErrorCode>
MasterClient::PromotionObjectHeartbeat(const UUID& client_id) {
    ScopedVLogTimer timer(1, "MasterClient::PromotionObjectHeartbeat");
    timer.LogRequest("client_id=", client_id);
    return invoke_rpc<&WrappedMasterService::PromotionObjectHeartbeat,
                      std::vector<PromotionTaskItem>>(client_id);
}

tl::expected<PromotionAllocStartResponse, ErrorCode>
MasterClient::PromotionAllocStart(
    const UUID& client_id, const std::string& key, uint64_t size,
    const std::vector<std::string>& preferred_segments,
    bool physical_storage_key, const std::string& expected_task_id) {
    return PromotionAllocStart(client_id, key, tenant_id_.value(), size,
                               preferred_segments, physical_storage_key,
                               expected_task_id);
}

tl::expected<PromotionAllocStartResponse, ErrorCode>
MasterClient::PromotionAllocStart(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    uint64_t size, const std::vector<std::string>& preferred_segments,
    bool physical_storage_key, const std::string& expected_task_id) {
    ScopedVLogTimer timer(1, "MasterClient::PromotionAllocStart");
    timer.LogRequest("client_id=", client_id, ", key=", key,
                     ", tenant_id=", tenant_id, ", size=", size,
                     ", preferred_count=", preferred_segments.size());
    auto result = (!physical_storage_key && expected_task_id.empty())
                      ? invoke_rpc<&WrappedMasterService::PromotionAllocStart,
                                   PromotionAllocStartResponse>(
                            client_id, key, tenant_id, size, preferred_segments)
                      : invoke_rpc<&WrappedMasterService::PromotionAllocStartV2,
                                   PromotionAllocStartResponse>(
                            client_id, key, tenant_id, size, preferred_segments,
                            physical_storage_key, expected_task_id);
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
    auto result = invoke_rpc<&WrappedMasterService::RegisterPrefetchTask, void>(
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
    auto result =
        invoke_rpc<&WrappedMasterService::NotifyPromotionSuccess, void>(
            client_id, key, tenant_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::NotifyPromotionSuccess(
    const UUID& client_id, const std::string& key,
    const std::string& expected_generation,
    const std::string& expected_task_id) {
    return NotifyPromotionSuccess(client_id, key, tenant_id_.value(),
                                  expected_generation, expected_task_id);
}

tl::expected<void, ErrorCode> MasterClient::NotifyPromotionSuccess(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const std::string& expected_generation,
    const std::string& expected_task_id) {
    if (expected_generation.empty() && expected_task_id.empty()) {
        return NotifyPromotionSuccess(client_id, key, tenant_id);
    }
    ScopedVLogTimer timer(1, "MasterClient::NotifyPromotionSuccess");
    timer.LogRequest("client_id=", client_id, ", key=", key,
                     ", tenant_id=", tenant_id);
    auto result =
        invoke_rpc<&WrappedMasterService::NotifyPromotionSuccessV2, void>(
            client_id, key, tenant_id, expected_generation, expected_task_id);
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
    auto result =
        invoke_rpc<&WrappedMasterService::NotifyPromotionFailure, void>(
            client_id, key, tenant_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::NotifyPromotionFailure(
    const UUID& client_id, const std::string& key,
    const std::string& expected_generation,
    const std::string& expected_task_id) {
    return NotifyPromotionFailure(client_id, key, tenant_id_.value(),
                                  expected_generation, expected_task_id);
}

tl::expected<void, ErrorCode> MasterClient::NotifyPromotionFailure(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const std::string& expected_generation,
    const std::string& expected_task_id) {
    if (expected_generation.empty() && expected_task_id.empty()) {
        return NotifyPromotionFailure(client_id, key, tenant_id);
    }
    ScopedVLogTimer timer(1, "MasterClient::NotifyPromotionFailure");
    timer.LogRequest("client_id=", client_id, ", key=", key,
                     ", tenant_id=", tenant_id);
    auto result =
        invoke_rpc<&WrappedMasterService::NotifyPromotionFailureV2, void>(
            client_id, key, tenant_id, expected_generation, expected_task_id);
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

    auto result =
        invoke_rpc<&WrappedMasterService::CopyStart, CopyStartResponse>(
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

    auto result = invoke_rpc<&WrappedMasterService::DynamicReplicaCopyStart,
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
        invoke_rpc<&WrappedMasterService::QueryTask, QueryTaskResponse>(
            task_id);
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
        invoke_rpc<&WrappedMasterService::ListTasks, ListTasksResponse>(
            request);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<UUID, ErrorCode> MasterClient::CreateDrainJob(
    const CreateDrainJobRequest& request) {
    ScopedVLogTimer timer(1, "MasterClient::CreateDrainJob");
    timer.LogRequest("segments_count=", request.segments.size(),
                     ", target_segments_count=", request.target_segments.size(),
                     ", max_concurrency=", request.max_concurrency);
    auto result =
        invoke_rpc<&WrappedMasterService::CreateDrainJob, UUID>(request);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<UUID, ErrorCode> MasterClient::CreateTimedDrainJob(
    const CreateDrainJobRequest& request, uint64_t timeout_ms) {
    if (timeout_ms == 0) {
        return CreateDrainJob(request);
    }
    return invoke_rpc<&WrappedMasterService::CreateTimedDrainJob, UUID>(
        request, timeout_ms);
}

tl::expected<QueryJobResponse, ErrorCode> MasterClient::QueryDrainJob(
    const UUID& job_id) {
    ScopedVLogTimer timer(1, "MasterClient::QueryDrainJob");
    timer.LogRequest("job_id=", job_id);
    auto result =
        invoke_rpc<&WrappedMasterService::QueryDrainJob, QueryJobResponse>(
            job_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::CancelDrainJob(const UUID& job_id) {
    ScopedVLogTimer timer(1, "MasterClient::CancelDrainJob");
    timer.LogRequest("job_id=", job_id);
    auto result =
        invoke_rpc<&WrappedMasterService::CancelDrainJob, void>(job_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<ListDrainJobsResponse, ErrorCode> MasterClient::ListDrainJobs(
    const DrainJobListRequest& request) {
    return invoke_rpc<&WrappedMasterService::ListDrainJobs,
                      ListDrainJobsResponse>(request);
}

tl::expected<void, ErrorCode> MasterClient::CancelTask(const UUID& task_id) {
    return invoke_rpc<&WrappedMasterService::CancelTask, void>(
        task_id, tenant_id_.value());
}

tl::expected<bool, ErrorCode> MasterClient::IsTaskCancellationRequested(
    const UUID& task_id) {
    return invoke_rpc<&WrappedMasterService::IsTaskCancellationRequested, bool>(
        client_id_, task_id);
}

tl::expected<void, ErrorCode> MasterClient::CopyEnd(const std::string& key) {
    return CopyEnd(key, tenant_id_.value());
}

tl::expected<void, ErrorCode> MasterClient::CopyEnd(
    const std::string& key, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "MasterClient::CopyEnd");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id);

    auto result = invoke_rpc<&WrappedMasterService::CopyEnd, void>(
        client_id_, key, tenant_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::DynamicReplicaCopyEnd(
    const std::string& key, const std::string& tenant_id,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    ScopedVLogTimer timer(1, "MasterClient::DynamicReplicaCopyEnd");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id);

    auto result =
        invoke_rpc<&WrappedMasterService::DynamicReplicaCopyEnd, void>(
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
        invoke_rpc<&WrappedMasterService::FetchTasks,
                   std::vector<TaskAssignment>>(client_id_, batch_size);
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

    auto result = invoke_rpc<&WrappedMasterService::CopyRevoke, void>(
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
        invoke_rpc<&WrappedMasterService::DynamicReplicaCopyRevoke, void>(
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

    auto result =
        invoke_rpc<&WrappedMasterService::MoveStart, MoveStartResponse>(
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

    auto result = invoke_rpc<&WrappedMasterService::MoveEnd, void>(
        client_id_, key, tenant_id);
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

    auto result = invoke_rpc<&WrappedMasterService::MoveRevoke, void>(
        client_id_, key, tenant_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::MarkTaskToComplete(
    const TaskCompleteRequest& task_update) {
    ScopedVLogTimer timer(1, "MasterClient::MarkTaskToComplete");
    timer.LogRequest("client_id=", client_id_, ", task_id=", task_update.id);
    auto result = invoke_rpc<&WrappedMasterService::MarkTaskToComplete, void>(
        client_id_, task_update);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::InvalidateSharedKv(
    const std::string& key, uint64_t expected_allocation_id) {
    ScopedVLogTimer timer(1, "MasterClient::InvalidateSharedKv");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id_.value(),
                     ", allocation_id=", expected_allocation_id);

    auto result = invoke_rpc<&WrappedMasterService::InvalidateSharedKv, void>(
        key, tenant_id_.value(), expected_allocation_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> MasterClient::EvictDiskReplica(
    const std::string& key, ReplicaType replica_type,
    bool physical_storage_key) {
    return EvictDiskReplica(key, tenant_id_.value(), replica_type,
                            physical_storage_key);
}

tl::expected<void, ErrorCode> MasterClient::EvictDiskReplica(
    const std::string& key, const std::string& tenant_id,
    ReplicaType replica_type, bool physical_storage_key) {
    ScopedVLogTimer timer(1, "MasterClient::EvictDiskReplica");
    timer.LogRequest("key=", key, ", tenant_id=", tenant_id,
                     ", replica_type=", replica_type);

    auto result =
        physical_storage_key
            ? invoke_rpc<&WrappedMasterService::EvictDiskReplicaV2, void>(
                  client_id_, key, tenant_id, replica_type,
                  physical_storage_key)
            : invoke_rpc<&WrappedMasterService::EvictDiskReplica, void>(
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
        invoke_rpc<&WrappedMasterService::EvictDiskReplicaIfCurrent, bool>(
            client_id_, key, tenant_id, replica_type, expected_replica_id);
    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchEvictDiskReplica(
    const std::vector<std::string>& keys, ReplicaType replica_type,
    bool physical_storage_key) {
    return BatchEvictDiskReplica(keys, tenant_id_.value(), replica_type,
                                 physical_storage_key);
}

std::vector<tl::expected<void, ErrorCode>> MasterClient::BatchEvictDiskReplica(
    const std::vector<std::string>& keys, const std::string& tenant_id,
    ReplicaType replica_type, bool physical_storage_key) {
    ScopedVLogTimer timer(1, "MasterClient::BatchEvictDiskReplica");
    timer.LogRequest("keys_count=", keys.size(), ", tenant_id=", tenant_id,
                     ", replica_type=", replica_type);

    auto result =
        physical_storage_key
            ? invoke_batch_rpc<&WrappedMasterService::BatchEvictDiskReplicaV2,
                               void>(keys.size(), client_id_, keys, tenant_id,
                                     replica_type, physical_storage_key)
            : invoke_batch_rpc<&WrappedMasterService::BatchEvictDiskReplica,
                               void>(keys.size(), client_id_, keys, tenant_id,
                                     replica_type);
    timer.LogResponse("result=", result.size(), " operations");
    return result;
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
    return invoke_rpc<&WrappedMasterService::EngramControl,
                      EngramControlResponse>(request);
}

}  // namespace mooncake
