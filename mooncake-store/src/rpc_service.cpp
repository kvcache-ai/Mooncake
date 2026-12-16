#include "rpc_service.h"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <string_view>
#include <type_traits>

#include <ylt/coro_rpc/coro_rpc_server.hpp>
#include <ylt/util/tl/expected.hpp>
#include <ylt/util/type_traits.h>
#include <ylt/util/utils.hpp>

#include "master_rpc_contract.h"
#include "master_service.h"
#include "metrics/master_metrics_summary.h"
#include "metrics/rpc_metrics.h"
#include "ha/oplog/oplog_test_failpoint.h"
#include "rpc_worker_pool.h"
#include "rpc_helper.h"
#include "types.h"
#include "common/scoped_vlog_timer.h"
#include "version.h"

namespace mooncake {

// Single-key & control RPC counters.
MC_DEFINE_COUNTER(master_put_start_requests_total,
                  "master_put_start_requests_total",
                  "Total number of PutStart requests received");
MC_DEFINE_COUNTER(master_put_start_failures_total,
                  "master_put_start_failures_total",
                  "Total number of failed PutStart requests");
MC_DEFINE_COUNTER(master_put_start_object_already_exists_total,
                  "master_put_start_object_already_exists_total",
                  "Total PutStart requests returning OBJECT_ALREADY_EXISTS");
MC_DEFINE_COUNTER(master_put_end_requests_total,
                  "master_put_end_requests_total",
                  "Total number of PutEnd requests received");
MC_DEFINE_COUNTER(master_put_end_failures_total,
                  "master_put_end_failures_total",
                  "Total number of failed PutEnd requests");
MC_DEFINE_COUNTER(master_put_revoke_requests_total,
                  "master_put_revoke_requests_total",
                  "Total number of PutRevoke requests received");
MC_DEFINE_COUNTER(master_put_revoke_failures_total,
                  "master_put_revoke_failures_total",
                  "Total number of failed PutRevoke requests");
MC_DEFINE_COUNTER(master_get_replica_list_requests_total,
                  "master_get_replica_list_requests_total",
                  "Total number of GetReplicaList requests received");
MC_DEFINE_COUNTER(master_get_replica_list_failures_total,
                  "master_get_replica_list_failures_total",
                  "Total number of failed GetReplicaList requests");
MC_DEFINE_COUNTER(master_get_replica_list_by_regex_requests_total,
                  "master_get_replica_list_by_regex_requests_total",
                  "Total number of GetReplicaListByRegex requests received");
MC_DEFINE_COUNTER(master_get_replica_list_by_regex_failures_total,
                  "master_get_replica_list_by_regex_failures_total",
                  "Total number of failed GetReplicaListByRegex requests");
MC_DEFINE_COUNTER(master_exist_key_requests_total,
                  "master_exist_key_requests_total",
                  "Total number of ExistKey requests received");
MC_DEFINE_COUNTER(master_exist_key_failures_total,
                  "master_exist_key_failures_total",
                  "Total number of failed ExistKey requests");
MC_DEFINE_COUNTER(master_remove_requests_total, "master_remove_requests_total",
                  "Total number of Remove requests received");
MC_DEFINE_COUNTER(master_remove_failures_total, "master_remove_failures_total",
                  "Total number of failed Remove requests");
MC_DEFINE_COUNTER(master_remove_by_prefixes_requests_total,
                  "master_remove_by_prefixes_requests_total",
                  "Total number of RemoveByPrefixes requests received");
MC_DEFINE_COUNTER(master_remove_by_prefixes_failures_total,
                  "master_remove_by_prefixes_failures_total",
                  "Total number of failed RemoveByPrefixes requests");
MC_DEFINE_COUNTER(master_remove_by_regex_requests_total,
                  "master_remove_by_regex_requests_total",
                  "Total number of RemoveByRegex requests received");
MC_DEFINE_COUNTER(master_remove_by_regex_failures_total,
                  "master_remove_by_regex_failures_total",
                  "Total number of failed RemoveByRegex requests");
MC_DEFINE_COUNTER(master_remove_all_requests_total,
                  "master_remove_all_requests_total",
                  "Total number of Remove all requests received");
MC_DEFINE_COUNTER(master_remove_all_failures_total,
                  "master_remove_all_failures_total",
                  "Total number of failed Remove all requests");

MC_DEFINE_COUNTER(master_mount_segment_requests_total,
                  "master_mount_segment_requests_total",
                  "Total number of MountSegment requests received");
MC_DEFINE_COUNTER(master_mount_segment_failures_total,
                  "master_mount_segment_failures_total",
                  "Total number of failed MountSegment requests");
MC_DEFINE_COUNTER(master_unmount_segment_requests_total,
                  "master_unmount_segment_requests_total",
                  "Total number of UnmountSegment requests received");
MC_DEFINE_COUNTER(master_unmount_segment_failures_total,
                  "master_unmount_segment_failures_total",
                  "Total number of failed UnmountSegment requests");
MC_DEFINE_COUNTER(master_remount_segment_requests_total,
                  "master_remount_segment_requests_total",
                  "Total number of RemountSegment requests received");
MC_DEFINE_COUNTER(master_remount_segment_failures_total,
                  "master_remount_segment_failures_total",
                  "Total number of failed RemountSegment requests");
MC_DEFINE_COUNTER(master_mount_nof_segment_requests_total,
                  "master_mount_nof_segment_requests_total",
                  "Total number of MountNoFSegment requests received");
MC_DEFINE_COUNTER(master_mount_nof_segment_failures_total,
                  "master_mount_nof_segment_failures_total",
                  "Total number of failed MountNoFSegment requests");
MC_DEFINE_COUNTER(master_unmount_nof_segment_requests_total,
                  "master_unmount_nof_segment_requests_total",
                  "Total number of UnmountNoFSegment requests received");
MC_DEFINE_COUNTER(master_unmount_nof_segment_failures_total,
                  "master_unmount_nof_segment_failures_total",
                  "Total number of failed UnmountNoFSegment requests");
MC_DEFINE_COUNTER(master_remount_nof_segment_requests_total,
                  "master_remount_nof_segment_requests_total",
                  "Total number of RemountNoFSegment requests received");
MC_DEFINE_COUNTER(master_remount_nof_segment_failures_total,
                  "master_remount_nof_segment_failures_total",
                  "Total number of failed RemountNoFSegment requests");
MC_DEFINE_COUNTER(master_ping_requests_total, "master_ping_requests_total",
                  "Total number of ping requests received");
MC_DEFINE_COUNTER(master_ping_failures_total, "master_ping_failures_total",
                  "Total number of failed ping requests");

// Batch RPC counters.
MC_DEFINE_COUNTER(master_batch_exist_key_requests_total,
                  "master_batch_exist_key_requests_total",
                  "Total number of BatchExistKey requests received");
MC_DEFINE_COUNTER(master_batch_exist_key_failures_total,
                  "master_batch_exist_key_failures_total",
                  "Total number of failed BatchExistKey requests");
MC_DEFINE_COUNTER(master_batch_exist_key_partial_successes_total,
                  "master_batch_exist_key_partial_successes_total",
                  "Total number of partially successful BatchExistKey "
                  "requests");
MC_DEFINE_COUNTER(master_batch_exist_key_items_total,
                  "master_batch_exist_key_items_total",
                  "Total number of items processed in BatchExistKey requests");
MC_DEFINE_COUNTER(master_batch_exist_key_failed_items_total,
                  "master_batch_exist_key_failed_items_total",
                  "Total number of failed items in BatchExistKey requests");

MC_DEFINE_COUNTER(master_batch_query_ip_requests_total,
                  "master_batch_query_ip_requests_total",
                  "Total number of BatchQueryIp requests received");
MC_DEFINE_COUNTER(master_batch_query_ip_failures_total,
                  "master_batch_query_ip_failures_total",
                  "Total number of failed BatchQueryIp requests");
MC_DEFINE_COUNTER(master_batch_query_ip_partial_successes_total,
                  "master_batch_query_ip_partial_successes_total",
                  "Total number of partially successful BatchQueryIp requests");
MC_DEFINE_COUNTER(master_batch_query_ip_items_total,
                  "master_batch_query_ip_items_total",
                  "Total number of items processed in BatchQueryIp requests");
MC_DEFINE_COUNTER(master_batch_query_ip_failed_items_total,
                  "master_batch_query_ip_failed_items_total",
                  "Total number of failed items in BatchQueryIp requests");

MC_DEFINE_COUNTER(master_batch_replica_clear_requests_total,
                  "master_batch_replica_clear_requests_total",
                  "Total number of BatchReplicaClear requests received");
MC_DEFINE_COUNTER(master_batch_replica_clear_failures_total,
                  "master_batch_replica_clear_failures_total",
                  "Total number of failed BatchReplicaClear requests");
MC_DEFINE_COUNTER(
    master_batch_replica_clear_partial_successes_total,
    "master_batch_replica_clear_partial_successes_total",
    "Total number of partially successful BatchReplicaClear requests");
MC_DEFINE_COUNTER(
    master_batch_replica_clear_items_total,
    "master_batch_replica_clear_items_total",
    "Total number of items processed in BatchReplicaClear requests");
MC_DEFINE_COUNTER(master_batch_replica_clear_failed_items_total,
                  "master_batch_replica_clear_failed_items_total",
                  "Total number of failed items in BatchReplicaClear requests");

MC_DEFINE_COUNTER(master_batch_get_replica_list_requests_total,
                  "master_batch_get_replica_list_requests_total",
                  "Total number of BatchGetReplicaList requests received");
MC_DEFINE_COUNTER(master_batch_get_replica_list_failures_total,
                  "master_batch_get_replica_list_failures_total",
                  "Total number of failed BatchGetReplicaList requests");
MC_DEFINE_COUNTER(
    master_batch_get_replica_list_partial_successes_total,
    "master_batch_get_replica_list_partial_successes_total",
    "Total number of partially successful BatchGetReplicaList requests");
MC_DEFINE_COUNTER(
    master_batch_get_replica_list_items_total,
    "master_batch_get_replica_list_items_total",
    "Total number of items processed in BatchGetReplicaList requests");
MC_DEFINE_COUNTER(
    master_batch_get_replica_list_failed_items_total,
    "master_batch_get_replica_list_failed_items_total",
    "Total number of failed items in BatchGetReplicaList requests");

MC_DEFINE_COUNTER(master_batch_put_start_requests_total,
                  "master_batch_put_start_requests_total",
                  "Total number of BatchPutStart requests received");
MC_DEFINE_COUNTER(master_batch_put_start_failures_total,
                  "master_batch_put_start_failures_total",
                  "Total number of failed BatchPutStart requests");
MC_DEFINE_COUNTER(
    master_batch_put_start_object_already_exists_total,
    "master_batch_put_start_object_already_exists_total",
    "Total BatchPutStart response items with OBJECT_ALREADY_EXISTS");
MC_DEFINE_COUNTER(
    master_batch_put_start_partial_successes_total,
    "master_batch_put_start_partial_successes_total",
    "Total number of partially successful BatchPutStart requests");
MC_DEFINE_COUNTER(master_batch_put_start_items_total,
                  "master_batch_put_start_items_total",
                  "Total number of items processed in BatchPutStart requests");
MC_DEFINE_COUNTER(master_batch_put_start_failed_items_total,
                  "master_batch_put_start_failed_items_total",
                  "Total number of failed items in BatchPutStart requests");

MC_DEFINE_COUNTER(master_batch_put_end_requests_total,
                  "master_batch_put_end_requests_total",
                  "Total number of BatchPutEnd requests received");
MC_DEFINE_COUNTER(master_batch_put_end_failures_total,
                  "master_batch_put_end_failures_total",
                  "Total number of failed BatchPutEnd requests");
MC_DEFINE_COUNTER(master_batch_put_end_partial_successes_total,
                  "master_batch_put_end_partial_successes_total",
                  "Total number of partially successful BatchPutEnd requests");
MC_DEFINE_COUNTER(master_batch_put_end_items_total,
                  "master_batch_put_end_items_total",
                  "Total number of items processed in BatchPutEnd requests");
MC_DEFINE_COUNTER(master_batch_put_end_failed_items_total,
                  "master_batch_put_end_failed_items_total",
                  "Total number of failed items in BatchPutEnd requests");

MC_DEFINE_COUNTER(master_batch_put_revoke_requests_total,
                  "master_batch_put_revoke_requests_total",
                  "Total number of BatchPutRevoke requests received");
MC_DEFINE_COUNTER(master_batch_put_revoke_failures_total,
                  "master_batch_put_revoke_failures_total",
                  "Total number of failed BatchPutRevoke requests");
MC_DEFINE_COUNTER(
    master_batch_put_revoke_partial_successes_total,
    "master_batch_put_revoke_partial_successes_total",
    "Total number of partially successful BatchPutRevoke requests");
MC_DEFINE_COUNTER(master_batch_put_revoke_items_total,
                  "master_batch_put_revoke_items_total",
                  "Total number of items processed in BatchPutRevoke requests");
MC_DEFINE_COUNTER(master_batch_put_revoke_failed_items_total,
                  "master_batch_put_revoke_failed_items_total",
                  "Total number of failed items in BatchPutRevoke requests");

// Copy/Move/EvictDiskReplica RPC counters.
MC_DEFINE_COUNTER(master_copy_start_requests_total,
                  "master_copy_start_requests_total",
                  "Total number of CopyStart requests received");
MC_DEFINE_COUNTER(master_copy_start_failures_total,
                  "master_copy_start_failures_total",
                  "Total number of failed CopyStart requests");
MC_DEFINE_COUNTER(master_copy_end_requests_total,
                  "master_copy_end_requests_total",
                  "Total number of CopyEnd requests received");
MC_DEFINE_COUNTER(master_copy_end_failures_total,
                  "master_copy_end_failures_total",
                  "Total number of failed CopyEnd requests");
MC_DEFINE_COUNTER(master_copy_revoke_requests_total,
                  "master_copy_revoke_requests_total",
                  "Total number of CopyRevoke requests received");
MC_DEFINE_COUNTER(master_copy_revoke_failures_total,
                  "master_copy_revoke_failures_total",
                  "Total number of failed CopyRevoke requests");
MC_DEFINE_COUNTER(master_move_start_requests_total,
                  "master_move_start_requests_total",
                  "Total number of MoveStart requests received");
MC_DEFINE_COUNTER(master_move_start_failures_total,
                  "master_move_start_failures_total",
                  "Total number of failed MoveStart requests");
MC_DEFINE_COUNTER(master_move_end_requests_total,
                  "master_move_end_requests_total",
                  "Total number of MoveEnd requests received");
MC_DEFINE_COUNTER(master_move_end_failures_total,
                  "master_move_end_failures_total",
                  "Total number of failed MoveEnd requests");
MC_DEFINE_COUNTER(master_move_revoke_requests_total,
                  "master_move_revoke_requests_total",
                  "Total number of MoveRevoke requests received");
MC_DEFINE_COUNTER(master_move_revoke_failures_total,
                  "master_move_revoke_failures_total",
                  "Total number of failed MoveRevoke requests");
MC_DEFINE_COUNTER(master_evict_disk_replica_requests_total,
                  "master_evict_disk_replica_requests_total",
                  "Total number of EvictDiskReplica requests received");
MC_DEFINE_COUNTER(master_evict_disk_replica_failures_total,
                  "master_evict_disk_replica_failures_total",
                  "Total number of failed EvictDiskReplica requests");

// Task RPC counters.
MC_DEFINE_COUNTER(master_create_copy_task_requests_total,
                  "master_create_copy_task_requests_total",
                  "Total number of Copy requests received");
MC_DEFINE_COUNTER(master_create_copy_task_failures_total,
                  "master_create_copy_task_failures_total",
                  "Total number of failed Copy requests");
MC_DEFINE_COUNTER(master_create_move_task_requests_total,
                  "master_create_move_task_requests_total",
                  "Total number of Move requests received");
MC_DEFINE_COUNTER(master_create_move_task_failures_total,
                  "master_create_move_task_failures_total",
                  "Total number of failed Move requests");
MC_DEFINE_COUNTER(master_query_task_requests_total,
                  "master_query_task_requests_total",
                  "Total number of QueryTask requests received");
MC_DEFINE_COUNTER(master_query_task_failures_total,
                  "master_query_task_failures_total",
                  "Total number of failed QueryTask requests");
MC_DEFINE_COUNTER(master_fetch_tasks_requests_total,
                  "master_fetch_tasks_requests_total",
                  "Total number of FetchTasks requests received");
MC_DEFINE_COUNTER(master_fetch_tasks_failures_total,
                  "master_fetch_tasks_failures_total",
                  "Total number of failed FetchTasks requests");
MC_DEFINE_COUNTER(master_update_task_requests_total,
                  "master_update_task_requests_total",
                  "Total number of MarkTaskToComplete requests received");
MC_DEFINE_COUNTER(master_update_task_failures_total,
                  "master_update_task_failures_total",
                  "Total number of failed MarkTaskToComplete requests");

namespace {

tl::expected<TenantId, ErrorCode> ResolveRequestTenantId(std::string_view raw) {
    TenantId tenant_id{std::string(raw)};
    if (!tenant_id.IsValid()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return tenant_id;
}

tl::expected<TenantId, ErrorCode> ResolveTenantIdForWrite(
    std::string_view raw, bool enable_multi_tenants) {
    if (!enable_multi_tenants) {
        return TenantId::Default();
    }
    if (raw.empty()) {
        return tl::make_unexpected(ErrorCode::TENANT_NOT_REGISTERED);
    }
    TenantId tenant_id{std::string(raw)};
    if (!tenant_id.IsValid()) {
        return tl::make_unexpected(ErrorCode::TENANT_NOT_REGISTERED);
    }
    return tenant_id;
}

template <typename Fn>
auto WithRequestTenant(std::string_view raw, Fn&& fn) {
    using Result = std::invoke_result_t<Fn, const TenantId&>;
    auto tenant_id = ResolveRequestTenantId(raw);
    if (!tenant_id) {
        return Result(tl::make_unexpected(tenant_id.error()));
    }
    return std::invoke(std::forward<Fn>(fn), tenant_id.value());
}

template <typename Fn>
auto WithRequestTenantBatch(std::string_view raw, size_t result_count,
                            Fn&& fn) {
    using Results = std::invoke_result_t<Fn, const TenantId&>;
    auto tenant_id = ResolveRequestTenantId(raw);
    if (!tenant_id) {
        using Result = typename Results::value_type;
        return Results(result_count,
                       Result(tl::make_unexpected(tenant_id.error())));
    }
    return std::invoke(std::forward<Fn>(fn), tenant_id.value());
}

template <typename Fn>
auto WithWriteTenant(std::string_view raw, bool enable_multi_tenants, Fn&& fn) {
    using Result = std::invoke_result_t<Fn, const TenantId&>;
    auto tenant_id = ResolveTenantIdForWrite(raw, enable_multi_tenants);
    if (!tenant_id) {
        return Result(tl::make_unexpected(tenant_id.error()));
    }
    return std::invoke(std::forward<Fn>(fn), tenant_id.value());
}

template <typename Fn>
auto WithWriteTenantBatch(std::string_view raw, bool enable_multi_tenants,
                          size_t result_count, Fn&& fn) {
    using Results = std::invoke_result_t<Fn, const TenantId&>;
    auto tenant_id = ResolveTenantIdForWrite(raw, enable_multi_tenants);
    if (!tenant_id) {
        using Result = typename Results::value_type;
        return Results(result_count,
                       Result(tl::make_unexpected(tenant_id.error())));
    }
    return std::invoke(std::forward<Fn>(fn), tenant_id.value());
}

class BatchErrorLogSampler {
   public:
    static constexpr size_t kMaxPerItemLogs = 4;

    explicit BatchErrorLogSampler(const char* rpc_name) : rpc_name_(rpc_name) {}

    void Record(size_t index, std::string_view key, ErrorCode error,
                const char* detail = nullptr) {
        if (logged_ < kMaxPerItemLogs) {
            ++logged_;
            if (detail != nullptr) {
                LOG(ERROR) << rpc_name_ << "(" << detail << ") failed for key["
                           << index << "] '" << key << "': " << toString(error);
            } else {
                LOG(ERROR) << rpc_name_ << " failed for key[" << index << "] '"
                           << key << "': " << toString(error);
            }
            return;
        }
        if (suppressed_ == 0) {
            first_suppressed_ = error;
        }
        ++suppressed_;
    }

    void FlushSummary() const {
        if (suppressed_ > 0) {
            LOG(ERROR) << rpc_name_ << " failed for " << suppressed_
                       << " additional keys (first_error="
                       << toString(first_suppressed_) << ")";
        }
    }

   private:
    const char* rpc_name_;
    size_t logged_{0};
    size_t suppressed_{0};
    ErrorCode first_suppressed_{ErrorCode::OK};
};

template <typename Request>
void BindWeightRequestTenant(Request& request, const TenantId& tenant_id) {
    if constexpr (requires { request.identity.tenant_id; }) {
        request.identity.tenant_id = tenant_id.value();
    } else {
        request.tenant_id = tenant_id.value();
    }
}

template <typename Request, typename Fn>
auto WithWeightRequestTenant(Request request, std::string_view raw,
                             bool enable_multi_tenants, bool write, Fn&& fn) {
    using Result = std::invoke_result_t<Fn, const Request&>;
    auto tenant_id =
        write ? ResolveTenantIdForWrite(raw, enable_multi_tenants)
              : ResolveRequestTenantId(
                    enable_multi_tenants ? raw : TenantId::kDefaultValue);
    if (!tenant_id) {
        return Result(
            tl::make_unexpected(WeightManagementError::INVALID_ARGUMENT));
    }
    BindWeightRequestTenant(request, *tenant_id);
    return std::invoke(std::forward<Fn>(fn), request);
}

}  // namespace

WrappedMasterService::WrappedMasterService(
    const WrappedMasterServiceConfig& config,
    HttpMetadataServer* http_metadata_server,
    const std::string& http_metadata_remote_url)
    : master_service_(MasterServiceConfig(config)) {
    // Configure metadata cleanup on client timeout. Prefer the co-located
    // in-process server; otherwise fall back to a separately-deployed HTTP
    // metadata server derived from the cluster configuration.
    if (http_metadata_server) {
        master_service_.setHttpMetadataServer(http_metadata_server);
    } else if (!http_metadata_remote_url.empty()) {
        master_service_.setHttpMetadataRemoteUrl(http_metadata_remote_url);
    }
}

WrappedMasterService::~WrappedMasterService() = default;

void WrappedMasterService::SetBatchOpLogTerminalCallback(
    OrderedOpLogWriter::TerminalCallback callback) {
    master_service_.SetBatchOpLogTerminalCallback(std::move(callback));
}

ErrorCode WrappedMasterService::Start(ErrorCode* kv_event_error) {
    return master_service_.Start(kv_event_error);
}

void WrappedMasterService::RequestStop(MasterService::StopMode mode) {
    master_service_.RequestStop(mode);
}

void WrappedMasterService::Stop() { master_service_.Stop(); }

bool WrappedMasterService::IsStarted() const noexcept {
    return master_service_.IsStarted();
}

MasterService::LifecycleState WrappedMasterService::GetLifecycleState()
    const noexcept {
    return master_service_.GetLifecycleState();
}

tl::expected<CacheHitStatDict, ErrorCode>
WrappedMasterService::CalcCacheStats() {
    return CalculateCacheStats();
}

tl::expected<bool, ErrorCode> WrappedMasterService::ExistKey(
    const std::string& key, const std::string& tenant_id) {
    return execute_rpc(
        "ExistKey",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.ExistKey(
                                             key, resolved_tenant_id);
                                     });
        },
        [&](auto& timer) { timer.LogRequest("key=", key); },
        [] { master_exist_key_requests_total.Increment(1); },
        [] { master_exist_key_failures_total.Increment(1); });
}

std::vector<tl::expected<bool, ErrorCode>> WrappedMasterService::BatchExistKey(
    const std::vector<std::string>& keys, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchExistKey");
    const size_t total_keys = keys.size();
    timer.LogRequest("keys_count=", total_keys);
    RecordBatchRequest(master_batch_exist_key_requests_total,
                       master_batch_exist_key_items_total,
                       static_cast<int64_t>(total_keys));

    auto result = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchExistKey(keys, resolved_tenant_id);
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < result.size(); ++i) {
        if (!result[i].has_value()) {
            failure_count++;
            auto error = result[i].error();
            LOG(ERROR) << "BatchExistKey failed for key[" << i << "] '"
                       << keys[i] << "': " << toString(error);
        }
    }

    if (failure_count == total_keys) {
        RecordBatchFailure(master_batch_exist_key_failures_total,
                           master_batch_exist_key_failed_items_total,
                           static_cast<int64_t>(failure_count));
    } else if (failure_count != 0) {
        RecordBatchPartialSuccess(
            master_batch_exist_key_partial_successes_total,
            master_batch_exist_key_failed_items_total,
            static_cast<int64_t>(failure_count));
    }

    timer.LogResponse("total=", result.size(),
                      ", success=", result.size() - failure_count,
                      ", failures=", failure_count);
    return result;
}

tl::expected<bool, ErrorCode> WrappedMasterService::ProbeKey(
    const std::string& key, const std::string& tenant_id) {
    return execute_rpc(
        "ProbeKey",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.ProbeKey(
                                             key, resolved_tenant_id);
                                     });
        },
        [&](auto& timer) { timer.LogRequest("key=", key); }, [] {}, [] {});
}

std::vector<tl::expected<bool, ErrorCode>> WrappedMasterService::BatchProbeKey(
    const GrantLeasePolicy& policy, const std::vector<std::string>& keys,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchProbeKey");
    timer.LogRequest("keys_count=", keys.size());

    return WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchProbeKey(policy, keys,
                                                 resolved_tenant_id);
        });
}

tl::expected<
    std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
    ErrorCode>
WrappedMasterService::BatchQueryIp(const std::vector<UUID>& client_ids) {
    ScopedVLogTimer timer(1, "BatchQueryIp");
    const size_t total_client_ids = client_ids.size();
    timer.LogRequest("client_ids_count=", total_client_ids);
    RecordBatchRequest(master_batch_query_ip_requests_total,
                       master_batch_query_ip_items_total,
                       static_cast<int64_t>(total_client_ids));

    auto result = master_service_.BatchQueryIp(client_ids);

    size_t failure_count = 0;
    if (!result.has_value()) {
        failure_count = total_client_ids;
    } else {
        for (size_t i = 0; i < client_ids.size(); ++i) {
            const auto& client_id = client_ids[i];
            if (result.value().find(client_id) == result.value().end()) {
                failure_count++;
                VLOG(1) << "BatchQueryIp failed for client_id[" << i << "] '"
                        << client_id << "': not found in results";
            }
        }
    }

    if (failure_count == total_client_ids) {
        RecordBatchFailure(master_batch_query_ip_failures_total,
                           master_batch_query_ip_failed_items_total,
                           static_cast<int64_t>(failure_count));
    } else if (failure_count != 0) {
        RecordBatchPartialSuccess(master_batch_query_ip_partial_successes_total,
                                  master_batch_query_ip_failed_items_total,
                                  static_cast<int64_t>(failure_count));
    }

    timer.LogResponse("total=", total_client_ids,
                      ", success=", total_client_ids - failure_count,
                      ", failures=", failure_count);
    return result;
}

tl::expected<std::vector<std::string>, ErrorCode>
WrappedMasterService::BatchReplicaClear(
    const std::vector<std::string>& object_keys, const UUID& client_id,
    const std::string& segment_name, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchReplicaClear");
    const size_t total_keys = object_keys.size();
    timer.LogRequest("object_keys_count=", total_keys,
                     ", client_id=", client_id, ", segment_name=", segment_name,
                     ", tenant_id=", tenant_id);
    RecordBatchRequest(master_batch_replica_clear_requests_total,
                       master_batch_replica_clear_items_total,
                       static_cast<int64_t>(total_keys));

    auto result = WithRequestTenant(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchReplicaClear(
                object_keys, client_id, segment_name,
                resolved_tenant_id.value());
        });

    size_t failure_count = 0;
    if (!result.has_value()) {
        failure_count = total_keys;
        LOG(WARNING) << "BatchReplicaClear failed: "
                     << toString(result.error());
    } else {
        const size_t cleared_count = result.value().size();
        failure_count = total_keys - cleared_count;
        timer.LogResponse("total=", total_keys, ", cleared=", cleared_count,
                          ", failed=", failure_count);
    }

    if (failure_count == total_keys) {
        RecordBatchFailure(master_batch_replica_clear_failures_total,
                           master_batch_replica_clear_failed_items_total,
                           static_cast<int64_t>(failure_count));
    } else if (failure_count != 0) {
        RecordBatchPartialSuccess(
            master_batch_replica_clear_partial_successes_total,
            master_batch_replica_clear_failed_items_total,
            static_cast<int64_t>(failure_count));
    }

    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::unordered_map<std::string, std::vector<Replica::Descriptor>>,
             ErrorCode>
WrappedMasterService::GetReplicaListByRegex(const std::string& str,
                                            const std::string& tenant_id) {
    return execute_rpc(
        "GetReplicaListByRegex",
        [&] {
            return WithRequestTenant(
                master_service_.IsTenantQuotaEnabled()
                    ? std::string_view(tenant_id)
                    : TenantId::kDefaultValue,
                [&](const TenantId& resolved_tenant_id) {
                    return master_service_.GetReplicaListByRegex(
                        str, resolved_tenant_id);
                });
        },
        [&](auto& timer) { timer.LogRequest("Regex=", str); },
        [] { master_get_replica_list_by_regex_requests_total.Increment(1); },
        [] { master_get_replica_list_by_regex_failures_total.Increment(1); });
}

tl::expected<GetReplicaListResponse, ErrorCode>
WrappedMasterService::GetReplicaList(const std::string& key,
                                     const std::string& tenant_id) {
    return execute_rpc(
        "GetReplicaList",
        [&] {
            return WithRequestTenant(
                master_service_.IsTenantQuotaEnabled()
                    ? std::string_view(tenant_id)
                    : TenantId::kDefaultValue,
                [&](const TenantId& resolved_tenant_id) {
                    auto result =
                        master_service_.GetReplicaList(key, resolved_tenant_id);
                    // Tell the reader which scope the
                    // object actually lives in, so its
                    // disk-replica verify requests can
                    // name the write scope exactly.
                    if (result) {
                        result->resolved_tenant_id = resolved_tenant_id.value();
                    }
                    return result;
                });
        },
        [&](auto& timer) { timer.LogRequest("key=", key); },
        [] { master_get_replica_list_requests_total.Increment(1); },
        [] { master_get_replica_list_failures_total.Increment(1); });
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
WrappedMasterService::BatchGetReplicaList(const std::vector<std::string>& keys,
                                          const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchGetReplicaList");
    const size_t total_keys = keys.size();
    timer.LogRequest("keys_count=", total_keys);
    RecordBatchRequest(master_batch_get_replica_list_requests_total,
                       master_batch_get_replica_list_items_total,
                       static_cast<int64_t>(total_keys));

    std::vector<tl::expected<GetReplicaListResponse, ErrorCode>> results;
    results.reserve(keys.size());

    results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            auto batch =
                master_service_.BatchGetReplicaList(keys, resolved_tenant_id);
            for (auto& result : batch) {
                if (result) {
                    result->resolved_tenant_id = resolved_tenant_id.value();
                }
            }
            return batch;
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            if (error == ErrorCode::OBJECT_NOT_FOUND ||
                error == ErrorCode::REPLICA_IS_NOT_READY) {
                VLOG(1) << "BatchGetReplicaList failed for key[" << i << "] '"
                        << keys[i] << "': " << toString(error);
            } else {
                LOG(ERROR) << "BatchGetReplicaList failed for key[" << i
                           << "] '" << keys[i] << "': " << toString(error);
            }
        }
    }

    if (failure_count == total_keys) {
        RecordBatchFailure(master_batch_get_replica_list_failures_total,
                           master_batch_get_replica_list_failed_items_total,
                           static_cast<int64_t>(failure_count));
    } else if (failure_count != 0) {
        RecordBatchPartialSuccess(
            master_batch_get_replica_list_partial_successes_total,
            master_batch_get_replica_list_failed_items_total,
            static_cast<int64_t>(failure_count));
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
WrappedMasterService::BatchGetReplicaListForAdmin(
    const std::vector<std::string>& keys, const std::string& tenant_id) {
    return WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchGetReplicaListForAdmin(
                keys, resolved_tenant_id);
        });
}

tl::expected<GetReplicaListResponse, ErrorCode>
WrappedMasterService::GetReplicaListForAdmin(const std::string& key,
                                             const std::string& tenant_id) {
    return execute_rpc(
        "GetReplicaListForAdmin",
        [&] {
            return WithRequestTenant(
                master_service_.IsTenantQuotaEnabled()
                    ? std::string_view(tenant_id)
                    : TenantId::kDefaultValue,
                [&](const TenantId& resolved_tenant_id) {
                    return master_service_.GetReplicaListForAdmin(
                        key, resolved_tenant_id);
                });
        },
        [&](auto& timer) { timer.LogRequest("key=", key); }, [] {}, [] {});
}

std::vector<tl::expected<PiecePutStartResponse, ErrorCode>>
WrappedMasterService::BatchPiecePutStart(
    const UUID& client_id, const std::string& tenant_id,
    const std::vector<PiecePutStartItem>& items,
    const ReplicateConfig& config) {
    ScopedVLogTimer timer(1, "BatchPiecePutStart");
    const size_t total_items = items.size();
    timer.LogRequest("client_id=", client_id, ", items_count=", total_items);

    auto results = WithWriteTenantBatch(
        tenant_id, master_service_.IsTenantQuotaEnabled(), items.size(),
        [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchPiecePutStart(
                client_id, resolved_tenant_id, items, config);
        });

    size_t failure_count = 0;
    size_t already_exists_count = 0;
    int no_available_handle_count = 0;
    int unavailable_status_count = 0;
    BatchErrorLogSampler error_logs("BatchPiecePutStart");
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            ++failure_count;
            const auto error = results[i].error();
            if (error == ErrorCode::OBJECT_ALREADY_EXISTS) {
                ++already_exists_count;
            } else if (error == ErrorCode::NO_AVAILABLE_HANDLE) {
                ++no_available_handle_count;
            } else if (error == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS) {
                ++unavailable_status_count;
            } else {
                error_logs.Record(i, items[i].key, error);
            }
        }
    }

    if (total_items > 0) {
        RecordBatchRequest(master_batch_put_start_requests_total,
                           master_batch_put_start_items_total,
                           static_cast<int64_t>(total_items));
        if (already_exists_count > 0) {
            master_batch_put_start_object_already_exists_total.Increment(
                static_cast<int64_t>(already_exists_count));
        }
        if (failure_count == total_items) {
            RecordBatchFailure(master_batch_put_start_failures_total,
                               master_batch_put_start_failed_items_total,
                               static_cast<int64_t>(failure_count));
        } else if (failure_count != 0) {
            RecordBatchPartialSuccess(
                master_batch_put_start_partial_successes_total,
                master_batch_put_start_failed_items_total,
                static_cast<int64_t>(failure_count));
        }
    }
    error_logs.FlushSummary();
    if (no_available_handle_count > 0) {
        LOG(WARNING) << "BatchPiecePutStart failed for "
                     << no_available_handle_count << " keys"
                     << PUT_NO_SPACE_HELPER_STR;
    }
    if (unavailable_status_count > 0) {
        VLOG(1) << "BatchPiecePutStart deferred for "
                << unavailable_status_count
                << " keys: UNAVAILABLE_IN_CURRENT_STATUS";
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

std::vector<tl::expected<void, ErrorCode>>
WrappedMasterService::BatchPiecePutFinish(
    const UUID& client_id, const std::string& tenant_id,
    const std::vector<PiecePutFinishRequest>& items) {
    ScopedVLogTimer timer(1, "BatchPiecePutFinish");
    timer.LogRequest("client_id=", client_id, ", items_count=", items.size());

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        items.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchPiecePutFinish(
                client_id, resolved_tenant_id, items);
        });

    size_t commit_items = 0;
    size_t commit_failed = 0;
    size_t abort_items = 0;
    size_t abort_failed = 0;
    BatchErrorLogSampler error_logs("BatchPiecePutFinish");
    for (size_t i = 0; i < results.size(); ++i) {
        if (items[i].commit) {
            ++commit_items;
        } else {
            ++abort_items;
        }
        if (!results[i].has_value()) {
            if (items[i].commit) {
                ++commit_failed;
            } else {
                ++abort_failed;
            }
            error_logs.Record(i, items[i].token.key, results[i].error(),
                              items[i].commit ? "commit" : "abort");
        }
    }
    if (commit_items > 0) {
        RecordBatchRequest(master_batch_put_end_requests_total,
                           master_batch_put_end_items_total,
                           static_cast<int64_t>(commit_items));
        if (commit_failed == commit_items) {
            RecordBatchFailure(master_batch_put_end_failures_total,
                               master_batch_put_end_failed_items_total,
                               static_cast<int64_t>(commit_failed));
        } else if (commit_failed != 0) {
            RecordBatchPartialSuccess(
                master_batch_put_end_partial_successes_total,
                master_batch_put_end_failed_items_total,
                static_cast<int64_t>(commit_failed));
        }
    }
    if (abort_items > 0) {
        RecordBatchRequest(master_batch_put_revoke_requests_total,
                           master_batch_put_revoke_items_total,
                           static_cast<int64_t>(abort_items));
        if (abort_failed == abort_items) {
            RecordBatchFailure(master_batch_put_revoke_failures_total,
                               master_batch_put_revoke_failed_items_total,
                               static_cast<int64_t>(abort_failed));
        } else if (abort_failed != 0) {
            RecordBatchPartialSuccess(
                master_batch_put_revoke_partial_successes_total,
                master_batch_put_revoke_failed_items_total,
                static_cast<int64_t>(abort_failed));
        }
    }
    error_logs.FlushSummary();

    const size_t failure_count = commit_failed + abort_failed;
    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

tl::expected<std::vector<Replica::Descriptor>, ErrorCode>
WrappedMasterService::PutStart(const UUID& client_id, const std::string& key,
                               const uint64_t slice_length,
                               const ReplicateConfig& config,
                               const std::string& tenant_id) {
    auto result = execute_rpc(
        "PutStart",
        [&] {
            return WithWriteTenant(tenant_id,
                                   master_service_.IsTenantQuotaEnabled(),
                                   [&](const TenantId& resolved_tenant_id) {
                                       return master_service_.PutStart(
                                           client_id, key, resolved_tenant_id,
                                           slice_length, config);
                                   });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", slice_length=", slice_length);
        },
        [] { master_put_start_requests_total.Increment(1); },
        [] { master_put_start_failures_total.Increment(1); });
    if (!result && result.error() == ErrorCode::OBJECT_ALREADY_EXISTS) {
        master_put_start_object_already_exists_total.Increment(1);
    }
    return result;
}

tl::expected<std::string, ErrorCode> WrappedMasterService::ValidateColdWrite(
    const ColdWriteRequest& request) {
    return master_service_.ValidateColdWrite(request);
}

tl::expected<void, ErrorCode> WrappedMasterService::ReattachColdWrite(
    const UUID& owner, const ColdWriteRequest& request) {
    return master_service_.ReattachColdWrite(owner, request);
}

tl::expected<void, ErrorCode> WrappedMasterService::FinishColdWrite(
    const ColdWriteRequest& request) {
    return master_service_.FinishColdWrite(request);
}

tl::expected<void, ErrorCode> WrappedMasterService::PutEnd(
    const UUID& client_id, const ObjectMeta& object_meta,
    ReplicaType replica_type, const std::string& tenant_id) {
    return execute_rpc(
        "PutEnd",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.PutEnd(
                                             client_id, object_meta,
                                             resolved_tenant_id, replica_type);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", object_meta.key,
                             ", replica_type=", replica_type);
        },
        [] { master_put_end_requests_total.Increment(1); },
        [] { master_put_end_failures_total.Increment(1); });
}

tl::expected<void, ErrorCode> WrappedMasterService::PutRevoke(
    const UUID& client_id, const std::string& key, ReplicaType replica_type,
    const std::string& tenant_id) {
    return execute_rpc(
        "PutRevoke",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.PutRevoke(
                                             client_id, key, resolved_tenant_id,
                                             replica_type);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", replica_type=", replica_type);
        },
        [] { master_put_revoke_requests_total.Increment(1); },
        [] { master_put_revoke_failures_total.Increment(1); });
}

std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
WrappedMasterService::BatchPutStart(const UUID& client_id,
                                    const std::vector<std::string>& keys,
                                    const std::vector<uint64_t>& slice_lengths,
                                    const ReplicateConfig& config,
                                    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchPutStart");
    const size_t total_keys = keys.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    RecordBatchRequest(master_batch_put_start_requests_total,
                       master_batch_put_start_items_total,
                       static_cast<int64_t>(total_keys));

    std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
        results;
    results.reserve(keys.size());
    auto resolved_tenant_id = ResolveTenantIdForWrite(
        tenant_id, master_service_.IsTenantQuotaEnabled());

    if (keys.size() != slice_lengths.size()) {
        LOG(ERROR) << "BatchPutStart: keys.size()=" << keys.size()
                   << " != slice_lengths.size()=" << slice_lengths.size();
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    } else if (!config.ValidSessionIds(keys.size())) {
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    } else if (!config.HasValidKeyHints(keys.size())) {
        LOG(ERROR) << "BatchPutStart: per-key hint count does not match keys";
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    } else if (!resolved_tenant_id) {
        results.assign(keys.size(),
                       tl::make_unexpected(resolved_tenant_id.error()));
    } else if (config.prefer_alloc_in_same_node) {
        ReplicateConfig new_config = config;
        for (size_t i = 0; i < keys.size(); ++i) {
            new_config.SetKeyIds(config, i);
            auto result = master_service_.PutStart(
                client_id, keys[i], resolved_tenant_id.value(),
                slice_lengths[i], new_config);
            results.emplace_back(result);
            if ((i == 0) && result.has_value()) {
                std::string preferred_segment;
                for (const auto& replica : result.value()) {
                    if (replica.is_memory_replica()) {
                        auto handles =
                            replica.get_memory_descriptor().buffer_descriptor;
                        if (!handles.transport_endpoint_.empty()) {
                            preferred_segment = handles.transport_endpoint_;
                        }
                    }
                }
                if (!preferred_segment.empty()) {
                    new_config.preferred_segment = preferred_segment;
                }
            }
        }
    } else {
        ReplicateConfig key_config = config;
        for (size_t i = 0; i < keys.size(); ++i) {
            key_config.SetKeyIds(config, i);
            results.emplace_back(master_service_.PutStart(
                client_id, keys[i], resolved_tenant_id.value(),
                slice_lengths[i], key_config));
        }
    }

    size_t failure_count = 0;
    int64_t already_exists_count = 0;
    int no_available_handle_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            if (error == ErrorCode::OBJECT_ALREADY_EXISTS) {
                ++already_exists_count;
            } else if (error == ErrorCode::NO_AVAILABLE_HANDLE) {
                no_available_handle_count++;
            } else {
                LOG(ERROR) << "BatchPutStart failed for key[" << i << "] '"
                           << keys[i] << "': " << toString(error);
            }
        }
    }

    master_batch_put_start_object_already_exists_total.Increment(
        static_cast<int64_t>(already_exists_count));

    if (no_available_handle_count > 0) {
        LOG(WARNING) << "BatchPutStart failed for " << no_available_handle_count
                     << " keys" << PUT_NO_SPACE_HELPER_STR;
    }

    if (failure_count == total_keys) {
        RecordBatchFailure(master_batch_put_start_failures_total,
                           master_batch_put_start_failed_items_total,
                           static_cast<int64_t>(failure_count));
    } else if (failure_count != 0) {
        RecordBatchPartialSuccess(
            master_batch_put_start_partial_successes_total,
            master_batch_put_start_failed_items_total,
            static_cast<int64_t>(failure_count));
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

std::vector<tl::expected<void, ErrorCode>> WrappedMasterService::BatchPutEnd(
    const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
    ReplicaType replica_type, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchPutEnd");
    const size_t total_keys = object_metas.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    RecordBatchRequest(master_batch_put_end_requests_total,
                       master_batch_put_end_items_total,
                       static_cast<int64_t>(total_keys));

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        object_metas.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchPutEnd(
                client_id, object_metas, resolved_tenant_id, replica_type);
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            LOG(ERROR) << "BatchPutEnd failed for key[" << i << "] '"
                       << object_metas[i].key << "': " << toString(error);
        }
    }

    if (failure_count == total_keys) {
        RecordBatchFailure(master_batch_put_end_failures_total,
                           master_batch_put_end_failed_items_total,
                           static_cast<int64_t>(failure_count));
    } else if (failure_count != 0) {
        RecordBatchPartialSuccess(master_batch_put_end_partial_successes_total,
                                  master_batch_put_end_failed_items_total,
                                  static_cast<int64_t>(failure_count));
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

std::vector<tl::expected<void, ErrorCode>> WrappedMasterService::BatchPutRevoke(
    const UUID& client_id, const std::vector<std::string>& keys,
    ReplicaType replica_type, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchPutRevoke");
    const size_t total_keys = keys.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    RecordBatchRequest(master_batch_put_revoke_requests_total,
                       master_batch_put_revoke_items_total,
                       static_cast<int64_t>(total_keys));

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            std::vector<tl::expected<void, ErrorCode>> batch_results;
            batch_results.reserve(keys.size());
            for (const auto& key : keys) {
                batch_results.emplace_back(master_service_.PutRevoke(
                    client_id, key, resolved_tenant_id, replica_type));
            }
            return batch_results;
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            LOG(ERROR) << "BatchPutRevoke failed for key[" << i << "] '"
                       << keys[i] << "': " << toString(error);
        }
    }

    if (failure_count == total_keys) {
        RecordBatchFailure(master_batch_put_revoke_failures_total,
                           master_batch_put_revoke_failed_items_total,
                           static_cast<int64_t>(failure_count));
    } else if (failure_count != 0) {
        RecordBatchPartialSuccess(
            master_batch_put_revoke_partial_successes_total,
            master_batch_put_revoke_failed_items_total,
            static_cast<int64_t>(failure_count));
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

tl::expected<std::vector<Replica::Descriptor>, ErrorCode>
WrappedMasterService::UpsertStart(const UUID& client_id, const std::string& key,
                                  const uint64_t slice_length,
                                  const ReplicateConfig& config,
                                  const std::string& tenant_id) {
    return execute_rpc(
        "UpsertStart",
        [&] {
            return WithWriteTenant(tenant_id,
                                   master_service_.IsTenantQuotaEnabled(),
                                   [&](const TenantId& resolved_tenant_id) {
                                       return master_service_.UpsertStart(
                                           client_id, key, resolved_tenant_id,
                                           slice_length, config);
                                   });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", slice_length=", slice_length);
        },
        [] { master_put_start_requests_total.Increment(1); },
        [] { master_put_start_failures_total.Increment(1); });
}

tl::expected<void, ErrorCode> WrappedMasterService::UpsertEnd(
    const UUID& client_id, const ObjectMeta& object_meta,
    ReplicaType replica_type, const std::string& tenant_id) {
    return execute_rpc(
        "UpsertEnd",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.UpsertEnd(
                                             client_id, object_meta,
                                             resolved_tenant_id, replica_type);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", object_meta.key,
                             ", replica_type=", replica_type);
        },
        [] { master_put_end_requests_total.Increment(1); },
        [] { master_put_end_failures_total.Increment(1); });
}

tl::expected<void, ErrorCode> WrappedMasterService::UpsertRevoke(
    const UUID& client_id, const std::string& key, ReplicaType replica_type,
    const std::string& tenant_id) {
    return execute_rpc(
        "UpsertRevoke",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.UpsertRevoke(
                                             client_id, key, resolved_tenant_id,
                                             replica_type);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", replica_type=", replica_type);
        },
        [] { master_put_revoke_requests_total.Increment(1); },
        [] { master_put_revoke_failures_total.Increment(1); });
}

std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
WrappedMasterService::BatchUpsertStart(
    const UUID& client_id, const std::vector<std::string>& keys,
    const std::vector<uint64_t>& slice_lengths, const ReplicateConfig& config,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchUpsertStart");
    const size_t total_keys = keys.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    RecordBatchRequest(master_batch_put_start_requests_total,
                       master_batch_put_start_items_total,
                       static_cast<int64_t>(total_keys));

    std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
        results;
    if (keys.size() != slice_lengths.size()) {
        LOG(ERROR) << "BatchUpsertStart: keys.size()=" << keys.size()
                   << " != slice_lengths.size()=" << slice_lengths.size();
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    } else if (!config.ValidSessionIds(keys.size())) {
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    } else if (!config.HasValidKeyHints(keys.size())) {
        LOG(ERROR)
            << "BatchUpsertStart: per-key hint count does not match keys";
        results.assign(keys.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    } else if (auto resolved_tenant_id = ResolveTenantIdForWrite(
                   tenant_id, master_service_.IsTenantQuotaEnabled());
               !resolved_tenant_id) {
        results.assign(keys.size(),
                       tl::make_unexpected(resolved_tenant_id.error()));
    } else {
        results = master_service_.BatchUpsertStart(
            client_id, keys, resolved_tenant_id.value(), slice_lengths, config);
    }

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            LOG(ERROR) << "BatchUpsertStart failed for key[" << i << "] '"
                       << keys[i] << "': " << toString(error);
        }
    }

    if (failure_count == total_keys) {
        RecordBatchFailure(master_batch_put_start_failures_total,
                           master_batch_put_start_failed_items_total,
                           static_cast<int64_t>(failure_count));
    } else if (failure_count != 0) {
        RecordBatchPartialSuccess(
            master_batch_put_start_partial_successes_total,
            master_batch_put_start_failed_items_total,
            static_cast<int64_t>(failure_count));
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

std::vector<tl::expected<void, ErrorCode>> WrappedMasterService::BatchUpsertEnd(
    const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchUpsertEnd");
    const size_t total_keys = object_metas.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    RecordBatchRequest(master_batch_put_end_requests_total,
                       master_batch_put_end_items_total,
                       static_cast<int64_t>(total_keys));

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        object_metas.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchUpsertEnd(client_id, object_metas,
                                                  resolved_tenant_id);
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            LOG(ERROR) << "BatchUpsertEnd failed for key[" << i << "] '"
                       << object_metas[i].key << "': " << toString(error);
        }
    }

    if (failure_count == total_keys) {
        RecordBatchFailure(master_batch_put_end_failures_total,
                           master_batch_put_end_failed_items_total,
                           static_cast<int64_t>(failure_count));
    } else if (failure_count != 0) {
        RecordBatchPartialSuccess(master_batch_put_end_partial_successes_total,
                                  master_batch_put_end_failed_items_total,
                                  static_cast<int64_t>(failure_count));
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

std::vector<tl::expected<void, ErrorCode>>
WrappedMasterService::BatchUpsertRevoke(const UUID& client_id,
                                        const std::vector<std::string>& keys,
                                        const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchUpsertRevoke");
    const size_t total_keys = keys.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    RecordBatchRequest(master_batch_put_revoke_requests_total,
                       master_batch_put_revoke_items_total,
                       static_cast<int64_t>(total_keys));

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchUpsertRevoke(client_id, keys,
                                                     resolved_tenant_id);
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            LOG(ERROR) << "BatchUpsertRevoke failed for key[" << i << "] '"
                       << keys[i] << "': " << toString(error);
        }
    }

    if (failure_count == total_keys) {
        RecordBatchFailure(master_batch_put_revoke_failures_total,
                           master_batch_put_revoke_failed_items_total,
                           static_cast<int64_t>(failure_count));
    } else if (failure_count != 0) {
        RecordBatchPartialSuccess(
            master_batch_put_revoke_partial_successes_total,
            master_batch_put_revoke_failed_items_total,
            static_cast<int64_t>(failure_count));
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

tl::expected<void, ErrorCode> WrappedMasterService::Remove(
    const std::string& key, bool force, const std::string& tenant_id) {
    return execute_rpc(
        "Remove",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.Remove(
                                             key, resolved_tenant_id, force);
                                     });
        },
        [&](auto& timer) { timer.LogRequest("key=", key, ", force=", force); },
        [] { master_remove_requests_total.Increment(1); },
        [] { master_remove_failures_total.Increment(1); });
}

tl::expected<long, ErrorCode> WrappedMasterService::RemoveByPrefixes(
    const std::vector<std::string>& prefixes, bool force,
    const std::string& tenant_id) {
    return execute_rpc(
        "RemoveByPrefixes",
        [&] {
            return WithRequestTenant(
                master_service_.IsTenantQuotaEnabled()
                    ? std::string_view(tenant_id)
                    : TenantId::kDefaultValue,
                [&](const TenantId& resolved_tenant_id) {
                    return master_service_.RemoveByPrefixes(
                        prefixes, resolved_tenant_id, force);
                });
        },
        [&](auto& timer) {
            timer.LogRequest("prefix_count=", prefixes.size(),
                             ", force=", force);
        },
        [] { master_remove_by_prefixes_requests_total.Increment(1); },
        [] { master_remove_by_prefixes_failures_total.Increment(1); });
}

tl::expected<long, ErrorCode> WrappedMasterService::RemoveByRegex(
    const std::string& str, bool force, const std::string& tenant_id) {
    return execute_rpc(
        "RemoveByRegex",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.RemoveByRegex(
                                             str, resolved_tenant_id, force);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("regex=", str, ", force=", force);
        },
        [] { master_remove_by_regex_requests_total.Increment(1); },
        [] { master_remove_by_regex_failures_total.Increment(1); });
}

long WrappedMasterService::RemoveAll(bool force, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "RemoveAll");
    timer.LogRequest("action=remove_all_objects, force=", force,
                     ", tenant_id=", tenant_id);
    master_remove_all_requests_total.Increment(1);
    // Empty tenant_id => clear ALL tenants (broadcast SSD signal to every
    // client, overlapping with metadata deletion). A specific tenant_id =>
    // scoped clear (only signal clients owning that tenant's disk replicas).
    if (tenant_id.empty()) {
        long result = master_service_.RemoveAll(force);
        timer.LogResponse("items_removed=", result);
        return result;
    }
    auto resolved_tenant_id = ResolveRequestTenantId(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue);
    if (!resolved_tenant_id) {
        // Keep the legacy scalar wire result; unlike the other tenant-bearing
        // RPCs, RemoveAll cannot propagate an ErrorCode without a wire change.
        LOG(WARNING) << "RemoveAll rejected an invalid tenant id";
        timer.LogResponse("error=", toString(resolved_tenant_id.error()));
        return 0;
    }
    long result = master_service_.RemoveAll(*resolved_tenant_id, force);
    timer.LogResponse("items_removed=", result);
    return result;
}

std::vector<tl::expected<void, ErrorCode>>
WrappedMasterService::BatchUpdateSoftPin(const std::vector<std::string>& keys,
                                         uint64_t ttl_ms,
                                         const std::string& tenant_id) {
    return WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchUpdateSoftPin(keys, resolved_tenant_id,
                                                      ttl_ms);
        });
}

std::vector<tl::expected<void, ErrorCode>> WrappedMasterService::BatchRemove(
    const std::vector<std::string>& keys, bool force,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchRemove");
    const size_t total_keys = keys.size();
    timer.LogRequest("keys_count=", total_keys, ", force=", force);
    master_remove_requests_total.Increment(static_cast<int64_t>(total_keys));

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchRemove(keys, resolved_tenant_id, force);
        });

    size_t failure_count = 0;
    for (const auto& result : results) {
        if (!result.has_value()) {
            failure_count++;
        }
    }
    if (failure_count > 0) {
        master_remove_failures_total.Increment(
            static_cast<int64_t>(failure_count));
    }

    timer.LogResponse("total=", total_keys, ", failures=", failure_count);
    return results;
}

tl::expected<void, ErrorCode> WrappedMasterService::MountSegment(
    const Segment& segment, const UUID& client_id) {
    TestFailPoint::Wait("rpc_mount_segment_before_service");
    return execute_rpc(
        "MountSegment",
        [&] { return master_service_.MountSegment(segment, client_id); },
        [&](auto& timer) {
            timer.LogRequest("base=", segment.base, ", size=", segment.size,
                             ", segment_name=", segment.name,
                             ", id=", segment.id);
        },
        [] { master_mount_segment_requests_total.Increment(1); },
        [] { master_mount_segment_failures_total.Increment(1); });
}

tl::expected<void, ErrorCode> WrappedMasterService::MountNoFSegment(
    const NoFSegment& segment, const UUID& client_id) {
    return execute_rpc(
        "MountNoFSegment",
        [&] { return master_service_.MountNoFSegment(segment, client_id); },
        [&](auto& timer) {
            timer.LogRequest("NoF segment mount: ", "base=", segment.base,
                             ", size=", segment.size,
                             ", segment_name=", segment.name,
                             ", id=", segment.id);
        },
        [] { master_mount_nof_segment_requests_total.Increment(1); },
        [] { master_mount_nof_segment_failures_total.Increment(1); });
}

tl::expected<void, ErrorCode> WrappedMasterService::ReMountSegment(
    const std::vector<Segment>& segments, const UUID& client_id) {
    return execute_rpc(
        "ReMountSegment",
        [&] { return master_service_.ReMountSegment(segments, client_id); },
        [&](auto& timer) {
            timer.LogRequest("segments_count=", segments.size(),
                             ", client_id=", client_id);
        },
        [] { master_remount_segment_requests_total.Increment(1); },
        [] { master_remount_segment_failures_total.Increment(1); });
}

tl::expected<void, ErrorCode> WrappedMasterService::ReMountNoFSegment(
    const std::vector<NoFSegment>& segments, const UUID& client_id) {
    return execute_rpc(
        "ReMountNoFSegment",
        [&] { return master_service_.ReMountNoFSegment(segments, client_id); },
        [&](auto& timer) {
            timer.LogRequest("NoF segment remount: ", "segments_count=",
                             segments.size(), ", client_id=", client_id);
        },
        [] { master_remount_nof_segment_requests_total.Increment(1); },
        [] { master_remount_nof_segment_failures_total.Increment(1); });
}

tl::expected<void, ErrorCode> WrappedMasterService::UnmountSegment(
    const UUID& segment_id, const UUID& client_id) {
    return execute_rpc(
        "UnmountSegment",
        [&] { return master_service_.UnmountSegment(segment_id, client_id); },
        [&](auto& timer) {
            timer.LogRequest("segment_id=", segment_id,
                             ", client_id=", client_id);
        },
        [] { master_unmount_segment_requests_total.Increment(1); },
        [] { master_unmount_segment_failures_total.Increment(1); });
}

tl::expected<void, ErrorCode> WrappedMasterService::GracefulUnmountSegment(
    const UUID& segment_id, const UUID& client_id, uint64_t grace_period_ms) {
    return execute_rpc(
        "GracefulUnmountSegment",
        [&] {
            return master_service_.GracefulUnmountSegment(segment_id, client_id,
                                                          grace_period_ms);
        },
        [&](auto& timer) {
            timer.LogRequest("segment_id=", segment_id,
                             ", client_id=", client_id,
                             ", grace_period_ms=", grace_period_ms);
        },
        [] {
            master_unmount_segment_requests_total.Increment(
                1);  // reuse metric or add new
        },
        [] {
            master_unmount_segment_failures_total.Increment(
                1);  // reuse metric or add new
        });
}

tl::expected<void, ErrorCode> WrappedMasterService::UnmountNoFSegment(
    const UUID& segment_id, const UUID& client_id) {
    return execute_rpc(
        "UnmountNoFSegment",
        [&] {
            return master_service_.UnmountNoFSegment(segment_id, client_id);
        },
        [&](auto& timer) {
            timer.LogRequest("NoF segment unmount: ", "segment_id=", segment_id,
                             ", client_id=", client_id);
        },
        [] { master_unmount_nof_segment_requests_total.Increment(1); },
        [] { master_unmount_nof_segment_failures_total.Increment(1); });
}

tl::expected<std::vector<NoFSegment>, ErrorCode>
WrappedMasterService::GetAllNoFSegments() {
    return execute_rpc(
        "GetAllNoFSegments",
        [&] { return master_service_.GetAllNoFSegments(); },
        [&](auto& timer) { timer.LogRequest("Get all NoF segments"); }, [] {},
        [] {});
}

tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode>
WrappedMasterService::GetNoFSegmentsByName(const std::string& segment_name) {
    return execute_rpc(
        "GetNoFSegmentsByName",
        [&] { return master_service_.GetNoFSegmentsByName(segment_name); },
        [&](auto& timer) { timer.LogRequest("segment_name=", segment_name); },
        [] {}, [] {});
}

tl::expected<CopyStartResponse, ErrorCode> WrappedMasterService::CopyStart(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const std::string& src_segment,
    const std::vector<std::string>& tgt_segments) {
    return execute_rpc(
        "CopyStart",
        [&] {
            return WithWriteTenant(tenant_id,
                                   master_service_.IsTenantQuotaEnabled(),
                                   [&](const TenantId& resolved_tenant_id) {
                                       return master_service_.CopyStart(
                                           client_id, key, resolved_tenant_id,
                                           src_segment, tgt_segments);
                                   });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id,
                             ", src_segment=", src_segment,
                             ", tgt_segments_count=", tgt_segments.size());
        },
        [] { master_copy_start_requests_total.Increment(1); },
        [] { master_copy_start_failures_total.Increment(1); });
}

tl::expected<CopyStartResponse, ErrorCode>
WrappedMasterService::DynamicReplicaCopyStart(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const std::string& src_segment,
    const std::vector<std::string>& tgt_segments,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    return execute_rpc(
        "DynamicReplicaCopyStart",
        [&] {
            return WithWriteTenant(
                tenant_id, master_service_.IsTenantQuotaEnabled(),
                [&](const TenantId& resolved_tenant_id) {
                    return master_service_.CopyStart(
                        client_id, key, resolved_tenant_id, src_segment,
                        tgt_segments, dynamic_replication_lease_id,
                        dynamic_replication_version_epoch);
                });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id,
                             ", src_segment=", src_segment,
                             ", tgt_segments_count=", tgt_segments.size());
        },
        [] { master_copy_start_requests_total.Increment(1); },
        [] { master_copy_start_failures_total.Increment(1); });
}

tl::expected<void, ErrorCode> WrappedMasterService::CopyEnd(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    return execute_rpc(
        "CopyEnd",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.CopyEnd(
                                             client_id, key,
                                             resolved_tenant_id);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id);
        },
        [] { master_copy_end_requests_total.Increment(1); },
        [] { master_copy_end_failures_total.Increment(1); });
}

tl::expected<void, ErrorCode> WrappedMasterService::DynamicReplicaCopyEnd(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    return execute_rpc(
        "DynamicReplicaCopyEnd",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.CopyEnd(
                                             client_id, key, resolved_tenant_id,
                                             dynamic_replication_lease_id,
                                             dynamic_replication_version_epoch);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id);
        },
        [] { master_copy_end_requests_total.Increment(1); },
        [] { master_copy_end_failures_total.Increment(1); });
}

tl::expected<void, ErrorCode> WrappedMasterService::CopyRevoke(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    return execute_rpc(
        "CopyRevoke",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.CopyRevoke(
                                             client_id, key,
                                             resolved_tenant_id);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id);
        },
        [] { master_copy_revoke_requests_total.Increment(1); },
        [] { master_copy_revoke_failures_total.Increment(1); });
}

tl::expected<void, ErrorCode> WrappedMasterService::DynamicReplicaCopyRevoke(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    return execute_rpc(
        "DynamicReplicaCopyRevoke",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.CopyRevoke(
                                             client_id, key, resolved_tenant_id,
                                             dynamic_replication_lease_id,
                                             dynamic_replication_version_epoch);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id);
        },
        [] { master_copy_revoke_requests_total.Increment(1); },
        [] { master_copy_revoke_failures_total.Increment(1); });
}

tl::expected<MoveStartResponse, ErrorCode> WrappedMasterService::MoveStart(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const std::string& src_segment, const std::string& tgt_segment) {
    return execute_rpc(
        "MoveStart",
        [&] {
            return WithWriteTenant(tenant_id,
                                   master_service_.IsTenantQuotaEnabled(),
                                   [&](const TenantId& resolved_tenant_id) {
                                       return master_service_.MoveStart(
                                           client_id, key, resolved_tenant_id,
                                           src_segment, tgt_segment);
                                   });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id,
                             ", src_segment=", src_segment,
                             ", tgt_segment=", tgt_segment);
        },
        [] { master_move_start_requests_total.Increment(1); },
        [] { master_move_start_failures_total.Increment(1); });
}

tl::expected<void, ErrorCode> WrappedMasterService::MoveEnd(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    return execute_rpc(
        "MoveEnd",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.MoveEnd(
                                             client_id, key,
                                             resolved_tenant_id);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id);
        },
        [] { master_move_end_requests_total.Increment(1); },
        [] { master_move_end_failures_total.Increment(1); });
}

tl::expected<void, ErrorCode> WrappedMasterService::MoveRevoke(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    return execute_rpc(
        "MoveRevoke",
        [&] {
            return WithRequestTenant(master_service_.IsTenantQuotaEnabled()
                                         ? std::string_view(tenant_id)
                                         : TenantId::kDefaultValue,
                                     [&](const TenantId& resolved_tenant_id) {
                                         return master_service_.MoveRevoke(
                                             client_id, key,
                                             resolved_tenant_id);
                                     });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id);
        },
        [] { master_move_revoke_requests_total.Increment(1); },
        [] { master_move_revoke_failures_total.Increment(1); });
}

std::vector<tl::expected<void, ErrorCode>>
WrappedMasterService::BatchRevokeSharedKv(
    const UUID& client_id, const std::vector<SharedKvObjectRef>& objects,
    ReplicaType replica_type, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchRevokeSharedKv");
    RecordBatchRequest(master_batch_put_revoke_requests_total,
                       master_batch_put_revoke_items_total,
                       static_cast<int64_t>(objects.size()));
    timer.LogRequest("client_id=", client_id,
                     ", objects_count=", objects.size());
    auto results = WithRequestTenantBatch(
        tenant_id, objects.size(), [&](const TenantId& tenant) {
            std::vector<tl::expected<void, ErrorCode>> results;
            results.reserve(objects.size());
            for (const auto& object : objects) {
                results.push_back(master_service_.PutRevoke(
                    client_id, object.key, tenant, replica_type,
                    object.allocation_id));
                if (!results.back())
                    RecordBatchFailure(
                        master_batch_put_revoke_failures_total,
                        master_batch_put_revoke_failed_items_total, 1);
            }
            return results;
        });
    timer.LogResponse("result=", results.size(), " operations");
    return results;
}

std::vector<tl::expected<void, ErrorCode>>
WrappedMasterService::BatchFinishLocalDiskPut(
    const UUID& client_id, const std::vector<LocalDiskObjectRef>& objects,
    bool commit, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchFinishLocalDiskPut");
    const size_t total = objects.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total,
                     ", commit=", commit);
    const auto req_tenant = master_service_.IsTenantQuotaEnabled()
                                ? std::string_view(tenant_id)
                                : TenantId::kDefaultValue;
    auto results = WithRequestTenantBatch(
        req_tenant, total, [&](const TenantId& resolved) {
            return master_service_.BatchFinishLocalDiskPut(client_id, objects,
                                                           commit, resolved);
        });
    BatchErrorLogSampler error_logs("BatchFinishLocalDiskPut");
    size_t failures = 0;
    const char* mode = commit ? "commit" : "revoke";
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            ++failures;
            error_logs.Record(i, objects[i].key, results[i].error(), mode);
        }
    }
    error_logs.FlushSummary();
    if (total > 0) {
        const auto total_count = static_cast<int64_t>(total);
        const auto failure_count = static_cast<int64_t>(failures);
        if (commit) {
            RecordBatchRequest(master_batch_put_end_requests_total,
                               master_batch_put_end_items_total, total_count);
            if (failures == total) {
                RecordBatchFailure(master_batch_put_end_failures_total,
                                   master_batch_put_end_failed_items_total,
                                   failure_count);
            } else if (failures > 0) {
                RecordBatchPartialSuccess(
                    master_batch_put_end_partial_successes_total,
                    master_batch_put_end_failed_items_total, failure_count);
            }
        } else {
            RecordBatchRequest(master_batch_put_revoke_requests_total,
                               master_batch_put_revoke_items_total,
                               total_count);
            if (failures == total) {
                RecordBatchFailure(master_batch_put_revoke_failures_total,
                                   master_batch_put_revoke_failed_items_total,
                                   failure_count);
            } else if (failures > 0) {
                RecordBatchPartialSuccess(
                    master_batch_put_revoke_partial_successes_total,
                    master_batch_put_revoke_failed_items_total, failure_count);
            }
        }
    }
    timer.LogResponse("result=", results.size(),
                      " operations, failures=", failures);
    return results;
}

tl::expected<void, ErrorCode> WrappedMasterService::InvalidateSharedKv(
    const std::string& key, const std::string& tenant_id,
    uint64_t expected_allocation_id) {
    return execute_rpc(
        "InvalidateSharedKv",
        [&] {
            return WithRequestTenant(tenant_id, [&](const TenantId& resolved) {
                return master_service_.InvalidateSharedKv(
                    key, resolved, expected_allocation_id);
            });
        },
        [&](auto& timer) {
            timer.LogRequest("key=", key, ", tenant_id=", tenant_id,
                             ", allocation_id=", expected_allocation_id);
        },
        // TODO: add request and failure counters for InvalidateSharedKv.
        [] {}, [] {});
}

tl::expected<void, ErrorCode> WrappedMasterService::EvictDiskReplica(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    ReplicaType replica_type) {
    return execute_rpc(
        "EvictDiskReplica",
        [&] {
            return WithRequestTenant(
                master_service_.IsTenantQuotaEnabled()
                    ? std::string_view(tenant_id)
                    : TenantId::kDefaultValue,
                [&](const TenantId& resolved_tenant_id) {
                    return master_service_.EvictDiskReplica(
                        client_id, key, resolved_tenant_id, replica_type);
                });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id,
                             ", replica_type=", replica_type);
        },
        [] { master_evict_disk_replica_requests_total.Increment(1); },
        [] { master_evict_disk_replica_failures_total.Increment(1); });
}

tl::expected<bool, ErrorCode> WrappedMasterService::EvictDiskReplicaIfCurrent(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    ReplicaType replica_type, ReplicaID expected_replica_id) {
    return execute_rpc(
        "EvictDiskReplicaIfCurrent",
        [&] {
            return WithRequestTenant(
                master_service_.IsTenantQuotaEnabled()
                    ? std::string_view(tenant_id)
                    : TenantId::kDefaultValue,
                [&](const TenantId& resolved_tenant_id) {
                    return master_service_.EvictDiskReplicaIfCurrent(
                        client_id, key, resolved_tenant_id, replica_type,
                        expected_replica_id);
                });
        },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", key=", key,
                             ", tenant_id=", tenant_id,
                             ", replica_type=", replica_type,
                             ", expected_replica_id=", expected_replica_id);
        },
        [] { master_evict_disk_replica_requests_total.Increment(1); },
        [] { master_evict_disk_replica_failures_total.Increment(1); });
}

std::vector<tl::expected<void, ErrorCode>>
WrappedMasterService::BatchEvictDiskReplica(
    const UUID& client_id, const std::vector<std::string>& keys,
    const std::string& tenant_id, ReplicaType replica_type) {
    ScopedVLogTimer timer(1, "BatchEvictDiskReplica");
    const size_t total_keys = keys.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys,
                     ", tenant_id=", tenant_id,
                     ", replica_type=", replica_type);
    master_evict_disk_replica_requests_total.Increment(1);

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchEvictDiskReplica(
                client_id, keys, resolved_tenant_id, replica_type);
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            LOG(WARNING) << "BatchEvictDiskReplica failed for key[" << i
                         << "] '" << keys[i]
                         << "': " << toString(results[i].error());
        }
    }
    if (failure_count > 0) {
        master_evict_disk_replica_failures_total.Increment(1);
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

std::vector<tl::expected<void, ErrorCode>>
WrappedMasterService::BatchEvictLocalDiskBuckets(
    const UUID& client_id, const std::vector<std::string>& scoped_keys,
    const std::vector<uint32_t>& bucket_ends) {
    master_evict_disk_replica_requests_total.Increment(1);
    auto results = master_service_.BatchEvictLocalDiskBuckets(
        client_id, scoped_keys, bucket_ends);
    for (const auto& result : results) {
        if (!result && result.error() != ErrorCode::OBJECT_HAS_LEASE &&
            result.error() != ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS) {
            master_evict_disk_replica_failures_total.Increment(1);
            break;
        }
    }
    return results;
}

tl::expected<UUID, ErrorCode> WrappedMasterService::CreateCopyTask(
    const std::string& key, const std::string& tenant_id,
    const std::vector<std::string>& targets) {
    return execute_rpc(
        "CreateCopyTask",
        [&] {
            return WithWriteTenant(tenant_id,
                                   master_service_.IsTenantQuotaEnabled(),
                                   [&](const TenantId& resolved_tenant_id) {
                                       return master_service_.CreateCopyTask(
                                           key, resolved_tenant_id, targets);
                                   });
        },
        [&](auto& timer) {
            timer.LogRequest("key=", key, ", tenant_id=", tenant_id,
                             ", targets_size=", targets.size());
        },
        [] { master_create_copy_task_requests_total.Increment(1); },
        [] { master_create_copy_task_failures_total.Increment(1); });
}

tl::expected<UUID, ErrorCode> WrappedMasterService::CreateMoveTask(
    const std::string& key, const std::string& tenant_id,
    const std::string& source, const std::string& target) {
    return execute_rpc(
        "CreateMoveTask",
        [&] {
            return WithWriteTenant(
                tenant_id, master_service_.IsTenantQuotaEnabled(),
                [&](const TenantId& resolved_tenant_id) {
                    return master_service_.CreateMoveTask(
                        key, resolved_tenant_id, source, target);
                });
        },
        [&](auto& timer) {
            timer.LogRequest("key=", key, ", tenant_id=", tenant_id,
                             ", source=", source, ", target=", target);
        },
        [] { master_create_move_task_requests_total.Increment(1); },
        [] { master_create_move_task_failures_total.Increment(1); });
}

tl::expected<QueryTaskResponse, ErrorCode> WrappedMasterService::QueryTask(
    const UUID& task_id) {
    return execute_rpc(
        "QueryTask", [&] { return master_service_.QueryTask(task_id); },
        [&](auto& timer) { timer.LogRequest("task_id=", task_id); },
        [] { master_query_task_requests_total.Increment(1); },
        [] { master_query_task_failures_total.Increment(1); });
}

tl::expected<ListTasksResponse, ErrorCode> WrappedMasterService::ListTasks(
    const TaskListRequest& request) {
    auto scoped_request = request;
    if (!master_service_.IsTenantQuotaEnabled()) {
        scoped_request.tenant_id = TenantId::kDefaultValue;
    }
    return master_service_.ListTasks(scoped_request);
}

tl::expected<std::vector<TaskAssignment>, ErrorCode>
WrappedMasterService::FetchTasks(const UUID& client_id, size_t batch_size) {
    return execute_rpc(
        "FetchTasks",
        [&] { return master_service_.FetchTasks(client_id, batch_size); },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id,
                             ", batch_size=", batch_size);
        },
        [] { master_fetch_tasks_requests_total.Increment(1); },
        [] { master_fetch_tasks_failures_total.Increment(1); });
}

tl::expected<void, ErrorCode> WrappedMasterService::MarkTaskToComplete(
    const UUID& client_id, const TaskCompleteRequest& request) {
    return execute_rpc(
        "MarkTaskToComplete",
        [&] { return master_service_.MarkTaskToComplete(client_id, request); },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", task_id=", request.id);
        },
        [] { master_update_task_requests_total.Increment(1); },
        [] { master_update_task_failures_total.Increment(1); });
}

tl::expected<ListDrainJobsResponse, ErrorCode>
WrappedMasterService::ListDrainJobs(const DrainJobListRequest& request) {
    return master_service_.ListDrainJobs(request);
}

tl::expected<void, ErrorCode> WrappedMasterService::CancelTask(
    const UUID& task_id, const std::string& tenant_id) {
    return WithRequestTenant(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        [&](const TenantId& resolved) {
            return master_service_.CancelTask(task_id, resolved);
        });
}

tl::expected<bool, ErrorCode> WrappedMasterService::IsTaskCancellationRequested(
    const UUID& client_id, const UUID& task_id) {
    return master_service_.IsTaskCancellationRequested(client_id, task_id);
}

tl::expected<std::string, ErrorCode> WrappedMasterService::GetFsdir() {
    ScopedVLogTimer timer(1, "GetFsdir");
    timer.LogRequest("action=get_fsdir");

    auto result = master_service_.GetFsdir();

    timer.LogResponseExpected(result);
    return result;
}

tl::expected<GetStorageConfigResponse, ErrorCode>
WrappedMasterService::GetStorageConfig() {
    ScopedVLogTimer timer(1, "GetStorageConfig");
    timer.LogRequest("action=get_storage_config");

    auto result = master_service_.GetStorageConfig();

    timer.LogResponseExpected(result);
    return result;
}

tl::expected<PingResponse, ErrorCode> WrappedMasterService::Ping(
    const UUID& client_id) {
    ScopedVLogTimer timer(1, "Ping");
    timer.LogRequest("client_id=", client_id);

    master_ping_requests_total.Increment(1);

    auto result = master_service_.Ping(client_id);

    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::string, ErrorCode> WrappedMasterService::ServiceReady() {
    return GetMooncakeStoreVersion();
}

TieredStorageUsageSnapshot WrappedMasterService::GetStorageUsageSnapshot()
    const {
    return master_service_.GetStorageUsageSnapshot();
}

tl::expected<std::vector<TenantQuotaSnapshot>, ErrorCode>
WrappedMasterService::ListTenantQuotaSnapshots() {
    const TenantQuotaPolicy* quota = master_service_.tenant_quota_policy();
    if (quota == nullptr) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return quota->ListSnapshots();
}

tl::expected<TenantQuotaSnapshot, ErrorCode>
WrappedMasterService::GetTenantQuotaSnapshot(const std::string& tenant_id) {
    const TenantQuotaPolicy* quota = master_service_.tenant_quota_policy();
    if (quota == nullptr) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return WithRequestTenant(
        tenant_id,
        [&](const TenantId& resolved_tenant_id)
            -> tl::expected<TenantQuotaSnapshot, ErrorCode> {
            auto snapshot = quota->GetSnapshot(resolved_tenant_id);
            if (!snapshot.has_value()) {
                return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
            }
            return snapshot.value();
        });
}

tl::expected<TenantQuotaSnapshot, ErrorCode>
WrappedMasterService::UpsertTenantQuotaPolicy(const std::string& tenant_id,
                                              uint64_t requested_quota_bytes) {
    TenantQuotaPolicy* quota = master_service_.tenant_quota_policy();
    if (quota == nullptr) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (tenant_id.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    TenantId resolved_tenant_id(tenant_id);
    if (!resolved_tenant_id.IsValid()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return quota->UpsertPolicy(resolved_tenant_id, requested_quota_bytes);
}

tl::expected<std::optional<TenantQuotaSnapshot>, ErrorCode>
WrappedMasterService::DeleteTenantQuotaPolicy(const std::string& tenant_id) {
    TenantQuotaPolicy* quota = master_service_.tenant_quota_policy();
    if (quota == nullptr) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    if (tenant_id.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    TenantId resolved_tenant_id(tenant_id);
    if (!resolved_tenant_id.IsValid()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return master_service_.DeleteTenantQuotaPolicy(resolved_tenant_id);
}

tl::expected<uint64_t, ErrorCode>
WrappedMasterService::GetTenantQuotaAllocatableCapacityBytes() {
    const TenantQuotaPolicy* quota = master_service_.tenant_quota_policy();
    if (quota == nullptr) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }
    return quota->AllocatableCapacityBytes();
}

tl::expected<std::vector<std::string>, ErrorCode>
WrappedMasterService::GetAllKeysForAdmin() {
    // Compatibility endpoint: /get_all_keys historically listed only the
    // default tenant's keys.
    return master_service_.GetAllKeys(TenantId::Default());
}

tl::expected<std::vector<std::string>, ErrorCode>
WrappedMasterService::GetAllSegmentsForAdmin() {
    return master_service_.GetAllSegments();
}

tl::expected<std::vector<MasterService::SegmentDetailInfo>, ErrorCode>
WrappedMasterService::GetSegmentsDetailForAdmin() {
    return master_service_.GetSegmentsDetail();
}

tl::expected<std::pair<uint64_t, uint64_t>, ErrorCode>
WrappedMasterService::QuerySegmentForAdmin(const std::string& segment) {
    return master_service_.QuerySegments(segment);
}

tl::expected<void, ErrorCode> WrappedMasterService::MountLocalDiskSegment(
    const UUID& client_id, bool enable_offloading,
    const std::string& write_endpoint) {
    ScopedVLogTimer timer(1, "MountLocalDiskSegment");
    timer.LogRequest("action=mount_local_disk_segment");
    LOG(INFO) << "Mount local disk segment with client id is : " << client_id
              << ", enable offloading is: " << enable_offloading;
    auto result = master_service_.MountLocalDiskSegment(
        client_id, enable_offloading, write_endpoint);

    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> WrappedMasterService::UnmountLocalDiskSegment(
    const UUID& client_id) {
    ScopedVLogTimer timer(1, "UnmountLocalDiskSegment");
    timer.LogRequest("action=unmount_local_disk_segment");
    LOG(INFO) << "Unmount local disk segment with client id is : " << client_id;
    auto result = master_service_.UnmountLocalDiskSegment(client_id);

    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::vector<OffloadTaskItem>, ErrorCode>
WrappedMasterService::OffloadObjectHeartbeat(const UUID& client_id,
                                             bool enable_offloading) {
    ScopedVLogTimer timer(1, "OffloadObjectHeartbeat");
    timer.LogRequest("action=offload_object_heartbeat");
    auto result =
        master_service_.OffloadObjectHeartbeat(client_id, enable_offloading);
    return result;
}

tl::expected<bool, ErrorCode> WrappedMasterService::PollRemoveAll(
    const UUID& client_id) {
    ScopedVLogTimer timer(1, "PollRemoveAll");
    timer.LogRequest("client_id=", client_id);
    auto result = master_service_.PollRemoveAll(client_id);
    timer.LogResponse("should_remove_all=",
                      result.has_value() ? result.value() : false);
    return result;
}

tl::expected<void, ErrorCode> WrappedMasterService::ReportSsdCapacity(
    const UUID& client_id, int64_t ssd_total_capacity_bytes) {
    ScopedVLogTimer timer(1, "ReportSsdCapacity");
    timer.LogRequest("client_id=", client_id,
                     ", ssd_total_capacity_bytes=", ssd_total_capacity_bytes);
    return master_service_.ReportSsdCapacity(client_id,
                                             ssd_total_capacity_bytes);
}

tl::expected<void, ErrorCode> WrappedMasterService::NotifyOffloadSuccess(
    const UUID& client_id, const std::vector<OffloadTaskItem>& tasks,
    const std::vector<StorageObjectMetadata>& metadatas) {
    ScopedVLogTimer timer(1, "NotifyOffloadSuccess");
    timer.LogRequest("action=notify_offload_success");

    for (const auto& task : tasks) {
        auto tenant_id =
            ResolveRequestTenantId(master_service_.IsTenantQuotaEnabled()
                                       ? std::string_view(task.tenant_id)
                                       : TenantId::kDefaultValue);
        if (!tenant_id) {
            auto result = tl::expected<void, ErrorCode>(
                tl::make_unexpected(tenant_id.error()));
            timer.LogResponseExpected(result);
            return result;
        }
    }

    auto result =
        master_service_.NotifyOffloadSuccess(client_id, tasks, metadatas);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::vector<PromotionTaskItem>, ErrorCode>
WrappedMasterService::PromotionObjectHeartbeat(const UUID& client_id) {
    ScopedVLogTimer timer(1, "PromotionObjectHeartbeat");
    timer.LogRequest("action=promotion_object_heartbeat");
    return master_service_.PromotionObjectHeartbeat(client_id);
}

tl::expected<void, ErrorCode> WrappedMasterService::RegisterPrefetchTask(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "RegisterPrefetchTask");
    timer.LogRequest("action=register_prefetch_task");
    auto result = WithRequestTenant(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        [&](const TenantId& resolved_tenant_id) {
            return master_service_.RegisterPrefetchTask(client_id, key,
                                                        resolved_tenant_id);
        });
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<PromotionAllocStartResponse, ErrorCode>
WrappedMasterService::PromotionAllocStart(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    uint64_t size, const std::vector<std::string>& preferred_segments) {
    ScopedVLogTimer timer(1, "PromotionAllocStart");
    timer.LogRequest("action=promotion_alloc_start");
    auto result = WithWriteTenant(
        tenant_id, master_service_.IsTenantQuotaEnabled(),
        [&](const TenantId& resolved_tenant_id) {
            return master_service_.PromotionAllocStart(
                client_id, key, resolved_tenant_id, size, preferred_segments);
        });
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> WrappedMasterService::NotifyPromotionSuccess(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "NotifyPromotionSuccess");
    timer.LogRequest("action=notify_promotion_success");
    auto result = WithRequestTenant(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        [&](const TenantId& resolved_tenant_id) {
            return master_service_.NotifyPromotionSuccess(client_id, key,
                                                          resolved_tenant_id);
        });
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<void, ErrorCode> WrappedMasterService::NotifyPromotionFailure(
    const UUID& client_id, const std::string& key,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "NotifyPromotionFailure");
    timer.LogRequest("action=notify_promotion_failure");
    auto result = WithRequestTenant(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        [&](const TenantId& resolved_tenant_id) {
            return master_service_.NotifyPromotionFailure(client_id, key,
                                                          resolved_tenant_id);
        });
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<int, ErrorCode> WrappedMasterService::GetDfsShardCount() const {
    return master_service_.GetDfsShardCount();
}

tl::expected<int, ErrorCode> WrappedMasterService::ExpandDfsShards(
    int shard_count) {
    return master_service_.ExpandDfsShards(shard_count);
}

tl::expected<UUID, ErrorCode> WrappedMasterService::CreateDrainJob(
    const CreateDrainJobRequest& request) {
    return master_service_.CreateDrainJob(request);
}

tl::expected<UUID, ErrorCode> WrappedMasterService::CreateTimedDrainJob(
    const CreateDrainJobRequest& request, uint64_t timeout_ms) {
    return master_service_.CreateTimedDrainJob(request, timeout_ms);
}

tl::expected<QueryJobResponse, ErrorCode> WrappedMasterService::QueryDrainJob(
    const UUID& job_id) {
    return master_service_.QueryDrainJob(job_id);
}

tl::expected<void, ErrorCode> WrappedMasterService::CancelDrainJob(
    const UUID& job_id) {
    return master_service_.CancelDrainJob(job_id);
}

tl::expected<SegmentStatus, ErrorCode> WrappedMasterService::QuerySegmentStatus(
    const std::string& segment_name) {
    return master_service_.QuerySegmentStatus(segment_name);
}

tl::expected<SegmentStatus, ErrorCode>
WrappedMasterService::QuerySegmentStatusById(const UUID& segment_id) {
    return master_service_.QuerySegmentStatusById(segment_id);
}

tl::expected<void, ErrorCode> WrappedMasterService::SetSegmentStatus(
    const std::string& segment_name, SegmentStatus status) {
    return master_service_.SetSegmentStatus(segment_name, status);
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WrappedMasterService::BeginWeightImport(const BeginWeightImportRequest& request,
                                        const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), true,
        [this](const auto& bound) {
            return master_service_.BeginWeightImport(bound);
        });
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WrappedMasterService::CommitWeightImport(
    const CommitWeightImportRequest& request, const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), true,
        [this](const auto& bound) {
            return master_service_.CommitWeightImport(bound);
        });
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WrappedMasterService::AbortWeightImport(const AbortWeightImportRequest& request,
                                        const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), true,
        [this](const auto& bound) {
            return master_service_.AbortWeightImport(bound);
        });
}

WeightMetadataStore::Result<WeightRevisionView>
WrappedMasterService::GetWeightRevision(const GetWeightRevisionRequest& request,
                                        const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), false,
        [this](const auto& bound) {
            return master_service_.GetWeightRevision(bound);
        });
}

WeightMetadataStore::Result<ListWeightRevisionsResponse>
WrappedMasterService::ListWeightRevisions(
    const ListWeightRevisionsRequest& request, const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), false,
        [this](const auto& bound) {
            return master_service_.ListWeightRevisions(bound);
        });
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WrappedMasterService::UpdateWeightPolicy(
    const UpdateWeightPolicyRequest& request, const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), true,
        [this](const auto& bound) {
            return master_service_.UpdateWeightPolicy(bound);
        });
}

WeightMetadataStore::Result<WeightRevisionLease>
WrappedMasterService::AcquireWeightRevisionLease(
    const AcquireWeightRevisionLeaseRequest& request,
    const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), true,
        [this](const auto& bound) {
            return master_service_.AcquireWeightRevisionLease(bound);
        });
}

WeightMetadataStore::Result<WeightRevisionLease>
WrappedMasterService::RenewWeightRevisionLease(
    const RenewWeightRevisionLeaseRequest& request,
    const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), true,
        [this](const auto& bound) {
            return master_service_.RenewWeightRevisionLease(bound);
        });
}

WeightMetadataStore::Result<void>
WrappedMasterService::ReleaseWeightRevisionLease(
    const ReleaseWeightRevisionLeaseRequest& request,
    const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), true,
        [this](const auto& bound) {
            return master_service_.ReleaseWeightRevisionLease(bound);
        });
}

WeightMetadataStore::Result<WeightResidencyOperation>
WrappedMasterService::StartWeightResidencyOperation(
    const StartWeightResidencyOperationRequest& request,
    const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), true,
        [this](const auto& bound) {
            return master_service_.StartWeightResidencyOperation(bound);
        });
}

WeightMetadataStore::Result<WeightResidencyOperation>
WrappedMasterService::QueryWeightOperation(
    const QueryWeightOperationRequest& request, const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), false,
        [this](const auto& bound) {
            return master_service_.QueryWeightOperation(bound);
        });
}

WeightMetadataStore::Result<WeightRevisionMetadata>
WrappedMasterService::DeleteWeightRevision(
    const DeleteWeightRevisionRequest& request, const std::string& tenant_id) {
    return WithWeightRequestTenant(
        request, tenant_id, master_service_.IsTenantQuotaEnabled(), true,
        [this](const auto& bound) {
            return master_service_.DeleteWeightRevision(bound);
        });
}

bool WrappedMasterService::KvEventsEnabled() const {
    return master_service_.KvEventsEnabled();
}

KvEventPublisher::Stats WrappedMasterService::GetKvEventStats() const {
    return master_service_.GetKvEventStats();
}

tl::expected<void, ErrorCode> WrappedMasterService::RestoreFromStandby(
    const std::vector<StandbyObjectEntry>& objects,
    uint64_t initial_oplog_sequence_id,
    const std::vector<StandbySegmentInfo>& segments,
    const WeightMetadataSnapshot& weight_metadata) {
    return master_service_.RestoreFromStandbySnapshot(
        objects, initial_oplog_sequence_id, segments, weight_metadata);
}

tl::expected<void, ErrorCode>
WrappedMasterService::RestoreFromBatchOpLogPromotion(
    const BatchOpLogPromotionHandoff& handoff, size_t chunk_object_count) {
    return master_service_.RestoreFromBatchOpLogPromotion(handoff,
                                                          chunk_object_count);
}

tl::expected<void, ErrorCode>
WrappedMasterService::RestoreFromBatchOpLogPromotion(
    const StandbyMetadataStore& metadata_store, DurablePrefix applied_cursor,
    const std::vector<StandbySegmentInfo>& segments, ReplicaID max_replica_id,
    size_t chunk_object_count) {
    return master_service_.RestoreFromBatchOpLogPromotion(
        metadata_store, applied_cursor, segments, max_replica_id,
        chunk_object_count);
}

namespace {

template <auto ContractMethod, auto ImplMethod>
constexpr bool VerifyMasterRpcContractBinding() {
    static_assert(
        std::is_same_v<::util::function_return_type_t<decltype(ContractMethod)>,
                       ::util::function_return_type_t<decltype(ImplMethod)>>,
        "Return type mismatch between MasterRpcContract and "
        "WrappedMasterService");
    static_assert(
        std::is_same_v<::util::function_parameters_t<decltype(ContractMethod)>,
                       ::util::function_parameters_t<decltype(ImplMethod)>>,
        "Parameter type mismatch between MasterRpcContract and "
        "WrappedMasterService");
    static_assert(
        coro_rpc::func_id<ContractMethod>() == coro_rpc::func_id<ImplMethod>(),
        "Wire func_id mismatch between MasterRpcContract and "
        "WrappedMasterService");
    return true;
}

// CalcCacheStats is declared on MasterRpcContract and called by MasterClient
// but is not registered in RegisterRpcService; keep its signature and wire ID
// verified explicitly.
static_assert(
    VerifyMasterRpcContractBinding<&MasterRpcContract::CalcCacheStats,
                                   &WrappedMasterService::CalcCacheStats>());

template <auto ContractMethod, auto ImplMethod, typename Service>
void RegisterInlineContractHandler(coro_rpc::coro_rpc_server& server,
                                   Service& service) {
    static_assert(VerifyMasterRpcContractBinding<ContractMethod, ImplMethod>());
    server.register_handler<ImplMethod>(&service,
                                        coro_rpc::func_id<ContractMethod>());
}

template <auto ContractMethod, auto ImplMethod, typename Service>
void RegisterPooledContractHandler(coro_rpc::coro_rpc_server& server,
                                   Service& service,
                                   RpcWorkerPool* worker_pool) {
    static_assert(VerifyMasterRpcContractBinding<ContractMethod, ImplMethod>());
    constexpr uint32_t kRouteKey = coro_rpc::func_id<ContractMethod>();
    if (worker_pool == nullptr) {
        server.register_handler<ImplMethod>(&service, kRouteKey);
        return;
    }
    worker_pool->Register<ImplMethod>(server, service, kRouteKey);
}

}  // namespace

void RegisterRpcService(coro_rpc::coro_rpc_server& server,
                        WrappedMasterService& wrapped_master_service,
                        RpcWorkerPool* worker_pool) {
#define MOONCAKE_REGISTER_INLINE_RPC(Method)                      \
    RegisterInlineContractHandler<&MasterRpcContract::Method,     \
                                  &WrappedMasterService::Method>( \
        server, wrapped_master_service)
#define MOONCAKE_REGISTER_POOLED_RPC(Method)                      \
    RegisterPooledContractHandler<&MasterRpcContract::Method,     \
                                  &WrappedMasterService::Method>( \
        server, wrapped_master_service, worker_pool)

    MOONCAKE_REGISTER_INLINE_RPC(Ping);
    MOONCAKE_REGISTER_INLINE_RPC(ServiceReady);

    MOONCAKE_REGISTER_POOLED_RPC(ExistKey);
    MOONCAKE_REGISTER_POOLED_RPC(ProbeKey);
    MOONCAKE_REGISTER_POOLED_RPC(BatchQueryIp);
    MOONCAKE_REGISTER_POOLED_RPC(BatchReplicaClear);
    MOONCAKE_REGISTER_POOLED_RPC(GetReplicaListByRegex);
    MOONCAKE_REGISTER_POOLED_RPC(GetReplicaList);
    MOONCAKE_REGISTER_POOLED_RPC(BatchGetReplicaList);
    MOONCAKE_REGISTER_POOLED_RPC(BatchPiecePutStart);
    MOONCAKE_REGISTER_POOLED_RPC(BatchPiecePutFinish);
    MOONCAKE_REGISTER_POOLED_RPC(PutStart);
    MOONCAKE_REGISTER_POOLED_RPC(ValidateColdWrite);
    MOONCAKE_REGISTER_POOLED_RPC(FinishColdWrite);
    MOONCAKE_REGISTER_POOLED_RPC(ReattachColdWrite);
    MOONCAKE_REGISTER_POOLED_RPC(PutEnd);
    MOONCAKE_REGISTER_POOLED_RPC(PutRevoke);
    MOONCAKE_REGISTER_POOLED_RPC(BatchPutStart);
    MOONCAKE_REGISTER_POOLED_RPC(BatchPutEnd);
    MOONCAKE_REGISTER_POOLED_RPC(BatchPutRevoke);
    MOONCAKE_REGISTER_POOLED_RPC(UpsertStart);
    MOONCAKE_REGISTER_POOLED_RPC(UpsertEnd);
    MOONCAKE_REGISTER_POOLED_RPC(UpsertRevoke);
    MOONCAKE_REGISTER_POOLED_RPC(BatchUpsertStart);
    MOONCAKE_REGISTER_POOLED_RPC(BatchUpsertEnd);
    MOONCAKE_REGISTER_POOLED_RPC(BatchUpsertRevoke);
    MOONCAKE_REGISTER_POOLED_RPC(Remove);
    MOONCAKE_REGISTER_POOLED_RPC(RemoveByPrefixes);
    MOONCAKE_REGISTER_POOLED_RPC(RemoveByRegex);
    MOONCAKE_REGISTER_POOLED_RPC(RemoveAll);
    MOONCAKE_REGISTER_POOLED_RPC(BatchUpdateSoftPin);
    MOONCAKE_REGISTER_POOLED_RPC(BatchRemove);
    MOONCAKE_REGISTER_POOLED_RPC(MountSegment);
    MOONCAKE_REGISTER_POOLED_RPC(MountNoFSegment);
    MOONCAKE_REGISTER_POOLED_RPC(ReMountSegment);
    MOONCAKE_REGISTER_POOLED_RPC(ReMountNoFSegment);
    MOONCAKE_REGISTER_POOLED_RPC(UnmountSegment);
    MOONCAKE_REGISTER_POOLED_RPC(GracefulUnmountSegment);
    MOONCAKE_REGISTER_POOLED_RPC(UnmountNoFSegment);
    MOONCAKE_REGISTER_POOLED_RPC(GetAllNoFSegments);
    MOONCAKE_REGISTER_POOLED_RPC(GetNoFSegmentsByName);
    MOONCAKE_REGISTER_POOLED_RPC(GetFsdir);
    MOONCAKE_REGISTER_POOLED_RPC(QuerySegmentStatus);
    MOONCAKE_REGISTER_POOLED_RPC(QuerySegmentStatusById);
    MOONCAKE_REGISTER_POOLED_RPC(GetStorageConfig);
    MOONCAKE_REGISTER_POOLED_RPC(BatchExistKey);
    MOONCAKE_REGISTER_POOLED_RPC(BatchProbeKey);
    MOONCAKE_REGISTER_POOLED_RPC(MountLocalDiskSegment);
    MOONCAKE_REGISTER_POOLED_RPC(UnmountLocalDiskSegment);
    MOONCAKE_REGISTER_POOLED_RPC(OffloadObjectHeartbeat);
    MOONCAKE_REGISTER_POOLED_RPC(ReportSsdCapacity);
    MOONCAKE_REGISTER_POOLED_RPC(NotifyOffloadSuccess);
    MOONCAKE_REGISTER_POOLED_RPC(PromotionObjectHeartbeat);
    MOONCAKE_REGISTER_POOLED_RPC(PromotionAllocStart);
    MOONCAKE_REGISTER_POOLED_RPC(NotifyPromotionSuccess);
    MOONCAKE_REGISTER_POOLED_RPC(NotifyPromotionFailure);
    MOONCAKE_REGISTER_POOLED_RPC(CopyStart);
    MOONCAKE_REGISTER_POOLED_RPC(DynamicReplicaCopyStart);
    MOONCAKE_REGISTER_POOLED_RPC(CopyEnd);
    MOONCAKE_REGISTER_POOLED_RPC(DynamicReplicaCopyEnd);
    MOONCAKE_REGISTER_POOLED_RPC(CopyRevoke);
    MOONCAKE_REGISTER_POOLED_RPC(DynamicReplicaCopyRevoke);
    MOONCAKE_REGISTER_POOLED_RPC(MoveStart);
    MOONCAKE_REGISTER_POOLED_RPC(MoveEnd);
    MOONCAKE_REGISTER_POOLED_RPC(MoveRevoke);
    MOONCAKE_REGISTER_POOLED_RPC(BatchRevokeSharedKv);
    MOONCAKE_REGISTER_POOLED_RPC(BatchFinishLocalDiskPut);
    MOONCAKE_REGISTER_POOLED_RPC(InvalidateSharedKv);
    MOONCAKE_REGISTER_POOLED_RPC(EvictDiskReplica);
    MOONCAKE_REGISTER_POOLED_RPC(EvictDiskReplicaIfCurrent);
    MOONCAKE_REGISTER_POOLED_RPC(BatchEvictDiskReplica);
    MOONCAKE_REGISTER_POOLED_RPC(BatchEvictLocalDiskBuckets);
    MOONCAKE_REGISTER_POOLED_RPC(PollRemoveAll);
    MOONCAKE_REGISTER_POOLED_RPC(CreateCopyTask);
    MOONCAKE_REGISTER_POOLED_RPC(CreateMoveTask);
    MOONCAKE_REGISTER_POOLED_RPC(QueryTask);
    MOONCAKE_REGISTER_POOLED_RPC(CreateDrainJob);
    MOONCAKE_REGISTER_POOLED_RPC(CreateTimedDrainJob);
    MOONCAKE_REGISTER_POOLED_RPC(QueryDrainJob);
    MOONCAKE_REGISTER_POOLED_RPC(CancelDrainJob);
    MOONCAKE_REGISTER_POOLED_RPC(ListTasks);
    MOONCAKE_REGISTER_POOLED_RPC(ListDrainJobs);
    MOONCAKE_REGISTER_POOLED_RPC(CancelTask);
    MOONCAKE_REGISTER_POOLED_RPC(IsTaskCancellationRequested);
    MOONCAKE_REGISTER_POOLED_RPC(FetchTasks);
    MOONCAKE_REGISTER_POOLED_RPC(MarkTaskToComplete);
    MOONCAKE_REGISTER_POOLED_RPC(BeginWeightImport);
    MOONCAKE_REGISTER_POOLED_RPC(CommitWeightImport);
    MOONCAKE_REGISTER_POOLED_RPC(AbortWeightImport);
    MOONCAKE_REGISTER_POOLED_RPC(GetWeightRevision);
    MOONCAKE_REGISTER_POOLED_RPC(ListWeightRevisions);
    MOONCAKE_REGISTER_POOLED_RPC(UpdateWeightPolicy);
    MOONCAKE_REGISTER_POOLED_RPC(AcquireWeightRevisionLease);
    MOONCAKE_REGISTER_POOLED_RPC(RenewWeightRevisionLease);
    MOONCAKE_REGISTER_POOLED_RPC(ReleaseWeightRevisionLease);
    MOONCAKE_REGISTER_POOLED_RPC(StartWeightResidencyOperation);
    MOONCAKE_REGISTER_POOLED_RPC(QueryWeightOperation);
    MOONCAKE_REGISTER_POOLED_RPC(DeleteWeightRevision);

    // The prefetch additions stay individual inline registrations on top of the
    // pool: read-only replica queries (no lease, no promotion-on-hit, no
    // metrics) and the prefetch task RPC. Purely additive for old peers.
    MOONCAKE_REGISTER_INLINE_RPC(GetReplicaListForAdmin);
    MOONCAKE_REGISTER_INLINE_RPC(BatchGetReplicaListForAdmin);
    MOONCAKE_REGISTER_INLINE_RPC(RegisterPrefetchTask);

#undef MOONCAKE_REGISTER_POOLED_RPC
#undef MOONCAKE_REGISTER_INLINE_RPC
}

}  // namespace mooncake
