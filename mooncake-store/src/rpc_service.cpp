#include "rpc_service.h"

#include <cstddef>
#include <functional>
#include <string_view>
#include <type_traits>

#include <ylt/util/tl/expected.hpp>

#include "common/scoped_vlog_timer.h"
#include "ha/oplog/oplog_test_failpoint.h"
#include "master_metric_manager.h"
#include "master_service.h"
#include "rpc_helper.h"
#include "types.h"
#include "version.h"

namespace mooncake {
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

ErrorCode WrappedMasterService::StartBatchOpLogPruningWorker(
    uint64_t chunk_batch_count, uint64_t max_batches_per_second) {
    return master_service_.StartBatchOpLogPruningWorker(chunk_batch_count,
                                                        max_batches_per_second);
}

void WrappedMasterService::RequestStopBatchOpLogPruningWorker() {
    master_service_.RequestStopBatchOpLogPruningWorker();
}

void WrappedMasterService::StopBatchOpLogPruningWorker() {
    master_service_.StopBatchOpLogPruningWorker();
}

void WrappedMasterService::StopBatchOpLogWriter() {
    master_service_.StopBatchOpLogWriter();
}

void WrappedMasterService::StopHttpMetadataCleanup() {
    master_service_.StopHttpMetadataCleanup();
}

void WrappedMasterService::MarkReadyForServing() {
    master_service_.MarkReadyForServing();
}

void WrappedMasterService::ActivateServing() {
    master_service_.ActivateServing();
}

MasterService::RestoreLifecycleState
WrappedMasterService::GetRestoreLifecycleState() const {
    return master_service_.GetRestoreLifecycleState();
}

// ---- KvService ----

std::vector<tl::expected<bool, ErrorCode>> WrappedMasterService::BatchExistKey(
    const std::vector<std::string>& keys, const GrantLeasePolicy& policy,
    const std::string& tenant_id) {
    const bool grant_all = (policy.lease_mode == ProbeLeaseMode::All);
    ScopedVLogTimer timer(1, grant_all ? "BatchExistKey" : "BatchProbeKey");
    const size_t total_keys = keys.size();
    timer.LogRequest("keys_count=", total_keys);
    if (grant_all) {
        MasterMetricManager::instance().inc_batch_exist_key_requests(
            total_keys);
    }

    auto result = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        keys.size(), [&](const TenantId& resolved_tenant_id) {
            if (grant_all) {
                return master_service_.BatchExistKey(keys, resolved_tenant_id);
            }
            return master_service_.BatchProbeKey(policy, keys,
                                                 resolved_tenant_id);
        });

    if (grant_all) {
        size_t failure_count = 0;
        for (size_t i = 0; i < result.size(); ++i) {
            if (!result[i].has_value()) {
                failure_count++;
                LOG(ERROR) << "BatchExistKey failed for key[" << i << "] '"
                           << keys[i] << "': " << toString(result[i].error());
            }
        }
        if (failure_count == total_keys) {
            MasterMetricManager::instance().inc_batch_exist_key_failures(
                failure_count);
        } else if (failure_count != 0) {
            MasterMetricManager::instance().inc_batch_exist_key_partial_success(
                failure_count);
        }
        timer.LogResponse("total=", result.size(),
                          ", success=", result.size() - failure_count,
                          ", failures=", failure_count);
    } else {
        timer.LogResponse("total=", result.size());
    }
    return result;
}

BatchGetReplicaListResult WrappedMasterService::BatchGetReplicaList(
    const std::vector<std::string>& keys, const std::string& tenant_id,
    bool read_only) {
    BatchGetReplicaListResult out;
    if (read_only) {
        auto resolved = ResolveRequestTenantId(
            master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                                   : TenantId::kDefaultValue);
        if (!resolved) {
            out.results.assign(keys.size(),
                               tl::make_unexpected(resolved.error()));
            return out;
        }
        out.resolved_tenant_id = resolved->value();
        out.results =
            master_service_.BatchGetReplicaListForAdmin(keys, *resolved);
        for (auto& result : out.results) {
            if (result) {
                result->resolved_tenant_id = out.resolved_tenant_id;
            }
        }
        return out;
    }

    ScopedVLogTimer timer(1, "BatchGetReplicaList");
    const size_t total_keys = keys.size();
    timer.LogRequest("keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_get_replica_list_requests(
        total_keys);

    auto resolved = ResolveRequestTenantId(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue);
    if (!resolved) {
        out.results.assign(keys.size(), tl::make_unexpected(resolved.error()));
    } else {
        out.resolved_tenant_id = resolved->value();
        out.results = master_service_.BatchGetReplicaList(keys, *resolved);
        for (auto& result : out.results) {
            if (result) {
                result->resolved_tenant_id = out.resolved_tenant_id;
            }
        }
    }

    size_t failure_count = 0;
    for (size_t i = 0; i < out.results.size(); ++i) {
        if (!out.results[i].has_value()) {
            failure_count++;
            auto error = out.results[i].error();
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
        MasterMetricManager::instance().inc_batch_get_replica_list_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance()
            .inc_batch_get_replica_list_partial_success(failure_count);
    }

    timer.LogResponse("total=", out.results.size(),
                      ", success=", out.results.size() - failure_count,
                      ", failures=", failure_count);
    return out;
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
        [] {
            MasterMetricManager::instance()
                .inc_get_replica_list_by_regex_requests();
        },
        [] {
            MasterMetricManager::instance()
                .inc_get_replica_list_by_regex_failures();
        });
}

std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
WrappedMasterService::BatchPutStart(const UUID& client_id,
                                    const std::vector<PutStartItem>& items,
                                    const ReplicateConfig& policy, bool upsert,
                                    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, upsert ? "BatchUpsertStart" : "BatchPutStart");
    const size_t total_keys = items.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_put_start_requests(total_keys);

    std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
        results;
    auto resolved_tenant_id = ResolveTenantIdForWrite(
        tenant_id, master_service_.IsTenantQuotaEnabled());

    const bool hints_valid = std::all_of(
        items.begin(), items.end(),
        [](const PutStartItem& item) { return item.hints.Valid(); });

    if (!hints_valid) {
        results.assign(items.size(),
                       tl::make_unexpected(ErrorCode::INVALID_PARAMS));
    } else if (!resolved_tenant_id) {
        results.assign(items.size(),
                       tl::make_unexpected(resolved_tenant_id.error()));
    } else if (upsert) {
        results = master_service_.BatchUpsertStart(
            client_id, items, resolved_tenant_id.value(), policy);
    } else {
        results = master_service_.BatchPutStart(
            client_id, items, resolved_tenant_id.value(), policy);
    }

    size_t failure_count = 0;
    int64_t already_exists_count = 0;
    int no_available_handle_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            auto error = results[i].error();
            if (!upsert && error == ErrorCode::OBJECT_ALREADY_EXISTS) {
                ++already_exists_count;
            } else if (!upsert && error == ErrorCode::NO_AVAILABLE_HANDLE) {
                no_available_handle_count++;
            } else {
                LOG(ERROR) << (upsert ? "BatchUpsertStart" : "BatchPutStart")
                           << " failed for key[" << i << "] '" << items[i].key
                           << "': " << toString(error);
            }
        }
    }

    if (!upsert) {
        MasterMetricManager::instance()
            .inc_batch_put_start_object_already_exists(already_exists_count);
    }

    if (no_available_handle_count > 0) {
        LOG(WARNING) << "BatchPutStart failed for " << no_available_handle_count
                     << " keys" << PUT_NO_SPACE_HELPER_STR;
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_put_start_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_put_start_partial_success(
            failure_count);
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

std::vector<tl::expected<void, ErrorCode>> WrappedMasterService::BatchPutEnd(
    const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
    ReplicaType replica_type, bool upsert, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, upsert ? "BatchUpsertEnd" : "BatchPutEnd");
    const size_t total_keys = object_metas.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_put_end_requests(total_keys);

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
            LOG(ERROR) << (upsert ? "BatchUpsertEnd" : "BatchPutEnd")
                       << " failed for key[" << i << "] '"
                       << object_metas[i].key
                       << "': " << toString(results[i].error());
        }
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_put_end_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_put_end_partial_success(
            failure_count);
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

std::vector<tl::expected<void, ErrorCode>> WrappedMasterService::BatchPutRevoke(
    const UUID& client_id, const std::vector<PutRevokeItem>& items,
    ReplicaType replica_type, bool upsert, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, upsert ? "BatchUpsertRevoke" : "BatchPutRevoke");
    const size_t total_keys = items.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_put_revoke_requests(total_keys);

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        items.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchPutRevoke(
                client_id, items, resolved_tenant_id, replica_type);
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            LOG(ERROR) << (upsert ? "BatchUpsertRevoke" : "BatchPutRevoke")
                       << " failed for key[" << i << "] '" << items[i].key
                       << "': " << toString(results[i].error());
        }
    }

    if (failure_count == total_keys) {
        MasterMetricManager::instance().inc_batch_put_revoke_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_put_revoke_partial_success(
            failure_count);
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

std::vector<tl::expected<void, ErrorCode>> WrappedMasterService::BatchRemove(
    const std::vector<std::string>& keys, bool force,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchRemove");
    const size_t total_keys = keys.size();
    timer.LogRequest("keys_count=", total_keys, ", force=", force);
    MasterMetricManager::instance().inc_remove_requests(total_keys);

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
        MasterMetricManager::instance().inc_remove_failures(failure_count);
    }

    timer.LogResponse("total=", total_keys, ", failures=", failure_count);
    return results;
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
        [] { MasterMetricManager::instance().inc_remove_by_regex_requests(); },
        [] { MasterMetricManager::instance().inc_remove_by_regex_failures(); });
}

long WrappedMasterService::RemoveAll(bool force, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "RemoveAll");
    timer.LogRequest("action=remove_all_objects, force=", force,
                     ", tenant_id=", tenant_id);
    MasterMetricManager::instance().inc_remove_all_requests();
    if (tenant_id.empty()) {
        long result = master_service_.RemoveAll(force);
        timer.LogResponse("items_removed=", result);
        return result;
    }
    auto resolved_tenant_id = ResolveRequestTenantId(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue);
    if (!resolved_tenant_id) {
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

tl::expected<std::vector<std::string>, ErrorCode>
WrappedMasterService::BatchReplicaClear(
    const std::vector<std::string>& object_keys, const UUID& client_id,
    const std::string& segment_name, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchReplicaClear");
    const size_t total_keys = object_keys.size();
    timer.LogRequest("object_keys_count=", total_keys,
                     ", client_id=", client_id, ", segment_name=", segment_name,
                     ", tenant_id=", tenant_id);
    MasterMetricManager::instance().inc_batch_replica_clear_requests(
        total_keys);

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
        MasterMetricManager::instance().inc_batch_replica_clear_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_replica_clear_partial_success(
            failure_count);
    }

    timer.LogResponseExpected(result);
    return result;
}

std::vector<tl::expected<bool, ErrorCode>>
WrappedMasterService::BatchEvictDiskReplica(
    const UUID& client_id, const std::vector<EvictDiskReplicaItem>& items,
    const std::string& tenant_id, ReplicaType replica_type) {
    ScopedVLogTimer timer(1, "BatchEvictDiskReplica");
    const size_t total_keys = items.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys,
                     ", tenant_id=", tenant_id,
                     ", replica_type=", replica_type);
    MasterMetricManager::instance().inc_evict_disk_replica_requests();

    auto results = WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        items.size(), [&](const TenantId& resolved_tenant_id) {
            return master_service_.BatchEvictDiskReplica(
                client_id, items, resolved_tenant_id, replica_type);
        });

    size_t failure_count = 0;
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value()) {
            failure_count++;
            LOG(WARNING) << "BatchEvictDiskReplica failed for key[" << i
                         << "] '" << items[i].key
                         << "': " << toString(results[i].error());
        }
    }
    if (failure_count > 0) {
        MasterMetricManager::instance().inc_evict_disk_replica_failures();
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
    return results;
}

std::vector<tl::expected<void, ErrorCode>>
WrappedMasterService::BatchInvalidateSharedKv(
    const std::vector<InvalidateSharedKvItem>& items,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchInvalidateSharedKv");
    timer.LogRequest("items_count=", items.size(), ", tenant_id=", tenant_id);
    return WithRequestTenantBatch(
        master_service_.IsTenantQuotaEnabled() ? std::string_view(tenant_id)
                                               : TenantId::kDefaultValue,
        items.size(), [&](const TenantId& resolved) {
            return master_service_.BatchInvalidateSharedKv(items, resolved);
        });
}

// ---- ClusterService ----

tl::expected<PingResponse, ErrorCode> WrappedMasterService::Ping(
    const UUID& client_id) {
    ScopedVLogTimer timer(1, "Ping");
    timer.LogRequest("client_id=", client_id);
    MasterMetricManager::instance().inc_ping_requests();
    auto result = master_service_.Ping(client_id);
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<std::string, ErrorCode> WrappedMasterService::ServiceReady() {
    return GetMooncakeStoreVersion();
}

tl::expected<void, ErrorCode> WrappedMasterService::MountSegments(
    const std::vector<Segment>& segments, const UUID& client_id, bool remount) {
    if (remount) {
        return execute_rpc(
            "ReMountSegment",
            [&] { return master_service_.ReMountSegment(segments, client_id); },
            [&](auto& timer) {
                timer.LogRequest("segments_count=", segments.size(),
                                 ", client_id=", client_id);
            },
            [] {
                MasterMetricManager::instance().inc_remount_segment_requests();
            },
            [] {
                MasterMetricManager::instance().inc_remount_segment_failures();
            });
    }
    TestFailPoint::Wait("rpc_mount_segment_before_service");
    return execute_rpc(
        "MountSegment",
        [&]() -> tl::expected<void, ErrorCode> {
            for (const auto& segment : segments) {
                auto r = master_service_.MountSegment(segment, client_id);
                if (!r) return r;
            }
            return {};
        },
        [&](auto& timer) {
            timer.LogRequest("segments_count=", segments.size(),
                             ", client_id=", client_id);
        },
        [] { MasterMetricManager::instance().inc_mount_segment_requests(); },
        [] { MasterMetricManager::instance().inc_mount_segment_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::UnmountSegment(
    const UUID& segment_id, const UUID& client_id, uint64_t grace_period_ms) {
    if (grace_period_ms > 0) {
        return execute_rpc(
            "GracefulUnmountSegment",
            [&] {
                return master_service_.GracefulUnmountSegment(
                    segment_id, client_id, grace_period_ms);
            },
            [&](auto& timer) {
                timer.LogRequest("segment_id=", segment_id,
                                 ", client_id=", client_id,
                                 ", grace_period_ms=", grace_period_ms);
            },
            [] {
                MasterMetricManager::instance().inc_unmount_segment_requests();
            },
            [] {
                MasterMetricManager::instance().inc_unmount_segment_failures();
            });
    }
    return execute_rpc(
        "UnmountSegment",
        [&] { return master_service_.UnmountSegment(segment_id, client_id); },
        [&](auto& timer) {
            timer.LogRequest("segment_id=", segment_id,
                             ", client_id=", client_id);
        },
        [] { MasterMetricManager::instance().inc_unmount_segment_requests(); },
        [] { MasterMetricManager::instance().inc_unmount_segment_failures(); });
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
        [] {
            MasterMetricManager::instance().inc_mount_nof_segment_requests();
        },
        [] {
            MasterMetricManager::instance().inc_mount_nof_segment_failures();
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
        [] {
            MasterMetricManager::instance().inc_unmount_nof_segment_requests();
        },
        [] {
            MasterMetricManager::instance().inc_unmount_nof_segment_failures();
        });
}

tl::expected<std::vector<NoFSegmentOwnerInfo>, ErrorCode>
WrappedMasterService::GetNoFSegmentsByName(const std::string& segment_name) {
    return execute_rpc(
        "GetNoFSegmentsByName",
        [&] { return master_service_.GetNoFSegmentsByName(segment_name); },
        [&](auto& timer) { timer.LogRequest("segment_name=", segment_name); },
        [] {}, [] {});
}

tl::expected<SegmentStatus, ErrorCode>
WrappedMasterService::QuerySegmentStatusById(const UUID& segment_id) {
    return master_service_.QuerySegmentStatusById(segment_id);
}

tl::expected<GetStorageConfigResponse, ErrorCode>
WrappedMasterService::GetStorageConfig() {
    ScopedVLogTimer timer(1, "GetStorageConfig");
    timer.LogRequest("action=get_storage_config");
    auto result = master_service_.GetStorageConfig();
    timer.LogResponseExpected(result);
    return result;
}

tl::expected<
    std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
    ErrorCode>
WrappedMasterService::BatchQueryIp(const std::vector<UUID>& client_ids) {
    ScopedVLogTimer timer(1, "BatchQueryIp");
    const size_t total_client_ids = client_ids.size();
    timer.LogRequest("client_ids_count=", total_client_ids);
    MasterMetricManager::instance().inc_batch_query_ip_requests(
        total_client_ids);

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
        MasterMetricManager::instance().inc_batch_query_ip_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_query_ip_partial_success(
            failure_count);
    }

    timer.LogResponse("total=", total_client_ids,
                      ", success=", total_client_ids - failure_count,
                      ", failures=", failure_count);
    return result;
}

EngramControlResponse WrappedMasterService::EngramControl(
    const EngramControlRequest& request) {
    return engram_coordinator_.Handle(request);
}

// ---- OffloadPromotionService ----

tl::expected<void, ErrorCode> WrappedMasterService::MountLocalDiskSegment(
    const UUID& client_id, bool enable_offloading) {
    ScopedVLogTimer timer(1, "MountLocalDiskSegment");
    timer.LogRequest("action=mount_local_disk_segment");
    LOG(INFO) << "Mount local disk segment with client id is : " << client_id
              << ", enable offloading is: " << enable_offloading;
    auto result =
        master_service_.MountLocalDiskSegment(client_id, enable_offloading);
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
    return master_service_.OffloadObjectHeartbeat(client_id, enable_offloading);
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
    const UUID& client_id, const std::vector<OffloadSuccessItem>& items) {
    ScopedVLogTimer timer(1, "NotifyOffloadSuccess");
    timer.LogRequest("action=notify_offload_success, items_count=",
                     items.size());

    for (const auto& item : items) {
        auto tenant_id =
            ResolveRequestTenantId(master_service_.IsTenantQuotaEnabled()
                                       ? std::string_view(item.task.tenant_id)
                                       : TenantId::kDefaultValue);
        if (!tenant_id) {
            auto result = tl::expected<void, ErrorCode>(
                tl::make_unexpected(tenant_id.error()));
            timer.LogResponseExpected(result);
            return result;
        }
    }

    auto result = master_service_.NotifyOffloadSuccess(client_id, items);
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

// ---- TaskDrainService ----

tl::expected<CopyStartResponse, ErrorCode> WrappedMasterService::CopyStart(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const std::string& src_segment,
    const std::vector<std::string>& tgt_segments,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    const bool is_dynamic = dynamic_replication_lease_id != UUID{0, 0};
    return execute_rpc(
        is_dynamic ? "DynamicReplicaCopyStart" : "CopyStart",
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
        [] { MasterMetricManager::instance().inc_copy_start_requests(); },
        [] { MasterMetricManager::instance().inc_copy_start_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::CopyEnd(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    const bool is_dynamic = dynamic_replication_lease_id != UUID{0, 0};
    return execute_rpc(
        is_dynamic ? "DynamicReplicaCopyEnd" : "CopyEnd",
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
        [] { MasterMetricManager::instance().inc_copy_end_requests(); },
        [] { MasterMetricManager::instance().inc_copy_end_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::CopyRevoke(
    const UUID& client_id, const std::string& key, const std::string& tenant_id,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch) {
    const bool is_dynamic = dynamic_replication_lease_id != UUID{0, 0};
    return execute_rpc(
        is_dynamic ? "DynamicReplicaCopyRevoke" : "CopyRevoke",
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
        [] { MasterMetricManager::instance().inc_copy_revoke_requests(); },
        [] { MasterMetricManager::instance().inc_copy_revoke_failures(); });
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
        [] { MasterMetricManager::instance().inc_move_start_requests(); },
        [] { MasterMetricManager::instance().inc_move_start_failures(); });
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
        [] { MasterMetricManager::instance().inc_move_end_requests(); },
        [] { MasterMetricManager::instance().inc_move_end_failures(); });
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
        [] { MasterMetricManager::instance().inc_move_revoke_requests(); },
        [] { MasterMetricManager::instance().inc_move_revoke_failures(); });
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
        [] { MasterMetricManager::instance().inc_create_copy_task_requests(); },
        [] {
            MasterMetricManager::instance().inc_create_copy_task_failures();
        });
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
        [] { MasterMetricManager::instance().inc_create_move_task_requests(); },
        [] {
            MasterMetricManager::instance().inc_create_move_task_failures();
        });
}

tl::expected<QueryTaskResponse, ErrorCode> WrappedMasterService::QueryTask(
    const UUID& task_id) {
    return execute_rpc(
        "QueryTask", [&] { return master_service_.QueryTask(task_id); },
        [&](auto& timer) { timer.LogRequest("task_id=", task_id); },
        [] { MasterMetricManager::instance().inc_query_task_requests(); },
        [] { MasterMetricManager::instance().inc_query_task_failures(); });
}

tl::expected<ListTasksResponse, ErrorCode> WrappedMasterService::ListTasks(
    const TaskListRequest& request) {
    auto scoped_request = request;
    if (!master_service_.IsTenantQuotaEnabled()) {
        scoped_request.tenant_id = TenantId::kDefaultValue;
    }
    return master_service_.ListTasks(scoped_request);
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

tl::expected<std::vector<TaskAssignment>, ErrorCode>
WrappedMasterService::FetchTasks(const UUID& client_id, size_t batch_size) {
    return execute_rpc(
        "FetchTasks",
        [&] { return master_service_.FetchTasks(client_id, batch_size); },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id,
                             ", batch_size=", batch_size);
        },
        [] { MasterMetricManager::instance().inc_fetch_tasks_requests(); },
        [] { MasterMetricManager::instance().inc_fetch_tasks_failures(); });
}

tl::expected<void, ErrorCode> WrappedMasterService::MarkTaskToComplete(
    const UUID& client_id, const TaskCompleteRequest& request) {
    return execute_rpc(
        "MarkTaskToComplete",
        [&] { return master_service_.MarkTaskToComplete(client_id, request); },
        [&](auto& timer) {
            timer.LogRequest("client_id=", client_id, ", task_id=", request.id);
        },
        [] { MasterMetricManager::instance().inc_update_task_requests(); },
        [] { MasterMetricManager::instance().inc_update_task_failures(); });
}

tl::expected<UUID, ErrorCode> WrappedMasterService::CreateDrainJob(
    const CreateDrainJobRequest& request, uint64_t timeout_ms) {
    if (timeout_ms > 0) {
        return master_service_.CreateTimedDrainJob(request, timeout_ms);
    }
    return master_service_.CreateDrainJob(request);
}

tl::expected<QueryJobResponse, ErrorCode> WrappedMasterService::QueryDrainJob(
    const UUID& job_id) {
    return master_service_.QueryDrainJob(job_id);
}

tl::expected<ListDrainJobsResponse, ErrorCode>
WrappedMasterService::ListDrainJobs(const DrainJobListRequest& request) {
    return master_service_.ListDrainJobs(request);
}

tl::expected<void, ErrorCode> WrappedMasterService::CancelDrainJob(
    const UUID& job_id) {
    return master_service_.CancelDrainJob(job_id);
}

// ---- WeightService ----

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

// ---- In-process Admin-only methods ----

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
    return quota->DeletePolicy(resolved_tenant_id);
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

tl::expected<int, ErrorCode> WrappedMasterService::GetDfsShardCount() const {
    return master_service_.GetDfsShardCount();
}

tl::expected<int, ErrorCode> WrappedMasterService::ExpandDfsShards(
    int shard_count) {
    return master_service_.ExpandDfsShards(shard_count);
}

tl::expected<SegmentStatus, ErrorCode> WrappedMasterService::QuerySegmentStatus(
    const std::string& segment_name) {
    return master_service_.QuerySegmentStatus(segment_name);
}

tl::expected<void, ErrorCode> WrappedMasterService::SetSegmentStatus(
    const std::string& segment_name, SegmentStatus status) {
    return master_service_.SetSegmentStatus(segment_name, status);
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

}  // namespace mooncake
