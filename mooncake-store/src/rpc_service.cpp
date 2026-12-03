#include "rpc_service.h"

#include <cstddef>
#include <functional>
#include <string_view>
#include <type_traits>

#include <ylt/coro_rpc/coro_rpc_server.hpp>
#include <ylt/util/tl/expected.hpp>

#include "master_metric_manager.h"
#include "master_service.h"
#include "ha/oplog/oplog_test_failpoint.h"
#include "rpc_worker_pool.h"
#include "rpc_helper.h"
#include "types.h"
#include "common/scoped_vlog_timer.h"
#include "version.h"
#include "request_context.h"
#include "tracing.h"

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

tl::expected<MasterMetricManager::CacheHitStatDict, ErrorCode>
WrappedMasterService::CalcCacheStats() {
    return MasterMetricManager::instance().calculate_cache_stats();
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
        [] { MasterMetricManager::instance().inc_exist_key_requests(); },
        [] { MasterMetricManager::instance().inc_exist_key_failures(); });
}

std::vector<tl::expected<bool, ErrorCode>> WrappedMasterService::BatchExistKey(
    const std::vector<std::string>& keys, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchExistKey");
    const size_t total_keys = keys.size();
    timer.LogRequest("keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_exist_key_requests(total_keys);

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
        MasterMetricManager::instance().inc_batch_exist_key_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance().inc_batch_exist_key_partial_success(
            failure_count);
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
        [] { MasterMetricManager::instance().inc_get_replica_list_requests(); },
        [] {
            MasterMetricManager::instance().inc_get_replica_list_failures();
        });
}

std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>
WrappedMasterService::BatchGetReplicaList(const std::vector<std::string>& keys,
                                          const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchGetReplicaList");
    const size_t total_keys = keys.size();
    timer.LogRequest("keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_get_replica_list_requests(
        total_keys);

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
        MasterMetricManager::instance().inc_batch_get_replica_list_failures(
            failure_count);
    } else if (failure_count != 0) {
        MasterMetricManager::instance()
            .inc_batch_get_replica_list_partial_success(failure_count);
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
        [&] { MasterMetricManager::instance().inc_put_start_requests(); },
        [] { MasterMetricManager::instance().inc_put_start_failures(); });
    if (!result && result.error() == ErrorCode::OBJECT_ALREADY_EXISTS) {
        MasterMetricManager::instance().inc_put_start_object_already_exists();
    }
    return result;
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
        [] { MasterMetricManager::instance().inc_put_end_requests(); },
        [] { MasterMetricManager::instance().inc_put_end_failures(); });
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
        [] { MasterMetricManager::instance().inc_put_revoke_requests(); },
        [] { MasterMetricManager::instance().inc_put_revoke_failures(); });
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
    MasterMetricManager::instance().inc_batch_put_start_requests(total_keys);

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

    MasterMetricManager::instance().inc_batch_put_start_object_already_exists(
        already_exists_count);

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
    ReplicaType replica_type, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchPutEnd");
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
            auto error = results[i].error();
            LOG(ERROR) << "BatchPutEnd failed for key[" << i << "] '"
                       << object_metas[i].key << "': " << toString(error);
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
    const UUID& client_id, const std::vector<std::string>& keys,
    ReplicaType replica_type, const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchPutRevoke");
    const size_t total_keys = keys.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_put_revoke_requests(total_keys);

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
        [&] { MasterMetricManager::instance().inc_put_start_requests(); },
        [] { MasterMetricManager::instance().inc_put_start_failures(); });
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
        [] { MasterMetricManager::instance().inc_put_end_requests(); },
        [] { MasterMetricManager::instance().inc_put_end_failures(); });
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
        [] { MasterMetricManager::instance().inc_put_revoke_requests(); },
        [] { MasterMetricManager::instance().inc_put_revoke_failures(); });
}

std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
WrappedMasterService::BatchUpsertStart(
    const UUID& client_id, const std::vector<std::string>& keys,
    const std::vector<uint64_t>& slice_lengths, const ReplicateConfig& config,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchUpsertStart");
    const size_t total_keys = keys.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_put_start_requests(total_keys);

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

std::vector<tl::expected<void, ErrorCode>> WrappedMasterService::BatchUpsertEnd(
    const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
    const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchUpsertEnd");
    const size_t total_keys = object_metas.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_put_end_requests(total_keys);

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

std::vector<tl::expected<void, ErrorCode>>
WrappedMasterService::BatchUpsertRevoke(const UUID& client_id,
                                        const std::vector<std::string>& keys,
                                        const std::string& tenant_id) {
    ScopedVLogTimer timer(1, "BatchUpsertRevoke");
    const size_t total_keys = keys.size();
    timer.LogRequest("client_id=", client_id, ", keys_count=", total_keys);
    MasterMetricManager::instance().inc_batch_put_revoke_requests(total_keys);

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
        [] { MasterMetricManager::instance().inc_remove_requests(); },
        [] { MasterMetricManager::instance().inc_remove_failures(); });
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
        [] { MasterMetricManager::instance().inc_mount_segment_requests(); },
        [] { MasterMetricManager::instance().inc_mount_segment_failures(); });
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

tl::expected<void, ErrorCode> WrappedMasterService::ReMountSegment(
    const std::vector<Segment>& segments, const UUID& client_id) {
    return execute_rpc(
        "ReMountSegment",
        [&] { return master_service_.ReMountSegment(segments, client_id); },
        [&](auto& timer) {
            timer.LogRequest("segments_count=", segments.size(),
                             ", client_id=", client_id);
        },
        [] { MasterMetricManager::instance().inc_remount_segment_requests(); },
        [] { MasterMetricManager::instance().inc_remount_segment_failures(); });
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
        [] {
            MasterMetricManager::instance().inc_remount_nof_segment_requests();
        },
        [] {
            MasterMetricManager::instance().inc_remount_nof_segment_failures();
        });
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
        [] { MasterMetricManager::instance().inc_unmount_segment_requests(); },
        [] { MasterMetricManager::instance().inc_unmount_segment_failures(); });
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
            MasterMetricManager::instance()
                .inc_unmount_segment_requests();  // reuse metric or add new
        },
        [] {
            MasterMetricManager::instance()
                .inc_unmount_segment_failures();  // reuse metric or add new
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
        [] { MasterMetricManager::instance().inc_copy_start_requests(); },
        [] { MasterMetricManager::instance().inc_copy_start_failures(); });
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
        [] { MasterMetricManager::instance().inc_copy_start_requests(); },
        [] { MasterMetricManager::instance().inc_copy_start_failures(); });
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
        [] { MasterMetricManager::instance().inc_copy_end_requests(); },
        [] { MasterMetricManager::instance().inc_copy_end_failures(); });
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
        [] { MasterMetricManager::instance().inc_copy_end_requests(); },
        [] { MasterMetricManager::instance().inc_copy_end_failures(); });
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
        [] { MasterMetricManager::instance().inc_copy_revoke_requests(); },
        [] { MasterMetricManager::instance().inc_copy_revoke_failures(); });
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
        [] {
            MasterMetricManager::instance().inc_evict_disk_replica_requests();
        },
        [] {
            MasterMetricManager::instance().inc_evict_disk_replica_failures();
        });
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
        [] {
            MasterMetricManager::instance().inc_evict_disk_replica_requests();
        },
        [] {
            MasterMetricManager::instance().inc_evict_disk_replica_failures();
        });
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
    MasterMetricManager::instance().inc_evict_disk_replica_requests();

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
        MasterMetricManager::instance().inc_evict_disk_replica_failures();
    }

    timer.LogResponse("total=", results.size(),
                      ", success=", results.size() - failure_count,
                      ", failures=", failure_count);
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

    MasterMetricManager::instance().inc_ping_requests();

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

template <auto... Methods>
void RegisterPooledHandlers(coro_rpc::coro_rpc_server& server,
                            WrappedMasterService& service,
                            RpcWorkerPool* worker_pool) {
    if (worker_pool == nullptr) {
        server.register_handler<Methods...>(&service);
        return;
    }
    (worker_pool->Register<Methods>(server, service), ...);
}

}  // namespace

EngramControlResponse WrappedMasterService::EngramControl(
    const EngramControlRequest& request) {
    return engram_coordinator_.Handle(request);
}

namespace {
RequestContext BridgeRequestContext(const std::string& attachment,
                                    const char* handler_name) {
    RequestContext request_context;
    if (!attachment.empty()) {
        request_context = deserialize_request_context(attachment);
        VLOG(2) << "hop-B " << handler_name << " att_sz=" << attachment.size()
                << " request_id=[" << request_context.request_id << "]"
                << " trace_id=[" << request_context.trace_id << "]"
                << " span_id=[" << request_context.span_id << "]"
                << " parent_span_id=[" << request_context.parent_span_id << "]";
    }
    return request_context;
}

void SetSpanError(ScopedSpan& span, ErrorCode error) {
    span.SetError(toString(error));
}

template <typename T>
void SetSpanError(ScopedSpan& span, const tl::expected<T, ErrorCode>& result) {
    if (!result.has_value()) SetSpanError(span, result.error());
}

template <typename T>
void SetSpanError(ScopedSpan& span,
                  const std::vector<tl::expected<T, ErrorCode>>& results) {
    for (const auto& result : results) {
        if (!result.has_value()) {
            SetSpanError(span, result.error());
            return;
        }
    }
}
}  // namespace

// hop B extract: per-request "_with_context" V3 handlers. Each reads the
// out-of-band attachment, reinstalls it as this io thread's current request
// context (so downstream Logging/metrics keep the id), and delegates to the
// existing value-returning handler. Empty attachment == no per-request id.
void WrappedMasterService::ExistKey_with_context(
    coro_rpc::context<tl::expected<bool, ErrorCode>> ctx,
    const std::string& key, const std::string& tenant_id) {
    const std::string attachment =
        ctx.get_context_info()->release_request_attachment();
    RequestContext request_context =
        BridgeRequestContext(attachment, "ExistKey_with_context");
    ScopedSpan span("mooncake-master", "master.exist_key", &request_context);
    CurrentCtxScope guard(std::move(request_context));
    auto result = ExistKey(key, tenant_id);
    SetSpanError(span, result);
    ctx.response_msg(std::move(result));
}

void WrappedMasterService::BatchExistKey_with_context(
    coro_rpc::context<std::vector<tl::expected<bool, ErrorCode>>> ctx,
    const std::vector<std::string>& keys, const std::string& tenant_id) {
    const std::string attachment =
        ctx.get_context_info()->release_request_attachment();
    RequestContext request_context =
        BridgeRequestContext(attachment, "BatchExistKey_with_context");
    ScopedSpan span("mooncake-master", "master.batch_exist_key",
                    &request_context);
    CurrentCtxScope guard(std::move(request_context));
    auto result = BatchExistKey(keys, tenant_id);
    SetSpanError(span, result);
    ctx.response_msg(std::move(result));
}

void WrappedMasterService::BatchReplicaClear_with_context(
    coro_rpc::context<tl::expected<std::vector<std::string>, ErrorCode>> ctx,
    const std::vector<std::string>& object_keys, const UUID& client_id,
    const std::string& segment_name, const std::string& tenant_id) {
    const std::string attachment =
        ctx.get_context_info()->release_request_attachment();
    CurrentCtxScope guard(
        BridgeRequestContext(attachment, "BatchReplicaClear_with_context"));
    ctx.response_msg(
        BatchReplicaClear(object_keys, client_id, segment_name, tenant_id));
}

void WrappedMasterService::GetReplicaListByRegex_with_context(
    coro_rpc::context<tl::expected<
        std::unordered_map<std::string, std::vector<Replica::Descriptor>>,
        ErrorCode>>
        ctx,
    const std::string& str, const std::string& tenant_id) {
    const std::string attachment =
        ctx.get_context_info()->release_request_attachment();
    CurrentCtxScope guard(
        BridgeRequestContext(attachment, "GetReplicaListByRegex_with_context"));
    ctx.response_msg(GetReplicaListByRegex(str, tenant_id));
}

void WrappedMasterService::GetReplicaList_with_context(
    coro_rpc::context<tl::expected<GetReplicaListResponse, ErrorCode>> ctx,
    const std::string& key, const std::string& tenant_id) {
    const std::string attachment =
        ctx.get_context_info()->release_request_attachment();
    RequestContext request_context =
        BridgeRequestContext(attachment, "GetReplicaList_with_context");
    ScopedSpan span("mooncake-master", "master.get_replica_list",
                    &request_context);
    CurrentCtxScope guard(std::move(request_context));
    auto result = GetReplicaList(key, tenant_id);
    SetSpanError(span, result);
    ctx.response_msg(std::move(result));
}

void WrappedMasterService::BatchGetReplicaList_with_context(
    coro_rpc::context<
        std::vector<tl::expected<GetReplicaListResponse, ErrorCode>>>
        ctx,
    const std::vector<std::string>& keys, const std::string& tenant_id) {
    const std::string attachment =
        ctx.get_context_info()->release_request_attachment();
    RequestContext request_context =
        BridgeRequestContext(attachment, "BatchGetReplicaList_with_context");
    ScopedSpan span("mooncake-master", "master.batch_get_replica_list",
                    &request_context);
    CurrentCtxScope guard(std::move(request_context));
    auto result = BatchGetReplicaList(keys, tenant_id);
    SetSpanError(span, result);
    ctx.response_msg(std::move(result));
}

void WrappedMasterService::PutStart_with_context(
    coro_rpc::context<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
        ctx,
    const UUID& client_id, const std::string& key, uint64_t slice_length,
    const ReplicateConfig& config, const std::string& tenant_id) {
    const std::string attachment =
        ctx.get_context_info()->release_request_attachment();
    RequestContext request_context =
        BridgeRequestContext(attachment, "PutStart_with_context");
    ScopedSpan span("mooncake-master", "master.put_start", &request_context);
    CurrentCtxScope guard(std::move(request_context));
    auto result = PutStart(client_id, key, slice_length, config, tenant_id);
    SetSpanError(span, result);
    ctx.response_msg(std::move(result));
}

void WrappedMasterService::PutEnd_with_context(
    coro_rpc::context<tl::expected<void, ErrorCode>> ctx, const UUID& client_id,
    const ObjectMeta& object_meta, ReplicaType replica_type,
    const std::string& tenant_id) {
    const std::string attachment =
        ctx.get_context_info()->release_request_attachment();
    CurrentCtxScope guard(
        BridgeRequestContext(attachment, "PutEnd_with_context"));
    ctx.response_msg(PutEnd(client_id, object_meta, replica_type, tenant_id));
}

void WrappedMasterService::PutRevoke_with_context(
    coro_rpc::context<tl::expected<void, ErrorCode>> ctx, const UUID& client_id,
    const std::string& key, ReplicaType replica_type,
    const std::string& tenant_id) {
    const std::string attachment =
        ctx.get_context_info()->release_request_attachment();
    CurrentCtxScope guard(
        BridgeRequestContext(attachment, "PutRevoke_with_context"));
    ctx.response_msg(PutRevoke(client_id, key, replica_type, tenant_id));
}

void WrappedMasterService::BatchPutStart_with_context(
    coro_rpc::context<
        std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>>
        ctx,
    const UUID& client_id, const std::vector<std::string>& keys,
    const std::vector<uint64_t>& slice_lengths, const ReplicateConfig& config,
    const std::string& tenant_id) {
    const std::string attachment =
        ctx.get_context_info()->release_request_attachment();
    RequestContext request_context =
        BridgeRequestContext(attachment, "BatchPutStart_with_context");
    ScopedSpan span("mooncake-master", "master.batch_put_start",
                    &request_context);
    CurrentCtxScope guard(std::move(request_context));
    auto result =
        BatchPutStart(client_id, keys, slice_lengths, config, tenant_id);
    SetSpanError(span, result);
    ctx.response_msg(std::move(result));
}

void WrappedMasterService::BatchPutEnd_with_context(
    coro_rpc::context<std::vector<tl::expected<void, ErrorCode>>> ctx,
    const UUID& client_id, const std::vector<ObjectMeta>& object_metas,
    ReplicaType replica_type, const std::string& tenant_id) {
    const std::string attachment =
        ctx.get_context_info()->release_request_attachment();
    CurrentCtxScope guard(
        BridgeRequestContext(attachment, "BatchPutEnd_with_context"));
    ctx.response_msg(
        BatchPutEnd(client_id, object_metas, replica_type, tenant_id));
}

void WrappedMasterService::BatchPutRevoke_with_context(
    coro_rpc::context<std::vector<tl::expected<void, ErrorCode>>> ctx,
    const UUID& client_id, const std::vector<std::string>& keys,
    ReplicaType replica_type, const std::string& tenant_id) {
    const std::string attachment =
        ctx.get_context_info()->release_request_attachment();
    CurrentCtxScope guard(
        BridgeRequestContext(attachment, "BatchPutRevoke_with_context"));
    ctx.response_msg(BatchPutRevoke(client_id, keys, replica_type, tenant_id));
}

void WrappedMasterService::Remove_with_context(
    coro_rpc::context<tl::expected<void, ErrorCode>> ctx,
    const std::string& key, bool force, const std::string& tenant_id) {
    const std::string attachment =
        ctx.get_context_info()->release_request_attachment();
    RequestContext request_context =
        BridgeRequestContext(attachment, "Remove_with_context");
    ScopedSpan span("mooncake-master", "master.remove", &request_context);
    CurrentCtxScope guard(std::move(request_context));
    auto result = Remove(key, force, tenant_id);
    SetSpanError(span, result);
    ctx.response_msg(std::move(result));
}

void WrappedMasterService::RemoveByRegex_with_context(
    coro_rpc::context<tl::expected<long, ErrorCode>> ctx,
    const std::string& str, bool force, const std::string& tenant_id) {
    const std::string attachment =
        ctx.get_context_info()->release_request_attachment();
    CurrentCtxScope guard(
        BridgeRequestContext(attachment, "RemoveByRegex_with_context"));
    ctx.response_msg(RemoveByRegex(str, force, tenant_id));
}

void WrappedMasterService::RemoveAll_with_context(
    coro_rpc::context<long> ctx, bool force, const std::string& tenant_id) {
    CurrentCtxScope guard(BridgeRequestContext(
        ctx.get_context_info()->release_request_attachment(),
        "RemoveAll_with_context"));
    ctx.response_msg(RemoveAll(force, tenant_id));
}

void RegisterRpcService(coro_rpc::coro_rpc_server& server,
                        WrappedMasterService& wrapped_master_service,
                        RpcWorkerPool* worker_pool) {
    server.register_handler<&store::GatherReadDirectory::Publish,
                            &store::GatherReadDirectory::Resolve>(
        &wrapped_master_service.gather_directory);
    server.register_handler<&WrappedMasterService::Ping,
                            &WrappedMasterService::ServiceReady>(
        &wrapped_master_service);
    RegisterPooledHandlers<
        &WrappedMasterService::EngramControl, &WrappedMasterService::ExistKey,
        &WrappedMasterService::ProbeKey, &WrappedMasterService::BatchQueryIp,
        &WrappedMasterService::BatchReplicaClear,
        &WrappedMasterService::GetReplicaListByRegex,
        &WrappedMasterService::GetReplicaList,
        &WrappedMasterService::BatchGetReplicaList,
        &WrappedMasterService::PutStart, &WrappedMasterService::PutEnd,
        &WrappedMasterService::PutRevoke, &WrappedMasterService::BatchPutStart,
        &WrappedMasterService::BatchPutEnd,
        &WrappedMasterService::BatchPutRevoke,
        &WrappedMasterService::UpsertStart, &WrappedMasterService::UpsertEnd,
        &WrappedMasterService::UpsertRevoke,
        &WrappedMasterService::BatchUpsertStart,
        &WrappedMasterService::BatchUpsertEnd,
        &WrappedMasterService::BatchUpsertRevoke, &WrappedMasterService::Remove,
        &WrappedMasterService::RemoveByRegex, &WrappedMasterService::RemoveAll,
        &WrappedMasterService::BatchUpdateSoftPin,
        &WrappedMasterService::BatchRemove, &WrappedMasterService::MountSegment,
        &WrappedMasterService::MountNoFSegment,
        &WrappedMasterService::ReMountSegment,
        &WrappedMasterService::ReMountNoFSegment,
        &WrappedMasterService::UnmountSegment,
        &WrappedMasterService::GracefulUnmountSegment,
        &WrappedMasterService::UnmountNoFSegment,
        &WrappedMasterService::GetAllNoFSegments,
        &WrappedMasterService::GetNoFSegmentsByName,
        &WrappedMasterService::GetFsdir,
        &WrappedMasterService::QuerySegmentStatus,
        &WrappedMasterService::QuerySegmentStatusById,
        &WrappedMasterService::GetStorageConfig,
        &WrappedMasterService::BatchExistKey,
        &WrappedMasterService::BatchProbeKey,
        &WrappedMasterService::MountLocalDiskSegment,
        &WrappedMasterService::UnmountLocalDiskSegment,
        &WrappedMasterService::OffloadObjectHeartbeat,
        &WrappedMasterService::ReportSsdCapacity,
        &WrappedMasterService::NotifyOffloadSuccess,
        &WrappedMasterService::PromotionObjectHeartbeat,
        &WrappedMasterService::PromotionAllocStart,
        &WrappedMasterService::NotifyPromotionSuccess,
        &WrappedMasterService::NotifyPromotionFailure,
        &WrappedMasterService::CopyStart,
        &WrappedMasterService::DynamicReplicaCopyStart,
        &WrappedMasterService::CopyEnd,
        &WrappedMasterService::DynamicReplicaCopyEnd,
        &WrappedMasterService::CopyRevoke,
        &WrappedMasterService::DynamicReplicaCopyRevoke,
        &WrappedMasterService::MoveStart, &WrappedMasterService::MoveEnd,
        &WrappedMasterService::MoveRevoke,
        &WrappedMasterService::EvictDiskReplica,
        &WrappedMasterService::EvictDiskReplicaIfCurrent,
        &WrappedMasterService::BatchEvictDiskReplica,
        &WrappedMasterService::PollRemoveAll,
        &WrappedMasterService::CreateCopyTask,
        &WrappedMasterService::CreateMoveTask, &WrappedMasterService::QueryTask,
        &WrappedMasterService::CreateDrainJob,
        &WrappedMasterService::CreateTimedDrainJob,
        &WrappedMasterService::QueryDrainJob,
        &WrappedMasterService::CancelDrainJob, &WrappedMasterService::ListTasks,
        &WrappedMasterService::ListDrainJobs, &WrappedMasterService::CancelTask,
        &WrappedMasterService::IsTaskCancellationRequested,
        &WrappedMasterService::FetchTasks,
        &WrappedMasterService::MarkTaskToComplete,
        &WrappedMasterService::BeginWeightImport,
        &WrappedMasterService::CommitWeightImport,
        &WrappedMasterService::AbortWeightImport,
        &WrappedMasterService::GetWeightRevision,
        &WrappedMasterService::ListWeightRevisions,
        &WrappedMasterService::UpdateWeightPolicy,
        &WrappedMasterService::AcquireWeightRevisionLease,
        &WrappedMasterService::RenewWeightRevisionLease,
        &WrappedMasterService::ReleaseWeightRevisionLease,
        &WrappedMasterService::StartWeightResidencyOperation,
        &WrappedMasterService::QueryWeightOperation,
        &WrappedMasterService::DeleteWeightRevision>(
        server, wrapped_master_service, worker_pool);

    // --- register the per-request _with_context V3 handlers ---
    server.register_handler<
        &mooncake::WrappedMasterService::ExistKey_with_context>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::BatchExistKey_with_context>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::BatchReplicaClear_with_context>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::GetReplicaListByRegex_with_context>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::GetReplicaList_with_context>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::BatchGetReplicaList_with_context>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::PutStart_with_context>(
        &wrapped_master_service);
    server
        .register_handler<&mooncake::WrappedMasterService::PutEnd_with_context>(
            &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::PutRevoke_with_context>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::BatchPutStart_with_context>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::BatchPutEnd_with_context>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::BatchPutRevoke_with_context>(
        &wrapped_master_service);
    server
        .register_handler<&mooncake::WrappedMasterService::Remove_with_context>(
            &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::RemoveByRegex_with_context>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::RemoveAll_with_context>(
        &wrapped_master_service);
    // The prefetch additions stay individual registrations on top of the
    // pool: read-only replica queries (no lease, no promotion-on-hit, no
    // metrics) and the prefetch task RPC. Purely additive for old peers.
    server.register_handler<
        &mooncake::WrappedMasterService::GetReplicaListForAdmin>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::BatchGetReplicaListForAdmin>(
        &wrapped_master_service);
    server.register_handler<
        &mooncake::WrappedMasterService::RegisterPrefetchTask>(
        &wrapped_master_service);
}

}  // namespace mooncake
