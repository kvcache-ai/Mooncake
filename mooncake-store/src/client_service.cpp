#include "client_service.h"

#include <boost/algorithm/string.hpp>
#include <glog/logging.h>

#include "ascii_string.h"
#include "allocator.h"
#include "segment/status.h"
#include "nof/nof_runtime.h"

#include <csignal>
#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cctype>
#include <charconv>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <cstdlib>
#include <exception>
#include <fstream>
#include <future>
#include <iomanip>
#include <limits>
#include <map>
#if defined(__linux__)
#include <numa.h>
#endif
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <sched.h>
#include <thread>
#include <set>
#include <utility>
#include <vector>
#include <ylt/struct_json/json_reader.h>

#include "common.h"
#include "transfer_engine.h"
#include "topology.h"
#include "transfer_task.h"
#include "transport/transport.h"
#include "config.h"
#include "ha/leadership/leader_coordinator_factory.h"
#include "types.h"
#include "client_buffer.h"
#include "common/network.h"
#include "common/prefix_matcher.h"
#include "config/client_host_identity_config.h"
#include "config/client_object_checksum_config.h"
#include "replica_selection.h"
#include "rpc_types.h"
#include "kvcs_probe_rpc.h"
#include "local_hot_cache.h"
#include "config/client_auto_discovery_config.h"
#include "device/accelerator_registry.h"
#ifdef USE_INTRA_NVLINK
#include "gpu_vendor/intra_nvlink.h"
#endif
#include "crc_checksum.h"
#include "config/client_numa_config.h"
#include "config/shared_nvme_kv_config.h"
#include "shared_nvme_kv_backend.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/kvcs/kvcs_driver.h"
#include "storage/object_layout.h"

namespace mooncake {

std::optional<size_t> GetTransportRegistrationLimit(
    const std::string& protocol) {
    if (protocol == "efa" || protocol == "cxi") {
        return globalConfig().max_mr_size;
    }
    return std::nullopt;
}

namespace {

constexpr size_t kObjectChecksumD2HChunkSize = 8 * 1024 * 1024;
constexpr auto kInitialLeaderReadyTimeout = std::chrono::seconds(30);

class ScopedObjectChecksumBuffer {
   public:
    ScopedObjectChecksumBuffer(PinnedBufferPool& pool, size_t size)
        : pool_(pool), buffer_(pool_.Acquire(size)) {}

    ~ScopedObjectChecksumBuffer() { pool_.Release(std::move(buffer_)); }

    char* data() const { return buffer_.data; }

   private:
    PinnedBufferPool& pool_;
    PinnedBufferPool::Buffer buffer_;
};

constexpr size_t kProviderQueryThreads = 8;
constexpr size_t kProviderQueryMaxInflight = kProviderQueryThreads;

using ProviderQueryResponse = std::pair<ObjectStorageQueryResults, uint64_t>;

std::future<ProviderQueryResponse> QueryProviderAsync(
    ThreadPool& thread_pool, std::atomic<size_t>& inflight,
    std::shared_ptr<DistributedStorageBackend> provider_backend,
    std::vector<std::string> object_keys,
    std::chrono::steady_clock::time_point deadline,
    ObjectStorageQueryMode mode) {
    size_t active = inflight.load(std::memory_order_relaxed);
    while (active < kProviderQueryMaxInflight &&
           !inflight.compare_exchange_weak(active, active + 1,
                                           std::memory_order_acq_rel,
                                           std::memory_order_relaxed)) {
    }
    if (active >= kProviderQueryMaxInflight) return {};

    try {
        return thread_pool.submit(
            [provider_backend = std::move(provider_backend),
             object_keys = std::move(object_keys), deadline, mode, &inflight] {
                struct InflightGuard {
                    std::atomic<size_t>& count;
                    ~InflightGuard() {
                        count.fetch_sub(1, std::memory_order_release);
                    }
                } guard{inflight};
                const auto start = std::chrono::steady_clock::now();
                return std::make_pair(provider_backend->BatchQueryProvider(
                                          object_keys, deadline, mode),
                                      elapsed_us_since(start));
            });
    } catch (...) {
        inflight.fetch_sub(1, std::memory_order_release);
        return {};
    }
}

ProviderReadContext MakeProviderReadContext(
    ReplicaID replica_id, const ObjectStorageQueryContext& provider_context) {
    ProviderReadContext context;
    context.replica_id = replica_id;
    context.logical_key = provider_context.logical_key;
    context.total_shard = provider_context.total_shard;
    context.total_size = provider_context.total_size;
    context.layout_known = provider_context.layout_known;
    context.write_generation = provider_context.write_generation;
    context.shards.reserve(provider_context.shards.size());
    for (const auto& shard : provider_context.shards) {
        context.shards.push_back(ProviderShardReadContext{
            .shard_id = shard.shard_id,
            .size = shard.size,
        });
    }
    return context;
}

ObjectStorageQueryContext MakeObjectStorageQueryContext(
    const ProviderReadContext& context) {
    ObjectStorageQueryContext provider_context;
    provider_context.logical_key = context.logical_key;
    provider_context.total_shard = context.total_shard;
    provider_context.total_size = context.total_size;
    provider_context.layout_known = context.layout_known;
    provider_context.write_generation = context.write_generation;
    provider_context.from_kvcs_index = context.kvcs_index_token.has_value();
    provider_context.shards.reserve(context.shards.size());
    for (const auto& shard : context.shards) {
        provider_context.shards.push_back(ObjectStorageShardContext{
            .shard_id = shard.shard_id,
            .size = shard.size,
        });
    }
    return provider_context;
}

tl::expected<std::vector<Slice>, ErrorCode> TrimSlicesToSize(
    const std::vector<Slice>& slices, uint64_t object_size) {
    if (object_size == 0 || object_size > std::numeric_limits<size_t>::max()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    size_t remaining = static_cast<size_t>(object_size);
    std::vector<Slice> trimmed;
    trimmed.reserve(slices.size());
    for (const auto& slice : slices) {
        if (remaining == 0) break;
        if (slice.ptr == nullptr && slice.size != 0) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        const size_t size = std::min(slice.size, remaining);
        if (size != 0) trimmed.push_back(Slice{slice.ptr, size});
        remaining -= size;
    }
    if (remaining != 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return trimmed;
}

bool HasCompleteReplica(const std::vector<Replica::Descriptor>& replicas) {
    return std::any_of(replicas.begin(), replicas.end(),
                       [](const auto& replica) {
                           return replica.status == ReplicaStatus::COMPLETE;
                       });
}

tl::expected<QueryResult, ErrorCode> BuildQueryResult(
    const std::string& key,
    tl::expected<GetReplicaListResponse, ErrorCode> master_result,
    std::chrono::steady_clock::time_point start_time,
    const std::shared_ptr<DistributedStorageBackend>& backend,
    const tl::expected<ObjectStorageQueryContext, ErrorCode>* provider_result,
    HotCachePutToken token = {}) {
    std::vector<Replica::Descriptor> replicas;
    auto lease = std::chrono::steady_clock::time_point::max();
    std::optional<uint64_t> checksum;
    std::optional<std::string> resolved_tenant;
    if (master_result) {
        resolved_tenant = master_result->resolved_tenant_id;
        replicas = std::move(master_result->replicas);
        lease =
            start_time + std::chrono::milliseconds(master_result->lease_ttl_ms);
        checksum = master_result->object_checksum;
    }
    if (backend && backend->UsesKvcs()) {
        // Discard legacy Master-side KVCS descriptors. Provider metadata is
        // queried independently and is never protected by the Master's lease.
        std::erase_if(replicas, [&backend](const auto& replica) {
            return backend->IsProviderReplica(replica);
        });
        const auto rank = [](const Replica::Descriptor& replica) {
            if (replica.status != ReplicaStatus::COMPLETE) return 2;
            return replica.is_memory_replica() ? 0 : 1;
        };
        std::stable_sort(replicas.begin(), replicas.end(),
                         [&rank](const auto& lhs, const auto& rhs) {
                             return rank(lhs) < rank(rhs);
                         });
    }
    if (HasCompleteReplica(replicas)) {
        return QueryResult(std::move(replicas), lease, checksum,
                           resolved_tenant, token, {},
                           backend && backend->UsesKvcs());
    }
    if (backend && master_result && master_result->kvcs_index.has_value()) {
        const auto& index = master_result->kvcs_index.value();
        if (index.object_size == 0 || index.token.registration_seq == 0 ||
            index.token.master_epoch == UUID{}) {
            return tl::unexpected(ErrorCode::INVALID_REPLICA);
        }
        ObjectStorageQueryContext context{.logical_key = key,
                                          .total_shard = 1,
                                          .total_size = 0,
                                          .shards = {},
                                          .layout_known = false};
        if (index.chunk_size != 0 && index.chunk_size <= index.object_size) {
            const auto plan = PlanObjectShards(
                index.object_size, {.max_value_size = index.chunk_size,
                                    .inline_value_size = index.chunk_size,
                                    .max_shards = kKvcsMaxMaterializedShards});
            if (plan) {
                context.total_size = index.object_size;
                context.total_shard = plan->total_shard;
                context.layout_known = true;
                context.shards.reserve(plan->shards.size());
                for (const auto& shard : plan->shards)
                    context.shards.push_back({shard.shard_id, shard.size});
            }
        }
        Replica::Descriptor replica{
            .id = index.token.registration_seq,
            .descriptor_variant =
                backend->ProviderDescriptor(index.object_size),
            .status = ReplicaStatus::COMPLETE};
        std::vector<ProviderReadContext> contexts{
            MakeProviderReadContext(replica.id, context)};
        contexts.front().kvcs_index_token.emplace(index.token);
        return QueryResult(
            {replica}, std::chrono::steady_clock::time_point::max(),
            std::nullopt, resolved_tenant, token, std::move(contexts), false);
    }
    if (provider_result && *provider_result) {
        const auto& context = provider_result->value();
        if (context.logical_key != key ||
            (context.layout_known && context.total_size == 0) ||
            (!context.layout_known &&
             (context.total_size != 0 || context.total_shard != 1 ||
              !context.shards.empty()))) {
            return tl::unexpected(ErrorCode::INVALID_REPLICA);
        }
        Replica::Descriptor replica{
            .id = 0,
            .descriptor_variant =
                backend->ProviderDescriptor(context.total_size),
            .status = ReplicaStatus::COMPLETE};
        std::vector<ProviderReadContext> contexts{
            MakeProviderReadContext(replica.id, context)};
        return QueryResult(
            {replica}, std::chrono::steady_clock::time_point::max(),
            std::nullopt, resolved_tenant, token, std::move(contexts), false);
    }
    if (provider_result && !*provider_result &&
        provider_result->error() != ErrorCode::OBJECT_NOT_FOUND) {
        return tl::unexpected(provider_result->error());
    }
    if (!master_result) return tl::unexpected(master_result.error());
    return QueryResult(std::move(replicas), lease, checksum, resolved_tenant,
                       token, {}, false);
}

int GetCurrentNumaSocketId() {
#if defined(__linux__)
    if (numa_available() < 0) {
        return 0;
    }
    int cpu = sched_getcpu();
    if (cpu < 0) {
        return 0;
    }
    // numa_node_of_cpu() fills libnuma's per-node cpumask cache on first use;
    // see numaNodeCpuCacheMutex().
    int node;
    {
        std::lock_guard<std::mutex> guard(numaNodeCpuCacheMutex());
        node = numa_node_of_cpu(cpu);
    }
    return node < 0 ? 0 : node;
#else
    // libnuma is Linux-only; default to socket 0 elsewhere.
    return 0;
#endif
}

// Backing slot for Client::SetDefaultNofInitiatorFactoryForTesting.
std::function<std::shared_ptr<NVMeoFInitiator>()>&
DefaultNofInitiatorFactoryForTestingSlot() {
    static std::function<std::shared_ptr<NVMeoFInitiator>()> factory;
    return factory;
}

ErrorCode ScatterFragmentError(const Status& status) {
    return status.IsInvalidArgument() ? ErrorCode::INVALID_PARAMS
                                      : ErrorCode::TRANSFER_FAIL;
}

void MarkScatterOperationFailure(
    std::vector<tl::expected<int64_t, ErrorCode>>& results,
    const std::vector<std::optional<ErrorCode>>& entry_errors,
    const Status& status) {
    const auto error = ScatterFragmentError(status);
    for (size_t i = 0; i < results.size(); ++i) {
        if (results[i].has_value() && !entry_errors[i].has_value()) {
            results[i] = tl::unexpected(error);
        }
    }
}

// Collects the fragments of many ranged entries into a single scatter submit.
//
// One submit per entry would hand the transport one tiny transfer per key per
// layer; batching them lets the transport coalesce every fragment bound for the
// same segment into one transfer, which is what keeps layer-wise sessions at
// full bandwidth.
//
// ScatterTransferRange holds non-owning spans, so the offset/length storage
// lives here and must outlive the submit. Both vectors are reserved to the
// exact fragment count up front so pushes never reallocate under a live span.
class ScatterRangeBuilder {
   public:
    explicit ScatterRangeBuilder(size_t fragment_count)
        : zero_offsets_(fragment_count, 0) {
        remote_offsets_.reserve(fragment_count);
        lengths_.reserve(fragment_count);
        ranges_.reserve(fragment_count);
    }

    // `error_slot` is shared by every fragment of one entry and keeps the first
    // failure. Callbacks run on the waiting thread, so no locking is needed.
    void Add(TransferRequest::OpCode opcode, const std::string& remote_segment,
             uint64_t remote_base, size_t remote_size, const Slice& slice,
             uint64_t remote_offset, std::optional<ErrorCode>* error_slot) {
        const size_t index = remote_offsets_.size();
        remote_offsets_.push_back(static_cast<size_t>(remote_offset));
        lengths_.push_back(slice.size);
        ranges_.push_back(TransferEngine::ScatterTransferRange{
            .opcode = opcode,
            .remote_segment = remote_segment,
            .remote_base_offset = remote_base,
            .remote_size = remote_size,
            .local_buffer = slice.ptr,
            .local_capacity = slice.size,
            .local_offsets = std::span<const size_t>(&zero_offsets_[index], 1),
            .remote_offsets =
                std::span<const size_t>(&remote_offsets_[index], 1),
            .lengths = std::span<const size_t>(&lengths_[index], 1),
            .on_fragment_complete =
                [error_slot](size_t, const Status& status) {
                    if (!status.ok() && !error_slot->has_value()) {
                        *error_slot = ScatterFragmentError(status);
                    }
                },
        });
    }

    void Add(TransferRequest::OpCode opcode,
             const AllocatedBuffer::Descriptor& handle, const Slice& slice,
             uint64_t remote_offset, std::optional<ErrorCode>* error_slot) {
        Add(opcode, handle.transport_endpoint_, handle.buffer_address_,
            static_cast<size_t>(handle.size_), slice, remote_offset,
            error_slot);
    }

    bool empty() const { return ranges_.empty(); }

    const std::vector<TransferEngine::ScatterTransferRange>& ranges() const {
        return ranges_;
    }

   private:
    std::vector<size_t> zero_offsets_;
    std::vector<size_t> remote_offsets_;
    std::vector<size_t> lengths_;
    std::vector<TransferEngine::ScatterTransferRange> ranges_;
};

void CompleteScatterRanges(
    Client& client, ScatterRangeBuilder& builder,
    std::vector<tl::expected<int64_t, ErrorCode>>& results,
    const std::vector<std::optional<ErrorCode>>& entry_errors,
    const char* submit_fail_msg, const char* entry_fail_prefix) {
    if (builder.empty()) {
        return;
    }
    auto operation = client.SubmitScatter(builder.ranges());
    if (!operation) {
        LOG(ERROR) << submit_fail_msg;
        for (auto& result : results) {
            if (result.has_value()) {
                result = tl::unexpected(ErrorCode::TRANSFER_FAIL);
            }
        }
        return;
    }
    (void)operation->wait();
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value() || !entry_errors[i].has_value()) {
            continue;
        }
        LOG(ERROR) << entry_fail_prefix << ", entry=" << i
                   << ", error=" << static_cast<int>(entry_errors[i].value());
        results[i] = tl::unexpected(entry_errors[i].value());
    }
}

struct ReplicaTransferSummary {
    size_t allocated_memory_replicas = 0;
    size_t allocated_nof_replicas = 0;
    size_t allocated_dfs_replicas = 0;
    size_t allocated_shared_replicas = 0;
    size_t successful_memory_transfers = 0;
    size_t successful_nof_transfers = 0;
    size_t successful_dfs_transfers = 0;
    size_t successful_shared_transfers = 0;
    size_t failed_memory_transfers = 0;
    size_t failed_nof_transfers = 0;
    size_t failed_dfs_transfers = 0;
    size_t failed_shared_transfers = 0;
    ErrorCode first_error = ErrorCode::OK;

    void RecordAllocatedReplica(const Replica::Descriptor& replica) {
        if (replica.is_memory_replica()) {
            ++allocated_memory_replicas;
        } else if (replica.is_nof_replica()) {
            ++allocated_nof_replicas;
        } else if (replica.is_dfs_replica()) {
            ++allocated_dfs_replicas;
        } else if (replica.is_shared_kv_replica()) {
            ++allocated_shared_replicas;
        }
    }

    void RecordSuccess(ReplicaType replica_type) {
        if (replica_type == ReplicaType::MEMORY) {
            ++successful_memory_transfers;
        } else if (replica_type == ReplicaType::NOF_SSD) {
            ++successful_nof_transfers;
        } else if (replica_type == ReplicaType::DFS) {
            ++successful_dfs_transfers;
        } else if (replica_type == ReplicaType::SHARED_NVME_KV) {
            ++successful_shared_transfers;
        }
    }

    void RecordFailure(ReplicaType replica_type, ErrorCode error) {
        if (replica_type == ReplicaType::MEMORY) {
            ++failed_memory_transfers;
        } else if (replica_type == ReplicaType::NOF_SSD) {
            ++failed_nof_transfers;
        } else if (replica_type == ReplicaType::DFS) {
            ++failed_dfs_transfers;
        } else if (replica_type == ReplicaType::SHARED_NVME_KV) {
            ++failed_shared_transfers;
        }
        if (first_error == ErrorCode::OK) {
            first_error = error;
        }
    }
};

bool NonDfsTransfersSucceeded(const ReplicaTransferSummary& summary) {
    return summary.successful_memory_transfers ==
               summary.allocated_memory_replicas &&
           summary.successful_nof_transfers == summary.allocated_nof_replicas &&
           summary.failed_memory_transfers == 0 &&
           summary.failed_nof_transfers == 0 &&
           summary.successful_shared_transfers ==
               summary.allocated_shared_replicas &&
           summary.failed_shared_transfers == 0;
}

bool AllAllocatedTransfersSucceeded(const ReplicaTransferSummary& summary) {
    return NonDfsTransfersSucceeded(summary) &&
           summary.successful_dfs_transfers == summary.allocated_dfs_replicas &&
           summary.failed_dfs_transfers == 0;
}

bool HasExpectedReplicaAllocation(const ReplicateConfig& config,
                                  const ReplicaTransferSummary& summary) {
    if (config.nof_replica_num == 0 && config.dfs_replica_num == 0 &&
        config.shared_nvme_kv_replica_num == 0) {
        return summary.allocated_memory_replicas > 0;
    }
    if (DetermineReplicaWriteMode(config) ==
        ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA) {
        return summary.allocated_memory_replicas +
                   summary.allocated_nof_replicas +
                   summary.allocated_shared_replicas >
               0;
    }
    return summary.allocated_memory_replicas == config.replica_num &&
           summary.allocated_nof_replicas == config.nof_replica_num &&
           summary.allocated_dfs_replicas == config.dfs_replica_num &&
           summary.allocated_shared_replicas ==
               config.shared_nvme_kv_replica_num;
}

std::optional<ErrorCode> ValidatePreferSameNodeWriteConfig(
    const ReplicateConfig& config) {
    if (config.nof_replica_num > 0 || config.shared_nvme_kv_replica_num > 0) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported with "
                      "NoF or shared KV replicas";
        return ErrorCode::INVALID_PARAMS;
    }
    if (config.replica_num != 1) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported with "
                      "replica_num != 1";
        return ErrorCode::INVALID_PARAMS;
    }

    return std::nullopt;
}

// success describes whether the overall put should succeed. Reliable modes
// require all allocated replicas to complete. Flexible dual-replica mode only
// requires one replica type to succeed, so success may be true while
// revoke_type is also set for the failed side.
struct FinalizeDecision {
    std::optional<ReplicaType> end_type;
    std::optional<ReplicaType> revoke_type;
    bool success = false;
    ErrorCode error = ErrorCode::OK;
};

FinalizeDecision DetermineFinalizeDecision(
    const ReplicateConfig& config, const ReplicaTransferSummary& summary) {
    const auto write_mode = DetermineReplicaWriteMode(config);
    const bool allocation_satisfied =
        HasExpectedReplicaAllocation(config, summary);

    if (write_mode != ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA) {
        const bool all_transfers_succeeded =
            AllAllocatedTransfersSucceeded(summary);
        if (allocation_satisfied && all_transfers_succeeded) {
            return {.end_type = ReplicaType::ALL,
                    .revoke_type = std::nullopt,
                    .success = true,
                    .error = ErrorCode::OK};
        }
        return {.end_type = std::nullopt,
                .revoke_type = ReplicaType::ALL,
                .success = false,
                .error = allocation_satisfied
                             ? (summary.first_error == ErrorCode::OK
                                    ? ErrorCode::TRANSFER_FAIL
                                    : summary.first_error)
                             : ErrorCode::NO_AVAILABLE_HANDLE};
    }

    const bool memory_succeeded = summary.successful_memory_transfers > 0;

    const bool shared = config.shared_nvme_kv_replica_num > 0;
    const auto secondary_type =
        shared ? ReplicaType::SHARED_NVME_KV : ReplicaType::NOF_SSD;
    const bool secondary_succeeded =
        shared ? summary.successful_shared_transfers > 0
               : summary.successful_nof_transfers > 0;

    if (memory_succeeded && secondary_succeeded) {
        return {.end_type = ReplicaType::ALL,
                .revoke_type = std::nullopt,
                .success = true,
                .error = ErrorCode::OK};
    }

    if (memory_succeeded) {
        const auto secondary_allocated = shared
                                             ? summary.allocated_shared_replicas
                                             : summary.allocated_nof_replicas;
        return {.end_type = ReplicaType::MEMORY,
                .revoke_type = secondary_allocated > 0
                                   ? std::optional{secondary_type}
                                   : std::nullopt,
                .success = true,
                .error = ErrorCode::OK};
    }
    if (secondary_succeeded) {
        return {.end_type = secondary_type,
                .revoke_type = summary.allocated_memory_replicas > 0
                                   ? std::optional{ReplicaType::MEMORY}
                                   : std::nullopt,
                .success = true,
                .error = ErrorCode::OK};
    }

    return {.end_type = std::nullopt,
            .revoke_type = ReplicaType::ALL,
            .success = false,
            .error = summary.first_error == ErrorCode::OK
                         ? ErrorCode::NO_AVAILABLE_HANDLE
                         : summary.first_error};
}

}  // namespace

[[nodiscard]] size_t CalculateSliceSize(const std::vector<Slice>& slices) {
    size_t slice_size = 0;
    for (const auto& slice : slices) {
        slice_size += slice.size;
    }
    return slice_size;
}

[[nodiscard]] size_t CalculateSliceSize(std::span<const Slice> slices) {
    size_t slice_size = 0;
    for (const auto& slice : slices) {
        slice_size += slice.size;
    }
    return slice_size;
}

Client::Client(const std::string& local_hostname,
               const std::string& metadata_connstring,
               const std::string& protocol,
               const std::map<std::string, std::string>& labels,
               const std::string& tenant_id)
    : client_id_(generate_uuid()),
      metrics_(ClientMetric::Create(merge_labels(labels))),
      master_client_(client_id_,
                     metrics_ ? &metrics_->master_client_metric : nullptr,
                     tenant_id),
      local_hostname_(local_hostname),
      host_id_(
          ClientHostIdentityConfig::FromEnvironment(local_hostname).host_id),
      physical_placement_(
          ClientHostIdentityConfig::PhysicalFromEnvironment(local_hostname)),
      metadata_connstring_(metadata_connstring),
      protocol_(protocol),
      object_checksum_enabled_(
          ClientObjectChecksumConfig::IsEnabledAtFirstUse()),
      pinned_buffer_pool_(std::make_unique<PinnedBufferPool>()),
      provider_query_thread_pool_(kProviderQueryThreads),
      write_thread_pool_(2),
      task_thread_pool_(4) {
    LOG(INFO) << "client_id=" << client_id_;
    if (!host_id_.empty()) {
        LOG(INFO) << "client_id=" << client_id_ << ", host_id=" << host_id_;
    }
    if (object_checksum_enabled_) {
        LOG(INFO) << "Object checksum validation is enabled";
    }

    if (metrics_) {
        if (metrics_->GetReportingInterval() > 0) {
            LOG(INFO) << "Client metrics enabled with reporting thread started "
                         "(interval: "
                      << metrics_->GetReportingInterval() << "s)";
        } else {
            LOG(INFO)
                << "Client metrics enabled but reporting disabled (interval=0)";
        }
    } else {
        LOG(INFO) << "Client metrics disabled (set MC_STORE_CLIENT_METRIC=1 to "
                     "enable)";
    }
}

Client::~Client() {
    task_poll_running_ = false;
    if (task_poll_thread_.joinable()) {
        task_poll_thread_.join();
    }

    storage_heartbeat_running_ = false;
    if (storage_heartbeat_thread_.joinable()) {
        storage_heartbeat_thread_.join();
    }
    // The heartbeat thread has drained any in-flight gather refresh.
    if (!gather_endpoint_.empty()) {
        (void)master_client_.PublishGatherEndpoint(GetSegmentEndpoint(),
                                                   gather_endpoint_, true);
    }

    leader_monitor_running_ = false;
    if (leader_monitor_thread_.joinable()) {
        leader_monitor_thread_.join();
    }

    {
        std::lock_guard<std::mutex> lock(graceful_unmount_timer_mutex_);
        graceful_unmount_timer_stopping_ = true;
    }
    graceful_unmount_timer_cv_.notify_all();

    // Stop queued timer/task callbacks before tearing down segment state.
    task_running_ = false;
    // Drain speculative queries before their inflight counter and backend die.
    provider_query_thread_pool_.stop();
    task_thread_pool_.stop();

    // Unmount callbacks must finish before the service and sources are drained.
    gather_service_.reset();
    gather_clients_.clear();

    // Make copies to avoid modifying while iterating
    std::vector<Segment> mounted_segments_copy;
    std::vector<Segment> gracefully_unmounting_segments_copy;
    std::vector<std::pair<UUID, std::function<void(const UUID&)>>>
        graceful_cleanup_callbacks;
    {
        std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
        mounted_segments_copy.reserve(mounted_segments_.size());
        for (auto& entry : mounted_segments_) {
            mounted_segments_copy.emplace_back(entry.second);
        }
        for (auto& entry : gracefully_unmounting_segments_) {
            gracefully_unmounting_segments_copy.emplace_back(entry.second);
        }
        graceful_cleanup_callbacks.reserve(
            graceful_unmount_cleanup_callbacks_.size());
        for (auto& entry : graceful_unmount_cleanup_callbacks_) {
            graceful_cleanup_callbacks.emplace_back(entry.first,
                                                    std::move(entry.second));
        }
        graceful_unmount_cleanup_callbacks_.clear();
    }

    // Unmount mounted segments: notify master + local cleanup
    for (auto& segment : mounted_segments_copy) {
        auto result =
            UnmountSegment(reinterpret_cast<void*>(segment.base), segment.size);
        if (!result) {
            LOG(ERROR) << "Failed to unmount segment in destructor: "
                       << toString(result.error());
        }
    }

    // Unregister gracefully unmounting segments: master already has timer
    for (auto& segment : gracefully_unmounting_segments_copy) {
        int rc = transfer_engine_->unregisterLocalMemory(
            reinterpret_cast<void*>(segment.base));
        if (rc != 0 && rc != ERR_ADDRESS_NOT_REGISTERED) {
            LOG(ERROR) << "Failed to unregister transfer buffer in destructor: "
                       << rc;
        }
    }

    // Clear any remaining segments
    {
        std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
        mounted_segments_.clear();
        gracefully_unmounting_segments_.clear();
    }

    for (auto& entry : graceful_cleanup_callbacks) {
        if (entry.second) {
            entry.second(entry.first);
        }
    }

    // Stop hot cache handler before unregistering/freeing its backing memory.
    hot_cache_handler_.reset();
    UnregisterLocalHotCacheMemory();
    hot_cache_.reset();
}

ReplicateConfig Client::AttachHostId(const ReplicateConfig& config) const {
    ReplicateConfig client_cfg = config;
    if (dfs_storage_backend_ && dfs_storage_backend_->UsesKvcs()) {
        // KVCS owns its metadata and is written independently of Master
        // commits.
        client_cfg.dfs_replica_num = 0;
    }
    if (!host_id_.empty()) {
        client_cfg.host_id = host_id_;
    }
    if (protocol_ == "mnnvl" && physical_placement_) {
        // A request cannot advertise reachability outside this engine's domain.
        client_cfg.fabric_domain = physical_placement_->fabric_domain;
        if (!client_cfg.requester_placement &&
            (!client_cfg.requester_self_id ||
             client_cfg.requester_self_id->empty()))
            client_cfg.requester_placement = *physical_placement_;
    }
    return client_cfg;
}

std::optional<SegmentLocality> Client::DiscoverSegmentLocality(
    const Topology& topology, const std::string& location) {
    if (!location.starts_with("cpu:")) return std::nullopt;
    int32_t node = -1;
    const auto value = std::string_view(location).substr(4);
    const auto [end, error] =
        std::from_chars(value.data(), value.data() + value.size(), node);
    if (error != std::errc{} || end != value.data() + value.size() || node < 0)
        return std::nullopt;
    const auto matrix = topology.getMatrix();
    const auto entry = matrix.find(location);
    return SegmentLocality{node, entry == matrix.end()
                                     ? std::vector<std::string>{}
                                     : entry->second.preferred_hca};
}

Client::HcaAffinity Client::MakeHcaAffinity(
    const Topology& topology, std::vector<SegmentBufferInfo> buffers) {
    auto matrix = topology.getMatrix();
    for (auto& [location, entry] : matrix) {
        auto& hcas = entry.preferred_hca;
        std::sort(hcas.begin(), hcas.end());
        hcas.erase(std::unique(hcas.begin(), hcas.end()), hcas.end());
    }
    return
        [matrix = std::move(matrix), buffers = std::move(buffers)](
            std::span<const Slice> slices) -> const std::vector<std::string>& {
            static const std::vector<std::string> empty;
            const std::vector<std::string>* common = nullptr;
            for (const auto& slice : slices) {
                if (slice.size == 0) continue;
                if (!slice.ptr) return empty;
                const auto address = reinterpret_cast<uintptr_t>(slice.ptr);
                std::string location;
                for (const auto& buffer : buffers) {
                    if (address < buffer.addr) continue;
                    const auto offset = address - buffer.addr;
                    if (offset >= buffer.length ||
                        slice.size > buffer.length - offset)
                        continue;
                    location = buffer.location;
                    SegmentsLocationInfo segments;
                    if (parseSegmentsLocation(location, segments)) {
                        location = resolveSegmentsLocation(
                            segments, buffer.length, offset);
                        if (location !=
                            resolveSegmentsLocation(segments, buffer.length,
                                                    offset + slice.size - 1))
                            return empty;
                    }
                    break;
                }
                const auto entry = matrix.find(location);
                if (entry == matrix.end() ||
                    entry->second.preferred_hca.empty())
                    return empty;
                if (!common)
                    common = &entry->second.preferred_hca;
                else if (*common != entry->second.preferred_hca)
                    return empty;
            }
            return common ? *common : empty;
        };
}

Client::HcaAffinity Client::MakeHcaAffinity() const {
    if (protocol_ != "rdma" || !StoreHcaAffinityEnabled() || !transfer_engine_)
        return {};
    const auto topology = transfer_engine_->getLocalTopology();
    std::vector<SegmentBufferInfo> buffers;
    if (!topology ||
        transfer_engine_->getSegmentBuffers(LOCAL_SEGMENT_ID, buffers) != 0)
        return {};
    return MakeHcaAffinity(*topology, std::move(buffers));
}

void Client::AttachHcaAffinity(ReplicateConfig& config,
                               const std::vector<Slice>& slices) const {
    if (config.preferred_hca_names) return;
    if (auto infer = MakeHcaAffinity()) {
        auto hcas = infer(slices);
        if (!hcas.empty()) config.preferred_hca_names = std::move(hcas);
    }
}

ErrorCode Client::ReadReplicaSelector::operator()(
    const std::vector<Replica::Descriptor>& replicas,
    std::span<const Slice> destinations, Replica::Descriptor& result) {
    // No topology copies, registration lookups or callback allocations for
    // disabled affinity, non-RDMA clients or single-copy reads.
    if (!StoreHcaAffinityEnabled() || client_->protocol_ != "rdma" ||
        replicas.size() <= 1) {
        return client_->FindFirstCompleteReplica(replicas, result);
    }
    if (!initialized_) {
        initialized_ = true;
        if (auto infer = client_->MakeHcaAffinity()) {
            context_ = std::make_unique<Context>(std::move(infer),
                                                 client_->GetLocalEndpoints());
        }
    }
    if (!context_) return client_->FindFirstCompleteReplica(replicas, result);
    const auto& hcas = context_->infer(destinations);
    if (hcas.empty())
        return client_->FindFirstCompleteReplica(replicas, result);
    const auto* selected =
        SelectBestReplica(replicas, context_->endpoints, hcas);
    if (!selected) return ErrorCode::INVALID_REPLICA;
    result = *selected;
    return ErrorCode::OK;
}

static std::vector<std::string> ParseDeviceNames(std::string_view value) {
    std::vector<std::string> devices;
    boost::split(devices, std::string(value), boost::is_any_of(","),
                 boost::token_compress_on);
    for (auto& device : devices) {
        device = std::string(TrimAsciiWhitespace(device));
    }
    return devices;
}

tl::expected<std::optional<ha::HABackendSpec>, ErrorCode> ParseHABackendSpec(
    const std::string& master_server_entry) {
    const auto delimiter_pos = master_server_entry.find("://");
    if (delimiter_pos == std::string::npos) {
        return std::optional<ha::HABackendSpec>{std::nullopt};
    }

    const bool redis_cluster =
        master_server_entry.substr(0, delimiter_pos) == "redis+cluster";
    auto backend_type = ha::ParseHABackendType(
        redis_cluster ? "redis" : master_server_entry.substr(0, delimiter_pos));
    if (!backend_type.has_value()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto availability = ha::ValidateHABackendAvailability(backend_type.value());
    if (availability != ErrorCode::OK) {
        return tl::make_unexpected(availability);
    }

    return std::optional<ha::HABackendSpec>{ha::HABackendSpec{
        .type = backend_type.value(),
        .connstring = redis_cluster
                          ? master_server_entry
                          : master_server_entry.substr(delimiter_pos + 3),
        .cluster_namespace = "",
        .redis_read_only = backend_type.value() == ha::HABackendType::REDIS,
    }};
}

tl::expected<void, ErrorCode> CheckRegisterMemoryParams(
    const void* addr, size_t length, const std::string& protocol) {
    if (addr == nullptr) {
        LOG(ERROR) << "addr is nullptr";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (length == 0) {
        LOG(ERROR) << "length is 0";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (auto limit = GetTransportRegistrationLimit(protocol);
        limit.has_value() && length > *limit) {
        LOG(ERROR) << "length " << length << " exceeds registration limit "
                   << *limit << " for protocol " << protocol;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return {};
}

ErrorCode Client::ConnectToMaster(const std::string& master_server_entry) {
    auto ha_backend_spec = ParseHABackendSpec(master_server_entry);
    if (!ha_backend_spec) {
        LOG(ERROR) << "Invalid HA backend entry: " << master_server_entry;
        return ha_backend_spec.error();
    }

    if (ha_backend_spec.value().has_value()) {
        auto coordinator =
            ha::CreateLeaderCoordinator(ha_backend_spec.value().value());
        if (!coordinator) {
            LOG(ERROR) << "Failed to create HA backend coordinator: "
                       << toString(coordinator.error());
            return coordinator.error();
        }

        auto master_view = ha::ReadCurrentViewOrWaitForReady(
            *coordinator.value(), kInitialLeaderReadyTimeout);
        if (!master_view) {
            LOG(ERROR) << "Failed to discover a ready master view: "
                       << toString(master_view.error());
            return master_view.error();
        }
        if (!master_view->has_value()) {
            // An absent ready view can mean either no elected leader or an
            // elected leader whose endpoint is still hidden during recovery.
            LOG(ERROR) << "No master became ready within "
                       << kInitialLeaderReadyTimeout.count() << " seconds";
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }

        auto err = SwitchLeader(master_view->value());
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "Failed to connect to master";
            return err;
        }

        leader_coordinator_ = std::move(coordinator.value());
        direct_master_address_.clear();
        if (!leader_monitor_running_.exchange(true)) {
            leader_monitor_thread_ =
                std::thread([this]() { this->LeaderMonitorThreadMain(); });
        }
        return ErrorCode::OK;
    } else {
        auto err = ConnectMasterEndpoint(master_server_entry);
        if (err != ErrorCode::OK) {
            return err;
        }
        direct_master_address_ = master_server_entry;
        {
            std::lock_guard<std::mutex> lock(leader_switch_mutex_);
            current_master_view_.reset();
        }
        last_ping_success_.store(true);
        return ErrorCode::OK;
    }
}

void Client::EnterHaRuntimeMode() {
    if (!leader_coordinator_) {
        return;
    }

    // Foreground RPCs keep their normal retry policy. Only the HA heartbeat
    // and leader-readiness probes use the separately configured fast-fail
    // control pool once initialization has completed.
    master_client_.EnableHaConnectionPolicy();
}

ErrorCode Client::ConnectMasterEndpoint(const std::string& address) {
    if (!metrics_) return master_client_.Connect(address);

    return metrics_->master_heartbeat_metric.ObserveConnect(
        [this, &address] { return master_client_.Connect(address); });
}

ErrorCode Client::SwitchLeader(const ha::MasterView& target_view) {
    std::lock_guard<std::mutex> lock(leader_switch_mutex_);

    if (current_master_view_.has_value()) {
        const auto& current_view = current_master_view_.value();
        if (target_view.view_version < current_view.view_version) {
            return ErrorCode::OK;
        }

        if (target_view.view_version == current_view.view_version &&
            target_view.leader_address == current_view.leader_address &&
            last_ping_success_.load()) {
            return ErrorCode::OK;
        }
    }

    auto err = ConnectMasterEndpoint(target_view.leader_address);
    if (err != ErrorCode::OK) {
        last_ping_success_.store(false);
        return err;
    }

    current_master_view_ = target_view;
    last_ping_success_.store(true);
    return ErrorCode::OK;
}

void Client::LeaderMonitorThreadMain() {
    // WaitForViewChange now blocks on a backend watch and returns as soon as
    // leadership actually changes, so this timeout no longer drives polling
    // cadence -- it is only a periodic re-sync safety net that re-reads the
    // current view in case a watch event was missed (e.g. a connection blip).
    // Keeping it long (30s instead of 1s) collapses steady-state backend load
    // from ~1 read/sec/client to ~1 read/30s/client without affecting failover
    // responsiveness, which is driven by the watch.
    constexpr auto kViewChangeTimeout = std::chrono::milliseconds(30000);
    constexpr auto kErrorRetryInterval = std::chrono::milliseconds(1000);

    while (leader_monitor_running_.load()) {
        std::optional<ViewVersionId> known_version;
        {
            std::lock_guard<std::mutex> lock(leader_switch_mutex_);
            if (current_master_view_.has_value()) {
                known_version = current_master_view_->view_version;
            }
        }

        auto view_change = leader_coordinator_->WaitForViewChange(
            known_version, kViewChangeTimeout);
        if (!view_change) {
            LOG(WARNING) << "Failed to wait for leader view change: "
                         << toString(view_change.error());
            std::this_thread::sleep_for(kErrorRetryInterval);
            continue;
        }

        if (!view_change->changed || !view_change->current_view.has_value()) {
            // A warming leader owns master_view without exposing a routable
            // endpoint. Acknowledge the empty observation so the next wait
            // blocks on the ready-value update instead of spinning on the old
            // view version.
            if (view_change->changed &&
                !view_change->current_view.has_value()) {
                std::lock_guard<std::mutex> lock(leader_switch_mutex_);
                // Do not let a stale empty watch result erase a newer view
                // installed concurrently by the heartbeat recovery path.
                const bool still_on_observed_view =
                    known_version.has_value()
                        ? current_master_view_.has_value() &&
                              current_master_view_->view_version ==
                                  known_version.value()
                        : !current_master_view_.has_value();
                if (still_on_observed_view) {
                    current_master_view_.reset();
                }
            }
            continue;
        }

        auto err = SwitchLeader(view_change->current_view.value());
        if (err != ErrorCode::OK) {
            LOG(WARNING) << "Failed to switch to leader "
                         << view_change->current_view->leader_address << ": "
                         << toString(err);
            std::this_thread::sleep_for(kErrorRetryInterval);
        }
    }
}

void Client::EnsureStorageControlPlaneStarted() {
    if (!storage_heartbeat_running_.exchange(true)) {
        storage_heartbeat_thread_ =
            std::thread([this]() { this->StorageHeartbeatThreadMain(); });
    }

    if (!task_poll_running_.exchange(true)) {
        task_poll_thread_ =
            std::thread([this]() { this->TaskPollThreadMain(); });
    }
}

ErrorCode Client::InitTransferEngine(
    const std::string& local_hostname, const std::string& metadata_connstring,
    const std::string& protocol,
    const std::optional<std::string>& device_names) {
    // TEs created through the Store entry (Client::Create ->
    // InitTransferEngine) are tagged so ascend_direct can resolve a per-role
    // link config (e.g. Store=RoCE/D2H, P2P=HCCS/D2D). The flag only needs to
    // be live while the ascend transport is installed below; reset it on every
    // exit path. Assumes TE inits are serialized within the process.
    struct StoreTeInitGuard {
        ~StoreTeInitGuard() { globalConfig().ascend_store_te_init = false; }
    } store_te_init_guard;
    if (protocol == "ascend") {
        globalConfig().ascend_store_te_init = true;
    }

    // The Store never sends or reads Transfer Engine notifications, so the
    // engine it creates keeps RDMA notifications off; on ordinary rdma their
    // channel registers 32 MiB per endpoint. MC_RDMA_NOTIFY_ENABLED does not
    // turn them back on here. It still applies to an engine passed to
    // Client::Create and to other engines in the process.
    transfer_engine_->setRdmaNotifyEnabled(false);

    // Check if using TENT mode - TENT handles transport configuration
    // internally. Use the engine's own check rather than the raw env var:
    // if Mooncake was built without USE_TENT, the env var has no effect on
    // the TransferEngine, so the store must still install transports.
    bool use_tent = transfer_engine_->isUsingTent();

    bool auto_discover = false;
    if (!use_tent) {
        auto config = ClientAutoDiscoveryConfig::FromEnvironment(
            protocol, device_names.has_value());
        auto_discover = config.enabled;
        transfer_engine_->setAutoDiscover(
            {.enabled = auto_discover, .protocol = protocol});

        // Honor filters when auto-discovery is enabled; otherwise warn once
        if (auto_discover) {
            LOG(INFO)
                << "Transfer engine auto discovery is enabled for protocol: "
                << protocol;
        }

        config.LoadFiltersFromEnvironment();
        if (auto_discover) {
            transfer_engine_->setWhitelistFilters(std::move(config.filters));
        }
    }

    if (protocol == "ascend" || protocol == "ubshmem") {
        const char* ascend_use_fabric_mem = getEnvWithFallback(
            "MC_ASCEND_ENABLE_USE_FABRIC_MEM", "ASCEND_ENABLE_USE_FABRIC_MEM");
        if (ascend_use_fabric_mem) {
            std::string val(ascend_use_fabric_mem);
            std::transform(val.begin(), val.end(), val.begin(),
                           [](unsigned char c) { return std::tolower(c); });
            if (val != "0" && val != "false" && val != "off" && val != "no") {
                globalConfig().ascend_use_fabric_mem = true;
            }
        }
    }
    if (protocol == "sunrise_link") {
        const char* sunrise_use_device_mem_env =
            std::getenv("SUNRISE_USE_DEVICE_MEM");
        if (sunrise_use_device_mem_env) {
            globalConfig().sunrise_use_device_mem = true;
            LOG(INFO) << "SUNRISE_USE_DEVICE_MEM enabled: segments will be "
                      << "allocated in device memory via tangMalloc";
        }
    }
    auto [hostname, port] = parseHostNameWithPort(local_hostname);
    int rc = transfer_engine_->init(metadata_connstring, local_hostname,
                                    hostname, port);
    if (rc != 0) {
        LOG(ERROR) << "Failed to initialize transfer engine, rc=" << rc;
        return ErrorCode::INTERNAL_ERROR;
    }

    // TENT mode: Skip manual transport installation - TENT handles this
    // internally
    if (use_tent) {
        LOG(INFO)
            << "Using TENT mode - transport configuration handled internally";
        if (device_names.has_value()) {
            LOG(INFO)
                << "Note: device_names parameter is ignored in TENT mode. "
                << "Configure devices via TENT config file or environment "
                   "variables.";
        }
        return ErrorCode::OK;
    }

    if (!auto_discover) {
        LOG(INFO) << "Transfer engine auto discovery is disabled for protocol: "
                  << protocol;

        Transport* transport = nullptr;

        if (protocol == "rdma" || protocol == "efa") {
            if (!device_names.has_value() || device_names->empty()) {
                LOG(ERROR) << "RDMA protocol requires device names when auto "
                              "discovery is disabled";
                return ErrorCode::INVALID_PARAMS;
            }

            LOG(INFO) << "Using specified RDMA devices: "
                      << device_names.value();

            std::vector<std::string> devices =
                ParseDeviceNames(device_names.value());

            // Manually discover topology with specified devices only
            auto topology = transfer_engine_->getLocalTopology();
            if (topology) {
                topology->discover(devices);
                LOG(INFO) << "Topology discovery complete with specified "
                             "devices. Found "
                          << topology->getHcaList().size() << " HCAs";
            }

            transport = transfer_engine_->installTransport(protocol, nullptr);
            if (!transport) {
                LOG(ERROR) << "Failed to install RDMA transport with specified "
                              "devices";
                return ErrorCode::INTERNAL_ERROR;
            }
        } else if (protocol == "tcp") {
            if (device_names.has_value()) {
                LOG(WARNING)
                    << "TCP protocol does not use device names, ignoring";
            }

            try {
                transport = transfer_engine_->installTransport("tcp", nullptr);
            } catch (std::exception& e) {
                LOG(ERROR) << "tcp_transport_install_failed error_message=\""
                           << e.what() << "\"";
                return ErrorCode::INTERNAL_ERROR;
            }

            if (!transport) {
                LOG(ERROR) << "Failed to install TCP transport";
                return ErrorCode::INTERNAL_ERROR;
            }
        } else if (protocol == "nvlink" || protocol == "ascend" ||
                   protocol == "ubshmem" || protocol == "sunrise_link") {
            if (device_names.has_value()) {
                LOG(WARNING) << protocol
                             << " protocol does not use device names, ignoring";
            }
            try {
                transport =
                    transfer_engine_->installTransport(protocol, nullptr);
            } catch (std::exception& e) {
                LOG(ERROR) << protocol
                           << "_transport_install_failed error_message=\""
                           << e.what() << "\"";
                return ErrorCode::INTERNAL_ERROR;
            }

            if (!transport) {
                LOG(ERROR) << "Failed to install " << protocol << " transport";
                return ErrorCode::INTERNAL_ERROR;
            }
        } else if (protocol == "cxl") {
            if (device_names.has_value()) {
                LOG(WARNING) << "CXL protocol does not use device "
                                "names, ignoring";
            }
            try {
                transport = transfer_engine_->installTransport("cxl", nullptr);
            } catch (std::exception& e) {
                LOG(ERROR) << "cxl_transport_install_failed error_message=\""
                           << e.what() << "\"";
                return ErrorCode::INTERNAL_ERROR;
            }

            if (!transport) {
                LOG(ERROR) << "Failed to install CXL transport";
                return ErrorCode::INTERNAL_ERROR;
            }
        } else if (protocol == "cxi") {
            // Auto-discovery is RDMA-only, so populate the topology with the
            // CXI NICs before installing the transport (an empty device list
            // means "all NICs"); otherwise CxiTransport finds no devices.
            std::vector<std::string> devices;
            if (device_names.has_value() && !device_names->empty()) {
                devices = ParseDeviceNames(device_names.value());
            }
            auto topology = transfer_engine_->getLocalTopology();
            if (topology) {
                topology->discover(devices);
                LOG(INFO) << "Topology discovery complete for CXI. Found "
                          << topology->getHcaList().size() << " HCAs";
            }
            try {
                transport = transfer_engine_->installTransport("cxi", nullptr);
            } catch (std::exception& e) {
                LOG(ERROR) << "cxi_transport_install_failed error_message=\""
                           << e.what() << "\"";
                return ErrorCode::INTERNAL_ERROR;
            }

            if (!transport) {
                LOG(ERROR) << "Failed to install CXI transport";
                return ErrorCode::INTERNAL_ERROR;
            }
        } else if (protocol == "ub") {
            auto deviceName = device_names.value_or("bonding_dev_0");
            LOG(ERROR) << "ub protocol entable device names is " << deviceName;
            auto devices = ParseDeviceNames(deviceName);
            auto topology = transfer_engine_->getLocalTopology();
            if (topology) {
                topology->discover(devices);
                LOG(INFO) << "Topology discovery complete with specified "
                             "devices. Found "
                          << topology->getHcaList().size() << " HCAs";
            }
            transport = transfer_engine_->installTransport("ub", nullptr);
            if (!transport) {
                LOG(ERROR) << "Failed to install ub transport with specified "
                              "devices";
                return ErrorCode::INTERNAL_ERROR;
            }
        } else if (protocol == "nvlink_intra") {
#ifdef USE_INTRA_NVLINK
            LOG(INFO) << "Using intra-NVLink protocol.";
            transport =
                transfer_engine_->installTransport("nvlink_intra", nullptr);
            if (!transport) {
                LOG(ERROR) << "Failed to install nvlink_intra transport.";
                return ErrorCode::INTERNAL_ERROR;
            }
#else
            LOG(ERROR)
                << "--protocol=nvlink_intra requires USE_INTRA_NVLINK=ON, "
                   "please rebuild mooncake from source.";
            return ErrorCode::INVALID_PARAMS;
#endif
        } else {
            LOG(ERROR) << "unsupported_protocol protocol=" << protocol;
            return ErrorCode::INVALID_PARAMS;
        }
    }

    return ErrorCode::OK;
}

void Client::InitTransferSubmitter() {
    // Initialize TransferSubmitter after transfer engine is ready
    // Keep using logical local_hostname for name-based behaviors; endpoint is
    // used separately where needed.
    // Unconditional; no NofWorkerPool is created when nof_initiator_ is null.
    const int numa_socket_id =
        ClientNumaConfig::FromEnvironment().socket_id.value_or(
            GetCurrentNumaSocketId());
    // ClientMetric::nof_metric exists only in USE_NOF builds.
    NofMetric* nof_metric = nullptr;
#ifdef USE_NOF
    nof_metric = metrics_ ? &metrics_->nof_metric : nullptr;
#endif
    transfer_submitter_ = std::make_unique<TransferSubmitter>(
        *transfer_engine_, storage_backend_, local_hostname_,
        metrics_ ? &metrics_->transfer_metric : nullptr, numa_socket_id,
        nof_initiator_, nof_metric);
}

void Client::SetDefaultNofInitiatorFactoryForTesting(
    std::function<std::shared_ptr<NVMeoFInitiator>()> factory) {
    DefaultNofInitiatorFactoryForTestingSlot() = std::move(factory);
}

std::shared_ptr<NVMeoFInitiator> Client::GetNofInitiatorForTesting() const {
    return nof_initiator_;
}

tl::expected<void, ErrorCode> Client::InitSharedNvmeKv() {
    const char* path = std::getenv("MOONCAKE_SHARED_NVME_KV_CONFIG");
    if (!path || !*path) {
        return {};
    }
    if (tenant_id() != TenantId::kDefaultValue) {
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    }

    std::ifstream input(path);
    if (!input) {
        LOG(ERROR) << "Cannot open shared NVMe KV config: " << path;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto config = SharedNvmeKvConfig::Parse(input);
    if (!config) {
        LOG(ERROR) << "Invalid shared NVMe KV config: " << config.error();
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::vector<std::shared_ptr<NvmeKvObjectStore>> backends;
    for (const auto& options : config->namespaces) {
        auto connector = std::make_unique<NvmeKvConnector>();
        auto result = connector->Init(options);
        if (!result) {
            return tl::unexpected(result.error());
        }
        backends.push_back(
            SharedNvmeKvBackend::CreateObjectStore(std::move(connector)));
    }

    SetSharedKvBackends(std::move(backends));
    return {};
}

void Client::SetSharedKvBackends(
    std::vector<std::shared_ptr<NvmeKvObjectStore>> backends) {
    if (shared_kv_backend_) {
        throw std::invalid_argument(
            "shared KV namespaces must be configured once");
    }

    shared_kv_backend_ =
        std::make_shared<SharedNvmeKvBackend>(std::move(backends));
}

std::optional<std::shared_ptr<Client>> Client::Create(
    const std::string& local_hostname, const std::string& metadata_connstring,
    const std::string& protocol, const std::optional<std::string>& device_names,
    const std::string& master_server_entry,
    const std::shared_ptr<TransferEngine>& transfer_engine,
    std::map<std::string, std::string> labels, const std::string& tenant_id,
    std::shared_ptr<NVMeoFInitiator> nof_initiator) {
    // Reused engines retain their metadata mode. In particular, P2PHANDSHAKE
    // must publish the engine's actual endpoint rather than the Store hostname.
    const auto& resolved_metadata =
        transfer_engine && metadata_connstring.empty()
            ? transfer_engine->getMetadataConnectionString()
            : metadata_connstring;
    auto client = std::shared_ptr<Client>(new Client(
        local_hostname, resolved_metadata, protocol, labels, tenant_id));
    if (!nof_initiator) {
        // nullptr means "use the process default", not "disable NoF" —
        // existing callers keep the pre-parameter behavior. Explicit disable
        // is MC_NOF_BACKEND=none; explicit injection is a non-null initiator.
        auto& factory = DefaultNofInitiatorFactoryForTestingSlot();
        nof_initiator = factory ? factory() : CreateNofRuntime().initiator;
    }
    client->nof_initiator_ = std::move(nof_initiator);

    ErrorCode err = client->ConnectToMaster(master_server_entry);
    if (err != ErrorCode::OK) {
        return std::nullopt;
    }

    // Initialize storage backend if storage_root_dir is valid
    auto config_response = client->master_client_.GetStorageConfig();
    if (!config_response) {
        LOG(ERROR) << "Failed to get storage config from master";
        // Fallback to GetFsdir for backward compatibility
        auto response = client->master_client_.GetFsdir();
        if (!response) {
            LOG(ERROR) << "Failed to get fsdir from master";
        } else if (response.value().empty()) {
            LOG(INFO)
                << "Storage root directory is not set. persisting data is "
                   "disabled.";
        } else {
            auto dir_string = response.value();
            size_t pos = dir_string.find_last_of('/');
            if (pos != std::string::npos) {
                std::string storage_root_dir = dir_string.substr(0, pos);
                std::string fs_subdir = dir_string.substr(pos + 1);
                LOG(INFO) << "Storage root directory is: " << storage_root_dir;
                LOG(INFO) << "Fs subdir is: " << fs_subdir;
                // Initialize storage backend with default eviction settings
                auto prep_err = client->PrepareStorageBackend(
                    storage_root_dir, fs_subdir, true, 0);
                if (prep_err != ErrorCode::OK) {
                    LOG(ERROR)
                        << "Failed to initialize storage backend: " << prep_err
                        << ". Persistence was requested via fsdir but is "
                           "unavailable.";
                    return std::nullopt;
                }
            } else {
                LOG(ERROR) << "Invalid fsdir format: " << dir_string;
                return std::nullopt;
            }
        }
    } else {
        auto config = config_response.value();
        if (config.fsdir.empty()) {
            LOG(INFO)
                << "Storage root directory is not set. persisting data is "
                   "disabled.";
        } else {
            size_t pos = config.fsdir.find_last_of('/');
            if (pos != std::string::npos) {
                std::string storage_root_dir = config.fsdir.substr(0, pos);
                std::string fs_subdir = config.fsdir.substr(pos + 1);
                LOG(INFO) << "Storage root directory is: " << storage_root_dir;
                LOG(INFO) << "Fs subdir is: " << fs_subdir;
                LOG(INFO) << "Disk eviction enabled: "
                          << config.enable_disk_eviction;
                LOG(INFO) << "Quota bytes: " << config.quota_bytes;
                // Initialize storage backend with config from master
                auto prep_err = client->PrepareStorageBackend(
                    storage_root_dir, fs_subdir, config.enable_disk_eviction,
                    config.quota_bytes);
                if (prep_err != ErrorCode::OK) {
                    LOG(ERROR)
                        << "Failed to initialize storage backend: " << prep_err
                        << ". Persistence was requested via storage config "
                           "but is unavailable.";
                    return std::nullopt;
                }
            } else {
                LOG(ERROR) << "Invalid fsdir format: " << config.fsdir;
                return std::nullopt;
            }
        }
    }

    auto shared_kv = client->InitSharedNvmeKv();
    if (!shared_kv) {
        LOG(ERROR) << "Failed to initialize shared NVMe KV: "
                   << shared_kv.error();
        return std::nullopt;
    }
    client->EnterHaRuntimeMode();

    // this only performs RPC calls
    if (protocol == "rpc_only") {
        LOG(INFO) << "Use rpc only. Skip initializing transfer engine.";
        return client;
    }

    // Initialize transfer engine
    if (transfer_engine == nullptr) {
        client->transfer_engine_ = std::make_shared<TransferEngine>();
        err = client->InitTransferEngine(local_hostname, metadata_connstring,
                                         protocol, device_names);
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "Failed to initialize transfer engine";
            return std::nullopt;
        }
    } else {
        client->transfer_engine_ = transfer_engine;
        LOG(INFO) << "Use existing transfer engine instance. Skip its "
                     "initialization.";
    }

    client->InitTransferSubmitter();
    // Initialize local hot cache
    err = client->InitLocalHotCache();
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "Failed to initialize local hot cache";
    }

    return client;
}

tl::expected<void, ErrorCode> Client::Get(const std::string& object_key,
                                          std::vector<Slice>& slices) {
    auto query_result = Query(object_key);
    if (!query_result) {
        return tl::unexpected(query_result.error());
    }
    return Get(object_key, query_result.value(), slices);
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchGet(
    const std::vector<std::string>& object_keys,
    std::unordered_map<std::string, std::vector<Slice>>& slices) {
    auto batched_query_results = BatchQuery(object_keys);

    // If any queries failed, return error results immediately for failed
    // queries
    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(object_keys.size());

    std::vector<QueryResult> valid_query_results;
    std::vector<size_t> valid_indices;
    std::vector<std::string> valid_keys;

    for (size_t i = 0; i < batched_query_results.size(); ++i) {
        if (batched_query_results[i]) {
            valid_query_results.emplace_back(batched_query_results[i].value());
            valid_indices.emplace_back(i);
            valid_keys.emplace_back(object_keys[i]);
            results.emplace_back();  // placeholder for successful results
        } else {
            results.emplace_back(
                tl::unexpected(batched_query_results[i].error()));
        }
    }

    // If we have any valid queries, process them
    if (!valid_keys.empty()) {
        std::unordered_map<std::string, std::vector<Slice>> valid_slices;
        for (const auto& key : valid_keys) {
            auto it = slices.find(key);
            if (it != slices.end()) {
                valid_slices[key] = it->second;
            }
        }

        auto valid_results =
            BatchGet(valid_keys, valid_query_results, valid_slices);

        // Merge results back
        for (size_t i = 0; i < valid_indices.size(); ++i) {
            results[valid_indices[i]] = valid_results[i];
        }
    }

    return results;
}

tl::expected<
    std::unordered_map<UUID, std::vector<std::string>, boost::hash<UUID>>,
    ErrorCode>
Client::BatchQueryIp(const std::vector<UUID>& client_ids) {
    auto result = master_client_.BatchQueryIp(client_ids);
    return result;
}

tl::expected<std::unordered_map<std::string, std::vector<Replica::Descriptor>>,
             ErrorCode>
Client::QueryByRegex(const std::string& str) {
    auto result = master_client_.GetReplicaListByRegex(str);
    return result;
}

tl::expected<QueryResult, ErrorCode> Client::Query(
    const std::string& object_key, ObjectStorageQueryMode mode) {
    if (dfs_storage_backend_ && dfs_storage_backend_->UsesKvcs()) {
        const auto start = std::chrono::steady_clock::now();
        auto results = BatchQuery({object_key}, mode);
        if (metrics_) {
            metrics_->ObserveQueryLatency("single_total",
                                          elapsed_us_since(start));
        }
        return std::move(results.front());
    }
    const auto token = hot_cache_ ? hot_cache_->AcquirePutToken(object_key)
                                  : HotCachePutToken{};
    std::chrono::steady_clock::time_point start_time =
        std::chrono::steady_clock::now();
    auto result = master_client_.GetReplicaList(object_key);
    if (!result) {
        return tl::unexpected(result.error());
    }
    return tl::expected<QueryResult, ErrorCode>(
        tl::in_place, std::move(result.value().replicas),
        start_time + std::chrono::milliseconds(result.value().lease_ttl_ms),
        result.value().object_checksum, result.value().resolved_tenant_id,
        token);
}

tl::expected<QueryResult, ErrorCode> Client::QueryReadOnly(
    const std::string& object_key) {
    std::chrono::steady_clock::time_point start_time =
        std::chrono::steady_clock::now();
    auto result = master_client_.GetReplicaListReadOnly(object_key);
    if (!result) {
        return tl::unexpected(result.error());
    }
    // The admin read-only path grants no lease: pin the expiry to now so the
    // caller cannot mistake this metadata for a lease-protected one.
    return QueryResult(std::move(result.value().replicas), start_time,
                       result.value().object_checksum);
}

std::vector<tl::expected<QueryResult, ErrorCode>> Client::BatchQuery(
    const std::vector<std::string>& object_keys, ObjectStorageQueryMode mode) {
    return BatchQuery(object_keys, master_client_.tenant_id(), mode);
}

bool Client::SupportsProviderQuery() const {
    return dfs_storage_backend_ &&
           dfs_storage_backend_->SupportsProviderQuery();
}

std::vector<tl::expected<QueryResult, ErrorCode>> Client::BatchQuery(
    const std::vector<std::string>& object_keys, const std::string& tenant_id,
    ObjectStorageQueryMode mode) {
    const auto tokens = hot_cache_ ? hot_cache_->AcquirePutTokens(object_keys)
                                   : std::vector<HotCachePutToken>{};
    const auto start = std::chrono::steady_clock::now();
    auto backend = dfs_storage_backend_;
    const bool use_provider = backend && backend->UsesKvcs() &&
                              backend->SupportsProviderQuery() &&
                              tenant_id == master_client_.tenant_id();
    const auto index_backend =
        use_provider ? backend->PhysicalProbeBackendId() : std::string{};
    if (!index_backend.empty()) {
        const auto master_start = std::chrono::steady_clock::now();
        auto master_results = master_client_.BatchGetReplicaListWithKvcsIndex(
            object_keys, tenant_id, index_backend);
        if (metrics_) {
            metrics_->ObserveQueryLatency("batch_master",
                                          elapsed_us_since(master_start));
        }
        if (master_results.size() != object_keys.size()) {
            master_results.assign(object_keys.size(),
                                  tl::unexpected(ErrorCode::RPC_FAIL));
        }
        const auto merge_start = std::chrono::steady_clock::now();
        std::vector<tl::expected<QueryResult, ErrorCode>> results;
        results.reserve(object_keys.size());
        for (size_t i = 0; i < object_keys.size(); ++i) {
            results.emplace_back(BuildQueryResult(
                object_keys[i], std::move(master_results[i]), start, backend,
                nullptr, tokens.empty() ? HotCachePutToken{} : tokens[i]));
        }
        if (metrics_) {
            metrics_->ObserveQueryLatency("batch_merge",
                                          elapsed_us_since(merge_start));
            metrics_->ObserveQueryLatency("batch_total",
                                          elapsed_us_since(start));
        }
        return results;
    }
    const auto deadline =
        use_provider ? start + backend->ProviderQueryTimeout() : start;
    std::future<ProviderQueryResponse> future;
    if (use_provider && backend->CanQueryProviderInParallel()) {
        future = QueryProviderAsync(provider_query_thread_pool_,
                                    provider_query_inflight_, backend,
                                    object_keys, deadline, mode);
    }
    const auto master_start = std::chrono::steady_clock::now();
    auto master_results =
        master_client_.BatchGetReplicaList(object_keys, tenant_id);
    if (metrics_)
        metrics_->ObserveQueryLatency("batch_master",
                                      elapsed_us_since(master_start));
    if (master_results.size() != object_keys.size()) {
        master_results.assign(object_keys.size(),
                              tl::unexpected(ErrorCode::RPC_FAIL));
    }
    const auto needs_provider = [&backend](const auto& result) {
        return !result ||
               !std::any_of(result->replicas.begin(), result->replicas.end(),
                            [&backend](const auto& replica) {
                                return replica.status ==
                                           ReplicaStatus::COMPLETE &&
                                       !backend->IsProviderReplica(replica);
                            });
    };
    const bool need_provider =
        use_provider && std::any_of(master_results.begin(),
                                    master_results.end(), needs_provider);
    ObjectStorageQueryResults provider_results;
    if (need_provider) {
        const auto provider_start = std::chrono::steady_clock::now();
        const bool speculative = future.valid();
        if (!speculative) {
            // Disabled parallelism or a busy executor must not change hits.
            std::vector<ObjectKey> missing_keys;
            std::vector<size_t> missing_indices;
            for (size_t i = 0; i < master_results.size(); ++i) {
                if (needs_provider(master_results[i])) {
                    missing_keys.push_back(object_keys[i]);
                    missing_indices.push_back(i);
                }
            }
            auto missing_results =
                backend->BatchQueryProvider(missing_keys, std::nullopt, mode);
            provider_results.assign(
                object_keys.size(),
                tl::unexpected(ErrorCode::OBJECT_NOT_FOUND));
            if (missing_results.size() == missing_indices.size()) {
                for (size_t i = 0; i < missing_indices.size(); ++i)
                    provider_results[missing_indices[i]] =
                        std::move(missing_results[i]);
            } else {
                for (size_t index : missing_indices)
                    provider_results[index] =
                        tl::unexpected(ErrorCode::INTERNAL_ERROR);
            }
        } else if (future.wait_until(deadline) == std::future_status::ready) {
            try {
                provider_results = std::move(future.get().first);
            } catch (...) {
                provider_results.assign(
                    object_keys.size(),
                    tl::unexpected(ErrorCode::INTERNAL_ERROR));
            }
        } else {
            provider_results.assign(object_keys.size(),
                                    tl::unexpected(ErrorCode::RPC_TIMEOUT));
        }
        if (provider_results.size() != object_keys.size()) {
            provider_results.assign(object_keys.size(),
                                    tl::unexpected(ErrorCode::INTERNAL_ERROR));
        }
        // SDK 0.4.7 reports query timeouts as unavailable. Neither advisory
        // failure may suppress a lookup with the normal operation budget.
        std::vector<ObjectKey> retry_keys;
        std::vector<size_t> retry_indices;
        for (size_t i = 0; i < provider_results.size(); ++i) {
            if (speculative && needs_provider(master_results[i]) &&
                !provider_results[i] &&
                (provider_results[i].error() == ErrorCode::RPC_TIMEOUT ||
                 provider_results[i].error() == ErrorCode::KVCS_UNAVAILABLE)) {
                retry_keys.push_back(object_keys[i]);
                retry_indices.push_back(i);
            }
        }
        if (!retry_keys.empty()) {
            auto required =
                backend->BatchQueryProvider(retry_keys, std::nullopt, mode);
            if (required.size() == retry_keys.size()) {
                for (size_t i = 0; i < required.size(); ++i)
                    provider_results[retry_indices[i]] = std::move(required[i]);
            }
        }
        if (metrics_)
            metrics_->ObserveQueryLatency("batch_provider",
                                          elapsed_us_since(provider_start));
    }
    const auto merge_start = std::chrono::steady_clock::now();
    std::vector<tl::expected<QueryResult, ErrorCode>> results;
    results.reserve(object_keys.size());
    for (size_t i = 0; i < object_keys.size(); ++i) {
        results.emplace_back(BuildQueryResult(
            object_keys[i], std::move(master_results[i]), start,
            use_provider ? backend : nullptr,
            provider_results.empty() ? nullptr : &provider_results[i],
            tokens.empty() ? HotCachePutToken{} : tokens[i]));
    }
    if (metrics_) {
        metrics_->ObserveQueryLatency("batch_merge",
                                      elapsed_us_since(merge_start));
        metrics_->ObserveQueryLatency("batch_total", elapsed_us_since(start));
    }
    return results;
}

std::vector<tl::expected<QueryResult, ErrorCode>> Client::BatchQueryReadOnly(
    const std::vector<std::string>& object_keys) {
    return BatchQueryReadOnly(object_keys, master_client_.tenant_id());
}

std::vector<tl::expected<QueryResult, ErrorCode>> Client::BatchQueryReadOnly(
    const std::vector<std::string>& object_keys, const std::string& tenant_id) {
    std::chrono::steady_clock::time_point start_time =
        std::chrono::steady_clock::now();
    auto response =
        master_client_.BatchGetReplicaListReadOnly(object_keys, tenant_id);

    // Check if we got the expected number of responses
    if (response.size() != object_keys.size()) {
        LOG(ERROR) << "BatchQueryReadOnly response size mismatch. Expected: "
                   << object_keys.size() << ", Got: " << response.size();
        // Return vector of RPC_FAIL errors
        std::vector<tl::expected<QueryResult, ErrorCode>> results;
        results.reserve(object_keys.size());
        for (size_t i = 0; i < object_keys.size(); ++i) {
            results.emplace_back(tl::unexpected(ErrorCode::RPC_FAIL));
        }
        return results;
    }
    std::vector<tl::expected<QueryResult, ErrorCode>> results;
    results.reserve(response.size());
    for (size_t i = 0; i < response.size(); ++i) {
        if (response[i]) {
            // No lease granted on the read-only path: expiry pinned to now.
            results.emplace_back(
                QueryResult(std::move(response[i].value().replicas), start_time,
                            response[i].value().object_checksum));
        } else {
            results.emplace_back(tl::unexpected(response[i].error()));
        }
    }
    return results;
}

tl::expected<uint64_t, ErrorCode> Client::ComputeObjectChecksumForSlices(
    const std::string& object_key, const std::vector<Slice>& slices,
    size_t object_size) {
    CrcChecksum checksum;
    size_t remaining = object_size;
    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    std::unique_ptr<ScopedObjectChecksumBuffer> staging;

    for (const auto& slice : slices) {
        const size_t bytes = std::min(slice.size, remaining);
        if (bytes == 0) {
            continue;
        }
        if (slice.ptr == nullptr) {
            LOG(ERROR) << "object_checksum_null_slice key=" << object_key;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }

        if (!runtime_accelerator.FindDeviceForPointer(slice.ptr)) {
            checksum.Update(slice.ptr, bytes);
            remaining -= bytes;
            continue;
        }

        if (!staging) {
            staging = std::make_unique<ScopedObjectChecksumBuffer>(
                *pinned_buffer_pool_,
                std::min(kObjectChecksumD2HChunkSize, object_size));
        }
        size_t offset = 0;
        while (offset < bytes) {
            const size_t chunk =
                std::min(kObjectChecksumD2HChunkSize, bytes - offset);
            const auto* source = static_cast<const char*>(slice.ptr) + offset;
            if (!runtime_accelerator.CopyToHost(staging->data(), source,
                                                chunk)) {
                LOG(ERROR) << "object_checksum_d2h_failed key=" << object_key
                           << " size=" << chunk;
                return tl::unexpected(ErrorCode::TRANSFER_FAIL);
            }
            checksum.Update(staging->data(), chunk);
            offset += chunk;
        }
        remaining -= bytes;
    }

    if (remaining != 0) {
        LOG(ERROR) << "object_checksum_slices_too_small key=" << object_key
                   << " missing_bytes=" << remaining;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return checksum.Finalize();
}

tl::expected<void, ErrorCode> Client::VerifyObjectChecksum(
    const std::string& object_key, const std::vector<Slice>& slices,
    size_t object_size, std::optional<uint64_t> expected_checksum) {
    if (!object_checksum_enabled_) {
        return {};
    }
    if (!expected_checksum.has_value()) {
        VLOG(1) << "object_checksum_absent key=" << object_key;
        return {};
    }

    auto actual_checksum =
        ComputeObjectChecksumForSlices(object_key, slices, object_size);
    if (!actual_checksum) {
        return tl::unexpected(actual_checksum.error());
    }
    if (*actual_checksum != *expected_checksum) {
        LOG(ERROR) << "object_checksum_mismatch key=" << object_key
                   << " expected=" << *expected_checksum
                   << " actual=" << *actual_checksum;
        return tl::unexpected(ErrorCode::CHECKSUM_MISMATCH);
    }
    return {};
}

tl::expected<std::vector<std::string>, ErrorCode> Client::BatchReplicaClear(
    const std::vector<std::string>& object_keys, const UUID& client_id,
    const std::string& segment_name) {
    auto result =
        master_client_.BatchReplicaClear(object_keys, client_id, segment_name);
    return result;
}

tl::expected<void, ErrorCode> Client::Get(const std::string& object_key,
                                          const QueryResult& query_result,
                                          std::vector<Slice>& slices) {
    if (!query_result.allow_provider_fallback &&
        query_result.IsLeaseExpired()) {
        return tl::unexpected(ErrorCode::LEASE_EXPIRED);
    }
    // Select a complete replica for this request's destination.
    Replica::Descriptor replica;
    ErrorCode err =
        MakeReadReplicaSelector()(query_result.replicas, slices, replica);
    if (err != ErrorCode::OK) {
        if (err == ErrorCode::INVALID_REPLICA) {
            LOG(ERROR) << "no_complete_replicas_found key=" << object_key;
        }
        return tl::unexpected(err);
    }

    const bool provider_read = dfs_storage_backend_ &&
                               dfs_storage_backend_->IsProviderReplica(replica);
    auto fail_or_read_kvcs =
        [&](ErrorCode error) -> tl::expected<void, ErrorCode> {
        if (error != ErrorCode::INVALID_PARAMS &&
            query_result.allow_provider_fallback && !provider_read &&
            dfs_storage_backend_ && dfs_storage_backend_->UsesKvcs()) {
            auto fallback =
                GetKvcs(object_key, slices, calculate_total_size(replica),
                        query_result.object_checksum);
            if (fallback) return {};
        }
        return tl::unexpected(error);
    };
    if (query_result.IsLeaseExpired()) {
        return fail_or_read_kvcs(ErrorCode::LEASE_EXPIRED);
    }

    // Check local hot cache and update replica descriptor if cache hit
    bool cache_used = false;
    if (hot_cache_ && replica.is_memory_replica()) {
        cache_used = RedirectToHotCache(object_key, replica);
    }

    auto t0_get = std::chrono::steady_clock::now();
    if (replica.is_dfs_replica()) {
        err = ReadDfsReplica(object_key, replica, slices,
                             query_result.FindProviderReadContext(replica.id));
    } else if (replica.is_shared_kv_replica()) {
        auto results = ReadSharedKvReplicas(
            {{object_key, replica.get_shared_kv_descriptor(), &slices}});
        err = results[0] ? ErrorCode::OK : results[0].error();
    } else {
        err = TransferRead(replica, slices);
    }

    // Release the cache block after transfer completes (memcpy is done)
    if (hot_cache_ && cache_used) {
        hot_cache_->ReleaseHotKey(object_key);
    }

    auto us_get = std::chrono::duration_cast<std::chrono::microseconds>(
                      std::chrono::steady_clock::now() - t0_get)
                      .count();
    if (metrics_) {
        metrics_->transfer_metric.get_latency_us.observe(us_get);
    }

    if (err != ErrorCode::OK) {
        if (err == ErrorCode::OBJECT_NOT_FOUND) {
            ReconcileMissingKvcsReplica(object_key, query_result, replica);
        }
        LOG(ERROR) << "transfer_read_failed key=" << object_key;
        return fail_or_read_kvcs(err);
    }

    auto checksum_result = VerifyObjectChecksum(
        object_key, slices, calculate_total_size(replica),
        provider_read ? std::nullopt : query_result.object_checksum);
    if (!checksum_result) {
        // add checksum err for single-key
        auto* dfs_metric = GetDfsMetricPtr();
        if (replica.is_dfs_replica() && dfs_metric) {
            dfs_metric->RecordReadErrors(toString(checksum_result.error()));
        }
        return fail_or_read_kvcs(checksum_result.error());
    }

    // Frequency admission: only promote frequently accessed keys to hot cache.
    // Skip when cache_used — data was already served from local cache, no need
    // to re-promote or increment the CMS counter.
    if (ShouldAdmitToHotCache(object_key, cache_used)) {
        ProcessSlicesAsync(object_key, slices, replica,
                           query_result.hot_cache_token);
    }

    if (query_result.IsLeaseExpired()) {
        LOG(WARNING) << "lease_expired_before_data_transfer_completed key="
                     << object_key;
        return fail_or_read_kvcs(ErrorCode::LEASE_EXPIRED);
    }
    // Log cache hit statistics
    if (hot_cache_ && replica.is_memory_replica()) {
        VLOG(1) << "Get completed: key=" << object_key
                << " cache_hit=" << (cache_used ? 1 : 0);
    }

    return {};
}

tl::expected<void, ErrorCode> Client::Get(const std::string& object_key,
                                          const QueryResult& query_result,
                                          std::vector<Slice>& slices,
                                          uint64_t src_offset) {
    if (!query_result.allow_provider_fallback &&
        query_result.IsLeaseExpired()) {
        return tl::unexpected(ErrorCode::LEASE_EXPIRED);
    }
    Replica::Descriptor replica;
    ErrorCode err =
        MakeReadReplicaSelector()(query_result.replicas, slices, replica);
    if (err != ErrorCode::OK) {
        if (err == ErrorCode::INVALID_REPLICA) {
            LOG(ERROR) << "no_complete_replicas_found key=" << object_key;
        }
        return tl::unexpected(err);
    }
    const bool kvcs = dfs_storage_backend_ && dfs_storage_backend_->UsesKvcs();
    auto fail_or_read_kvcs =
        [&](ErrorCode error) -> tl::expected<void, ErrorCode> {
        if (error != ErrorCode::INVALID_PARAMS && kvcs &&
            query_result.allow_provider_fallback) {
            auto result = GetKvcsRange(
                object_key, calculate_total_size(replica), slices, src_offset);
            if (result) return {};
        }
        return tl::unexpected(error);
    };
    if (query_result.IsLeaseExpired()) {
        return fail_or_read_kvcs(ErrorCode::LEASE_EXPIRED);
    }
    if (kvcs && dfs_storage_backend_->IsProviderReplica(replica)) {
        return GetKvcsRange(object_key, calculate_total_size(replica), slices,
                            src_offset);
    }
    if (!replica.is_memory_replica()) {
        LOG(ERROR) << "Range read only supported for memory replicas, key="
                   << object_key;
        return fail_or_read_kvcs(ErrorCode::INVALID_REPLICA);
    }

    auto t0_get = std::chrono::steady_clock::now();
    err = TransferReadRange(replica, slices, src_offset);
    auto us_get = std::chrono::duration_cast<std::chrono::microseconds>(
                      std::chrono::steady_clock::now() - t0_get)
                      .count();
    if (metrics_) {
        metrics_->transfer_metric.get_latency_us.observe(us_get);
    }

    if (err != ErrorCode::OK) {
        LOG(ERROR) << "transfer_read_range_failed key=" << object_key;
        return fail_or_read_kvcs(err);
    }
    if (query_result.IsLeaseExpired()) {
        LOG(WARNING) << "lease_expired_before_data_transfer_completed key="
                     << object_key;
        return fail_or_read_kvcs(ErrorCode::LEASE_EXPIRED);
    }
    return {};
}

std::optional<TransferEngine::ScatterTransferOperation> Client::SubmitScatter(
    const std::vector<TransferEngine::ScatterTransferRange>& transfers,
    TransferIntent intent) {
    if (!transfer_engine_) {
        LOG(ERROR) << "TransferSubmitter not initialized";
        return std::nullopt;
    }
    auto mutable_transfers = transfers;
    for (auto& transfer : mutable_transfers)
        transfer.intent_type = static_cast<int>(intent);
    return transfer_engine_->submitScatter(mutable_transfers);
}

std::optional<StoreScatterTransferOperation> Client::SubmitScatterNative(
    const std::vector<TransferEngine::ScatterTransferRange>& transfers,
    TransferIntent intent) {
    if (!transfer_submitter_) {
        LOG(ERROR) << "TransferSubmitter not initialized";
        return std::nullopt;
    }
    return transfer_submitter_->submitNativeScatter(transfers, intent);
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchGet(
    const std::vector<std::string>& object_keys,
    const std::vector<QueryResult>& query_results,
    std::unordered_map<std::string, std::vector<Slice>>& slices,
    bool group_by_target) {
    if (!transfer_submitter_) {
        LOG(ERROR) << "TransferSubmitter not initialized";
        std::vector<tl::expected<void, ErrorCode>> results;
        results.reserve(object_keys.size());
        for (size_t i = 0; i < object_keys.size(); ++i) {
            results.emplace_back(tl::unexpected(ErrorCode::INVALID_PARAMS));
        }
        return results;
    }

    // Validate input size consistency
    if (query_results.size() != object_keys.size()) {
        LOG(ERROR) << "Query results size (" << query_results.size()
                   << ") doesn't match object keys size (" << object_keys.size()
                   << ")";
        std::vector<tl::expected<void, ErrorCode>> results;
        results.reserve(object_keys.size());
        for (size_t i = 0; i < object_keys.size(); ++i) {
            results.emplace_back(tl::unexpected(ErrorCode::INVALID_PARAMS));
        }
        return results;
    }

    // Collect all transfer operations for parallel execution
    // Tuple: (index, key, future, replica, cache_used)
    std::vector<std::tuple<size_t, std::string, TransferFuture,
                           Replica::Descriptor, bool>>
        pending_transfers;
    struct TargetReadGroup {
        std::vector<size_t> indexes;
        std::vector<Replica::Descriptor> replicas;
        std::vector<std::vector<Slice>> slices;
        std::vector<bool> cache_used;
    };
    std::unordered_map<std::string, TargetReadGroup> target_groups;
    std::vector<DfsReadRequest> dfs_read_requests;
    std::vector<size_t> dfs_read_indices;
    std::vector<Replica::Descriptor> dfs_read_replicas;
    std::vector<SharedKvIORequest> shared_read_requests;
    std::vector<size_t> shared_read_indices;
    std::vector<ObjectStorageGetRequest> provider_read_requests;
    ObjectStorageQueryResults provider_read_contexts;
    std::vector<const ProviderReadContext*> provider_read_tokens;
    std::vector<size_t> provider_read_indices;
    std::vector<size_t> provider_read_sizes;
    provider_read_sizes.reserve(object_keys.size());
    std::vector<tl::expected<void, ErrorCode>> results(object_keys.size());
    // Record batch get transfer latency (Submit + Wait)
    auto t0_batch_get = std::chrono::steady_clock::now();

    // Collect cache hit statistics for the entire batch
    size_t total_cache_hits = 0;

    auto select_replica = MakeReadReplicaSelector();
    // Submit all transfers in parallel
    for (size_t i = 0; i < object_keys.size(); ++i) {
        const auto& key = object_keys[i];
        const auto& query_result = query_results[i];

        auto slices_it = slices.find(key);
        if (slices_it == slices.end()) {
            LOG(ERROR) << "Slices not found for key: " << key;
            results[i] = tl::unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }
        // Select a complete replica for this key's destination.
        Replica::Descriptor replica;
        ErrorCode err =
            select_replica(query_result.replicas, slices_it->second, replica);
        if (err != ErrorCode::OK) {
            if (err == ErrorCode::INVALID_REPLICA) {
                LOG(ERROR) << "no_complete_replicas_found key=" << key;
            }
            results[i] = tl::unexpected(err);
            continue;
        }

        // Validate the requested length without accessing the replica's
        // buffer. A malformed request keeps its transfer error even when the
        // lease has expired.
        if (replica.is_memory_replica() &&
            CalculateSliceSize(slices_it->second) !=
                replica.get_memory_descriptor().buffer_descriptor.size_) {
            LOG(ERROR) << "Transfer length mismatch for key: " << key;
            results[i] = tl::unexpected(ErrorCode::TRANSFER_FAIL);
            continue;
        }
        if (query_result.IsLeaseExpired()) {
            results[i] = tl::unexpected(ErrorCode::LEASE_EXPIRED);
            continue;
        }

        bool cache_used = false;
        if (hot_cache_ && replica.is_memory_replica()) {
            cache_used = RedirectToHotCache(key, replica);
            if (cache_used) {
                total_cache_hits++;
            }
        }

        // Submit transfer operation asynchronously
        std::optional<TransferFuture> future;
        if (replica.is_dfs_replica()) {
            if (!dfs_storage_backend_) {
                LOG(ERROR) << "DFS backend is not initialized";
                if (auto* dfs_metric = GetDfsMetricPtr()) {
                    dfs_metric->RecordReadErrors(
                        toString(ErrorCode::DFS_SERVICE_UNAVAILABLE));
                }
                results[i] = tl::unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
                continue;
            }
            const auto& desc = replica.get_dfs_descriptor();
            if (const auto* provider_context =
                    query_result.FindProviderReadContext(replica.id)) {
                if (!dfs_storage_backend_->IsProviderReplica(replica) ||
                    provider_context->logical_key != key ||
                    (provider_context->layout_known &&
                     provider_context->total_size != desc.object_size)) {
                    results[i] = tl::unexpected(ErrorCode::INVALID_PARAMS);
                    continue;
                }
                auto trimmed_slices =
                    provider_context->layout_known
                        ? TrimSlicesToSize(slices_it->second, desc.object_size)
                        : tl::expected<std::vector<Slice>, ErrorCode>(
                              slices_it->second);
                if (!trimmed_slices) {
                    results[i] = tl::unexpected(trimmed_slices.error());
                    continue;
                }
                auto runtime =
                    device::GetAcceleratorRegistry().RuntimeAccelerators();
                if (std::any_of(trimmed_slices->begin(), trimmed_slices->end(),
                                [&runtime](const auto& slice) {
                                    return runtime.FindDeviceForPointer(
                                        slice.ptr);
                                })) {
                    const auto error = ReadDfsReplica(
                        key, replica, slices_it->second, provider_context);
                    if (error != ErrorCode::OK)
                        results[i] = tl::unexpected(error);
                    continue;
                }
                provider_read_sizes.push_back(0);
                provider_read_requests.push_back(ObjectStorageGetRequest{
                    key,
                    std::move(*trimmed_slices),
                    static_cast<size_t>(desc.object_size),
                    {},
                    &provider_read_sizes.back()});
                provider_read_contexts.emplace_back(
                    MakeObjectStorageQueryContext(*provider_context));
                provider_read_tokens.push_back(provider_context);
                provider_read_indices.push_back(i);
                continue;
            }
            dfs_read_requests.push_back(
                DfsReadRequest{.key = key,
                               .descriptor = desc,
                               .slices = slices_it->second,
                               .source_replica_id = replica.id});
            dfs_read_indices.push_back(i);
            dfs_read_replicas.push_back(replica);
            continue;
        } else if (replica.is_shared_kv_replica()) {
            shared_read_requests.push_back(
                {key, replica.get_shared_kv_descriptor(), &slices_it->second});
            shared_read_indices.push_back(i);
            continue;
        } else if (replica.is_nof_replica()) {
            future = transfer_submitter_->submit(
                replica, slices_it->second, TransferRequest::READ,
                TransferIntent::kForegroundGet);
        } else if (group_by_target && replica.is_memory_replica()) {
            auto& group =
                target_groups[replica.get_memory_descriptor()
                                  .buffer_descriptor.transport_endpoint_];
            group.indexes.push_back(i);
            group.replicas.push_back(replica);
            group.slices.push_back(slices_it->second);
            group.cache_used.push_back(cache_used);
            continue;
        } else {
            future = transfer_submitter_->submit(
                replica, slices_it->second, TransferRequest::READ,
                TransferIntent::kForegroundGet);
        }
        if (!future) {
            // Release cache block if submit failed
            if (hot_cache_ && cache_used) {
                hot_cache_->ReleaseHotKey(key);
            }
            LOG(ERROR) << "Failed to submit transfer operation for key: "
                       << key;
            results[i] = tl::unexpected(ErrorCode::TRANSFER_FAIL);
            continue;
        }

        VLOG(1) << "Submitted transfer for key " << key
                << " using strategy: " << static_cast<int>(future->strategy());

        pending_transfers.emplace_back(i, key, std::move(*future), replica,
                                       cache_used);
    }

    for (auto& [endpoint, group] : target_groups) {
        auto future = transfer_submitter_->submit_batch(
            group.replicas, group.slices, TransferRequest::READ,
            TransferIntent::kForegroundGet);
        for (size_t j = 0; j < group.indexes.size(); ++j) {
            const size_t index = group.indexes[j];
            const auto& key = object_keys[index];
            if (!future) {
                if (hot_cache_ && group.cache_used[j]) {
                    hot_cache_->ReleaseHotKey(key);
                }
                LOG(ERROR) << "Failed to submit batch transfer to " << endpoint
                           << " for key: " << key;
                results[index] = tl::unexpected(ErrorCode::TRANSFER_FAIL);
                continue;
            }
            pending_transfers.emplace_back(index, key, future->share(),
                                           group.replicas[j],
                                           group.cache_used[j]);
        }
        VLOG(1) << "Submitted batch read of " << group.indexes.size()
                << " keys from " << endpoint;
    }

    if (!provider_read_requests.empty()) {
        auto* dfs_metric = GetDfsMetricPtr();
        const auto provider_read_start = std::chrono::steady_clock::now();
        auto provider_results =
            dfs_storage_backend_->BatchGetProviderWithQueryContexts(
                provider_read_requests, provider_read_contexts);
        NotifyKvcsReadMisses(provider_read_requests, provider_read_tokens,
                             provider_results);
        const auto provider_read_latency_us =
            elapsed_us_since(provider_read_start);
        int64_t success_keys = 0;
        uint64_t success_bytes = 0;
        if (provider_results.size() != provider_read_requests.size()) {
            for (size_t index : provider_read_indices) {
                results[index] = tl::unexpected(ErrorCode::INTERNAL_ERROR);
            }
            if (dfs_metric) {
                dfs_metric->RecordReadErrors(
                    toString(ErrorCode::INTERNAL_ERROR),
                    static_cast<int64_t>(provider_read_indices.size()));
            }
        } else {
            for (size_t i = 0; i < provider_results.size(); ++i) {
                const size_t index = provider_read_indices[i];
                if (!provider_results[i]) {
                    results[index] =
                        tl::unexpected(provider_results[i].error());
                    if (dfs_metric) {
                        dfs_metric->RecordReadErrors(
                            toString(provider_results[i].error()));
                    }
                    continue;
                }
                ++success_keys;
                success_bytes += provider_read_sizes[i];
                results[index] = {};
            }
        }
        if (dfs_metric && success_keys > 0) {
            dfs_metric->ObserveRead(success_keys,
                                    static_cast<int64_t>(success_bytes),
                                    provider_read_latency_us);
        }
    }

    if (!dfs_read_requests.empty()) {
        auto* dfs_metric = GetDfsMetricPtr();
        const auto dfs_read_start = std::chrono::steady_clock::now();
        auto dfs_results = dfs_storage_backend_->BatchRead(dfs_read_requests);
        const auto dfs_read_latency_us = elapsed_us_since(dfs_read_start);
        int64_t dfs_success_keys = 0;
        uint64_t dfs_success_bytes = 0;
        if (dfs_results.size() != dfs_read_requests.size()) {
            LOG(ERROR) << "DFS BatchRead response size mismatch: expected "
                       << dfs_read_requests.size() << ", got "
                       << dfs_results.size();
            for (size_t index : dfs_read_indices) {
                results[index] = tl::unexpected(ErrorCode::INTERNAL_ERROR);
            }
            if (dfs_metric) {
                dfs_metric->RecordReadErrors(
                    toString(ErrorCode::INTERNAL_ERROR),
                    static_cast<int64_t>(dfs_read_indices.size()));
            }
        } else {
            for (size_t i = 0; i < dfs_results.size(); ++i) {
                const size_t index = dfs_read_indices[i];
                const auto& request = dfs_read_requests[i];
                if (!dfs_results[i]) {
                    LOG(WARNING) << "DFS read failed, action=batch_read, key="
                                 << request.key
                                 << ", offset=" << request.descriptor.offset
                                 << ", size=" << request.descriptor.object_size
                                 << ", error=" << dfs_results[i].error();
                    if (dfs_metric) {
                        dfs_metric->RecordReadErrors(
                            toString(dfs_results[i].error()));
                    }
                    results[index] = tl::unexpected(dfs_results[i].error());
                    if (dfs_results[i].error() == ErrorCode::OBJECT_NOT_FOUND) {
                        ReconcileMissingKvcsReplica(request.key,
                                                    query_results[index],
                                                    dfs_read_replicas[i]);
                    }
                    continue;
                }
                // The I/O itself delivered these bytes, so they count even if
                // the checksum below rejects the payload; a checksum mismatch
                // is additionally recorded as an error so the two are
                // distinguishable.
                ++dfs_success_keys;
                dfs_success_bytes += request.descriptor.object_size;
                auto checksum_result = VerifyObjectChecksum(
                    request.key, request.slices, request.descriptor.object_size,
                    query_results[index].object_checksum);
                if (!checksum_result) {
                    if (dfs_metric) {
                        dfs_metric->RecordReadErrors(
                            toString(checksum_result.error()));
                    }
                    results[index] = tl::unexpected(checksum_result.error());
                    continue;
                }
                results[index] = {};
            }
        }
        if (dfs_metric && dfs_success_keys > 0) {
            dfs_metric->ObserveRead(dfs_success_keys,
                                    static_cast<int64_t>(dfs_success_bytes),
                                    dfs_read_latency_us);
        }
        VLOG(1) << "DFS batch read finished, action=batch_read, requested="
                << dfs_read_requests.size()
                << ", succeeded=" << dfs_success_keys
                << ", bytes=" << dfs_success_bytes
                << ", latency_us=" << dfs_read_latency_us;
    }

    if (!shared_read_requests.empty()) {
        auto reads = ReadSharedKvReplicas(shared_read_requests);
        for (size_t i = 0; i < shared_read_indices.size(); ++i) {
            const size_t index = shared_read_indices[i];
            const auto& request = shared_read_requests[i];
            results[index] = reads[i];
            if (results[index]) {
                results[index] =
                    VerifyObjectChecksum(request.key, *request.slice_lists,
                                         request.descriptor.object_size,
                                         query_results[index].object_checksum);
            }
        }
    }

    // Wait for all transfers to complete
    for (auto& [index, key, future, stored_replica, cache_used] :
         pending_transfers) {
        ErrorCode result = future.get();

        // Release the cache block after transfer completes (memcpy is done)
        if (hot_cache_ && cache_used) {
            hot_cache_->ReleaseHotKey(key);
        }
        if (result != ErrorCode::OK) {
            LOG(ERROR) << "Transfer failed for key: " << key
                       << " with error: " << static_cast<int>(result);
            results[index] = tl::unexpected(result);
        } else {
            VLOG(1) << "Transfer completed successfully for key: " << key;

            auto slices_it = slices.find(key);
            if (slices_it == slices.end()) {
                results[index] = tl::unexpected(ErrorCode::INVALID_PARAMS);
                continue;
            }
            auto checksum_result = VerifyObjectChecksum(
                key, slices_it->second, calculate_total_size(stored_replica),
                query_results[index].object_checksum);
            if (!checksum_result) {
                results[index] = tl::unexpected(checksum_result.error());
                continue;
            }
            results[index] = {};

            // Frequency admission: only promote frequently accessed keys.
            // Skip when cache was used (data served from local cache).
            if (ShouldAdmitToHotCache(key, cache_used)) {
                ProcessSlicesAsync(key, slices_it->second, stored_replica,
                                   query_results[index].hot_cache_token);
            }
        }
    }

    // As lease expired is a rare case, we check all the results with the same
    // time_point to avoid too many syscalls
    std::chrono::steady_clock::time_point now =
        std::chrono::steady_clock::now();
    for (size_t i = 0; i < object_keys.size(); ++i) {
        if (results[i].has_value() && query_results[i].IsLeaseExpired(now)) {
            LOG(WARNING) << "lease_expired_before_data_transfer_completed key="
                         << object_keys[i];
            results[i] = tl::unexpected(ErrorCode::LEASE_EXPIRED);
        }
    }

    FallbackKvcsReads(object_keys, query_results, slices, results);

    auto us_batch_get = std::chrono::duration_cast<std::chrono::microseconds>(
                            std::chrono::steady_clock::now() - t0_batch_get)
                            .count();
    if (metrics_) {
        metrics_->transfer_metric.batch_get_latency_us.observe(us_batch_get);
    }

    // Log overall cache hit statistics for the entire batch
    if (hot_cache_) {
        VLOG(1) << "BatchGet completed: num_keys=" << object_keys.size()
                << " total_cache_hits=" << total_cache_hits;
    } else {
        VLOG(1) << "BatchGet completed for " << object_keys.size() << " keys";
    }
    return results;
}

bool Client::RedirectToHotCache(const std::string& key,
                                Replica::Descriptor& replica) {
    if (!replica.is_memory_replica() || !hot_cache_) {
        return false;
    }

    auto& mem_desc = replica.get_memory_descriptor();
    HotMemBlock* blk = hot_cache_->GetHotKey(key);
    if (blk == nullptr) {
        return false;
    }

    if (mem_desc.buffer_descriptor.size_ != blk->size) {
        LOG(ERROR) << "Cache hit but size mismatch for key: " << key;
        return false;
    }

    mem_desc.buffer_descriptor.transport_endpoint_ =
        (metadata_connstring_ == P2PHANDSHAKE) ? GetTransportEndpoint()
                                               : local_hostname_;
    mem_desc.buffer_descriptor.buffer_address_ =
        reinterpret_cast<uintptr_t>(blk->addr);
    return true;
}

ErrorCode Client::ReadColdStagingChunk(const std::string& endpoint,
                                       uint64_t address, void* destination,
                                       size_t size) {
    Replica::Descriptor source;
    MemoryDescriptor memory;
    memory.buffer_descriptor.buffer_address_ = address;
    memory.buffer_descriptor.size_ = size;
    memory.buffer_descriptor.transport_endpoint_ = endpoint;
    source.descriptor_variant = std::move(memory);
    std::vector<Slice> slices{Slice{destination, size}};
    return TransferRead(source, slices);
}

tl::expected<void, ErrorCode> Client::Put(
    const ObjectKey& key, std::vector<Slice>& slices,
    const ReplicateConfig& config, const WriteBufferStager& prepare_memory) {
    if (dfs_storage_backend_ && dfs_storage_backend_->UsesKvcs()) {
        std::vector<std::vector<Slice>> batch{slices};
        auto results = BatchPut({key}, batch, config, prepare_memory);
        return std::move(results.front());
    }
    std::optional<uint64_t> object_checksum;
    if (object_checksum_enabled_) {
        auto checksum_result = ComputeObjectChecksumForSlices(
            key, slices, CalculateSliceSize(slices));
        if (!checksum_result) {
            return tl::unexpected(checksum_result.error());
        }
        object_checksum = *checksum_result;
    }

    // Prepare slice lengths
    std::vector<size_t> slice_lengths;
    for (size_t i = 0; i < slices.size(); ++i) {
        slice_lengths.emplace_back(slices[i].size);
    }

    ReplicateConfig client_cfg = AttachHostId(config);
    AttachHcaAffinity(client_cfg, slices);
    if (protocol_ == "cxl") {
        client_cfg.preferred_segment = local_hostname_;
    }

    if (hot_cache_) {
        hot_cache_->RemoveHotKey(key);
    }

    // Start put operation
    auto start_result = master_client_.PutStart(key, slice_lengths, client_cfg);
    if (!start_result &&
        start_result.error() == ErrorCode::OBJECT_ALREADY_EXISTS &&
        healDanglingLocalDiskReplica(key) == DiskReplicaHealResult::kEvicted) {
        start_result = master_client_.PutStart(key, slice_lengths, client_cfg);
    }
    if (!start_result) {
        ErrorCode err = start_result.error();
        if (err == ErrorCode::OBJECT_ALREADY_EXISTS) {
            VLOG(1) << "object_already_exists key=" << key;
            return {};
        }
        if (err == ErrorCode::NO_AVAILABLE_HANDLE) {
            LOG(WARNING) << "Failed to start put operation for key=" << key
                         << PUT_NO_SPACE_HELPER_STR;
        } else {
            LOG(ERROR) << "Failed to start put operation for key=" << key
                       << ": " << toString(err);
        }
        return tl::unexpected(err);
    }

    uint64_t shared_kv_allocation_id = 0;
    for (const auto& replica : *start_result) {
        if (replica.is_local_disk_replica()) {
            if (!cold_write_handler_)
                return tl::make_unexpected(ErrorCode::UNABLE_OFFLOAD);
            auto result =
                cold_write_handler_(key, replica, slices, object_checksum);
            if (!result) {
                // An unknown remote completion retains the reservation until
                // its timeout.
                return result;
            }
            return {};
        }
    }

    if (prepare_memory) {
        auto prepared = prepare_memory(slices);
        if (!prepared) {
            auto ignored = master_client_.PutRevoke(key, ReplicaType::ALL);
            return tl::make_unexpected(prepared.error());
        }
        slices = std::move(*prepared);
    }

    ReplicaTransferSummary transfer_summary;
    for (const auto& replica : start_result.value()) {
        transfer_summary.RecordAllocatedReplica(replica);
        if (replica.is_shared_kv_replica()) {
            shared_kv_allocation_id =
                replica.get_shared_kv_descriptor().allocation_id;
        }
    }

    // Record Put transfer latency (all replicas)
    auto t0_put = std::chrono::steady_clock::now();

    // We must deal with disk replica first, then the disk putrevoke/putend can
    // be called surely
    if (storage_backend_) {
        for (auto it = start_result.value().rbegin();
             it != start_result.value().rend(); ++it) {
            const auto& replica = *it;
            if (replica.is_disk_replica()) {
                // Store to local file if storage backend is available
                auto disk_descriptor = replica.get_disk_descriptor();
                PutToLocalFile(key, slices, disk_descriptor);
                break;  // Only one disk replica is needed
            }
        }
    }

    for (const auto& [replica_type, transfer_err] :
         WriteMemoryAndNofReplicas(start_result.value(), slices)) {
        if (transfer_err != ErrorCode::OK) {
            transfer_summary.RecordFailure(replica_type, transfer_err);
            continue;
        }
        transfer_summary.RecordSuccess(replica_type);
    }

    if (transfer_summary.allocated_shared_replicas > 0) {
        for (const auto& replica : start_result.value()) {
            if (!replica.is_shared_kv_replica()) {
                continue;
            }

            auto result = WriteSharedKvReplicas(
                {{key, replica.get_shared_kv_descriptor(), &slices}})[0];
            if (result) {
                transfer_summary.RecordSuccess(ReplicaType::SHARED_NVME_KV);
            } else {
                transfer_summary.RecordFailure(ReplicaType::SHARED_NVME_KV,
                                               result.error());
            }
        }
    }

    if (transfer_summary.allocated_dfs_replicas > 0 &&
        NonDfsTransfersSucceeded(transfer_summary)) {
        std::vector<std::string> dfs_keys;
        std::vector<const std::vector<Slice>*> dfs_slices;
        std::vector<DistributedFSDescriptor> dfs_descriptors;
        for (const auto& replica : start_result.value()) {
            if (!replica.is_dfs_replica()) {
                continue;
            }
            dfs_keys.push_back(key);
            dfs_slices.push_back(&slices);
            dfs_descriptors.push_back(replica.get_dfs_descriptor());
        }
        for (auto dfs_result :
             WriteDfsReplicas(dfs_keys, dfs_slices, dfs_descriptors)) {
            if (dfs_result == ErrorCode::OK) {
                transfer_summary.RecordSuccess(ReplicaType::DFS);
            } else {
                transfer_summary.RecordFailure(ReplicaType::DFS, dfs_result);
            }
        }
    } else if (transfer_summary.allocated_dfs_replicas > 0) {
        // A DFS replica was allocated but is abandoned because a peer replica
        // failed first. Without this counter the write simply disappears: no
        // error is recorded against DFS and no I/O is attempted. Counted per
        // key, matching SubmitDfsWrites.
        VLOG(1) << "Skipping DFS write, action=skip, key=" << key
                << ", reason=non_dfs_transfer_failed";
        if (auto* dfs_metric = GetDfsMetricPtr()) {
            dfs_metric->RecordSkippedWrites(1);
        }
    }

    auto us_put = std::chrono::duration_cast<std::chrono::microseconds>(
                      std::chrono::steady_clock::now() - t0_put)
                      .count();
    if (metrics_) {
        metrics_->transfer_metric.put_latency_us.observe(us_put);
    }

    const auto finalize_decision =
        DetermineFinalizeDecision(client_cfg, transfer_summary);

    if (finalize_decision.end_type.has_value()) {
        auto end_result = master_client_.PutEnd(
            ObjectMeta{key, object_checksum, shared_kv_allocation_id},
            *finalize_decision.end_type);
        if (!end_result) {
            ErrorCode err = end_result.error();
            LOG(ERROR) << "Failed to end put operation: " << err;
            return tl::unexpected(err);
        }
    }

    if (finalize_decision.revoke_type.has_value()) {
        auto revoke_result = master_client_.PutRevoke(
            key, *finalize_decision.revoke_type, shared_kv_allocation_id);
        if (!revoke_result) {
            LOG(ERROR) << "Failed to revoke put operation";
            return tl::unexpected(revoke_result.error());
        }
    }

    if (!finalize_decision.success) {
        return tl::unexpected(finalize_decision.error);
    }

    return {};
}

namespace {

// Every COMPLETE replica in the list is a LOCAL_DISK replica owned by this
// client, so nothing else can serve reads for the key.
bool HasOnlyClientLocalDiskReplicas(
    const std::vector<Replica::Descriptor>& replicas, const UUID& client_id) {
    bool has_local_disk = false;
    for (const auto& replica : replicas) {
        if (replica.status != ReplicaStatus::COMPLETE) {
            continue;
        }
        if (replica.is_local_disk_replica() &&
            replica.get_local_disk_descriptor().client_id == client_id) {
            has_local_disk = true;
            continue;
        }
        // A completed replica owned elsewhere (memory, remote disk, DFS) can
        // still serve reads, so there is nothing for this client to heal.
        return false;
    }
    return has_local_disk;
}

}  // namespace

Client::DiskReplicaHealResult Client::healDanglingLocalDiskReplica(
    const ObjectKey& key) {
    // This lookup supports a write-path repair, not a client read. Do not
    // extend read leases or record read hits while inspecting the old replica.
    auto replicas = master_client_.GetReplicaListReadOnly(key);
    if (!replicas ||
        !HasOnlyClientLocalDiskReplicas(replicas->replicas, client_id_) ||
        !local_disk_probe_fn_) {
        return DiskReplicaHealResult::kNotDangling;
    }
    // A physical SSD wipe can leave master metadata naming a completed entry
    // whose backing file is gone (issue #3709).
    // Reporting success for a Put on top of it would store nothing. Ask the
    // installed probe (the offload file storage owned by RealClient) whether
    // the file is still there. Only a proven-gone answer evicts; present or
    // unknown (transport/config trouble) keeps the old idempotent path, so a
    // healthy replica can never be evicted by mistake.
    const std::optional<bool> file_gone = local_disk_probe_fn_(key);
    if (file_gone == false) {
        return DiskReplicaHealResult::kPresent;
    }
    if (file_gone != true) {
        return DiskReplicaHealResult::kUnknown;
    }
    auto evicted =
        master_client_.EvictDiskReplica(key, ReplicaType::LOCAL_DISK);
    if (!evicted) {
        LOG(WARNING) << "Failed to evict dangling LOCAL_DISK replica for key="
                     << key << ": " << toString(evicted.error());
        return DiskReplicaHealResult::kUnknown;
    }
    LOG(WARNING) << "Evicted dangling LOCAL_DISK replica for key=" << key
                 << " (backing file already gone)";
    return DiskReplicaHealResult::kEvicted;
}

tl::expected<void, ErrorCode> Client::Upsert(const ObjectKey& key,
                                             std::vector<Slice>& slices,
                                             const ReplicateConfig& config) {
    if (dfs_storage_backend_ && dfs_storage_backend_->UsesKvcs()) {
        std::vector<std::vector<Slice>> batch{slices};
        auto results = BatchUpsert({key}, batch, config);
        return std::move(results.front());
    }
    std::optional<uint64_t> object_checksum;
    if (object_checksum_enabled_) {
        auto checksum_result = ComputeObjectChecksumForSlices(
            key, slices, CalculateSliceSize(slices));
        if (!checksum_result) {
            return tl::unexpected(checksum_result.error());
        }
        object_checksum = *checksum_result;
    }

    // Prepare slice lengths
    std::vector<size_t> slice_lengths;
    for (size_t i = 0; i < slices.size(); ++i) {
        slice_lengths.emplace_back(slices[i].size);
    }

    ReplicateConfig client_cfg = AttachHostId(config);
    AttachHcaAffinity(client_cfg, slices);
    if (protocol_ == "cxl") {
        client_cfg.preferred_segment = local_hostname_;
    }

    if (hot_cache_) {
        hot_cache_->RemoveHotKey(key);
    }

    // Start upsert operation
    auto start_result =
        master_client_.UpsertStart(key, slice_lengths, client_cfg);
    if (!start_result) {
        ErrorCode err = start_result.error();
        if (err == ErrorCode::NO_AVAILABLE_HANDLE) {
            LOG(WARNING) << "Failed to start upsert operation for key=" << key
                         << PUT_NO_SPACE_HELPER_STR;
        } else {
            LOG(ERROR) << "Failed to start upsert operation for key=" << key
                       << ": " << toString(err);
        }
        return tl::unexpected(err);
    }

    ReplicaTransferSummary transfer_summary;
    for (const auto& replica : start_result.value()) {
        transfer_summary.RecordAllocatedReplica(replica);
    }

    // Record transfer latency
    auto t0 = std::chrono::steady_clock::now();

    // Handle disk replicas first
    if (storage_backend_) {
        for (auto it = start_result.value().rbegin();
             it != start_result.value().rend(); ++it) {
            const auto& replica = *it;
            if (replica.is_disk_replica()) {
                auto disk_descriptor = replica.get_disk_descriptor();
                PutToLocalFile(key, slices, disk_descriptor);
                break;
            }
        }
    }

    // Transfer to memory and NoF replicas first.
    for (const auto& [replica_type, transfer_err] :
         WriteMemoryAndNofReplicas(start_result.value(), slices)) {
        if (transfer_err != ErrorCode::OK) {
            transfer_summary.RecordFailure(replica_type, transfer_err);
            continue;
        }
        transfer_summary.RecordSuccess(replica_type);
    }

    if (transfer_summary.allocated_dfs_replicas > 0 &&
        NonDfsTransfersSucceeded(transfer_summary)) {
        std::vector<std::string> dfs_keys;
        std::vector<const std::vector<Slice>*> dfs_slices;
        std::vector<DistributedFSDescriptor> dfs_descriptors;
        for (const auto& replica : start_result.value()) {
            if (!replica.is_dfs_replica()) {
                continue;
            }
            dfs_keys.push_back(key);
            dfs_slices.push_back(&slices);
            dfs_descriptors.push_back(replica.get_dfs_descriptor());
        }
        for (auto dfs_result :
             WriteDfsReplicas(dfs_keys, dfs_slices, dfs_descriptors)) {
            if (dfs_result == ErrorCode::OK) {
                transfer_summary.RecordSuccess(ReplicaType::DFS);
            } else {
                transfer_summary.RecordFailure(ReplicaType::DFS, dfs_result);
            }
        }
    } else if (transfer_summary.allocated_dfs_replicas > 0) {
        // Same abandoned-write case as in Put: the DFS replica was allocated
        // but a peer replica failed first, so no I/O is attempted and no DFS
        // error is recorded. Counted per key, matching SubmitDfsWrites.
        VLOG(1) << "Skipping DFS write, action=skip, key=" << key
                << ", reason=non_dfs_transfer_failed";
        if (auto* dfs_metric = GetDfsMetricPtr()) {
            dfs_metric->RecordSkippedWrites(1);
        }
    }

    auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                  std::chrono::steady_clock::now() - t0)
                  .count();
    if (metrics_) {
        metrics_->transfer_metric.put_latency_us.observe(us);
    }

    const auto finalize_decision =
        DetermineFinalizeDecision(client_cfg, transfer_summary);
    if (finalize_decision.end_type.has_value()) {
        auto end_result = master_client_.UpsertEnd(
            ObjectMeta{key, object_checksum}, *finalize_decision.end_type);
        if (!end_result) {
            ErrorCode err = end_result.error();
            LOG(ERROR) << "Failed to end upsert operation: " << err;
            return tl::unexpected(err);
        }
    }
    if (finalize_decision.revoke_type.has_value()) {
        auto revoke_result =
            master_client_.UpsertRevoke(key, *finalize_decision.revoke_type);
        if (!revoke_result) {
            LOG(ERROR) << "Failed to revoke upsert operation";
            return tl::unexpected(revoke_result.error());
        }
    }
    if (!finalize_decision.success) {
        return tl::unexpected(finalize_decision.error);
    }

    // Success-side invalidation: a concurrent read between the pre-upsert
    // RemoveHotKey() and UpsertEnd could have read the old value and submitted
    // an async hot-cache fill with a still-valid token. Invalidate again now
    // that the new value is committed so that stale fill cannot publish.
    if (hot_cache_) {
        hot_cache_->RemoveHotKey(key);
    }

    return {};
}

// TODO: `client.cpp` is too long, consider split it into multiple files
enum class PutOperationState {
    PENDING,
    MASTER_FAILED,
    TRANSFER_FAILED,
    FINALIZE_FAILED,
    SUCCESS
};

class PutOperation {
   public:
    struct PendingTransferRecord {
        ReplicaType replica_type;
        TransferFuture future;

        PendingTransferRecord(ReplicaType type,
                              TransferFuture&& transfer_future)
            : replica_type(type), future(std::move(transfer_future)) {}
    };

    PutOperation(std::string_view k, const std::vector<Slice>& s)
        : key(k), slices(s) {
        // Initialize with a pending error state to ensure result is always set
        result = tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }

    std::string key;
    std::vector<Slice> slices;
    std::optional<uint64_t> object_checksum;
    std::vector<std::vector<Slice>> batched_slices;

    // Enhanced state tracking
    PutOperationState state = PutOperationState::PENDING;
    tl::expected<void, ErrorCode> result;
    std::vector<Replica::Descriptor> replicas;
    std::vector<PendingTransferRecord> pending_transfers;

    size_t requested_memory_replicas = 0;
    size_t requested_nof_replicas = 0;
    size_t requested_dfs_replicas = 0;
    size_t requested_shared_replicas = 0;
    uint64_t shared_kv_allocation_id = 0;
    ReplicaTransferSummary transfer_summary;

    // Error context for debugging
    std::optional<std::string> failure_context;

    // Helper methods for robust state management
    void SetSuccess() {
        state = PutOperationState::SUCCESS;
        result = {};
        failure_context.reset();
    }

    void SetTerminalError(ErrorCode error, PutOperationState terminal_state,
                          const std::string& context = "") {
        state = terminal_state;
        result = tl::unexpected(error);
        if (!context.empty()) {
            failure_context = context;
        }
    }

    void SetError(ErrorCode error, const std::string& context = "") {
        result = tl::unexpected(error);
        if (!context.empty()) {
            failure_context = toString(error) + ": " + context + "; " +
                              failure_context.value_or("");
        }

        // Update state based on current processing stage
        if (replicas.empty()) {
            state = PutOperationState::MASTER_FAILED;
        } else if (pending_transfers.empty()) {
            state = PutOperationState::TRANSFER_FAILED;
        } else {
            state = PutOperationState::FINALIZE_FAILED;
        }
    }

    void AppendFailureContext(const std::string& context) {
        if (context.empty()) {
            return;
        }
        if (!failure_context.has_value()) {
            failure_context = context;
            return;
        }
        failure_context = *failure_context + "; " + context;
    }

    void InitializeRequestedReplicas(const ReplicateConfig& config) {
        requested_memory_replicas = config.replica_num;
        requested_nof_replicas = config.nof_replica_num;
        requested_dfs_replicas = config.dfs_replica_num;
        requested_shared_replicas = config.shared_nvme_kv_replica_num;
    }

    ReplicateConfig ToReplicateConfig() const {
        ReplicateConfig config;
        config.replica_num = requested_memory_replicas;
        config.nof_replica_num = requested_nof_replicas;
        config.dfs_replica_num = requested_dfs_replicas;
        config.shared_nvme_kv_replica_num = requested_shared_replicas;
        return config;
    }

    void RecordAllocatedReplicas() {
        transfer_summary = ReplicaTransferSummary{};
        for (const auto& replica : replicas) {
            transfer_summary.RecordAllocatedReplica(replica);
            if (replica.is_shared_kv_replica()) {
                shared_kv_allocation_id =
                    replica.get_shared_kv_descriptor().allocation_id;
            }
        }
    }

    bool IsResolved() const { return state != PutOperationState::PENDING; }

    bool IsSuccessful() const {
        return state == PutOperationState::SUCCESS && result.has_value();
    }
};

std::vector<PutOperation> Client::CreatePutOperations(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& batched_slices) {
    std::vector<PutOperation> ops;
    ops.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        ops.emplace_back(keys[i], batched_slices[i]);
    }
    return ops;
}

void Client::ComputeBatchObjectChecksums(std::vector<PutOperation>& ops) {
    if (!object_checksum_enabled_) {
        return;
    }
    for (auto& op : ops) {
        auto checksum_result = ComputeObjectChecksumForSlices(
            op.key, op.slices, CalculateSliceSize(op.slices));
        if (!checksum_result) {
            op.SetTerminalError(checksum_result.error(),
                                PutOperationState::MASTER_FAILED,
                                "Object checksum calculation failed");
            continue;
        }
        op.object_checksum = *checksum_result;
    }
}

ReplicateConfig Client::AttachBatchHcaAffinity(
    const ReplicateConfig& config, const std::vector<PutOperation>& ops,
    const std::vector<size_t>& indices) const {
    if (!StoreHcaAffinityEnabled()) return config;
    auto request = config.ForKeySubset(indices);
    if (request.preferred_hca_names || request.per_key_preferred_hca_names)
        return request;
    if (auto infer = MakeHcaAffinity()) {
        std::vector<std::vector<std::string>> hints;
        bool has_hint = false;
        for (auto index : indices) {
            hints.push_back(infer(ops[index].slices));
            has_hint |= !hints.back().empty();
        }
        if (has_hint) request.per_key_preferred_hca_names = std::move(hints);
    }
    return request;
}

void Client::healDanglingLocalDiskBatchStarts(
    std::vector<PutOperation>& ops, const std::vector<size_t>& active_indices,
    const std::vector<size_t>& already_exists,
    const std::vector<std::string>& keys,
    const std::vector<std::vector<uint64_t>>& slice_lengths,
    const ReplicateConfig& config) {
    if (already_exists.empty() || !local_disk_probe_fn_) {
        return;
    }
    std::vector<std::string> candidate_keys;
    candidate_keys.reserve(already_exists.size());
    for (size_t i : already_exists) {
        candidate_keys.emplace_back(keys[i]);
    }
    // One round trip for the whole subset: a healthy idempotent batch pays a
    // single batched query and no evictions, and the per-key work left over
    // is a local filesystem probe. This is write-path bookkeeping, so the
    // query must not grant read leases or generate read-side follow-ups.
    auto replica_lists =
        master_client_.BatchGetReplicaListReadOnly(candidate_keys);
    if (replica_lists.size() != candidate_keys.size()) {
        return;
    }
    std::vector<std::string> evict_keys;
    std::vector<size_t> evict_positions;
    for (size_t j = 0; j < candidate_keys.size(); ++j) {
        if (!replica_lists[j] || !HasOnlyClientLocalDiskReplicas(
                                     replica_lists[j]->replicas, client_id_)) {
            continue;
        }
        const std::optional<bool> file_gone =
            local_disk_probe_fn_(candidate_keys[j]);
        if (file_gone != true) {
            continue;
        }
        evict_keys.emplace_back(candidate_keys[j]);
        evict_positions.emplace_back(j);
    }
    if (evict_keys.empty()) {
        return;
    }
    auto evicted = master_client_.BatchEvictDiskReplica(
        evict_keys, ReplicaType::LOCAL_DISK);
    if (evicted.size() != evict_keys.size()) {
        return;
    }
    std::vector<std::string> retry_keys;
    std::vector<std::vector<uint64_t>> retry_slices;
    std::vector<size_t> retry_positions;
    std::vector<size_t> retry_config_indices;
    for (size_t j = 0; j < evict_keys.size(); ++j) {
        if (!evicted[j]) {
            LOG(WARNING) << "Failed to evict dangling LOCAL_DISK replica for "
                         << "key=" << evict_keys[j] << ": "
                         << toString(evicted[j].error());
            continue;
        }
        LOG(WARNING) << "Evicted dangling LOCAL_DISK replica for key="
                     << evict_keys[j] << " (backing file already gone)";
        retry_positions.emplace_back(evict_positions[j]);
        retry_config_indices.push_back(already_exists[evict_positions[j]]);
        retry_keys.emplace_back(keys[already_exists[evict_positions[j]]]);
        retry_slices.emplace_back(
            slice_lengths[already_exists[evict_positions[j]]]);
    }
    if (retry_keys.empty()) {
        return;
    }
    const auto retry_config =
        config.HasPerKeyHints()
            ? std::make_optional(config.ForKeySubset(retry_config_indices))
            : std::nullopt;
    auto retry_responses = master_client_.BatchPutStart(
        retry_keys, retry_slices, retry_config ? *retry_config : config);
    if (retry_responses.size() != retry_keys.size()) {
        return;
    }
    for (size_t r = 0; r < retry_keys.size(); ++r) {
        auto& op = ops[active_indices[already_exists[retry_positions[r]]]];
        if (!retry_responses[r]) {
            // OBJECT_ALREADY_EXISTS again means another writer won the race;
            // the idempotent skip applies. Any other error is reported as is.
            if (retry_responses[r].error() !=
                ErrorCode::OBJECT_ALREADY_EXISTS) {
                op.SetTerminalError(retry_responses[r].error(),
                                    PutOperationState::MASTER_FAILED,
                                    "Master failed to start put operation");
            }
            continue;
        }
        op.replicas = std::move(retry_responses[r].value());
        op.RecordAllocatedReplicas();
        if (std::none_of(op.replicas.begin(), op.replicas.end(),
                         [](const auto& replica) {
                             return replica.is_local_disk_replica();
                         }) &&
            !HasExpectedReplicaAllocation(config, op.transfer_summary)) {
            op.SetTerminalError(ErrorCode::NO_AVAILABLE_HANDLE,
                                PutOperationState::MASTER_FAILED,
                                "Allocated replicas do not satisfy "
                                "requested replica policy");
        }
    }
}

void Client::StartBatchPut(std::vector<PutOperation>& ops,
                           const ReplicateConfig& base_config) {
    std::vector<std::string> keys;
    std::vector<std::vector<uint64_t>> slice_lengths;
    std::vector<size_t> active_indices;

    keys.reserve(ops.size());
    slice_lengths.reserve(ops.size());
    active_indices.reserve(ops.size());

    if (hot_cache_) {
        std::vector<std::string> hot_keys;
        hot_keys.reserve(ops.size());
        for (const auto& op : ops) hot_keys.emplace_back(op.key);
        hot_cache_->RemoveHotKeys(hot_keys);
    }

    for (size_t i = 0; i < ops.size(); ++i) {
        const auto& op = ops[i];
        if (op.IsResolved()) {
            continue;
        }
        active_indices.emplace_back(i);
        keys.emplace_back(op.key);

        std::vector<uint64_t> slice_sizes;
        slice_sizes.reserve(op.slices.size());
        for (const auto& slice : op.slices) {
            slice_sizes.emplace_back(slice.size);
        }
        slice_lengths.emplace_back(std::move(slice_sizes));
    }

    if (active_indices.empty()) {
        return;
    }

    std::optional<ReplicateConfig> active_config;
    if (StoreHcaAffinityEnabled()) {
        active_config =
            AttachBatchHcaAffinity(base_config, ops, active_indices);
    } else if (active_indices.size() != ops.size() &&
               base_config.HasPerKeyHints()) {
        active_config = base_config.ForKeySubset(active_indices);
    }
    const auto& config = active_config ? *active_config : base_config;
    auto start_responses =
        master_client_.BatchPutStart(keys, slice_lengths, config);

    // Ensure response size matches request size
    if (start_responses.size() != active_indices.size()) {
        LOG(ERROR) << "BatchPutStart response size mismatch: expected "
                   << active_indices.size() << ", got "
                   << start_responses.size();
        for (size_t index : active_indices) {
            auto& op = ops[index];
            op.SetError(ErrorCode::RPC_FAIL,
                        "BatchPutStart response size mismatch");
        }
        return;
    }

    // Process individual responses with robust error handling
    std::vector<size_t> already_exists;
    for (size_t i = 0; i < active_indices.size(); ++i) {
        auto& op = ops[active_indices[i]];
        op.InitializeRequestedReplicas(config);
        if (!start_responses[i]) {
            if (start_responses[i].error() ==
                ErrorCode::OBJECT_ALREADY_EXISTS) {
                // Decided after the heal pass below: retried when the
                // replica proves dangling, or the idempotent skip that
                // CollectResults already grants.
                already_exists.emplace_back(i);
                continue;
            }
            op.SetTerminalError(start_responses[i].error(),
                                PutOperationState::MASTER_FAILED,
                                "Master failed to start put operation");
        } else {
            op.replicas = std::move(start_responses[i].value());
            op.RecordAllocatedReplicas();
            if (std::none_of(op.replicas.begin(), op.replicas.end(),
                             [](const auto& replica) {
                                 return replica.is_local_disk_replica();
                             }) &&
                !HasExpectedReplicaAllocation(config, op.transfer_summary)) {
                op.SetTerminalError(ErrorCode::NO_AVAILABLE_HANDLE,
                                    PutOperationState::MASTER_FAILED,
                                    "Allocated replicas do not satisfy "
                                    "requested replica policy");
                continue;
            }
            // Operation continues to next stage - result remains INTERNAL_ERROR
            // until fully successful
            VLOG(1) << "Successfully started put for key " << op.key << " with "
                    << op.replicas.size() << " replicas";
        }
    }

    healDanglingLocalDiskBatchStarts(ops, active_indices, already_exists, keys,
                                     slice_lengths, config);
    for (size_t i : already_exists) {
        auto& op = ops[active_indices[i]];
        if (!op.IsResolved() && op.replicas.empty()) {
            op.SetTerminalError(ErrorCode::OBJECT_ALREADY_EXISTS,
                                PutOperationState::MASTER_FAILED,
                                "Master failed to start put operation");
        }
    }
}

void Client::StartBatchUpsert(std::vector<PutOperation>& ops,
                              const ReplicateConfig& base_config) {
    std::vector<std::string> keys;
    std::vector<std::vector<uint64_t>> slice_lengths;
    std::vector<size_t> active_indices;

    keys.reserve(ops.size());
    slice_lengths.reserve(ops.size());
    active_indices.reserve(ops.size());

    if (hot_cache_) {
        std::vector<std::string> hot_keys;
        hot_keys.reserve(ops.size());
        for (const auto& op : ops) hot_keys.emplace_back(op.key);
        hot_cache_->RemoveHotKeys(hot_keys);
    }

    for (size_t i = 0; i < ops.size(); ++i) {
        const auto& op = ops[i];
        if (op.IsResolved()) {
            continue;
        }
        active_indices.emplace_back(i);
        keys.emplace_back(op.key);

        std::vector<uint64_t> slice_sizes;
        slice_sizes.reserve(op.slices.size());
        for (const auto& slice : op.slices) {
            slice_sizes.emplace_back(slice.size);
        }
        slice_lengths.emplace_back(std::move(slice_sizes));
    }

    if (active_indices.empty()) {
        return;
    }

    std::optional<ReplicateConfig> active_config;
    if (StoreHcaAffinityEnabled()) {
        active_config =
            AttachBatchHcaAffinity(base_config, ops, active_indices);
    } else if (active_indices.size() != ops.size() &&
               base_config.HasPerKeyHints()) {
        active_config = base_config.ForKeySubset(active_indices);
    }
    const auto& config = active_config ? *active_config : base_config;
    auto start_responses =
        master_client_.BatchUpsertStart(keys, slice_lengths, config);

    // Ensure response size matches request size
    if (start_responses.size() != active_indices.size()) {
        LOG(ERROR) << "BatchUpsertStart response size mismatch: expected "
                   << active_indices.size() << ", got "
                   << start_responses.size();
        for (size_t index : active_indices) {
            auto& op = ops[index];
            op.SetError(ErrorCode::RPC_FAIL,
                        "BatchUpsertStart response size mismatch");
        }
        return;
    }

    // Process individual responses with robust error handling
    for (size_t i = 0; i < active_indices.size(); ++i) {
        auto& op = ops[active_indices[i]];
        op.InitializeRequestedReplicas(config);
        if (!start_responses[i]) {
            op.SetTerminalError(start_responses[i].error(),
                                PutOperationState::MASTER_FAILED,
                                "Master failed to start upsert operation");
        } else {
            op.replicas = std::move(start_responses[i].value());
            op.RecordAllocatedReplicas();
            if (!HasExpectedReplicaAllocation(config, op.transfer_summary)) {
                op.SetTerminalError(ErrorCode::NO_AVAILABLE_HANDLE,
                                    PutOperationState::MASTER_FAILED,
                                    "Allocated replicas do not satisfy "
                                    "requested replica policy");
                continue;
            }
            VLOG(1) << "Successfully started upsert for key " << op.key
                    << " with " << op.replicas.size() << " replicas";
        }
    }
}

void Client::SubmitTransfers(std::vector<PutOperation>& ops,
                             bool group_by_target) {
    if (std::all_of(ops.begin(), ops.end(),
                    [](const PutOperation& op) { return op.IsResolved(); })) {
        return;
    }
    if (!transfer_submitter_) {
        LOG(ERROR) << "TransferSubmitter not initialized";
        for (auto& op : ops) {
            if (op.IsResolved()) {
                continue;
            }
            op.SetTerminalError(ErrorCode::INVALID_PARAMS,
                                PutOperationState::TRANSFER_FAILED,
                                "TransferSubmitter not initialized");
        }
        return;
    }

    struct TargetWriteGroup {
        std::vector<Replica::Descriptor> replicas;
        std::vector<std::vector<Slice>> slices;
        std::vector<PutOperation*> ops;
    };
    std::unordered_map<std::string, TargetWriteGroup> target_groups;

    for (auto& op : ops) {
        // Skip operations that already failed in previous stages
        if (op.IsResolved()) {
            continue;
        }

        // Skip operations that don't have replicas (failed in StartBatchPut)
        if (op.replicas.empty()) {
            op.SetTerminalError(ErrorCode::INTERNAL_ERROR,
                                PutOperationState::MASTER_FAILED,
                                "No replicas available for transfer");
            continue;
        }

        // We must deal with disk replica first, then the disk putrevoke/putend
        // can be called surely
        if (storage_backend_) {
            for (auto it = op.replicas.rbegin(); it != op.replicas.rend();
                 ++it) {
                const auto& replica = *it;
                if (replica.is_disk_replica()) {
                    auto disk_descriptor = replica.get_disk_descriptor();
                    PutToLocalFile(op.key, op.slices, disk_descriptor);
                    break;  // Only one disk replica is needed
                }
            }
        }

        for (size_t replica_idx = 0; replica_idx < op.replicas.size();
             ++replica_idx) {
            const auto& replica = op.replicas[replica_idx];
            if (group_by_target && replica.is_memory_replica() &&
                CalculateSliceSize(op.slices) ==
                    replica.get_memory_descriptor().buffer_descriptor.size_) {
                // A size mismatch would fail the whole group in submit_batch,
                // so such a replica stays on the per-key path and fails alone.
                auto& group =
                    target_groups[replica.get_memory_descriptor()
                                      .buffer_descriptor.transport_endpoint_];
                group.replicas.push_back(replica);
                group.slices.push_back(op.slices);
                group.ops.push_back(&op);
                continue;
            }
            if (replica.is_memory_replica() || replica.is_nof_replica()) {
                const auto replica_type = replica.is_memory_replica()
                                              ? ReplicaType::MEMORY
                                              : ReplicaType::NOF_SSD;
                std::optional<TransferFuture> submit_result =
                    transfer_submitter_->submit(replica, op.slices,
                                                TransferRequest::WRITE,
                                                TransferIntent::kUnspecified);

                if (!submit_result) {
                    std::string failure_context =
                        "Failed to submit transfer for replica " +
                        std::to_string(replica_idx);
                    op.transfer_summary.RecordFailure(replica_type,
                                                      ErrorCode::TRANSFER_FAIL);
                    op.AppendFailureContext(failure_context);
                    continue;
                }

                op.pending_transfers.emplace_back(
                    replica_type, std::move(submit_result.value()));
            }
        }

        VLOG(1) << "Submitted " << op.pending_transfers.size()
                << " transfers for key " << op.key;
    }

    for (auto& [endpoint, group] : target_groups) {
        auto submit_result = transfer_submitter_->submit_batch(
            group.replicas, group.slices, TransferRequest::WRITE,
            TransferIntent::kUnspecified);
        for (auto* op : group.ops) {
            if (!submit_result) {
                op->transfer_summary.RecordFailure(ReplicaType::MEMORY,
                                                   ErrorCode::TRANSFER_FAIL);
                op->AppendFailureContext("Failed to submit batch transfer to " +
                                         endpoint);
                continue;
            }
            op->pending_transfers.emplace_back(ReplicaType::MEMORY,
                                               submit_result->share());
        }
        VLOG(1) << "Submitted batch write of " << group.ops.size()
                << " replicas to " << endpoint;
    }
}

void Client::WaitForTransfers(std::vector<PutOperation>& ops) {
    for (auto& op : ops) {
        // Skip operations that already failed or completed
        if (op.IsResolved()) {
            continue;
        }

        for (size_t i = 0; i < op.pending_transfers.size(); ++i) {
            auto& pending_transfer = op.pending_transfers[i];
            ErrorCode transfer_result = pending_transfer.future.get();
            if (transfer_result != ErrorCode::OK) {
                op.transfer_summary.RecordFailure(pending_transfer.replica_type,
                                                  transfer_result);
                std::string error_context =
                    "Transfer " + std::to_string(i) + " failed";
                op.AppendFailureContext(error_context);
            } else {
                op.transfer_summary.RecordSuccess(
                    pending_transfer.replica_type);
            }
        }

        VLOG(1) << "Transfers finished for key " << op.key << ", success(mem="
                << op.transfer_summary.successful_memory_transfers
                << ", nof=" << op.transfer_summary.successful_nof_transfers
                << "), fail(mem=" << op.transfer_summary.failed_memory_transfers
                << ", nof=" << op.transfer_summary.failed_nof_transfers << ")";
    }
}

std::vector<ErrorCode> Client::WriteDfsReplicas(
    const std::vector<std::string>& keys,
    const std::vector<const std::vector<Slice>*>& slice_lists,
    const std::vector<DistributedFSDescriptor>& descriptors,
    bool replace_existing, std::span<ObjectStoragePutLayout> written_layouts) {
    if (keys.size() != slice_lists.size() ||
        keys.size() != descriptors.size() ||
        (!written_layouts.empty() && written_layouts.size() != keys.size())) {
        return std::vector<ErrorCode>(keys.size(), ErrorCode::INVALID_PARAMS);
    }
    if (keys.empty()) {
        return {};
    }
    if (!dfs_storage_backend_) {
        LOG(ERROR) << "DFS backend is unavailable for synchronous write";
        if (auto* dfs_metric = GetDfsMetricPtr()) {
            dfs_metric->RecordWriteErrors(
                toString(ErrorCode::DFS_SERVICE_UNAVAILABLE),
                static_cast<int64_t>(keys.size()));
        }
        return std::vector<ErrorCode>(keys.size(),
                                      ErrorCode::DFS_SERVICE_UNAVAILABLE);
    }

    auto* dfs_metric = GetDfsMetricPtr();
    std::vector<ErrorCode> results(keys.size(), ErrorCode::OK);
    std::vector<DfsWriteRequest> requests;
    std::vector<size_t> request_indices;
    // Bytes per request, so the success accounting after BatchWrite does not
    // have to walk the slice lists a second time.
    std::vector<uint64_t> request_bytes;
    std::vector<PinnedBufferPool::Buffer> staging_buffers;
    requests.reserve(keys.size());
    request_indices.reserve(keys.size());
    request_bytes.reserve(keys.size());

    // Staging is the device-to-host copy below; it is timed separately from the
    // BatchWrite call so a slow put can be attributed to the right side of the
    // boundary between them.
    const auto staging_start = std::chrono::steady_clock::now();
    bool staging_performed = false;
    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    for (size_t i = 0; i < keys.size(); ++i) {
        if (slice_lists[i] == nullptr) {
            results[i] = ErrorCode::INVALID_PARAMS;
            if (dfs_metric) {
                dfs_metric->RecordWriteErrors(
                    toString(ErrorCode::INVALID_PARAMS));
            }
            continue;
        }

        std::vector<Slice> host_slices;
        host_slices.reserve(slice_lists[i]->size());
        uint64_t key_bytes = 0;
        bool staging_succeeded = true;
        for (const auto& slice : *slice_lists[i]) {
            device::PointerInfo info{};
            auto* device = slice.ptr == nullptr
                               ? nullptr
                               : runtime_accelerator.FindDeviceForPointer(
                                     slice.ptr, &info);
            if (device == nullptr) {
                key_bytes += slice.size;
                host_slices.push_back(slice);
                continue;
            }

            staging_performed = true;
            device->SetContext(info.device_id);
            auto buffer = pinned_buffer_pool_->Acquire(slice.size);
            if (!device->Copy(buffer.data, slice.ptr, slice.size,
                              device::CopyDirection::kDeviceToHost)) {
                LOG(ERROR) << "DFS D2H staging failed, action=stage, key="
                           << keys[i] << ", size=" << slice.size
                           << ", device_id=" << info.device_id;
                pinned_buffer_pool_->Release(std::move(buffer));
                results[i] = ErrorCode::TRANSFER_FAIL;
                staging_succeeded = false;
                break;
            }
            key_bytes += slice.size;
            host_slices.emplace_back(Slice{buffer.data, slice.size});
            staging_buffers.push_back(std::move(buffer));
        }
        if (!staging_succeeded) {
            // Counted as a DFS write failure: the key was destined for DFS and
            // never got there, even though the backend was never reached.
            if (dfs_metric) {
                dfs_metric->RecordWriteErrors(
                    toString(ErrorCode::TRANSFER_FAIL));
            }
            continue;
        }

        requests.push_back(DfsWriteRequest{
            keys[i], descriptors[i], std::move(host_slices), replace_existing,
            written_layouts.empty() ? nullptr : &written_layouts[i]});
        request_indices.push_back(i);
        request_bytes.push_back(key_bytes);
    }
    if (dfs_metric && staging_performed) {
        dfs_metric->ObserveWriteStaging(elapsed_us_since(staging_start));
    }

    const auto write_start = std::chrono::steady_clock::now();
    auto write_results = dfs_storage_backend_->BatchWrite(requests);
    const auto write_latency_us = elapsed_us_since(write_start);
    int64_t success_keys = 0;
    uint64_t success_bytes = 0;
    if (write_results.size() != requests.size()) {
        LOG(ERROR) << "DFS BatchWrite response size mismatch: expected "
                   << requests.size() << ", got " << write_results.size();
        for (size_t index : request_indices) {
            results[index] = ErrorCode::INTERNAL_ERROR;
        }
        if (dfs_metric && !request_indices.empty()) {
            dfs_metric->RecordWriteErrors(
                toString(ErrorCode::INTERNAL_ERROR),
                static_cast<int64_t>(request_indices.size()));
        }
    } else {
        for (size_t i = 0; i < write_results.size(); ++i) {
            results[request_indices[i]] =
                write_results[i] ? ErrorCode::OK : write_results[i].error();
            if (write_results[i]) {
                ++success_keys;
                success_bytes += request_bytes[i];
            } else if (dfs_metric) {
                dfs_metric->RecordWriteErrors(
                    toString(write_results[i].error()));
            }
        }
    }
    // Latency is per batch, so it is only observed when the batch delivered
    // something; a fully failed batch would otherwise pollute the histogram
    // with error-path timings.
    if (dfs_metric && success_keys > 0) {
        dfs_metric->ObserveWrite(success_keys,
                                 static_cast<int64_t>(success_bytes),
                                 write_latency_us);
    }
    VLOG(1) << "DFS batch write finished, action=write, requested="
            << requests.size() << ", succeeded=" << success_keys
            << ", bytes=" << success_bytes
            << ", latency_us=" << write_latency_us;

    for (auto& buffer : staging_buffers) {
        pinned_buffer_pool_->Release(std::move(buffer));
    }
    return results;
}

std::vector<tl::expected<void, ErrorCode>> Client::WriteSharedKvReplicas(
    const std::vector<SharedKvIORequest>& requests) {
    if (!shared_kv_backend_ || tenant_id() != TenantId::kDefaultValue) {
        return std::vector<tl::expected<void, ErrorCode>>(
            requests.size(), tl::unexpected(ErrorCode::NOT_SUPPORTED));
    }
    return shared_kv_backend_->BatchWrite(requests);
}

void Client::CompleteKvcsWrites(
    const std::vector<ObjectKey>& keys,
    const std::vector<std::vector<Slice>>& slices,
    std::vector<tl::expected<void, ErrorCode>>& results,
    bool replace_existing) {
    if (!dfs_storage_backend_ || !dfs_storage_backend_->UsesKvcs()) return;
    const auto prefixes_ready = EnsureKvcsPrefixesRegistered();
    if (!prefixes_ready) {
        LOG(WARNING) << "KVCS write skipped: prefix registration failed: "
                     << prefixes_ready.error();
        for (auto& result : results) {
            if (result) result = tl::unexpected(prefixes_ready.error());
        }
        return;
    }
    std::vector<const std::vector<Slice>*> sources;
    std::vector<DistributedFSDescriptor> descriptors;
    std::vector<std::string> provider_keys;
    std::vector<size_t> indices;
    for (size_t i = 0; i < slices.size(); ++i) {
        if (!results[i] && (results[i].error() == ErrorCode::INVALID_PARAMS ||
                            results[i].error() == ErrorCode::NOT_SUPPORTED ||
                            results[i].error() == ErrorCode::CHECKSUM_MISMATCH))
            continue;
        provider_keys.push_back(keys[i]);
        indices.push_back(i);
        sources.push_back(&slices[i]);
        descriptors.push_back(dfs_storage_backend_->ProviderDescriptor(
            CalculateSliceSize(slices[i])));
    }
    const auto backend_id = dfs_storage_backend_->PhysicalProbeBackendId();
    std::vector<ObjectStoragePutLayout> written_layouts(
        backend_id.empty() ? 0 : provider_keys.size());
    const auto provider_results = WriteDfsReplicas(
        provider_keys, sources, descriptors, replace_existing, written_layouts);
    std::vector<bool> indexed(provider_results.size(), backend_id.empty());
    std::vector<KvcsIndexWrite> registrations;
    std::vector<size_t> registration_indices;
    auto register_batch = [&] {
        if (registrations.empty()) return;
        auto registered =
            master_client_.RegisterKvcsObjects(backend_id, registrations);
        if (registered && registered->size() == registrations.size()) {
            for (size_t index : registration_indices) indexed[index] = true;
        } else {
            const auto error =
                registered ? ErrorCode::INTERNAL_ERROR : registered.error();
            LOG(WARNING) << "KVCS index registration failed, count="
                         << registrations.size()
                         << ", error=" << toString(error);
            for (size_t index : registration_indices) {
                if (!results[indices[index]])
                    results[indices[index]] = tl::unexpected(error);
            }
        }
        registrations.clear();
        registration_indices.clear();
    };
    if (!backend_id.empty()) {
        for (size_t i = 0; i < provider_results.size(); ++i) {
            const auto& layout = written_layouts[i];
            if (provider_results[i] != ErrorCode::OK || layout.object_size == 0)
                continue;
            registrations.push_back(
                {provider_keys[i], layout.object_size, layout.chunk_size});
            registration_indices.push_back(i);
            if (registrations.size() == kKvcsMaxProbeKeys) register_batch();
        }
        register_batch();
    }
    for (size_t i = 0; i < provider_results.size(); ++i) {
        if (!replace_existing && provider_results[i] == ErrorCode::OK &&
            indexed[i]) {
            results[indices[i]] = {};
        }
    }
}

void Client::NotifyKvcsReadMisses(
    std::span<const ObjectStorageGetRequest> requests,
    std::span<const ProviderReadContext* const> contexts,
    std::span<const tl::expected<void, ErrorCode>> results) {
    const auto backend_id = KvcsProbeBackendId();
    if (backend_id.empty() || requests.size() != results.size() ||
        contexts.size() != results.size())
        return;
    std::map<UUID, std::vector<KvcsIndexRemoval>> removals;
    for (size_t i = 0; i < results.size(); ++i) {
        if (results[i] || results[i].error() != ErrorCode::OBJECT_NOT_FOUND ||
            !contexts[i] || !contexts[i]->kvcs_index_token.has_value())
            continue;
        const auto& token = contexts[i]->kvcs_index_token.value();
        auto& batch = removals[token.master_epoch];
        batch.push_back({requests[i].logical_key, token.registration_seq});
        if (batch.size() == kKvcsMaxProbeKeys) {
            master_client_.UnregisterKvcsObjectsAsync(
                backend_id, token.master_epoch, std::move(batch));
            batch.clear();
        }
    }
    for (auto& [epoch, batch] : removals) {
        if (!batch.empty())
            master_client_.UnregisterKvcsObjectsAsync(backend_id, epoch,
                                                      std::move(batch));
    }
}

ObjectStorageIoResults Client::ReadKvcsObjects(
    std::span<const ObjectStorageGetRequest> requests,
    std::span<const ProviderReadContext* const> contexts) {
    if (!dfs_storage_backend_ || !dfs_storage_backend_->UsesKvcs() ||
        requests.size() != contexts.size()) {
        return ObjectStorageIoResults(
            requests.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    ObjectStorageQueryResults resolved;
    resolved.reserve(requests.size());
    for (size_t i = 0; i < requests.size(); ++i) {
        const auto* context = contexts[i];
        if (!context || context->logical_key != requests[i].logical_key ||
            (context->layout_known && requests[i].expected_size &&
             context->total_size != requests[i].expected_size)) {
            resolved.emplace_back(tl::unexpected(ErrorCode::INVALID_PARAMS));
        } else {
            resolved.emplace_back(MakeObjectStorageQueryContext(*context));
        }
    }
    std::vector<size_t> actual_sizes(requests.size(), 0);
    std::vector<ObjectStorageGetRequest> reads(requests.begin(),
                                               requests.end());
    for (size_t i = 0; i < reads.size(); ++i) {
        if (!reads[i].actual_size) reads[i].actual_size = &actual_sizes[i];
    }
    const auto start = std::chrono::steady_clock::now();
    auto results = dfs_storage_backend_->BatchGetProviderWithQueryContexts(
        reads, resolved);
    if (results.size() != reads.size())
        results.assign(reads.size(), tl::unexpected(ErrorCode::INTERNAL_ERROR));
    NotifyKvcsReadMisses(reads, contexts, results);
    if (auto* metric = GetDfsMetricPtr()) {
        size_t successes = 0;
        uint64_t bytes = 0;
        for (size_t i = 0; i < results.size(); ++i) {
            if (results[i]) {
                ++successes;
                bytes += *reads[i].actual_size;
            } else {
                metric->RecordReadErrors(toString(results[i].error()));
            }
        }
        if (successes)
            metric->ObserveRead(successes, bytes, elapsed_us_since(start));
    }
    return results;
}

tl::expected<void, ErrorCode> Client::GetKvcs(
    const std::string& key, std::vector<Slice>& slices, uint64_t expected_size,
    std::optional<uint64_t> checksum) {
    auto backend = dfs_storage_backend_;
    if (!backend || !backend->UsesKvcs())
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    Replica::Descriptor replica{
        .id = 0,
        .descriptor_variant = backend->ProviderDescriptor(expected_size),
        .status = ReplicaStatus::COMPLETE};
    const auto result = ReadDfsReplica(key, replica, slices);
    if (result != ErrorCode::OK) return tl::unexpected(result);
    return VerifyObjectChecksum(key, slices, expected_size, checksum);
}

tl::expected<void, ErrorCode> Client::GetKvcsRange(const std::string& key,
                                                   uint64_t object_size,
                                                   std::vector<Slice>& slices,
                                                   uint64_t offset) {
    if (!dfs_storage_backend_ || !dfs_storage_backend_->UsesKvcs()) {
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    }
    if (object_size == 0) return tl::unexpected(ErrorCode::INVALID_REPLICA);
    uint64_t bytes = 0;
    for (const auto& slice : slices) {
        if ((slice.ptr == nullptr && slice.size != 0) ||
            slice.size > std::numeric_limits<uint64_t>::max() - bytes) {
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        bytes += slice.size;
    }
    if (offset > object_size || bytes > object_size - offset ||
        object_size > std::numeric_limits<size_t>::max()) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (bytes == 0) return {};
    ScopedObjectChecksumBuffer staging(*pinned_buffer_pool_, object_size);
    std::vector<Slice> full{{staging.data(), static_cast<size_t>(object_size)}};
    auto read = GetKvcs(key, full, object_size);
    if (!read) return read;
    auto runtime = device::GetAcceleratorRegistry().RuntimeAccelerators();
    for (const auto& slice : slices) {
        if (!runtime.CopyFromHost(slice.ptr, staging.data() + offset,
                                  slice.size)) {
            return tl::unexpected(ErrorCode::TRANSFER_FAIL);
        }
        offset += slice.size;
    }
    return {};
}

void Client::FallbackKvcsReads(
    const std::vector<std::string>& keys,
    const std::vector<QueryResult>& queries,
    std::unordered_map<std::string, std::vector<Slice>>& slices,
    std::vector<tl::expected<void, ErrorCode>>& results) {
    if (!dfs_storage_backend_ || !dfs_storage_backend_->UsesKvcs()) return;
    for (size_t i = 0; i < keys.size(); ++i) {
        if (results[i] || !queries[i].allow_provider_fallback ||
            results[i].error() == ErrorCode::INVALID_PARAMS)
            continue;
        auto output = slices.find(keys[i]);
        if (output == slices.end()) continue;
        Replica::Descriptor replica;
        if (MakeReadReplicaSelector()(queries[i].replicas, output->second,
                                      replica) != ErrorCode::OK ||
            dfs_storage_backend_->IsProviderReplica(replica))
            continue;
        auto result =
            GetKvcs(keys[i], output->second, calculate_total_size(replica),
                    queries[i].object_checksum);
        if (result) results[i] = {};
    }
}

void Client::SubmitDfsWrites(std::vector<PutOperation>& ops) {
    std::vector<std::string> keys;
    std::vector<const std::vector<Slice>*> slice_lists;
    std::vector<DistributedFSDescriptor> descriptors;
    std::vector<size_t> op_indices;
    auto* dfs_metric = GetDfsMetricPtr();
    int64_t skipped_writes = 0;

    for (size_t i = 0; i < ops.size(); ++i) {
        auto& op = ops[i];
        if (op.IsResolved() ||
            op.transfer_summary.allocated_dfs_replicas == 0) {
            continue;
        }
        // A DFS replica was allocated but is abandoned because a peer replica
        // failed first. Without this counter the write simply disappears: no
        // error is recorded against DFS and no I/O is attempted.
        if (!NonDfsTransfersSucceeded(op.transfer_summary)) {
            ++skipped_writes;
            VLOG(1) << "Skipping DFS write, action=skip, key=" << op.key
                    << ", reason=non_dfs_transfer_failed";
            continue;
        }

        auto dfs_it = std::find_if(op.replicas.begin(), op.replicas.end(),
                                   [](const Replica::Descriptor& replica) {
                                       return replica.is_dfs_replica();
                                   });
        if (dfs_it == op.replicas.end()) {
            op.transfer_summary.RecordFailure(ReplicaType::DFS,
                                              ErrorCode::INVALID_REPLICA);
            op.AppendFailureContext("Allocated DFS replica has no descriptor");
            if (dfs_metric) {
                dfs_metric->RecordWriteErrors(
                    toString(ErrorCode::INVALID_REPLICA));
            }
            continue;
        }
        keys.push_back(op.key);
        slice_lists.push_back(&op.slices);
        descriptors.push_back(dfs_it->get_dfs_descriptor());
        op_indices.push_back(i);
    }
    if (dfs_metric && skipped_writes > 0) {
        dfs_metric->RecordSkippedWrites(skipped_writes);
    }

    auto results = WriteDfsReplicas(keys, slice_lists, descriptors);
    for (size_t i = 0; i < results.size(); ++i) {
        auto& op = ops[op_indices[i]];
        if (results[i] == ErrorCode::OK) {
            op.transfer_summary.RecordSuccess(ReplicaType::DFS);
        } else {
            op.transfer_summary.RecordFailure(ReplicaType::DFS, results[i]);
            op.AppendFailureContext("Synchronous DFS write failed: " +
                                    toString(results[i]));
        }
    }
}

void Client::SubmitSharedKvWrites(std::vector<PutOperation>& ops) {
    std::vector<SharedKvIORequest> requests;
    std::vector<size_t> op_indices;

    for (size_t i = 0; i < ops.size(); ++i) {
        const auto& op = ops[i];
        if (op.IsResolved()) {
            continue;
        }

        for (const auto& replica : op.replicas) {
            if (!replica.is_shared_kv_replica()) {
                continue;
            }

            requests.push_back(
                {op.key, replica.get_shared_kv_descriptor(), &op.slices});
            op_indices.push_back(i);
        }
    }

    auto results = WriteSharedKvReplicas(requests);
    for (size_t i = 0; i < results.size(); ++i) {
        auto& op = ops[op_indices[i]];
        if (results[i]) {
            op.transfer_summary.RecordSuccess(ReplicaType::SHARED_NVME_KV);
        } else {
            op.transfer_summary.RecordFailure(ReplicaType::SHARED_NVME_KV,
                                              results[i].error());
            op.AppendFailureContext("Shared KV write failed: " +
                                    toString(results[i].error()));
        }
    }
}

namespace {

std::vector<uint64_t> CollectSharedKvAllocationIds(
    const std::vector<PutOperation>& ops, const std::vector<size_t>& indices) {
    std::vector<uint64_t> allocation_ids;
    allocation_ids.reserve(indices.size());
    bool has_shared = false;

    for (const auto index : indices) {
        const auto id = ops[index].shared_kv_allocation_id;
        allocation_ids.push_back(id);
        has_shared |= id != 0;
    }

    if (!has_shared) {
        allocation_ids.clear();
    }
    return allocation_ids;
}

}  // namespace

void Client::FinalizeBatchPut(std::vector<PutOperation>& ops) {
    struct BatchFinalizeGroup {
        std::vector<std::string> keys;
        std::vector<size_t> indices;
    };

    BatchFinalizeGroup end_all_group;
    BatchFinalizeGroup end_memory_group;
    BatchFinalizeGroup end_nof_group;
    BatchFinalizeGroup end_shared_group;
    BatchFinalizeGroup revoke_all_group;
    BatchFinalizeGroup revoke_memory_group;
    BatchFinalizeGroup revoke_nof_group;
    BatchFinalizeGroup revoke_shared_group;

    std::vector<size_t> pending_finalize_actions(ops.size(), 0);
    std::vector<bool> should_succeed(ops.size(), false);
    std::vector<ErrorCode> terminal_errors(ops.size(), ErrorCode::OK);
    std::vector<std::optional<ErrorCode>> finalize_rpc_errors(ops.size());

    auto add_group_entry = [](BatchFinalizeGroup& group, const std::string& key,
                              size_t index) {
        group.keys.emplace_back(key);
        group.indices.emplace_back(index);
    };

    auto add_finalize_action =
        [&](const std::optional<ReplicaType>& replica_type, bool is_end,
            const std::string& key, size_t index) {
            if (!replica_type.has_value()) {
                return;
            }
            switch (*replica_type) {
                case ReplicaType::ALL:
                    add_group_entry(is_end ? end_all_group : revoke_all_group,
                                    key, index);
                    ++pending_finalize_actions[index];
                    break;
                case ReplicaType::MEMORY:
                    add_group_entry(
                        is_end ? end_memory_group : revoke_memory_group, key,
                        index);
                    ++pending_finalize_actions[index];
                    break;
                case ReplicaType::NOF_SSD:
                    add_group_entry(is_end ? end_nof_group : revoke_nof_group,
                                    key, index);
                    ++pending_finalize_actions[index];
                    break;
                case ReplicaType::SHARED_NVME_KV:
                    add_group_entry(
                        is_end ? end_shared_group : revoke_shared_group, key,
                        index);
                    ++pending_finalize_actions[index];
                    break;
                default:
                    LOG(ERROR) << "Unexpected replica type in batch finalize: "
                               << *replica_type;
                    finalize_rpc_errors[index] = ErrorCode::INVALID_PARAMS;
                    break;
            }
        };

    auto complete_finalize_action = [&](size_t index) {
        if (pending_finalize_actions[index] > 0) {
            --pending_finalize_actions[index];
        }
    };

    for (size_t i = 0; i < ops.size(); ++i) {
        auto& op = ops[i];
        if (op.IsResolved()) {
            if (!op.IsSuccessful() && !op.replicas.empty()) {
                terminal_errors[i] = op.result.has_value()
                                         ? ErrorCode::INTERNAL_ERROR
                                         : op.result.error();
                add_finalize_action(ReplicaType::ALL, false, op.key, i);
            }
            continue;
        }
        if (op.replicas.empty()) {
            op.SetTerminalError(ErrorCode::INTERNAL_ERROR,
                                PutOperationState::MASTER_FAILED,
                                "Operation has no replicas to finalize");
            continue;
        }

        const auto finalize_decision = DetermineFinalizeDecision(
            op.ToReplicateConfig(), op.transfer_summary);
        should_succeed[i] = finalize_decision.success;
        terminal_errors[i] = finalize_decision.error;
        add_finalize_action(finalize_decision.end_type, true, op.key, i);
        add_finalize_action(finalize_decision.revoke_type, false, op.key, i);
    }

    auto process_end_group = [&](BatchFinalizeGroup& group,
                                 ReplicaType replica_type) {
        if (group.keys.empty()) {
            return;
        }
        std::vector<ObjectMeta> object_metas;
        object_metas.reserve(group.indices.size());
        for (size_t i = 0; i < group.indices.size(); ++i) {
            object_metas.emplace_back(
                ObjectMeta{group.keys[i], ops[group.indices[i]].object_checksum,
                           ops[group.indices[i]].shared_kv_allocation_id});
        }
        auto responses = master_client_.BatchPutEnd(object_metas, replica_type);
        if (responses.size() != group.keys.size()) {
            for (size_t idx : group.indices) {
                finalize_rpc_errors[idx] = ErrorCode::RPC_FAIL;
                complete_finalize_action(idx);
            }
            return;
        }
        for (size_t i = 0; i < responses.size(); ++i) {
            const size_t op_idx = group.indices[i];
            if (!responses[i]) {
                finalize_rpc_errors[op_idx] = responses[i].error();
                LOG(ERROR) << "Failed to BatchPutEnd key " << group.keys[i]
                           << ": " << toString(responses[i].error());
                complete_finalize_action(op_idx);
                continue;
            }
            complete_finalize_action(op_idx);
        }
    };

    auto process_revoke_group = [&](BatchFinalizeGroup& group,
                                    ReplicaType replica_type) {
        if (group.keys.empty()) {
            return;
        }
        auto responses = master_client_.BatchPutRevoke(
            group.keys, replica_type,
            CollectSharedKvAllocationIds(ops, group.indices));
        if (responses.size() != group.keys.size()) {
            for (size_t idx : group.indices) {
                finalize_rpc_errors[idx] = ErrorCode::RPC_FAIL;
                complete_finalize_action(idx);
            }
            return;
        }
        for (size_t i = 0; i < responses.size(); ++i) {
            const size_t op_idx = group.indices[i];
            if (!responses[i]) {
                finalize_rpc_errors[op_idx] = responses[i].error();
                LOG(ERROR) << "Failed to BatchPutRevoke key " << group.keys[i]
                           << ": " << toString(responses[i].error());
                complete_finalize_action(op_idx);
                continue;
            }
            complete_finalize_action(op_idx);
        }
    };

    process_end_group(end_all_group, ReplicaType::ALL);
    process_end_group(end_memory_group, ReplicaType::MEMORY);
    process_end_group(end_nof_group, ReplicaType::NOF_SSD);
    process_end_group(end_shared_group, ReplicaType::SHARED_NVME_KV);
    process_revoke_group(revoke_all_group, ReplicaType::ALL);
    process_revoke_group(revoke_memory_group, ReplicaType::MEMORY);
    process_revoke_group(revoke_nof_group, ReplicaType::NOF_SSD);
    process_revoke_group(revoke_shared_group, ReplicaType::SHARED_NVME_KV);

    auto append_finalize_error_context = [&](PutOperation& op, size_t index) {
        if (finalize_rpc_errors[index].has_value()) {
            op.AppendFailureContext("Batch finalization RPC failed: " +
                                    toString(*finalize_rpc_errors[index]));
        }
        if (pending_finalize_actions[index] != 0) {
            op.AppendFailureContext(
                "Operation has unfinished finalize actions");
        }
    };

    for (size_t i = 0; i < ops.size(); ++i) {
        auto& op = ops[i];
        if (op.IsResolved()) {
            if (!op.IsSuccessful()) {
                append_finalize_error_context(op, i);
            }
            continue;
        }
        if (finalize_rpc_errors[i].has_value() ||
            pending_finalize_actions[i] != 0) {
            if (!should_succeed[i] && terminal_errors[i] != ErrorCode::OK) {
                append_finalize_error_context(op, i);
                op.SetTerminalError(
                    terminal_errors[i], PutOperationState::TRANSFER_FAILED,
                    op.failure_context.value_or(
                        "Replica transfer failed before finalize"));
            } else if (finalize_rpc_errors[i].has_value()) {
                op.SetTerminalError(*finalize_rpc_errors[i],
                                    PutOperationState::FINALIZE_FAILED,
                                    "Batch finalization RPC failed");
            } else {
                op.SetTerminalError(
                    ErrorCode::INTERNAL_ERROR,
                    PutOperationState::FINALIZE_FAILED,
                    "Operation has unfinished finalize actions");
            }
            continue;
        }
        if (should_succeed[i]) {
            op.SetSuccess();
            continue;
        }
        op.SetTerminalError(terminal_errors[i],
                            PutOperationState::TRANSFER_FAILED,
                            op.failure_context.value_or(
                                "Replica transfer failed before finalize"));
    }
}

void Client::FinalizeBatchUpsert(std::vector<PutOperation>& ops) {
    std::vector<ObjectMeta> successful_object_metas;
    std::vector<size_t> successful_indices;
    std::vector<std::string> failed_keys;
    std::vector<size_t> failed_indices;

    successful_object_metas.reserve(ops.size());
    successful_indices.reserve(ops.size());
    failed_keys.reserve(ops.size());
    failed_indices.reserve(ops.size());

    for (size_t i = 0; i < ops.size(); ++i) {
        auto& op = ops[i];
        if (!op.IsResolved() && !op.replicas.empty() &&
            HasExpectedReplicaAllocation(op.ToReplicateConfig(),
                                         op.transfer_summary) &&
            AllAllocatedTransfersSucceeded(op.transfer_summary)) {
            successful_object_metas.emplace_back(
                ObjectMeta{op.key, op.object_checksum});
            successful_indices.emplace_back(i);
            continue;
        }

        if (!op.IsResolved() && !op.replicas.empty()) {
            const auto error = op.transfer_summary.first_error == ErrorCode::OK
                                   ? ErrorCode::TRANSFER_FAIL
                                   : op.transfer_summary.first_error;
            op.SetTerminalError(
                error, PutOperationState::TRANSFER_FAILED,
                op.failure_context.value_or(
                    "Replica transfer failed before upsert finalize"));
        }
        if (!op.IsSuccessful() && !op.replicas.empty()) {
            failed_keys.emplace_back(op.key);
            failed_indices.emplace_back(i);
        }
    }

    // Process successful operations
    std::vector<std::string> finalized_keys;
    if (!successful_object_metas.empty()) {
        finalized_keys.reserve(successful_object_metas.size());
        auto end_responses =
            master_client_.BatchUpsertEnd(successful_object_metas);
        if (end_responses.size() != successful_object_metas.size()) {
            LOG(ERROR) << "BatchUpsertEnd response size mismatch: expected "
                       << successful_object_metas.size() << ", got "
                       << end_responses.size();
            for (size_t idx : successful_indices) {
                ops[idx].SetError(ErrorCode::RPC_FAIL,
                                  "BatchUpsertEnd response size mismatch");
            }
        } else {
            for (size_t i = 0; i < end_responses.size(); ++i) {
                const size_t op_idx = successful_indices[i];
                if (!end_responses[i]) {
                    LOG(ERROR) << "Failed to finalize upsert for key "
                               << successful_object_metas[i].key << ": "
                               << toString(end_responses[i].error());
                    ops[op_idx].SetError(end_responses[i].error(),
                                         "BatchUpsertEnd failed");
                } else {
                    ops[op_idx].SetSuccess();
                    finalized_keys.emplace_back(successful_object_metas[i].key);
                    VLOG(1) << "Successfully completed upsert for key "
                            << successful_object_metas[i].key;
                }
            }
        }
    }

    // Success-side invalidation for finalized upserts only: a concurrent read
    // between StartBatchUpsert()'s pre-invalidation and BatchUpsertEnd could
    // have read the old value and submitted an async hot-cache fill with a
    // still-valid token. Invalidate again now that the new values are
    // committed so those stale fills cannot publish.
    if (hot_cache_ && !finalized_keys.empty()) {
        hot_cache_->RemoveHotKeys(finalized_keys);
    }

    // Process failed operations that need cleanup
    if (!failed_keys.empty()) {
        auto revoke_responses = master_client_.BatchUpsertRevoke(failed_keys);
        if (revoke_responses.size() != failed_keys.size()) {
            LOG(ERROR) << "BatchUpsertRevoke response size mismatch: expected "
                       << failed_keys.size() << ", got "
                       << revoke_responses.size();
            for (size_t idx : failed_indices) {
                ops[idx].SetError(ErrorCode::RPC_FAIL,
                                  "BatchUpsertRevoke response size mismatch");
            }
        } else {
            for (size_t i = 0; i < revoke_responses.size(); ++i) {
                const size_t op_idx = failed_indices[i];
                if (!revoke_responses[i]) {
                    LOG(ERROR)
                        << "Failed to revoke upsert for key " << failed_keys[i]
                        << ": " << toString(revoke_responses[i].error());
                    std::string original_context =
                        ops[op_idx].failure_context.value_or("unknown error");
                    ops[op_idx].failure_context =
                        original_context + "; revoke also failed";
                } else {
                    LOG(INFO) << "Successfully revoked failed upsert for key "
                              << failed_keys[i];
                }
            }
        }
    }

    // Ensure all operations have definitive results
    for (auto& op : ops) {
        if (!op.IsResolved()) {
            op.SetError(ErrorCode::INTERNAL_ERROR,
                        "Operation not resolved after finalization");
            LOG(ERROR) << "Operation for key " << op.key
                       << " was not properly resolved";
        }
    }
}

std::vector<tl::expected<void, ErrorCode>> Client::CollectResults(
    const std::vector<PutOperation>& ops) {
    std::vector<tl::expected<void, ErrorCode>> results;
    results.reserve(ops.size());

    int no_available_handle_count = 0;
    for (const auto& op : ops) {
        // With the new structure, result is always set (never nullopt)
        results.emplace_back(op.result);

        // Additional validation and logging for debugging
        if (!op.result.has_value()) {
            // If error == object already exist, consider as ok (Put semantics).
            // UpsertStart never returns this error, so this branch is
            // unreachable for BatchUpsert — kept for BatchPut compatibility.
            if (op.result.error() == ErrorCode::OBJECT_ALREADY_EXISTS) {
                results.back() = {};
                continue;
            }
            if (op.result.error() == ErrorCode::NO_AVAILABLE_HANDLE) {
                no_available_handle_count++;
            } else {
                LOG(ERROR) << "Operation for key " << op.key
                           << " failed: " << toString(op.result.error())
                           << (op.failure_context
                                   ? (" (" + *op.failure_context + ")")
                                   : "");
            }
        } else {
            VLOG(1) << "Operation for key " << op.key
                    << " completed successfully";
        }
    }
    if (no_available_handle_count > 0) {
        LOG(WARNING) << "BatchPut failed for " << no_available_handle_count
                     << " keys" << PUT_NO_SPACE_HELPER_STR;
    }

    return results;
}

void Client::StageWriteBuffersForRemoteReplicas(
    std::vector<PutOperation>& ops, const WriteBufferStager& stager) {
    if (!stager) return;

    for (auto& op : ops) {
        if (op.IsResolved() || op.replicas.empty() ||
            std::all_of(op.replicas.begin(), op.replicas.end(),
                        [this](const Replica::Descriptor& replica) {
                            return CanUseLocalMemcpy(replica);
                        })) {
            continue;
        }
        auto staged_slices = stager(op.slices);
        if (!staged_slices) {
            op.SetError(staged_slices.error(),
                        "Failed to stage non-local write buffers");
            continue;
        }
        op.slices = std::move(*staged_slices);
        VLOG(1) << "Staged write buffers for non-local replica, key=" << op.key;
    }
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchPut(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const ReplicateConfig& config) {
    return BatchPut(keys, batched_slices, config, {});
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchPut(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const ReplicateConfig& config, const WriteBufferStager& stager,
    bool group_by_target) {
    if (!config.ValidSessionIds(keys.size()) ||
        !config.HasValidKeyHints(keys.size())) {
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    ReplicateConfig client_cfg = AttachHostId(config);
    if (protocol_ == "cxl") {
        client_cfg.preferred_segment = local_hostname_;
    }
    std::vector<PutOperation> ops = CreatePutOperations(keys, batched_slices);
    ComputeBatchObjectChecksums(ops);
    if (client_cfg.prefer_alloc_in_same_node) {
        if (auto err = ValidatePreferSameNodeWriteConfig(client_cfg)) {
            return std::vector<tl::expected<void, ErrorCode>>(
                keys.size(), tl::unexpected(*err));
        }
    }
    StartBatchPut(ops, client_cfg);
    std::vector<size_t> cold_indices;
    for (size_t i = 0; i < ops.size(); ++i) {
        auto& op = ops[i];
        if (op.IsResolved()) continue;
        auto cold = std::find_if(op.replicas.begin(), op.replicas.end(),
                                 [](const auto& replica) {
                                     return replica.is_local_disk_replica();
                                 });
        if (cold == op.replicas.end()) continue;
        cold_indices.push_back(i);
        // Exclude COLD from HOT staging/submission. The actual result is set
        // below before any operation can be finalized or published.
        op.SetSuccess();
    }

    StageWriteBuffersForRemoteReplicas(ops, stager);

    auto transfer_cold = [&] {
        std::vector<tl::expected<void, ErrorCode>> results;
        results.reserve(cold_indices.size());
        for (const auto i : cold_indices) {
            const auto& op = ops[i];
            auto cold = std::find_if(op.replicas.begin(), op.replicas.end(),
                                     [](const auto& replica) {
                                         return replica.is_local_disk_replica();
                                     });
            results.push_back(
                cold_write_handler_
                    ? cold_write_handler_(op.key, *cold, op.slices,
                                          op.object_checksum)
                    : tl::expected<void, ErrorCode>(
                          tl::make_unexpected(ErrorCode::UNABLE_OFFLOAD)));
        }
        return results;
    };
    const bool has_hot =
        std::any_of(ops.begin(), ops.end(),
                    [](const auto& op) { return !op.IsResolved(); });
    // Keep HOT submission on the caller's device context. One MIXED-only task
    // streams all COLD objects; it never mutates ops while HOT scans them.
    std::future<std::vector<tl::expected<void, ErrorCode>>> cold_transfer;
    std::vector<tl::expected<void, ErrorCode>> cold_results;
    if (!cold_indices.empty() && has_hot)
        cold_transfer = std::async(std::launch::async, transfer_cold);
    else
        cold_results = transfer_cold();
    auto t0 = std::chrono::steady_clock::now();
    SubmitTransfers(ops,
                    group_by_target || client_cfg.prefer_alloc_in_same_node);
    WaitForTransfers(ops);
    SubmitSharedKvWrites(ops);
    SubmitDfsWrites(ops);
    auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                  std::chrono::steady_clock::now() - t0)
                  .count();
    if (metrics_) {
        metrics_->transfer_metric.batch_put_latency_us.observe(us);
    }
    if (cold_transfer.valid()) cold_results = cold_transfer.get();
    for (size_t i = 0; i < cold_indices.size(); ++i) {
        if (cold_results[i]) continue;
        auto& op = ops[cold_indices[i]];
        op.SetTerminalError(cold_results[i].error(),
                            PutOperationState::TRANSFER_FAILED,
                            "Cold write did not confirm completion");
        op.replicas.clear();
    }

    FinalizeBatchPut(ops);
    auto results = CollectResults(ops);
    CompleteKvcsWrites(keys, batched_slices, results, false);
    return results;
}

// Defined after PutOperation: std::vector<PutOperation> must be instantiated
// on a complete type (clang-based compilers diagnose this; GCC defers it).
std::vector<tl::expected<void, ErrorCode>> Client::BatchUpsert(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const ReplicateConfig& config) {
    return BatchUpsert(keys, batched_slices, config, {});
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchUpsert(
    const std::vector<ObjectKey>& keys,
    std::vector<std::vector<Slice>>& batched_slices,
    const ReplicateConfig& config, const WriteBufferStager& stager,
    bool group_by_target) {
    if (!config.ValidSessionIds(keys.size()) ||
        !config.HasValidKeyHints(keys.size())) {
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (config.shared_nvme_kv_replica_num > 0) {
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::make_unexpected(ErrorCode::NOT_SUPPORTED));
    }

    ReplicateConfig client_cfg = AttachHostId(config);
    if (protocol_ == "cxl") {
        client_cfg.preferred_segment = local_hostname_;
    }
    std::vector<PutOperation> ops = CreatePutOperations(keys, batched_slices);
    ComputeBatchObjectChecksums(ops);
    if (client_cfg.prefer_alloc_in_same_node) {
        if (auto err = ValidatePreferSameNodeWriteConfig(client_cfg)) {
            return std::vector<tl::expected<void, ErrorCode>>(
                keys.size(), tl::unexpected(*err));
        }
    }

    StartBatchUpsert(ops, client_cfg);
    StageWriteBuffersForRemoteReplicas(ops, stager);
    auto t0 = std::chrono::steady_clock::now();
    SubmitTransfers(ops,
                    group_by_target || client_cfg.prefer_alloc_in_same_node);
    WaitForTransfers(ops);
    SubmitDfsWrites(ops);
    auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                  std::chrono::steady_clock::now() - t0)
                  .count();
    if (metrics_) {
        metrics_->transfer_metric.batch_put_latency_us.observe(us);
    }

    FinalizeBatchUpsert(ops);
    auto results = CollectResults(ops);
    CompleteKvcsWrites(keys, batched_slices, results, true);
    return results;
}

std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
Client::StartBatchPutForSizes(const std::vector<std::string>& keys,
                              const std::vector<uint64_t>& object_sizes,
                              const ReplicateConfig& config) {
    std::vector<tl::expected<std::vector<Replica::Descriptor>, ErrorCode>>
        results(keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    if (!config.ValidSessionIds(keys.size()) ||
        !config.HasValidKeyHints(keys.size())) {
        return results;
    }
    if (keys.size() != object_sizes.size()) {
        LOG(ERROR) << "StartBatchPutForSizes size mismatch: keys="
                   << keys.size() << ", sizes=" << object_sizes.size();
        return results;
    }

    ReplicateConfig client_cfg = AttachHostId(config);
    if (protocol_ == "cxl") {
        client_cfg.preferred_segment = local_hostname_;
    }

    std::vector<std::vector<Slice>> batched_slices(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        batched_slices[i] = {Slice{nullptr, object_sizes[i]}};
    }
    std::vector<PutOperation> ops = CreatePutOperations(keys, batched_slices);
    StartBatchPut(ops, client_cfg);

    for (size_t i = 0; i < ops.size(); ++i) {
        if (ops[i].IsResolved()) {
            results[i] = tl::unexpected(ops[i].result.error());
            continue;
        }
        results[i] = std::move(ops[i].replicas);
    }
    return results;
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchPutEnd(
    const std::vector<ObjectMeta>& object_metas, ReplicaType replica_type) {
    return master_client_.BatchPutEnd(object_metas, replica_type);
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchPutRevoke(
    const std::vector<std::string>& keys, ReplicaType replica_type) {
    return master_client_.BatchPutRevoke(keys, replica_type);
}

tl::expected<void, ErrorCode> Client::Remove(const ObjectKey& key, bool force) {
    if (dfs_storage_backend_ && dfs_storage_backend_->UsesKvcs()) {
        auto results = BatchRemove({key}, force);
        if (results.size() != 1)
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        return std::move(results.front());
    }

    if (hot_cache_) {
        hot_cache_->BumpKeyGeneration(key);
    }
    auto result = master_client_.Remove(key, force);
    const bool provider_delete_retry =
        !result &&
        (result.error() == ErrorCode::OBJECT_NOT_FOUND ||
         result.error() == ErrorCode::RPC_FAIL ||
         result.error() == ErrorCode::RPC_TIMEOUT) &&
        dfs_storage_backend_ && dfs_storage_backend_->SupportsProviderQuery();
    if (!result && !provider_delete_retry) {
        return tl::unexpected(result.error());
    }
    if (dfs_storage_backend_ && dfs_storage_backend_->SupportsProviderQuery()) {
        const std::array<std::string, 1> keys{key};
        auto provider_results = dfs_storage_backend_->BatchDeleteProvider(keys);
        if (provider_results.size() != 1 || !provider_results[0]) {
            return tl::unexpected(provider_results.size() == 1
                                      ? provider_results[0].error()
                                      : ErrorCode::INTERNAL_ERROR);
        }
        // Catch MEMORY published while the provider deletion was in flight.
        auto confirmed = master_client_.Remove(key, force);
        if (!confirmed && confirmed.error() != ErrorCode::OBJECT_NOT_FOUND) {
            return tl::unexpected(confirmed.error());
        }
        const auto backend_id = KvcsProbeBackendId();
        if (!backend_id.empty()) {
            auto removed = master_client_.RemoveKvcsObjects(backend_id, {key});
            if (!removed) return tl::unexpected(removed.error());
        }
    }
    if (hot_cache_) {
        hot_cache_->RemoveHotKey(key);
    }
    if (!result && result.error() != ErrorCode::OBJECT_NOT_FOUND) {
        return tl::unexpected(result.error());
    }
    return {};
}

tl::expected<long, ErrorCode> Client::RemoveByPrefixes(
    const std::vector<std::string>& prefixes, bool force) {
    if (prefixes.empty()) return 0L;
    if (dfs_storage_backend_ && dfs_storage_backend_->UsesKvcs())
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    if (!hot_cache_) return master_client_.RemoveByPrefixes(prefixes, force);
    const auto matcher = PrefixMatcher::Create(prefixes);
    if (!matcher) return tl::unexpected(ErrorCode::INVALID_PARAMS);

    hot_cache_->BumpCacheEpoch();
    auto result = master_client_.RemoveByPrefixes(prefixes, force);
    // A peer may already have removed the key (zero count), or this RPC
    // may have deleted some matches before reporting a persistence error.
    hot_cache_->RemoveHotKeysByPrefixes(*matcher);
    return result;
}

tl::expected<long, ErrorCode> Client::RemoveByRegex(const ObjectKey& str,
                                                    bool force) {
    // KVCS has no provider-side key listing or conditional bulk delete yet.
    // Removing only Master metadata would skip provider cleanup.
    if (dfs_storage_backend_ && dfs_storage_backend_->UsesKvcs())
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    if (hot_cache_) {
        hot_cache_->BumpCacheEpoch();
    }

    auto result = master_client_.RemoveByRegex(str, force);
    // if (storage_backend_) {
    //     storage_backend_->RemoveByRegex(str);
    // }
    if (!result) {
        return tl::unexpected(result.error());
    }
    if (result.value() > 0 && hot_cache_) {
        hot_cache_->BumpCacheEpoch();
        hot_cache_->RemoveHotKeysByRegex(str);
    }
    return result.value();
}

tl::expected<long, ErrorCode> Client::RemoveAll(bool force) {
    if (dfs_storage_backend_ && dfs_storage_backend_->UsesKvcs())
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    if (hot_cache_) {
        hot_cache_->BumpCacheEpoch();
    }

    auto result = master_client_.RemoveAll(force);
    // The master can retain protected objects. Local disk cleanup must use
    // per-object eviction, not an unconditional wipe of this client's files.
    if (result && result.value() > 0 && hot_cache_) {
        hot_cache_->RemoveAllHotKeys();
    }
    return result;
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchRemove(
    const std::vector<ObjectKey>& keys, bool force) {
    if (hot_cache_) {
        hot_cache_->BumpKeyGenerations(keys);
    }

    auto results = master_client_.BatchRemove(keys, force);
    if (results.size() != keys.size()) {
        LOG(ERROR) << "BatchRemove response size mismatch: expected "
                   << keys.size() << ", got " << results.size();
        results.assign(keys.size(), tl::unexpected(ErrorCode::RPC_FAIL));
    }

    if (dfs_storage_backend_ && dfs_storage_backend_->SupportsProviderQuery()) {
        std::vector<std::string> provider_keys;
        std::vector<size_t> provider_indices;
        for (size_t i = 0; i < keys.size(); ++i) {
            const bool master_removed =
                i < results.size() && results[i].has_value();
            const bool provider_delete_retry =
                i < results.size() && !results[i] &&
                (results[i].error() == ErrorCode::OBJECT_NOT_FOUND ||
                 results[i].error() == ErrorCode::RPC_FAIL ||
                 results[i].error() == ErrorCode::RPC_TIMEOUT);
            if (master_removed || provider_delete_retry) {
                provider_keys.push_back(keys[i]);
                provider_indices.push_back(i);
            }
        }
        auto provider_results =
            dfs_storage_backend_->BatchDeleteProvider(provider_keys);
        if (provider_results.size() != provider_keys.size()) {
            provider_results.assign(
                provider_keys.size(),
                tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
        }
        for (size_t i = 0; i < provider_results.size(); ++i) {
            const auto index = provider_indices[i];
            if (!results[index] &&
                results[index].error() != ErrorCode::OBJECT_NOT_FOUND) {
                continue;  // A provider success cannot confirm the Master
                           // delete.
            }
            results[provider_indices[i]] =
                provider_results[i]
                    ? tl::expected<void, ErrorCode>{}
                    : tl::make_unexpected(provider_results[i].error());
        }
        std::vector<std::string> confirm_keys;
        std::vector<size_t> confirm_indices;
        for (const auto index : provider_indices) {
            if (results[index]) {
                confirm_keys.push_back(keys[index]);
                confirm_indices.push_back(index);
            }
        }
        if (!confirm_keys.empty()) {
            auto confirmed = master_client_.BatchRemove(confirm_keys, force);
            if (confirmed.size() != confirm_keys.size()) {
                confirmed.assign(confirm_keys.size(),
                                 tl::unexpected(ErrorCode::RPC_FAIL));
            }
            for (size_t i = 0; i < confirm_indices.size(); ++i) {
                results[confirm_indices[i]] =
                    confirmed[i] ||
                            confirmed[i].error() == ErrorCode::OBJECT_NOT_FOUND
                        ? tl::expected<void, ErrorCode>{}
                        : tl::make_unexpected(confirmed[i].error());
            }
            const auto backend_id = KvcsProbeBackendId();
            if (!backend_id.empty()) {
                for (size_t begin = 0; begin < confirm_keys.size();
                     begin += kKvcsMaxProbeKeys) {
                    const size_t end = std::min(begin + kKvcsMaxProbeKeys,
                                                confirm_keys.size());
                    std::vector<std::string> batch;
                    std::vector<size_t> indices;
                    for (size_t i = begin; i < end; ++i) {
                        if (results[confirm_indices[i]]) {
                            batch.push_back(confirm_keys[i]);
                            indices.push_back(confirm_indices[i]);
                        }
                    }
                    if (batch.empty()) continue;
                    auto removed =
                        master_client_.RemoveKvcsObjects(backend_id, batch);
                    if (!removed) {
                        for (auto i : indices)
                            results[i] = tl::unexpected(removed.error());
                    }
                }
            }
        }
    }

    if (!dfs_storage_backend_ ||
        !dfs_storage_backend_->SupportsProviderQuery()) {
        const size_t result_count = std::min(keys.size(), results.size());
        std::vector<std::string> removed_keys;
        std::vector<size_t> removed_indices;
        removed_keys.reserve(result_count);
        removed_indices.reserve(result_count);
        for (size_t i = 0; i < result_count; ++i) {
            if (results[i]) {
                removed_keys.emplace_back(keys[i]);
                removed_indices.push_back(i);
            }
        }

        if (dfs_storage_backend_ && dfs_storage_backend_->UsesKvcs() &&
            !removed_keys.empty()) {
            const auto deleted =
                dfs_storage_backend_->BatchDeleteObjects(removed_keys);
            if (deleted.size() != removed_keys.size()) {
                for (size_t index : removed_indices) {
                    results[index] =
                        tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
                }
            } else {
                for (size_t i = 0; i < deleted.size(); ++i) {
                    if (!deleted[i]) results[removed_indices[i]] = deleted[i];
                }
            }
        }
    }

    if (hot_cache_) {
        std::vector<std::string> removed_keys;
        removed_keys.reserve(std::min(keys.size(), results.size()));
        for (size_t i = 0; i < keys.size(); ++i) {
            if (i < results.size() && results[i].has_value()) {
                removed_keys.emplace_back(keys[i]);
            }
        }
        if (!removed_keys.empty()) {
            hot_cache_->RemoveHotKeys(removed_keys);
        }
    }

    return results;
}

tl::expected<void, ErrorCode> Client::EvictDiskReplica(
    const std::string& key, ReplicaType replica_type) {
    return master_client_.EvictDiskReplica(key, replica_type);
}

tl::expected<void, ErrorCode> Client::EvictDiskReplica(
    const std::string& key, const std::string& tenant_id,
    ReplicaType replica_type) {
    return master_client_.EvictDiskReplica(key, tenant_id, replica_type);
}

tl::expected<bool, ErrorCode> Client::EvictDiskReplicaIfCurrent(
    const std::string& key, const std::string& tenant_id,
    ReplicaType replica_type, ReplicaID expected_replica_id) {
    return master_client_.EvictDiskReplicaIfCurrent(
        key, tenant_id, replica_type, expected_replica_id);
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchEvictDiskReplica(
    const std::vector<std::string>& keys, ReplicaType replica_type) {
    return master_client_.BatchEvictDiskReplica(keys, replica_type);
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchEvictDiskReplica(
    const std::vector<std::string>& keys, const std::string& tenant_id,
    ReplicaType replica_type) {
    return master_client_.BatchEvictDiskReplica(keys, tenant_id, replica_type);
}

std::vector<int> Client::GetNicNumaNodes() const {
    std::set<int> nodes;
    if (!transfer_engine_) return {};
    auto topo = transfer_engine_->getLocalTopology();
    if (!topo) return {};
    for (auto& [name, entry] : topo->getMatrix()) {
        if (name.rfind("cpu:", 0) != 0 || entry.preferred_hca.empty()) continue;
        int node = std::stoi(name.substr(4));
        nodes.insert(node);
    }
    return {nodes.begin(), nodes.end()};
}

tl::expected<void, ErrorCode> Client::MountSegment(
    const void* buffer, size_t size, const std::string& protocol,
    const std::string& location) {
    auto result = MountSegmentAndGetId(buffer, size, protocol, location);
    if (!result) {
        return tl::unexpected(result.error());
    }
    return {};
}

tl::expected<void, ErrorCode> Client::UnmountSegmentImpl(
    std::unordered_map<UUID, Segment, boost::hash<UUID>>::iterator it) {
    auto unmount_result = master_client_.UnmountSegment(it->second.id);
    if (!unmount_result) {
        ErrorCode err = unmount_result.error();
        LOG(ERROR) << "Failed to unmount segment from master: "
                   << toString(err);
        return tl::unexpected(err);
    }

    if (gather_service_)
        gather_service_->removeSource(reinterpret_cast<void*>(it->second.base));
    int rc = transfer_engine_->unregisterLocalMemory(
        reinterpret_cast<void*>(it->second.base));
    if (rc != 0) {
        LOG(ERROR) << "Failed to unregister transfer buffer with transfer "
                      "engine ret is "
                   << rc;
        if (rc != ERR_ADDRESS_NOT_REGISTERED) {
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
        // Otherwise, the segment is already unregistered from transfer
        // engine, we can continue
    }

    mounted_segments_.erase(it);
    return {};
}

tl::expected<void, ErrorCode> Client::UnmountSegment(const void* buffer,
                                                     size_t size) {
    std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
    auto segment = mounted_segments_.end();

    for (auto it = mounted_segments_.begin(); it != mounted_segments_.end();
         ++it) {
        if (it->second.base == reinterpret_cast<uintptr_t>(buffer) &&
            it->second.size == size) {
            segment = it;
            break;
        }
    }
    if (segment == mounted_segments_.end()) {
        LOG(ERROR) << "segment_not_found base=" << buffer << " size=" << size;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    return UnmountSegmentImpl(segment);
}

tl::expected<UUID, ErrorCode> Client::MountSegmentAndGetId(
    const void* buffer, size_t size, const std::string& protocol,
    const std::string& location) {
    auto check_result = CheckRegisterMemoryParams(buffer, size, protocol);
    if (!check_result) {
        return tl::unexpected(check_result.error());
    }
    // The master rejects MNNVL mounts without a valid physical identity.
    // Fail here before registering memory so the operator sees which
    // environment variables are missing.
    if (protocol == "mnnvl" &&
        (!physical_placement_ || !physical_placement_->Valid())) {
        LOG(ERROR) << "MNNVL mount requires a valid operator physical identity "
                      "(MOONCAKE_FABRIC_DOMAIN, MC_RACK, MC_TRAY, "
                      "MC_PHYSICAL_GPU)";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    UUID segment_id;
    {
        std::lock_guard<std::mutex> lock(mounted_segments_mutex_);

        // Check if the segment overlaps with any existing segment
        for (auto& it : mounted_segments_) {
            auto& mtseg = it.second;
            uintptr_t l1 = reinterpret_cast<uintptr_t>(mtseg.base);
            uintptr_t r1 = reinterpret_cast<uintptr_t>(mtseg.size) + l1;
            uintptr_t l2 = reinterpret_cast<uintptr_t>(buffer);
            uintptr_t r2 = reinterpret_cast<uintptr_t>(size) + l2;
            if (std::max(l1, l2) < std::min(r1, r2)) {
                LOG(ERROR) << "segment_overlaps base1=" << mtseg.base
                           << " size1=" << mtseg.size << " base2=" << buffer
                           << " size2=" << size;
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
            }
        }

        int rc = transfer_engine_->registerLocalMemory((void*)buffer, size,
                                                       location, true, true);
        if (rc != 0) {
            LOG(ERROR) << "register_local_memory_failed base=" << buffer
                       << " size=" << size << ", error=" << rc;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }

        Segment segment;
        segment.id = generate_uuid();
        segment.name = local_hostname_;
        segment.base = reinterpret_cast<uintptr_t>(buffer);
        segment.size = size;
        segment.protocol = protocol;
        segment.host_id = host_id_;
        if (protocol == "mnnvl") {
            segment.physical_placement = *physical_placement_;
        }
        if (protocol == "rdma" && StoreHcaAffinityEnabled()) {
            if (auto topology = transfer_engine_->getLocalTopology()) {
                segment.locality = DiscoverSegmentLocality(*topology, location);
            }
        }
        if (metadata_connstring_ == P2PHANDSHAKE) {
            segment.te_endpoint = transfer_engine_->getLocalIpAndPort();
        } else {
            segment.te_endpoint = local_hostname_;
        }

        // Only CPU memory on classic RDMA owners enables gather.
        // Service setup failure leaves the existing direct path available.
        if (SupportsGatherRead() && protocol == "rdma" &&
            !device::GetAcceleratorRegistry()
                 .RuntimeAccelerators()
                 .FindDeviceForPointer(buffer)) {
            try {
                if (!gather_service_) {
                    auto service = std::make_unique<store::GatherReadService>(
                        transfer_engine_, store::GatherReadOptions{},
                        GetSegmentEndpoint());
                    service->start("0.0.0.0");
                    auto gather_endpoint = buildHostNameWithPort(
                        getHostNameWithoutPort(
                            transfer_engine_->getLocalIpAndPort()),
                        service->port());
                    // Let the initial publish finish before heartbeats can
                    // see the endpoint and schedule a refresh.
                    (void)master_client_.PublishGatherEndpoint(
                        GetSegmentEndpoint(), gather_endpoint);
                    gather_service_ = std::move(service);
                    std::lock_guard<std::mutex> endpoint_lock(
                        gather_endpoint_mutex_);
                    gather_endpoint_ = std::move(gather_endpoint);
                }
                gather_service_->addSource(const_cast<void*>(buffer), size);
            } catch (const std::exception& e) {
                LOG(WARNING) << "Store gather unavailable: " << e.what();
            }
        }
        auto mount_result = master_client_.MountSegment(segment);
        if (!mount_result) {
            ErrorCode err = mount_result.error();
            if (gather_service_)
                gather_service_->removeSource(const_cast<void*>(buffer));
            LOG(ERROR) << "mount_segment_to_master_failed base=" << buffer
                       << " size=" << size << ", error=" << err;
            return tl::unexpected(err);
        }

        segment_id = segment.id;
        mounted_segments_[segment_id] = segment;
    }

    EnsureStorageControlPlaneStarted();
    return segment_id;
}

tl::expected<void, ErrorCode> Client::UnmountSegmentById(
    const UUID& segment_id, uint64_t grace_period_ms,
    std::function<void(const UUID&)> cleanup_callback) {
    std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
    auto segment = mounted_segments_.find(segment_id);
    if (segment == mounted_segments_.end()) {
        LOG(ERROR) << "segment_not_found id=" << UuidToString(segment_id);
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    if (grace_period_ms == 0) {
        return UnmountSegmentImpl(segment);
    }

    auto result =
        master_client_.GracefulUnmountSegment(segment_id, grace_period_ms);
    if (!result) {
        ErrorCode err = result.error();
        LOG(ERROR) << "Failed to graceful unmount segment from master: "
                   << toString(err);
        return tl::unexpected(err);
    }

    gracefully_unmounting_segments_.emplace(segment->first, segment->second);
    if (cleanup_callback) {
        graceful_unmount_cleanup_callbacks_[segment->first] =
            std::move(cleanup_callback);
    }
    mounted_segments_.erase(segment);
    StartGracefulUnmountTimer(segment_id, grace_period_ms);
    return {};
}

bool Client::WaitForGracefulUnmountDelay(std::chrono::milliseconds delay) {
    std::unique_lock<std::mutex> lock(graceful_unmount_timer_mutex_);
    return graceful_unmount_timer_cv_.wait_for(
        lock, delay, [this]() { return graceful_unmount_timer_stopping_; });
}

void Client::StartGracefulUnmountTimer(const UUID& segment_id,
                                       uint64_t grace_period_ms) {
    auto delay =
        std::chrono::milliseconds(grace_period_ms) + std::chrono::seconds(10);
    task_thread_pool_.enqueue([this, segment_id, delay]() {
        if (this->WaitForGracefulUnmountDelay(delay)) {
            return;
        }
        this->OnGracefulUnmountTimer(segment_id, /*retry_left=*/3);
    });
}

void Client::OnGracefulUnmountTimer(const UUID& segment_id, int retry_left) {
    // Query master to confirm the segment has been removed
    {
        std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
        auto it = gracefully_unmounting_segments_.find(segment_id);
        if (it == gracefully_unmounting_segments_.end()) {
            // Already cleaned up (e.g. by destructor)
            return;
        }
    }

    auto status = master_client_.QuerySegmentStatusById(segment_id);
    bool removed = false;
    if (!status) {
        if (status.error() == ErrorCode::SEGMENT_NOT_FOUND) {
            removed = true;
        } else {
            LOG(WARNING) << "Failed to query graceful unmount segment status: "
                         << toString(status.error());
        }
    } else if (status.value() == SegmentStatus::UNDEFINED) {
        removed = true;
    }

    if (removed) {
        std::function<void(const UUID&)> cleanup_callback;
        {
            std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
            auto it = gracefully_unmounting_segments_.find(segment_id);
            if (it != gracefully_unmounting_segments_.end()) {
                if (gather_service_)
                    gather_service_->removeSource(
                        reinterpret_cast<void*>(it->second.base));
                int rc = transfer_engine_->unregisterLocalMemory(
                    reinterpret_cast<void*>(it->second.base));
                if (rc != 0 && rc != ERR_ADDRESS_NOT_REGISTERED) {
                    LOG(ERROR)
                        << "Failed to unregister TE MR for graceful unmount: "
                        << rc;
                }
                gracefully_unmounting_segments_.erase(it);
            }
            auto callback_it =
                graceful_unmount_cleanup_callbacks_.find(segment_id);
            if (callback_it != graceful_unmount_cleanup_callbacks_.end()) {
                cleanup_callback = std::move(callback_it->second);
                graceful_unmount_cleanup_callbacks_.erase(callback_it);
            }
        }
        if (cleanup_callback) {
            cleanup_callback(segment_id);
        }
        return;
    }

    if (retry_left > 0) {
        try {
            task_thread_pool_.enqueue([this, segment_id, retry_left]() {
                if (this->WaitForGracefulUnmountDelay(
                        std::chrono::seconds(10))) {
                    return;
                }
                this->OnGracefulUnmountTimer(segment_id, retry_left - 1);
            });
        } catch (const std::runtime_error& e) {
            VLOG(1) << "Skip graceful unmount retry enqueue: " << e.what();
        }
    } else {
        LOG(WARNING) << "Graceful unmount cleanup timeout for segment "
                     << UuidToString(segment_id);
    }
}

std::function<tl::expected<void, ErrorCode>()> Client::WeightMemoryRelease(
    void* address) const {
    // Quarantine retains transport registration, not Client worker threads.
    return [engine = transfer_engine_,
            address]() -> tl::expected<void, ErrorCode> {
        const int result = engine->unregisterLocalMemory(address, true);
        if (result != 0 && result != ERR_ADDRESS_NOT_REGISTERED) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        return {};
    };
}

tl::expected<void, ErrorCode> Client::RegisterLocalMemory(
    void* addr, size_t length, const std::string& location,
    bool remote_accessible, bool update_metadata) {
    auto check_result = CheckRegisterMemoryParams(addr, length, protocol_);
    if (!check_result) {
        return tl::unexpected(check_result.error());
    }
    if (this->transfer_engine_->registerLocalMemory(
            addr, length, location, remote_accessible, update_metadata) != 0) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return {};
}

tl::expected<void, ErrorCode> Client::unregisterLocalMemory(
    void* addr, bool update_metadata) {
    const int rc =
        transfer_engine_->unregisterLocalMemory(addr, update_metadata);
    if (rc != 0) {
        // Distinguish "not registered" from real failures so callers can
        // tell an already-cleaned buffer apart from a live registration
        // whose deregistration failed.
        return tl::unexpected(rc == ERR_ADDRESS_NOT_REGISTERED
                                  ? ErrorCode::NOT_REGISTERED
                                  : ErrorCode::INVALID_PARAMS);
    }
    return {};
}

tl::expected<bool, ErrorCode> Client::IsExist(const std::string& key) {
    auto result = master_client_.ExistKey(key);
    return result;
}

tl::expected<bool, ErrorCode> Client::ProbeKey(const std::string& key) {
    auto result = master_client_.ProbeKey(key);
    return result;
}

std::vector<tl::expected<bool, ErrorCode>> Client::BatchIsExist(
    const std::vector<std::string>& keys) {
    auto response = master_client_.BatchExistKey(keys);

    // Check if we got the expected number of responses
    if (response.size() != keys.size()) {
        LOG(ERROR) << "BatchExistKey response size mismatch. Expected: "
                   << keys.size() << ", Got: " << response.size();
        // Return vector of RPC_FAIL errors
        std::vector<tl::expected<bool, ErrorCode>> results;
        results.reserve(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            results.emplace_back(tl::unexpected(ErrorCode::RPC_FAIL));
        }
        return results;
    }

    // Return the response directly as it's already in the correct
    // format
    return response;
}

std::vector<tl::expected<bool, ErrorCode>> Client::BatchProbeKey(
    const std::vector<std::string>& keys, const GrantLeasePolicy& policy) {
    auto response = master_client_.BatchProbeKey(keys, policy);

    // Check if we got the expected number of responses
    if (response.size() != keys.size()) {
        LOG(ERROR) << "BatchProbeKey response size mismatch. Expected: "
                   << keys.size() << ", Got: " << response.size();
        // Return vector of RPC_FAIL errors
        std::vector<tl::expected<bool, ErrorCode>> results;
        results.reserve(keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            results.emplace_back(tl::unexpected(ErrorCode::RPC_FAIL));
        }
        return results;
    }

    return response;
}

WeightRpcResult<WeightRevisionMetadata> Client::BeginWeightImport(
    const BeginWeightImportRequest& request) {
    return master_client_.BeginWeightImport(request);
}

WeightRpcResult<WeightRevisionMetadata> Client::CommitWeightImport(
    const CommitWeightImportRequest& request) {
    return master_client_.CommitWeightImport(request);
}

WeightRpcResult<WeightRevisionMetadata> Client::AbortWeightImport(
    const AbortWeightImportRequest& request) {
    return master_client_.AbortWeightImport(request);
}

WeightRpcResult<WeightRevisionView> Client::GetWeightRevision(
    const GetWeightRevisionRequest& request) {
    return master_client_.GetWeightRevision(request);
}

WeightRpcResult<ListWeightRevisionsResponse> Client::ListWeightRevisions(
    const ListWeightRevisionsRequest& request) {
    return master_client_.ListWeightRevisions(request);
}

WeightRpcResult<WeightRevisionLease> Client::AcquireWeightRevisionLease(
    const AcquireWeightRevisionLeaseRequest& request) {
    return master_client_.AcquireWeightRevisionLease(request);
}

WeightRpcResult<WeightRevisionLease> Client::RenewWeightRevisionLease(
    const RenewWeightRevisionLeaseRequest& request) {
    return master_client_.RenewWeightRevisionLease(request);
}

WeightRpcResult<void> Client::ReleaseWeightRevisionLease(
    const ReleaseWeightRevisionLeaseRequest& request) {
    return master_client_.ReleaseWeightRevisionLease(request);
}

WeightRpcResult<WeightResidencyOperation> Client::StartWeightResidencyOperation(
    const StartWeightResidencyOperationRequest& request) {
    return master_client_.StartWeightResidencyOperation(request);
}

WeightRpcResult<WeightResidencyOperation> Client::QueryWeightOperation(
    const QueryWeightOperationRequest& request) {
    return master_client_.QueryWeightOperation(request);
}

WeightRpcResult<WeightRevisionMetadata> Client::DeleteWeightRevision(
    const DeleteWeightRevisionRequest& request) {
    return master_client_.DeleteWeightRevision(request);
}

void* Client::GetBaseAddr() { return transfer_engine_->getBaseAddr(); }

tl::expected<void, ErrorCode> Client::MountLocalDiskSegment(
    bool enable_offloading, const std::string& write_endpoint) {
    auto response = master_client_.MountLocalDiskSegment(
        client_id_, enable_offloading, write_endpoint);

    if (!response) {
        LOG(ERROR) << "MountLocalDiskSegment failed, error code is "
                   << response.error();
        return response;
    }

    EnsureStorageControlPlaneStarted();
    return response;
}

tl::expected<void, ErrorCode> Client::UnmountLocalDiskSegment() {
    auto response = master_client_.UnmountLocalDiskSegment(client_id_);
    if (!response) {
        LOG(ERROR) << "UnmountLocalDiskSegment failed, error code is "
                   << response.error();
    }
    return response;
}

tl::expected<void, ErrorCode> Client::OffloadObjectHeartbeat(
    bool enable_offloading, std::vector<OffloadTaskItem>& offloading_objects) {
    auto response =
        master_client_.OffloadObjectHeartbeat(client_id_, enable_offloading);
    if (!response) {
        LOG(ERROR) << "OffloadObjectHeartbeat failed, error code is "
                   << response.error();
        return tl::make_unexpected(response.error());
    }
    offloading_objects = std::move(response.value());
    return {};
}

tl::expected<bool, ErrorCode> Client::PollRemoveAll() {
    return master_client_.PollRemoveAll();
}

tl::expected<void, ErrorCode> Client::ReportSsdCapacity(
    int64_t ssd_total_capacity_bytes) {
    auto response =
        master_client_.ReportSsdCapacity(client_id_, ssd_total_capacity_bytes);
    if (!response) {
        LOG(ERROR) << "ReportSsdCapacity failed, error code is "
                   << response.error();
        return tl::make_unexpected(response.error());
    }
    return {};
}

tl::expected<void, ErrorCode> Client::BatchGetOffloadObject(
    const std::string& transfer_engine_addr,
    const std::vector<std::string>& keys,
    const std::vector<uintptr_t>& pointers,
    const std::unordered_map<std::string, std::vector<Slice>>& batch_slices) {
    return BatchGetOffloadObject(
        transfer_engine_addr, keys, pointers, batch_slices,
        OffloadBufferAccess::kTransferEngine, TransferIntent::kForegroundGet);
}

tl::expected<void, ErrorCode> Client::BatchGetOffloadObject(
    const std::string& transfer_engine_addr,
    const std::vector<std::string>& keys,
    const std::vector<uintptr_t>& pointers,
    const std::unordered_map<std::string, std::vector<Slice>>& batch_slices,
    OffloadBufferAccess buffer_access, TransferIntent intent) {
    auto future = transfer_submitter_->submit_batch_get_offload_object(
        transfer_engine_addr, keys, pointers, batch_slices, buffer_access,
        intent);
    if (!future) {
        LOG(ERROR) << "Failed to submit transfer operation";
        return tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
    }
    VLOG(1) << "Using transfer strategy: " << future->strategy();
    auto result = future->get();
    if (result != ErrorCode::OK) {
        LOG(ERROR) << "Transfer failed, error code is " << result;
        return tl::make_unexpected(result);
    }
    return {};
}

tl::expected<void, ErrorCode> Client::NotifyOffloadSuccess(
    const std::vector<std::string>& keys,
    const std::vector<StorageObjectMetadata>& metadatas) {
    auto response =
        master_client_.NotifyOffloadSuccess(client_id_, keys, metadatas);
    return response;
}

tl::expected<void, ErrorCode> Client::NotifyOffloadSuccess(
    const std::vector<OffloadTaskItem>& tasks,
    const std::vector<StorageObjectMetadata>& metadatas) {
    return master_client_.NotifyOffloadSuccess(client_id_, tasks, metadatas);
}

tl::expected<UUID, ErrorCode> Client::SendKvcsPrefixes(
    const std::string& backend_id, const std::vector<std::string>& prefixes,
    bool remember) {
    uint64_t generation;
    {
        std::lock_guard lock(kvcs_prefix_mutex_);
        generation = kvcs_prefix_epoch_generation_;
    }
    auto result = master_client_.RegisterKvcsKeyPrefixes(backend_id, prefixes);
    if (!result) return tl::make_unexpected(result.error());
    {
        std::lock_guard lock(kvcs_prefix_mutex_);
        if (remember)
            kvcs_key_prefixes_.insert(prefixes.begin(), prefixes.end());
        // A registration response acknowledges only its own epoch, never the
        // epoch from a ping that raced with this RPC (including epoch ABA).
        kvcs_prefix_registered_epoch_ = *result;
        kvcs_prefix_registered_generation_ = generation;
        if (generation == kvcs_prefix_epoch_generation_ &&
            kvcs_prefix_master_epoch_ == UUID{}) {
            kvcs_prefix_master_epoch_ = *result;
        }
    }
    return result;
}

tl::expected<UUID, ErrorCode> Client::RegisterKvcsKeyPrefixes(
    const std::vector<std::string>& prefixes) {
    std::lock_guard rpc_lock(kvcs_prefix_rpc_mutex_);
    const auto backend_id = KvcsProbeBackendId();
    if (backend_id.empty())
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    constexpr size_t kMaxPrefixBytes = 1024 * 1024;
    if (prefixes.empty() || prefixes.size() > 4096)
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    size_t batch_bytes = 0;
    for (const auto& prefix : prefixes) {
        if (prefix.size() <= 4 || prefix.size() > kMaxPrefixBytes - batch_bytes)
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        batch_bytes += prefix.size();
    }
    std::unordered_set<std::string> combined;
    {
        std::lock_guard lock(kvcs_prefix_mutex_);
        combined = kvcs_key_prefixes_;
    }
    combined.insert(prefixes.begin(), prefixes.end());
    if (combined.size() > 4096)
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    size_t bytes = 0;
    for (const auto& prefix : combined) {
        if (prefix.size() > kMaxPrefixBytes - bytes)
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        bytes += prefix.size();
    }
    // Send the bounded union so existing prefixes are also restored if this
    // explicit registration reaches a new Master. Failures remember nothing.
    return SendKvcsPrefixes(backend_id, {combined.begin(), combined.end()},
                            true);
}

tl::expected<void, ErrorCode> Client::EnsureKvcsPrefixesRegistered() {
    {
        std::lock_guard lock(kvcs_prefix_mutex_);
        if (kvcs_key_prefixes_.empty()) return {};
    }
    std::lock_guard rpc_lock(kvcs_prefix_rpc_mutex_);
    const auto backend_id = KvcsProbeBackendId();
    std::vector<std::string> prefixes;
    {
        std::lock_guard lock(kvcs_prefix_mutex_);
        if (kvcs_key_prefixes_.empty()) return {};
        if (kvcs_prefix_master_epoch_ != UUID{} &&
            kvcs_prefix_registered_epoch_ == kvcs_prefix_master_epoch_ &&
            kvcs_prefix_registered_generation_ == kvcs_prefix_epoch_generation_)
            return {};
        prefixes.assign(kvcs_key_prefixes_.begin(), kvcs_key_prefixes_.end());
    }
    if (backend_id.empty())
        return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
    const auto result = SendKvcsPrefixes(backend_id, prefixes, false);
    if (!result) return tl::make_unexpected(result.error());
    std::lock_guard lock(kvcs_prefix_mutex_);
    if (kvcs_prefix_registered_epoch_ != kvcs_prefix_master_epoch_ ||
        kvcs_prefix_registered_generation_ != kvcs_prefix_epoch_generation_)
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    return {};
}

void Client::ScheduleKvcsPrefixRegistration(UUID master_epoch) {
    if (!task_running_.load()) return;
    {
        std::lock_guard lock(kvcs_prefix_mutex_);
        if (kvcs_prefix_master_epoch_ != master_epoch) {
            kvcs_prefix_master_epoch_ = master_epoch;
            ++kvcs_prefix_epoch_generation_;
        }
        if (kvcs_key_prefixes_.empty() ||
            (master_epoch != UUID{} &&
             kvcs_prefix_registered_epoch_ == master_epoch &&
             kvcs_prefix_registered_generation_ ==
                 kvcs_prefix_epoch_generation_) ||
            kvcs_prefix_registration_inflight_)
            return;
        kvcs_prefix_registration_inflight_ = true;
    }
    try {
        task_thread_pool_.enqueue([this] {
            struct Finish {
                Client& client;
                ~Finish() {
                    std::lock_guard lock(client.kvcs_prefix_mutex_);
                    client.kvcs_prefix_registration_inflight_ = false;
                }
            } finish{*this};
            if (!task_running_.load()) return;
            const auto result = EnsureKvcsPrefixesRegistered();
            if (!result)
                LOG(WARNING)
                    << "KVCS prefix registration failed: " << result.error();
        });
    } catch (const std::exception& error) {
        std::lock_guard lock(kvcs_prefix_mutex_);
        kvcs_prefix_registration_inflight_ = false;
        LOG(WARNING) << "Cannot schedule KVCS prefix registration: "
                     << error.what();
    }
}

void Client::SetDfsStorageBackend(
    std::shared_ptr<DistributedStorageBackend> backend) {
    {
        std::lock_guard rpc_lock(kvcs_prefix_rpc_mutex_);
        {
            std::lock_guard lock(kvcs_probe_registration_mutex_);
            dfs_storage_backend_ = std::move(backend);
            kvcs_probe_registered_epoch_ = {};
        }
        std::lock_guard lock(kvcs_prefix_mutex_);
        kvcs_prefix_registered_epoch_ = {};
        ++kvcs_prefix_epoch_generation_;
    }
    EnsureStorageControlPlaneStarted();
    ScheduleKvcsProbeRegistration();
}

std::string Client::KvcsProbeBackendId() const {
    std::lock_guard lock(kvcs_probe_registration_mutex_);
    return dfs_storage_backend_ ? dfs_storage_backend_->PhysicalProbeBackendId()
                                : std::string{};
}

std::vector<tl::expected<bool, ErrorCode>> Client::ProbeKvcsObjects(
    std::span<const KvcsProbeObject> objects,
    std::chrono::steady_clock::time_point deadline) {
    std::shared_ptr<DistributedStorageBackend> backend;
    {
        std::lock_guard lock(kvcs_probe_registration_mutex_);
        backend = dfs_storage_backend_;
    }
    if (!backend)
        return std::vector<tl::expected<bool, ErrorCode>>(
            objects.size(), tl::unexpected(ErrorCode::NOT_SUPPORTED));
    return backend->BatchProbePhysical(objects, deadline);
}

void Client::SetKvcsProbeRpcAddress(std::string address) {
    {
        std::lock_guard lock(kvcs_probe_registration_mutex_);
        if (kvcs_probe_rpc_address_ != address)
            kvcs_probe_registered_epoch_ = {};
        kvcs_probe_rpc_address_ = std::move(address);
    }
    ScheduleKvcsProbeRegistration();
}

void Client::ScheduleKvcsProbeRegistration(UUID master_epoch) {
    if (!task_running_.load()) return;
    std::string address;
    std::string backend_id;
    std::shared_ptr<DistributedStorageBackend> backend;
    {
        std::lock_guard lock(kvcs_probe_registration_mutex_);
        if (master_epoch != UUID{}) kvcs_probe_master_epoch_ = master_epoch;
        if (!dfs_storage_backend_) return;
        backend = dfs_storage_backend_;
        backend_id = backend->PhysicalProbeBackendId();
        address = kvcs_probe_rpc_address_;
        if (address.empty() || backend_id.empty() ||
            (kvcs_probe_master_epoch_ != UUID{} &&
             kvcs_probe_registered_epoch_ == kvcs_probe_master_epoch_) ||
            kvcs_probe_registration_inflight_.exchange(true))
            return;
    }
    task_thread_pool_.enqueue([this, address = std::move(address),
                               backend_id = std::move(backend_id),
                               backend = std::move(backend)] {
        const std::array<KvcsProbeObject, 1> objects{
            {{"__mooncake_kvcs_index_probe_" +
                  std::to_string(client_id_.first) + "_" +
                  std::to_string(client_id_.second),
              0, 0}}};
        const auto probe = backend->BatchProbePhysical(
            objects,
            std::chrono::steady_clock::now() + std::chrono::seconds(5));
        if (probe.size() != 1 || !probe.front()) {
            LOG(WARNING) << "KVCS physical probe unavailable: "
                         << (probe.size() == 1 ? probe.front().error()
                                               : ErrorCode::INTERNAL_ERROR);
            kvcs_probe_registration_inflight_.store(false);
            return;
        }
        {
            std::lock_guard lock(kvcs_probe_registration_mutex_);
            if (kvcs_probe_rpc_address_ != address || !dfs_storage_backend_ ||
                dfs_storage_backend_->PhysicalProbeBackendId() != backend_id) {
                kvcs_probe_registration_inflight_.store(false);
                return;
            }
        }
        auto result =
            master_client_.RegisterKvcsProbeClient({backend_id, address});
        if (result) {
            std::lock_guard lock(kvcs_probe_registration_mutex_);
            if (kvcs_probe_rpc_address_ == address && dfs_storage_backend_ &&
                dfs_storage_backend_->PhysicalProbeBackendId() == backend_id) {
                kvcs_probe_registered_epoch_ = *result;
                if (kvcs_probe_master_epoch_ == UUID{})
                    kvcs_probe_master_epoch_ = *result;
            }
        } else {
            LOG(WARNING) << "KVCS probe registration failed: "
                         << result.error();
        }
        kvcs_probe_registration_inflight_.store(false);
    });
}

bool Client::CanReadDfsReplicaIntoHostMemory(
    const Replica::Descriptor& replica) const {
    return replica.is_dfs_replica() && dfs_storage_backend_ &&
           dfs_storage_backend_->SupportsArbitraryHostReadBuffers();
}

tl::expected<void, ErrorCode> Client::PromotionObjectHeartbeat(
    std::vector<PromotionTaskItem>& promotion_objects) {
    auto response = master_client_.PromotionObjectHeartbeat(client_id_);
    if (!response) {
        return tl::make_unexpected(response.error());
    }
    promotion_objects = std::move(response.value());
    return {};
}

tl::expected<void, ErrorCode> Client::RegisterPrefetchTask(
    const std::string& object_key, const std::string& tenant_id) {
    // Default (empty) means this client's own tenant; a delegated prefetch
    // carries the requester's tenant explicitly.
    return master_client_.RegisterPrefetchTask(
        client_id_, object_key,
        tenant_id.empty() ? master_client_.tenant_id() : tenant_id);
}

tl::expected<PromotionAllocStartResponse, ErrorCode>
Client::PromotionAllocStart(
    const std::string& key, uint64_t size,
    const std::vector<std::string>& preferred_segments) {
    return master_client_.PromotionAllocStart(client_id_, key, size,
                                              preferred_segments);
}

tl::expected<PromotionAllocStartResponse, ErrorCode>
Client::PromotionAllocStart(
    const std::string& key, const std::string& tenant_id, uint64_t size,
    const std::vector<std::string>& preferred_segments) {
    return master_client_.PromotionAllocStart(client_id_, key, tenant_id, size,
                                              preferred_segments);
}

tl::expected<void, ErrorCode> Client::NotifyPromotionSuccess(
    const std::string& key) {
    return master_client_.NotifyPromotionSuccess(client_id_, key);
}

tl::expected<void, ErrorCode> Client::NotifyPromotionSuccess(
    const std::string& key, const std::string& tenant_id) {
    return master_client_.NotifyPromotionSuccess(client_id_, key, tenant_id);
}

tl::expected<void, ErrorCode> Client::NotifyPromotionFailure(
    const std::string& key) {
    return master_client_.NotifyPromotionFailure(client_id_, key);
}

tl::expected<void, ErrorCode> Client::NotifyPromotionFailure(
    const std::string& key, const std::string& tenant_id) {
    return master_client_.NotifyPromotionFailure(client_id_, key, tenant_id);
}

ErrorCode Client::PromotionWrite(const Replica::Descriptor& memory_descriptor,
                                 std::vector<Slice>& slices) {
    return TransferWrite(memory_descriptor, slices);
}

tl::expected<UUID, ErrorCode> Client::CreateCopyTask(
    const std::string& key, const std::vector<std::string>& targets) {
    return master_client_.CreateCopyTask(key, targets);
}

tl::expected<UUID, ErrorCode> Client::CreateCopyTask(
    const std::string& key, const std::string& tenant_id,
    const std::vector<std::string>& targets) {
    return master_client_.CreateCopyTask(key, tenant_id, targets);
}

tl::expected<UUID, ErrorCode> Client::CreateMoveTask(
    const std::string& key, const std::string& source,
    const std::string& target) {
    return master_client_.CreateMoveTask(key, source, target);
}

tl::expected<UUID, ErrorCode> Client::CreateMoveTask(
    const std::string& key, const std::string& tenant_id,
    const std::string& source, const std::string& target) {
    return master_client_.CreateMoveTask(key, tenant_id, source, target);
}

bool Client::IsTaskCancellationRequested(const UUID* task_id) {
    if (!task_id) {
        return false;
    }
    // A failed check is best effort, including calls to older masters.
    return master_client_.IsTaskCancellationRequested(*task_id).value_or(false);
}

tl::expected<void, ErrorCode> Client::ExecuteReplicaTransfer(
    const std::string& key, const std::string& action_name,
    std::function<tl::expected<void, ErrorCode>()> end_fn,
    std::function<tl::expected<void, ErrorCode>()> revoke_fn,
    const Replica::Descriptor& source,
    const std::vector<Replica::Descriptor>& targets, const UUID* task_id) {
    auto revoke_lambda = [&]() {
        auto revoke_result = revoke_fn();
        if (!revoke_result.has_value()) {
            LOG(WARNING) << "action=replica_" << action_name << "_revoke_failed"
                         << ", key=" << key
                         << ", error_code=" << revoke_result.error();
        }
    };
    auto cancel_and_revoke = [&]() -> tl::expected<void, ErrorCode> {
        auto result = revoke_fn();
        if (!result &&
            result.error() != ErrorCode::OBJECT_NO_REPLICATION_TASK &&
            result.error() != ErrorCode::OBJECT_NOT_FOUND) {
            LOG(WARNING) << "action=replica_" << action_name
                         << "_cancel_revoke_failed, key=" << key
                         << ", error_code=" << result.error();
            // Do not report a successful cancellation, or retry the transfer,
            // when the master's cleanup has not been confirmed.
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
        return tl::unexpected(ErrorCode::TASK_CANCELED);
    };

    std::vector<Slice> slices;
    if (!targets.empty()) {
        // currently only memory source replica is supported
        if (!source.is_memory_replica()) {
            LOG(ERROR) << "action=replica_" << action_name << "_failed"
                       << ", key=" << key << ", error=invalid_replica_type";
            revoke_lambda();
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }

        // Validate that source replica is in local memory
        if (!IsReplicaOnLocalMemory(source)) {
            LOG(ERROR) << "action=replica_" << action_name << "_failed"
                       << ", key=" << key
                       << ", error=source_replica_not_in_local_memory";
            revoke_lambda();
            return tl::unexpected(ErrorCode::REPLICA_NOT_IN_LOCAL_MEMORY);
        }

        // Split the source replica into slices for transfer
        // This avoids data copy because the source replica is already in memory
        const auto& buffer_descriptor =
            source.get_memory_descriptor().buffer_descriptor;
        void* buffer =
            reinterpret_cast<void*>(buffer_descriptor.buffer_address_);
        slices = split_into_slices(buffer, buffer_descriptor.size_);
    }

    for (const auto& target : targets) {
        if (IsTaskCancellationRequested(task_id)) {
            return cancel_and_revoke();
        }
        if (task_id && slices.size() > 1 && target.is_memory_replica()) {
            uint64_t offset = 0;
            std::vector<Slice> chunk(1);
            for (const auto& slice : slices) {
                if (offset != 0 && IsTaskCancellationRequested(task_id)) {
                    return cancel_and_revoke();
                }
                chunk.front() = slice;
                if (TransferWriteRange(target, chunk, offset,
                                       TransferIntent::kMigration) !=
                    ErrorCode::OK) {
                    revoke_lambda();
                    return tl::unexpected(ErrorCode::TRANSFER_FAIL);
                }
                offset += slice.size;
            }
        } else if (TransferWrite(target, slices, TransferIntent::kMigration) !=
                   ErrorCode::OK) {
            revoke_lambda();
            return tl::unexpected(ErrorCode::TRANSFER_FAIL);
        }
    }

    // A cancellation observed before commit can safely revoke the allocation.
    if (IsTaskCancellationRequested(task_id)) {
        return cancel_and_revoke();
    }
    auto end_result = end_fn();
    if (!end_result.has_value()) {
        // Start creates a replication task even when the target already
        // exists, so a failed end must release the source reservation.
        revoke_lambda();
        return tl::unexpected(end_result.error());
    }

    return {};
}

tl::expected<void, ErrorCode> Client::Copy(
    const std::string& key, const std::string& source,
    const std::vector<std::string>& targets) {
    return Copy(key, master_client_.tenant_id(), source, targets);
}

tl::expected<void, ErrorCode> Client::Copy(
    const std::string& key, const std::string& tenant_id,
    const std::string& source, const std::vector<std::string>& targets) {
    return Copy(key, tenant_id, source, targets, UUID{}, 0);
}

tl::expected<void, ErrorCode> Client::Copy(
    const std::string& key, const std::string& tenant_id,
    const std::string& source, const std::vector<std::string>& targets,
    const UUID& dynamic_replication_lease_id,
    uint64_t dynamic_replication_version_epoch, const UUID* task_id) {
    if (IsTaskCancellationRequested(task_id)) {
        return tl::unexpected(ErrorCode::TASK_CANCELED);
    }
    LOG(INFO) << "action=replica_copy_start" << ", key=" << key
              << ", targets_count=" << targets.size();

    // Call CopyStart first - it validates existence and allocates replicas
    auto start_result =
        dynamic_replication_lease_id == UUID{}
            ? master_client_.CopyStart(key, tenant_id, source, targets)
            : master_client_.DynamicReplicaCopyStart(
                  key, tenant_id, source, targets, dynamic_replication_lease_id,
                  dynamic_replication_version_epoch);
    if (!start_result.has_value()) {
        ErrorCode error = start_result.error();
        if (dynamic_replication_lease_id != UUID{} &&
            error == ErrorCode::OBJECT_ALREADY_EXISTS) {
            LOG(INFO) << "action=replica_copy_skipped"
                      << ", key=" << key
                      << ", info=target_replicas_already_exist";
            return {};
        }
        LOG(ERROR) << "action=replica_copy_failed" << ", key=" << key
                   << ", source=" << source << ", error=copy_start_failed"
                   << ", error_code=" << error;
        return tl::unexpected(error);
    }

    const auto& response = start_result.value();
    auto copy_end = [&]() {
        return dynamic_replication_lease_id == UUID{}
                   ? master_client_.CopyEnd(key, tenant_id)
                   : master_client_.DynamicReplicaCopyEnd(
                         key, tenant_id, dynamic_replication_lease_id,
                         dynamic_replication_version_epoch);
    };
    auto copy_revoke = [&]() {
        return dynamic_replication_lease_id == UUID{}
                   ? master_client_.CopyRevoke(key, tenant_id)
                   : master_client_.DynamicReplicaCopyRevoke(
                         key, tenant_id, dynamic_replication_lease_id,
                         dynamic_replication_version_epoch);
    };
    auto result =
        ExecuteReplicaTransfer(key, "copy", copy_end, copy_revoke,
                               response.source, response.targets, task_id);

    if (result.has_value()) {
        LOG(INFO) << "action=replica_copy_success" << ", key=" << key
                  << ", target_count=" << response.targets.size();
    }

    return result;
}

tl::expected<void, ErrorCode> Client::Move(const std::string& key,
                                           const std::string& source,
                                           const std::string& target) {
    return Move(key, master_client_.tenant_id(), source, target);
}

tl::expected<void, ErrorCode> Client::Move(const std::string& key,
                                           const std::string& tenant_id,
                                           const std::string& source,
                                           const std::string& target,
                                           const UUID* task_id,
                                           bool* target_allocation_failed) {
    if (IsTaskCancellationRequested(task_id)) {
        return tl::unexpected(ErrorCode::TASK_CANCELED);
    }
    LOG(INFO) << "action=replica_move_start" << ", key=" << key
              << ", source_segment=" << source << ", target_segment=" << target;

    // Call MoveStart first - it validates existence and allocates replica if
    // needed
    auto move_start_result =
        master_client_.MoveStart(key, tenant_id, source, target);
    if (!move_start_result.has_value()) {
        ErrorCode error = move_start_result.error();
        if (target_allocation_failed &&
            error == ErrorCode::NO_AVAILABLE_HANDLE) {
            *target_allocation_failed = true;
        }
        LOG(ERROR) << "action=replica_move_failed" << ", key=" << key
                   << ", error=move_start_failed" << ", error_code=" << error;
        // MoveStart already validated existence, so we just return the error
        return tl::unexpected(error);
    }

    const auto& response = move_start_result.value();
    std::vector<Replica::Descriptor> targets;
    if (response.target) {
        targets.push_back(*response.target);
    } else {
        LOG(INFO) << "action=replica_move_skipped" << ", key=" << key
                  << ", info=target_replica_already_exists";
    }

    auto result = ExecuteReplicaTransfer(
        key, "move", [&]() { return master_client_.MoveEnd(key, tenant_id); },
        [&]() { return master_client_.MoveRevoke(key, tenant_id); },
        response.source, targets, task_id);

    if (result.has_value()) {
        LOG(INFO) << "action=replica_move_success" << ", key=" << key
                  << ", source_segment=" << source
                  << ", target_segment=" << target;
    }

    return result;
}

tl::expected<UUID, ErrorCode> Client::CreateDrainJob(
    const CreateDrainJobRequest& request) {
    return master_client_.CreateDrainJob(request);
}

tl::expected<UUID, ErrorCode> Client::CreateTimedDrainJob(
    const CreateDrainJobRequest& request, uint64_t timeout_ms) {
    return master_client_.CreateTimedDrainJob(request, timeout_ms);
}

tl::expected<QueryJobResponse, ErrorCode> Client::QueryDrainJob(
    const UUID& job_id) {
    return master_client_.QueryDrainJob(job_id);
}

tl::expected<void, ErrorCode> Client::CancelDrainJob(const UUID& job_id) {
    return master_client_.CancelDrainJob(job_id);
}

tl::expected<ListDrainJobsResponse, ErrorCode> Client::ListDrainJobs(
    const DrainJobListRequest& request) {
    return master_client_.ListDrainJobs(request);
}

tl::expected<ListTasksResponse, ErrorCode> Client::ListTasks(
    const TaskListRequest& request) {
    return master_client_.ListTasks(request);
}

tl::expected<void, ErrorCode> Client::CancelTask(const UUID& task_id) {
    return master_client_.CancelTask(task_id);
}

tl::expected<QueryTaskResponse, ErrorCode> Client::QueryTask(
    const UUID& task_id) {
    return master_client_.QueryTask(task_id);
}

tl::expected<std::vector<TaskAssignment>, ErrorCode> Client::FetchTasks(
    size_t batch_size) {
    return master_client_.FetchTasks(batch_size);
}

tl::expected<void, ErrorCode> Client::MarkTaskToComplete(
    const TaskCompleteRequest& update_request) {
    return master_client_.MarkTaskToComplete(update_request);
}

ErrorCode Client::PrepareStorageBackend(const std::string& storage_root_dir,
                                        const std::string& fsdir,
                                        bool enable_eviction,
                                        uint64_t quota_bytes) {
    // Initialize storage backend
    auto backend_result =
        StorageBackend::Create(storage_root_dir, fsdir, enable_eviction);
    if (!backend_result) {
        LOG(ERROR) << "Failed to create storage backend: "
                   << backend_result.error();
        return backend_result.error();
    }
    // Initialize into a local first and only publish to storage_backend_
    // after a successful Init(): users of storage_backend_ only null-check
    // it, so it must never point to a backend whose Init() failed (using it
    // before successful Init() is undefined behavior). If Init() throws,
    // stack unwinding destroys the local and storage_backend_ stays clean.
    auto backend = std::move(backend_result.value());
    auto init_result = backend->Init(quota_bytes);
    if (!init_result) {
        LOG(ERROR) << "Failed to initialize StorageBackend. Error: "
                   << init_result.error() << ". The backend will be unusable.";
        return init_result.error();
    }
    storage_backend_ = std::move(backend);
    return ErrorCode::OK;
}

void Client::PutToLocalFile(const std::string& key,
                            const std::vector<Slice>& slices,
                            const DiskDescriptor& disk_descriptor) {
    if (!storage_backend_) return;

    size_t total_size = 0;
    for (const auto& slice : slices) {
        total_size += slice.size;
    }

    std::string path = disk_descriptor.file_path;

    // Synchronous D2H staging + copy into std::string.
    // Done on the calling thread to guarantee GPU buffers are still valid
    // (BatchPut has not yet returned to Python, so blocks are not reused).
    std::string value;
    value.reserve(total_size);
    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();

    for (const auto& slice : slices) {
        device::PointerInfo info{};
        auto* device =
            runtime_accelerator.FindDeviceForPointer(slice.ptr, &info);
        if (device) {
            device->SetContext(info.device_id);
            auto buf = pinned_buffer_pool_->Acquire(slice.size);
            if (!device->Copy(buf.data, slice.ptr, slice.size,
                              device::CopyDirection::kDeviceToHost)) {
                LOG(ERROR) << "D2H copy failed for key: " << key
                           << ", triggering PutRevoke for disk replica";
                pinned_buffer_pool_->Release(std::move(buf));
                // Must revoke to avoid phantom replica in master
                auto revoke_result =
                    master_client_.PutRevoke(key, ReplicaType::DISK);
                if (!revoke_result) {
                    LOG(ERROR)
                        << "Failed to revoke put operation for key: " << key;
                }
                return;
            }
            value.append(buf.data, slice.size);
            pinned_buffer_pool_->Release(std::move(buf));
        } else {
            value.append(static_cast<char*>(slice.ptr), slice.size);
        }
    }

    // Async StoreObject + PutEnd (unchanged from original)
    write_thread_pool_.enqueue([this, backend = storage_backend_, key,
                                value = std::move(value), path] {
        ReplicaType replica_type = ReplicaType::DISK;
        // Store the object
        auto store_result = backend->StoreObject(
            path, value, key,
            [this, replica_type](const std::vector<std::string>& evicted_keys)
                -> tl::expected<void, ErrorCode> {
                auto evict_results = master_client_.BatchEvictDiskReplica(
                    evicted_keys, replica_type);
                if (evict_results.size() != evicted_keys.size()) {
                    return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
                }
                for (size_t i = 0; i < evict_results.size(); ++i) {
                    if (!evict_results[i]) {
                        if (evict_results[i].error() ==
                            ErrorCode::OBJECT_NOT_FOUND) {
                            VLOG(1) << "Master no longer tracks evicted key: "
                                    << evicted_keys[i];
                            continue;
                        }
                        LOG(WARNING)
                            << "Failed to notify master about evicted key: "
                            << evicted_keys[i]
                            << ", error: " << evict_results[i].error();
                        return tl::make_unexpected(evict_results[i].error());
                    }
                }
                return {};
            });

        if (!store_result) {
            // If storage failed, revoke the put operation
            LOG(ERROR) << "Failed to store object for key: " << key;
            auto revoke_result = master_client_.PutRevoke(key, replica_type);
            if (!revoke_result) {
                LOG(ERROR) << "Failed to revoke put operation for key: " << key;
            }
            return;
        }

        // If storage succeeded, end the put operation
        auto end_result =
            master_client_.PutEnd(ObjectMeta{key, std::nullopt}, replica_type);
        if (!end_result) {
            LOG(ERROR) << "Failed to end put operation for key: " << key;
        }
    });
}

tl::expected<TransferFuture, ErrorCode> Client::SubmitSingleTransfer(
    const Replica::Descriptor& replica_descriptor, std::vector<Slice>& slices,
    TransferRequest::OpCode op_code, TransferIntent intent) {
    if (!transfer_submitter_) {
        LOG(ERROR) << "TransferSubmitter not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::optional<TransferFuture> future = transfer_submitter_->submit(
        replica_descriptor, slices, op_code, intent);
    if (!future) {
        LOG(ERROR) << "Failed to submit transfer operation";
        return tl::unexpected(ErrorCode::TRANSFER_FAIL);
    }

    VLOG(1) << "Using transfer strategy: " << future->strategy();

    return std::move(*future);
}

ErrorCode Client::TransferData(const Replica::Descriptor& replica_descriptor,
                               std::vector<Slice>& slices,
                               TransferRequest::OpCode op_code,
                               TransferIntent intent) {
    auto future =
        SubmitSingleTransfer(replica_descriptor, slices, op_code, intent);
    if (!future) {
        return future.error();
    }
    return future->get();
}

std::optional<TransferFuture> Client::SubmitRangeRead(
    const Replica::Descriptor& replica_descriptor, std::vector<Slice>& slices,
    uint64_t src_offset) {
    if (!transfer_submitter_) {
        LOG(ERROR) << "TransferSubmitter not initialized";
        return std::nullopt;
    }
    return transfer_submitter_->submitRangeRead(
        replica_descriptor, slices, src_offset, TransferIntent::kForegroundGet);
}

std::optional<TransferFuture> Client::SubmitRangeWrite(
    const Replica::Descriptor& replica_descriptor, std::vector<Slice>& slices,
    uint64_t dst_offset, TransferIntent intent) {
    if (!transfer_submitter_) {
        LOG(ERROR) << "TransferSubmitter not initialized";
        return std::nullopt;
    }
    return transfer_submitter_->submitRangeWrite(replica_descriptor, slices,
                                                 dst_offset, intent);
}

std::vector<tl::expected<int64_t, ErrorCode>> Client::BatchTransferReadRanges(
    const std::vector<Replica::Descriptor>& replicas,
    const std::vector<std::vector<Slice>>& slices,
    const std::vector<std::vector<uint64_t>>& src_offsets,
    TransferIntent intent, std::span<const QueryResult* const> query_results) {
    std::vector<tl::expected<int64_t, ErrorCode>> results(
        replicas.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    if (replicas.size() != slices.size() ||
        replicas.size() != src_offsets.size() ||
        (!query_results.empty() && query_results.size() != replicas.size())) {
        LOG(ERROR) << "BatchTransferReadRanges size mismatch: replicas="
                   << replicas.size() << ", slices=" << slices.size()
                   << ", offsets=" << src_offsets.size();
        return results;
    }

    size_t fragment_count = 0;
    for (const auto& entry : slices) {
        fragment_count += entry.size();
    }

    auto select_replica = MakeReadReplicaSelector();
    // Every fragment of every entry goes into one scatter submit so the
    // transport sees the whole layer at once instead of one transfer per key.
    ScatterRangeBuilder builder(fragment_count);
    std::vector<std::optional<ErrorCode>> entry_errors(replicas.size());
    for (size_t i = 0; i < replicas.size(); ++i) {
        if (slices[i].size() != src_offsets[i].size()) {
            LOG(ERROR) << "BatchTransferReadRanges fragment count mismatch, "
                       << "entry=" << i << ", slices=" << slices[i].size()
                       << ", offsets=" << src_offsets[i].size();
            continue;  // results[i] stays INVALID_PARAMS
        }
        if (!replicas[i].is_memory_replica()) {
            LOG(ERROR) << "Range read requires a memory replica, entry=" << i;
            continue;
        }

        Replica::Descriptor selected;
        const auto* selected_replica = &replicas[i];
        int64_t transferred = 0;
        for (size_t j = 0; j < slices[i].size(); ++j) {
            if (!query_results.empty() && query_results[i]) {
                if (select_replica(query_results[i]->replicas,
                                   std::span<const Slice>(&slices[i][j], 1),
                                   selected) != ErrorCode::OK ||
                    !selected.is_memory_replica()) {
                    entry_errors[i] = ErrorCode::INVALID_REPLICA;
                    break;
                }
                selected_replica = &selected;
            }
            const auto& handle =
                selected_replica->get_memory_descriptor().buffer_descriptor;
            builder.Add(TransferRequest::READ, handle, slices[i][j],
                        src_offsets[i][j], &entry_errors[i]);
            transferred += static_cast<int64_t>(slices[i][j].size);
        }
        results[i] = entry_errors[i]
                         ? tl::expected<int64_t, ErrorCode>(
                               tl::unexpected(*entry_errors[i]))
                         : tl::expected<int64_t, ErrorCode>(transferred);
    }

    CompleteScatterRanges(*this, builder, results, entry_errors,
                          "Failed to submit batch range read",
                          "Range read failed");
    return results;
}

std::vector<tl::expected<int64_t, ErrorCode>>
Client::BatchTransferReadOffloadRanges(
    const std::string& transfer_engine_addr,
    const std::vector<uint64_t>& remote_bases,
    const std::vector<size_t>& remote_sizes,
    const std::vector<std::vector<Slice>>& slices,
    const std::vector<std::vector<uint64_t>>& src_offsets) {
    std::vector<tl::expected<int64_t, ErrorCode>> results(
        remote_bases.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    if (remote_bases.size() != remote_sizes.size() ||
        remote_bases.size() != slices.size() ||
        remote_bases.size() != src_offsets.size()) {
        LOG(ERROR) << "BatchTransferReadOffloadRanges size mismatch: bases="
                   << remote_bases.size() << ", sizes=" << remote_sizes.size()
                   << ", slices=" << slices.size()
                   << ", offsets=" << src_offsets.size();
        return results;
    }

    size_t fragment_count = 0;
    for (const auto& entry : slices) {
        fragment_count += entry.size();
    }

    ScatterRangeBuilder builder(fragment_count);
    std::vector<std::optional<ErrorCode>> entry_errors(remote_bases.size());
    for (size_t i = 0; i < remote_bases.size(); ++i) {
        if (slices[i].size() != src_offsets[i].size()) {
            LOG(ERROR)
                << "BatchTransferReadOffloadRanges fragment count mismatch, "
                << "entry=" << i << ", slices=" << slices[i].size()
                << ", offsets=" << src_offsets[i].size();
            continue;
        }
        int64_t transferred = 0;
        for (size_t j = 0; j < slices[i].size(); ++j) {
            builder.Add(TransferRequest::READ, transfer_engine_addr,
                        remote_bases[i], remote_sizes[i], slices[i][j],
                        src_offsets[i][j], &entry_errors[i]);
            transferred += static_cast<int64_t>(slices[i][j].size);
        }
        results[i] = transferred;  // optimistic; corrected on await
    }

    if (builder.empty()) {
        return results;
    }

    auto operation = SubmitScatterNative(builder.ranges());
    if (!operation) {
        LOG(ERROR) << "Failed to submit batch offload range read";
        for (auto& result : results) {
            if (result.has_value()) {
                result = tl::unexpected(ErrorCode::TRANSFER_FAIL);
            }
        }
        return results;
    }
    const auto status = operation->wait();
    if (!status.ok()) {
        LOG(ERROR) << "Batch offload range read scatter operation failed: "
                   << status.ToString();
        MarkScatterOperationFailure(results, entry_errors, status);
    }

    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value() || !entry_errors[i].has_value()) {
            continue;
        }
        LOG(ERROR) << "Offload range read failed, entry=" << i
                   << ", error=" << static_cast<int>(entry_errors[i].value());
        results[i] = tl::unexpected(entry_errors[i].value());
    }
    return results;
}

std::vector<tl::expected<int64_t, ErrorCode>> Client::BatchTransferWriteRanges(
    const std::vector<std::vector<Replica::Descriptor>>& replicas_per_entry,
    const std::vector<std::vector<Slice>>& slices,
    const std::vector<std::vector<uint64_t>>& dst_offsets,
    TransferIntent intent) {
    std::vector<tl::expected<int64_t, ErrorCode>> results(
        replicas_per_entry.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    if (replicas_per_entry.size() != slices.size() ||
        replicas_per_entry.size() != dst_offsets.size()) {
        LOG(ERROR) << "BatchTransferWriteRanges size mismatch: entries="
                   << replicas_per_entry.size() << ", slices=" << slices.size()
                   << ", offsets=" << dst_offsets.size();
        return results;
    }

    size_t fragment_count = 0;
    for (size_t i = 0; i < replicas_per_entry.size(); ++i) {
        for (const auto& replica : replicas_per_entry[i]) {
            if (replica.is_memory_replica()) {
                fragment_count += slices[i].size();
            }
        }
    }

    // One scatter submit covers every replica of every entry, so replication
    // fans out inside a single transfer instead of one submit per fragment.
    ScatterRangeBuilder builder(fragment_count);
    std::vector<std::optional<ErrorCode>> entry_errors(
        replicas_per_entry.size());
    for (size_t i = 0; i < replicas_per_entry.size(); ++i) {
        if (slices[i].size() != dst_offsets[i].size()) {
            LOG(ERROR) << "BatchTransferWriteRanges fragment count mismatch, "
                       << "entry=" << i << ", slices=" << slices[i].size()
                       << ", offsets=" << dst_offsets[i].size();
            continue;  // results[i] stays INVALID_PARAMS
        }

        // Logical bytes: counted once per fragment, not per replica.
        int64_t transferred = 0;
        for (const auto& slice : slices[i]) {
            transferred += static_cast<int64_t>(slice.size);
        }
        bool submitted = false;
        for (const auto& replica : replicas_per_entry[i]) {
            if (!replica.is_memory_replica()) {
                continue;
            }
            const auto& handle =
                replica.get_memory_descriptor().buffer_descriptor;
            for (size_t j = 0; j < slices[i].size(); ++j) {
                builder.Add(TransferRequest::WRITE, handle, slices[i][j],
                            dst_offsets[i][j], &entry_errors[i]);
                submitted = true;
            }
        }
        if (!submitted) {
            results[i] = tl::unexpected(ErrorCode::INVALID_REPLICA);
            continue;
        }
        results[i] = transferred;  // optimistic; corrected on await
    }

    if (builder.empty()) {
        return results;
    }

    auto operation = SubmitScatterNative(builder.ranges(), intent);
    if (!operation) {
        LOG(ERROR) << "Failed to submit batch range write";
        for (auto& result : results) {
            if (result.has_value()) {
                result = tl::unexpected(ErrorCode::TRANSFER_FAIL);
            }
        }
        return results;
    }
    const auto status = operation->wait();
    if (!status.ok()) {
        LOG(ERROR) << "Batch range write scatter operation failed: "
                   << status.ToString();
        MarkScatterOperationFailure(results, entry_errors, status);
    }

    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value() || !entry_errors[i].has_value()) {
            continue;
        }
        LOG(ERROR) << "Range write failed, entry=" << i
                   << ", error=" << static_cast<int>(entry_errors[i].value());
        results[i] = tl::unexpected(entry_errors[i].value());
    }
    return results;
}

ErrorCode Client::TransferReadInternal(
    const Replica::Descriptor& replica_descriptor, std::vector<Slice>& slices,
    uint64_t src_offset) {
    auto future = SubmitRangeRead(replica_descriptor, slices, src_offset);
    if (!future) {
        LOG(ERROR) << "Failed to submit range read operation";
        return ErrorCode::TRANSFER_FAIL;
    }

    VLOG(1) << "Using transfer strategy: " << future->strategy();

    return future->get();
}

std::vector<std::pair<ReplicaType, ErrorCode>>
Client::WriteMemoryAndNofReplicas(
    const std::vector<Replica::Descriptor>& replicas,
    std::vector<Slice>& slices) {
    // Submit all before waiting, as BatchPut does, so the writes overlap.
    std::vector<std::pair<ReplicaType, tl::expected<TransferFuture, ErrorCode>>>
        pending;
    pending.reserve(replicas.size());
    std::vector<std::pair<ReplicaType, ErrorCode>> results;
    results.reserve(replicas.size());
    for (const auto& replica : replicas) {
        if (replica.is_memory_replica() || replica.is_nof_replica()) {
            pending.emplace_back(
                replica.is_memory_replica() ? ReplicaType::MEMORY
                                            : ReplicaType::NOF_SSD,
                SubmitSingleTransfer(replica, slices, TransferRequest::WRITE));
        }
    }
    for (auto& [replica_type, future] : pending) {
        results.emplace_back(replica_type,
                             future ? future->get() : future.error());
    }
    return results;
}

ErrorCode Client::TransferWrite(const Replica::Descriptor& replica_descriptor,
                                std::vector<Slice>& slices,
                                TransferIntent intent) {
    return TransferData(replica_descriptor, slices, TransferRequest::WRITE,
                        intent);
}

ErrorCode Client::TransferWriteRange(
    const Replica::Descriptor& replica_descriptor, std::vector<Slice>& slices,
    uint64_t dst_offset, TransferIntent intent) {
    auto future =
        SubmitRangeWrite(replica_descriptor, slices, dst_offset, intent);
    if (!future) {
        LOG(ERROR) << "Failed to submit range write operation";
        return ErrorCode::TRANSFER_FAIL;
    }

    VLOG(1) << "Using transfer strategy: " << future->strategy();
    return future->get();
}

ErrorCode Client::TransferRead(const Replica::Descriptor& replica_descriptor,
                               std::vector<Slice>& slices,
                               TransferIntent intent) {
    size_t total_size = 0;
    if (replica_descriptor.is_memory_replica()) {
        auto& mem_desc = replica_descriptor.get_memory_descriptor();
        total_size = mem_desc.buffer_descriptor.size_;
    } else if (replica_descriptor.is_nof_replica()) {
        auto& nof_desc = replica_descriptor.get_nof_descriptor();
        total_size = nof_desc.buffer_descriptor.size_;
    } else if (replica_descriptor.is_disk_replica()) {
        auto& disk_desc = replica_descriptor.get_disk_descriptor();
        total_size = disk_desc.object_size;
    } else if (replica_descriptor.is_local_disk_replica()) {
        auto& disk_desc = replica_descriptor.get_local_disk_descriptor();
        total_size = disk_desc.object_size;
    } else if (replica_descriptor.is_dfs_replica()) {
        total_size = replica_descriptor.get_dfs_descriptor().object_size;
    }

    size_t slices_size = CalculateSliceSize(slices);
    if (slices_size < total_size) {
        LOG(ERROR) << "Slice size " << slices_size << " is smaller than total "
                   << "size " << total_size;
        return ErrorCode::INVALID_PARAMS;
    }

    if (replica_descriptor.is_dfs_replica()) {
        LOG(ERROR) << "DFS reads require object key context";
        return ErrorCode::INVALID_REPLICA;
    }

    return TransferData(replica_descriptor, slices, TransferRequest::READ,
                        intent);
}

ErrorCode Client::ReadDfsReplica(const std::string& key,
                                 const Replica::Descriptor& replica_descriptor,
                                 std::vector<Slice>& slices,
                                 const ProviderReadContext* provider_context) {
    if (!replica_descriptor.is_dfs_replica()) {
        return ErrorCode::INVALID_REPLICA;
    }
    if (!dfs_storage_backend_) {
        LOG(ERROR) << "DFS backend is not initialized";
        if (auto* dfs_metric = GetDfsMetricPtr()) {
            dfs_metric->RecordReadErrors(
                toString(ErrorCode::DFS_SERVICE_UNAVAILABLE));
        }
        return ErrorCode::DFS_SERVICE_UNAVAILABLE;
    }

    auto* dfs_metric = GetDfsMetricPtr();
    const auto& desc = replica_descriptor.get_dfs_descriptor();
    if (provider_context &&
        (!dfs_storage_backend_->IsProviderReplica(replica_descriptor) ||
         provider_context->replica_id != replica_descriptor.id ||
         provider_context->logical_key != key ||
         (provider_context->layout_known &&
          provider_context->total_size != desc.object_size))) {
        LOG(ERROR) << "Invalid provider read context for key " << key;
        if (dfs_metric) {
            dfs_metric->RecordReadErrors(toString(ErrorCode::INVALID_PARAMS));
        }
        return ErrorCode::INVALID_PARAMS;
    }
    auto runtime = device::GetAcceleratorRegistry().RuntimeAccelerators();
    if (dfs_storage_backend_->UsesKvcs() &&
        std::any_of(slices.begin(), slices.end(),
                    [&runtime](const auto& slice) {
                        return runtime.FindDeviceForPointer(slice.ptr);
                    })) {
        if (provider_context && !provider_context->layout_known) {
            std::unique_ptr<ScopedObjectChecksumBuffer> staging;
            size_t actual_size = 0;
            const std::array<ObjectStorageGetRequest, 1> requests{
                {{key,
                  {},
                  provider_context->kvcs_index_token.has_value()
                      ? static_cast<size_t>(desc.object_size)
                      : 0,
                  [&](size_t size)
                      -> tl::expected<std::vector<Slice>, ErrorCode> {
                      auto trimmed = TrimSlicesToSize(slices, size);
                      if (!trimmed) return tl::unexpected(trimmed.error());
                      staging = std::make_unique<ScopedObjectChecksumBuffer>(
                          *pinned_buffer_pool_, size);
                      return std::vector<Slice>{{staging->data(), size}};
                  },
                  &actual_size}}};
            const std::array<const ProviderReadContext*, 1> contexts{
                provider_context};
            auto reads = ReadKvcsObjects(requests, contexts);
            if (reads.size() != 1) return ErrorCode::INTERNAL_ERROR;
            if (!reads.front()) return reads.front().error();
            auto trimmed = TrimSlicesToSize(slices, actual_size);
            if (!trimmed || !staging) return ErrorCode::INTERNAL_ERROR;
            size_t offset = 0;
            for (const auto& slice : *trimmed) {
                if (!runtime.CopyFromHost(slice.ptr, staging->data() + offset,
                                          slice.size))
                    return ErrorCode::TRANSFER_FAIL;
                offset += slice.size;
            }
            return ErrorCode::OK;
        }
        auto trimmed = TrimSlicesToSize(slices, desc.object_size);
        if (!trimmed) return trimmed.error();
        ScopedObjectChecksumBuffer staging(*pinned_buffer_pool_,
                                           desc.object_size);
        std::vector<Slice> host{
            {staging.data(), static_cast<size_t>(desc.object_size)}};
        const auto error =
            ReadDfsReplica(key, replica_descriptor, host, provider_context);
        if (error != ErrorCode::OK) return error;
        size_t offset = 0;
        for (const auto& slice : *trimmed) {
            if (!runtime.CopyFromHost(slice.ptr, staging.data() + offset,
                                      slice.size)) {
                return ErrorCode::TRANSFER_FAIL;
            }
            offset += slice.size;
        }
        return ErrorCode::OK;
    }
    if (provider_context != nullptr) {
        auto trimmed_slices =
            provider_context->layout_known
                ? TrimSlicesToSize(slices, desc.object_size)
                : tl::expected<std::vector<Slice>, ErrorCode>(slices);
        if (!trimmed_slices) return trimmed_slices.error();
        size_t actual_size = 0;
        const std::array<ObjectStorageGetRequest, 1> requests{
            ObjectStorageGetRequest{key,
                                    std::move(*trimmed_slices),
                                    static_cast<size_t>(desc.object_size),
                                    {},
                                    &actual_size}};
        ObjectStorageQueryResults contexts;
        contexts.emplace_back(MakeObjectStorageQueryContext(*provider_context));
        const auto read_start = std::chrono::steady_clock::now();
        auto results = dfs_storage_backend_->BatchGetProviderWithQueryContexts(
            requests, contexts);
        const std::array<const ProviderReadContext*, 1> tokens{
            provider_context};
        NotifyKvcsReadMisses(requests, tokens, results);
        const auto read_latency_us = elapsed_us_since(read_start);
        if (results.size() != 1) {
            if (dfs_metric) {
                dfs_metric->RecordReadErrors(
                    toString(ErrorCode::INTERNAL_ERROR));
            }
            return ErrorCode::INTERNAL_ERROR;
        }
        if (!results[0]) {
            if (dfs_metric) {
                dfs_metric->RecordReadErrors(toString(results[0].error()));
            }
            return results[0].error();
        }
        if (dfs_metric) {
            dfs_metric->ObserveRead(1, static_cast<int64_t>(actual_size),
                                    read_latency_us);
        }
        return ErrorCode::OK;
    }

    std::vector<DfsReadRequest> requests{
        DfsReadRequest{.key = key,
                       .descriptor = desc,
                       .slices = slices,
                       .source_replica_id = replica_descriptor.id}};
    const auto read_start = std::chrono::steady_clock::now();
    auto results = dfs_storage_backend_->BatchRead(requests);
    const auto read_latency_us = elapsed_us_since(read_start);
    if (results.size() != 1) {
        LOG(ERROR) << "DFS BatchRead response size mismatch for key " << key;
        if (dfs_metric) {
            dfs_metric->RecordReadErrors(toString(ErrorCode::INTERNAL_ERROR));
        }
        return ErrorCode::INTERNAL_ERROR;
    }
    if (!results[0]) {
        LOG(ERROR) << "DFS read failed, action=read, key=" << key
                   << ", offset=" << desc.offset
                   << ", size=" << desc.object_size
                   << ", latency_us=" << read_latency_us
                   << ", error=" << results[0].error();
        if (dfs_metric) {
            dfs_metric->RecordReadErrors(toString(results[0].error()));
        }
        return results[0].error();
    }
    if (dfs_metric) {
        dfs_metric->ObserveRead(1, static_cast<int64_t>(desc.object_size),
                                read_latency_us);
    }
    VLOG(1) << "DFS read finished, action=read, key=" << key
            << ", offset=" << desc.offset << ", size=" << desc.object_size
            << ", latency_us=" << read_latency_us;
    return ErrorCode::OK;
}

void Client::ReconcileMissingKvcsReplica(
    const std::string& key, const QueryResult& query_result,
    const Replica::Descriptor& replica_descriptor) {
    if (!dfs_storage_backend_ || !dfs_storage_backend_->UsesKvcs() ||
        !replica_descriptor.is_dfs_replica()) {
        return;
    }
    if (!query_result.resolved_tenant_id.has_value()) {
        LOG(WARNING) << "Cannot reconcile missing KVCS replica without "
                        "resolved tenant, key="
                     << key;
        return;
    }

    auto evicted = master_client_.EvictDiskReplicaIfCurrent(
        key, *query_result.resolved_tenant_id, ReplicaType::DFS,
        replica_descriptor.id);
    if (!evicted) {
        LOG(WARNING) << "Failed to reconcile missing KVCS replica, key=" << key
                     << ", replica_id=" << replica_descriptor.id
                     << ", error=" << toString(evicted.error());
    } else if (!*evicted) {
        VLOG(1) << "KVCS replica was replaced before miss reconciliation, key="
                << key << ", replica_id=" << replica_descriptor.id;
    }
}

std::vector<tl::expected<void, ErrorCode>> Client::BatchReadFileReplicaRanges(
    const std::vector<std::string>& keys,
    const std::vector<Replica::Descriptor>& replicas,
    const std::vector<Slice>& windows,
    const std::vector<uint64_t>& value_offsets) {
    std::vector<tl::expected<void, ErrorCode>> results(
        keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    if (keys.size() != replicas.size() || keys.size() != windows.size() ||
        keys.size() != value_offsets.size()) {
        LOG(ERROR) << "BatchReadFileReplicaRanges size mismatch";
        return results;
    }

    std::vector<DfsReadRequest> dfs_requests;
    std::vector<size_t> dfs_indexes;
    for (size_t i = 0; i < keys.size(); ++i) {
        if (windows[i].size >
            static_cast<size_t>(std::numeric_limits<int64_t>::max())) {
            continue;
        }
        if (replicas[i].is_disk_replica()) {
            if (!storage_backend_) {
                LOG(ERROR) << "Storage backend is not initialized";
                results[i] = tl::unexpected(ErrorCode::INTERNAL_ERROR);
                continue;
            }
            if (value_offsets[i] >
                static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
                continue;
            }
            std::vector<Slice> slices{windows[i]};
            auto loaded = storage_backend_->LoadObject(
                replicas[i].get_disk_descriptor().file_path, slices,
                static_cast<int64_t>(windows[i].size),
                static_cast<int64_t>(value_offsets[i]));
            results[i] = loaded ? tl::expected<void, ErrorCode>{}
                                : tl::unexpected(loaded.error());
            continue;
        }
        if (!replicas[i].is_dfs_replica()) {
            results[i] = tl::unexpected(ErrorCode::INVALID_REPLICA);
            continue;
        }
        if (!dfs_storage_backend_) {
            LOG(ERROR) << "DFS backend is not initialized";
            results[i] = tl::unexpected(ErrorCode::DFS_SERVICE_UNAVAILABLE);
            if (auto* dfs_metric = GetDfsMetricPtr()) {
                dfs_metric->RecordReadErrors(
                    toString(ErrorCode::DFS_SERVICE_UNAVAILABLE));
            }
            continue;
        }
        dfs_requests.push_back(DfsReadRequest{keys[i],
                                              replicas[i].get_dfs_descriptor(),
                                              {windows[i]},
                                              value_offsets[i],
                                              true,
                                              replicas[i].id});
        dfs_indexes.push_back(i);
        results[i] = {};
    }

    if (dfs_requests.empty()) return results;

    // Same counters as Get/BatchGet. Bytes are the window that was read,
    // not the full object: a layer transfers only that window.
    auto* dfs_metric = GetDfsMetricPtr();
    const auto dfs_read_start = std::chrono::steady_clock::now();
    auto dfs_results = dfs_storage_backend_->BatchRead(dfs_requests);
    const auto dfs_read_latency_us = elapsed_us_since(dfs_read_start);
    if (dfs_results.size() != dfs_requests.size()) {
        LOG(ERROR) << "DFS BatchRead response size mismatch: expected "
                   << dfs_requests.size() << ", got " << dfs_results.size();
        for (size_t index : dfs_indexes) {
            results[index] = tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
        if (dfs_metric) {
            dfs_metric->RecordReadErrors(
                toString(ErrorCode::INTERNAL_ERROR),
                static_cast<int64_t>(dfs_indexes.size()));
        }
        return results;
    }

    int64_t dfs_success_keys = 0;
    int64_t dfs_success_bytes = 0;
    for (size_t j = 0; j < dfs_results.size(); ++j) {
        const size_t index = dfs_indexes[j];
        if (!dfs_results[j]) {
            LOG(ERROR) << "DFS range read failed, action=range_read, key="
                       << keys[index] << ", error=" << dfs_results[j].error();
            results[index] = tl::unexpected(dfs_results[j].error());
            if (dfs_metric) {
                dfs_metric->RecordReadErrors(toString(dfs_results[j].error()));
            }
            continue;
        }
        ++dfs_success_keys;
        dfs_success_bytes += static_cast<int64_t>(windows[index].size);
    }
    if (dfs_metric && dfs_success_keys > 0) {
        dfs_metric->ObserveRead(dfs_success_keys, dfs_success_bytes,
                                dfs_read_latency_us);
    }
    return results;
}

std::vector<tl::expected<void, ErrorCode>> Client::ReadSharedKvReplicas(
    const std::vector<SharedKvIORequest>& requests) {
    if (!shared_kv_backend_) {
        return std::vector<tl::expected<void, ErrorCode>>(
            requests.size(), tl::unexpected(ErrorCode::NOT_SUPPORTED));
    }

    std::vector<tl::expected<void, ErrorCode>> results(
        requests.size(), tl::unexpected(ErrorCode::NOT_SUPPORTED));
    std::vector<std::vector<Slice>> output_slices(requests.size());
    std::vector<SharedKvIORequest> reads;
    std::vector<size_t> indices;

    for (size_t i = 0; i < requests.size(); ++i) {
        const auto& request = requests[i];
        if (!request.slice_lists) {
            results[i] = tl::unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }

        auto range = GetContiguousSliceRange(*request.slice_lists);
        if (!range) {
            continue;
        }

        if (range->size < request.descriptor.object_size) {
            results[i] = tl::unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }

        output_slices[i].push_back(
            {range->ptr, request.descriptor.object_size});
        reads.push_back({request.key, request.descriptor, &output_slices[i]});
        indices.push_back(i);
    }

    auto read_results = shared_kv_backend_->BatchRead(reads);
    for (size_t i = 0; i < reads.size(); ++i) {
        results[indices[i]] = read_results[i];
        if (!read_results[i] &&
            read_results[i].error() == ErrorCode::OBJECT_NOT_FOUND) {
            auto ignored = master_client_.InvalidateSharedKv(
                reads[i].key, reads[i].descriptor.allocation_id);
            (void)ignored;
        }
    }
    return results;
}

ErrorCode Client::TransferReadRange(
    const Replica::Descriptor& replica_descriptor, std::vector<Slice>& slices,
    uint64_t src_offset) {
    return TransferReadInternal(replica_descriptor, slices, src_offset);
}

void Client::PollAndDispatchTasks() {
    if (task_running_.load()) {
        auto fetch_result = FetchTasks(kTaskBatchSize);
        if (fetch_result.has_value()) {
            const auto& tasks = fetch_result.value();
            if (!tasks.empty()) {
                LOG(INFO) << "action=task_poll_success"
                          << ", task_count=" << tasks.size();
                for (const auto& task_assignment : tasks) {
                    SubmitTask(task_assignment);
                }
            }
        } else {
            ErrorCode error = fetch_result.error();
            // Only log if it's not an RPC failure (which is expected
            // during connection failures)
            if (error != ErrorCode::RPC_FAIL) {
                LOG(WARNING)
                    << "action=task_poll_failed" << ", error_code=" << error;
            }
        }
    }
}

void Client::TaskPollThreadMain() {
    const auto poll_interval = std::chrono::milliseconds(1000);

    while (task_poll_running_.load()) {
        PollAndDispatchTasks();
        std::this_thread::sleep_for(poll_interval);
    }
}

void Client::SubmitTask(const TaskAssignment& assignment) {
    if (!task_running_.load()) {
        LOG(WARNING) << "action=task_rejected" << ", task_id=" << assignment.id
                     << ", reason=executor_stopped";
        return;
    }

    // Construct ClientTask from TaskAssignment
    ClientTask client_task;
    client_task.assignment = assignment;
    client_task.retry_count = 0;

    task_thread_pool_.enqueue(
        [this, client_task]() { ExecuteTask(client_task); });
}

void Client::ExecuteTask(const ClientTask& client_task) {
    const auto& assignment = client_task.assignment;
    ErrorCode result = ErrorCode::OK;
    bool target_allocation_failed = false;

    try {
        switch (assignment.type) {
            case TaskType::REPLICA_COPY: {
                ReplicaCopyPayload payload;
                struct_json::from_json(payload, assignment.payload);
                const UUID dynamic_lease_id{
                    payload.dynamic_replication_lease_id_high,
                    payload.dynamic_replication_lease_id_low};
                auto copy_result = Copy(
                    payload.key, payload.tenant_id, payload.source,
                    payload.targets, dynamic_lease_id,
                    payload.dynamic_replication_version_epoch, &assignment.id);
                if (copy_result.has_value()) {
                    result = ErrorCode::OK;
                } else {
                    result = copy_result.error();
                }
                break;
            }
            case TaskType::REPLICA_MOVE: {
                ReplicaMovePayload payload;
                struct_json::from_json(payload, assignment.payload);
                auto move_result =
                    Move(payload.key, payload.tenant_id, payload.source,
                         payload.target, &assignment.id,
                         assignment.retry_capacity_on_master.value_or(false)
                             ? &target_allocation_failed
                             : nullptr);
                if (move_result.has_value()) {
                    result = ErrorCode::OK;
                } else {
                    result = move_result.error();
                }
                break;
            }
            default:
                LOG(ERROR) << "action=task_execution_failed"
                           << ", task_id=" << assignment.id
                           << ", error=unknown_task_type"
                           << ", task_type=" << assignment.type;
                result = ErrorCode::INVALID_PARAMS;
                break;
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "action=task_execution_failed"
                   << ", task_id=" << assignment.id << ", error=exception"
                   << ", exception=" << e.what();
        result = ErrorCode::INTERNAL_ERROR;
    }

    auto report_completion = [&](const TaskCompleteRequest& request) {
        for (;;) {
            auto completion = master_client_.MarkTaskToComplete(request);
            if (completion) {
                return;
            }
            LOG(WARNING) << "action=task_complete_failed"
                         << ", task_id=" << assignment.id
                         << ", error_code=" << completion.error();
            if (!task_running_.load() ||
                (completion.error() != ErrorCode::RPC_FAIL &&
                 completion.error() != ErrorCode::RPC_TIMEOUT &&
                 completion.error() !=
                     ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS)) {
                return;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(250));
        }
    };

    if (result == ErrorCode::OK || result == ErrorCode::TASK_CANCELED) {
        TaskCompleteRequest complete_request;
        complete_request.id = assignment.id;
        complete_request.status = result == ErrorCode::OK
                                      ? TaskStatus::SUCCESS
                                      : TaskStatus::CANCELED;
        complete_request.message = result == ErrorCode::OK
                                       ? "Task completed successfully"
                                       : "Task canceled";
        report_completion(complete_request);
    } else {
        uint32_t current_retry_count = client_task.retry_count;
        // Only retry on allocation failures (NO_AVAILABLE_HANDLE)
        // Other errors (e.g., OBJECT_NOT_FOUND, REPLICA_NOT_FOUND) should
        // not be retried
        bool should_retry =
            !target_allocation_failed &&
            (result == ErrorCode::NO_AVAILABLE_HANDLE) &&
            (current_retry_count < assignment.max_retry_attempts);

        if (should_retry) {
            ClientTask retry_task = client_task;
            retry_task.increment_retry();

            const auto retry_delay =
                std::chrono::milliseconds(50 * (current_retry_count + 1));
            std::this_thread::sleep_for(retry_delay);

            LOG(WARNING) << "action=task_execution_failed_retry"
                         << ", task_id=" << assignment.id
                         << ", error_code=" << result
                         << ", retry_count=" << current_retry_count
                         << ", max_retry_count="
                         << assignment.max_retry_attempts << ", will_retry=true"
                         << ", retry_delay=" << retry_delay.count() << "ms";

            task_thread_pool_.enqueue(
                [this, retry_task]() { ExecuteTask(retry_task); });
        } else {
            LOG(ERROR) << "action=task_execution_failed"
                       << ", task_id=" << assignment.id
                       << ", error_code=" << result
                       << ", retry_count=" << current_retry_count
                       << ", max_retry_count=" << assignment.max_retry_attempts;
            TaskCompleteRequest complete_request;
            complete_request.id = assignment.id;
            complete_request.status = TaskStatus::FAILED;
            complete_request.message = toString(result);
            if (target_allocation_failed) {
                complete_request.target_allocation_failed = true;
            } else {
                complete_request.message +=
                    " (max retries reached: " +
                    std::to_string(assignment.max_retry_attempts) + ")";
            }
            report_completion(complete_request);
        }
    }
}

void Client::StorageHeartbeatThreadMain() {
    // How many failed pings before reconnecting via the HA coordinator
    const int max_ping_fail_count = 3;
    // How long to wait for next ping after success
    const int success_ping_interval_ms = 1000;
    // How long to wait for next ping after failure
    const int fail_ping_interval_ms = 1000;
    // Increment after a ping failure, reset after a ping success
    int ping_fail_count = 0;

    auto remount_segment = [this]() {
        // This lock must be held until the remount rpc is finished,
        // otherwise there will be corner cases, e.g., a segment is
        // unmounted successfully first, and then remounted again in
        // this thread.
        std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
        std::vector<Segment> segments;
        for (auto it : mounted_segments_) {
            auto& segment = it.second;
            segments.emplace_back(segment);
        }
        auto remount_result = master_client_.ReMountSegment(segments);
        if (!remount_result) {
            ErrorCode err = remount_result.error();
            LOG(ERROR) << "Failed to remount segments: " << err;
        }
        // Re-publish Transfer Engine segment descriptors to the HTTP
        // metadata server.  When Master (which hosts the HTTP metadata
        // server in the same process) is killed and restarted, all
        // in-memory KV entries are lost.  ReMountSegment above only
        // restores Master-side allocation state; it does NOT write back
        // the transport-level segment descriptors.  Without this, remote
        // peers get HTTP 404 when querying our segment descriptor and
        // data transfers fail.
        auto metadata = transfer_engine_->getMetadata();
        if (metadata) {
            int rc = metadata->updateLocalSegmentDesc();
            if (rc != 0) {
                LOG(ERROR) << "Failed to re-publish segment descriptor "
                           << "to metadata server, rc=" << rc
                           << ", will retry in next heartbeat cycle";
                segment_desc_publish_pending_.store(true);
            } else {
                segment_desc_publish_pending_.store(false);
            }
            // Also re-publish RPC meta entry (mooncake/rpc_meta/<hostname>).
            // Remote peers need this to locate our RDMA RPC port for
            // handshake.  Like segment descriptors, this entry is lost
            // when the HTTP metadata server is cleared on Master restart.
            rc = metadata->rePublishRpcMetaEntry(local_hostname_);
            if (rc != 0) {
                LOG(ERROR) << "Failed to re-publish RPC meta entry "
                           << "to metadata server, rc=" << rc
                           << ", will retry in next heartbeat cycle";
                rpc_meta_publish_pending_.store(true);
            } else {
                rpc_meta_publish_pending_.store(false);
            }
        }
        // Note: LOCAL_DISK segment remount is NOT done here.
        // It is handled by FileStorage::Heartbeat() when it detects
        // SEGMENT_NOT_FOUND, which also triggers ScanMeta to
        // re-register offloaded object metadata.
    };
    // Remounts and metadata retries share one slot.
    std::future<void> remount_segment_future;
    std::atomic<bool> gather_refresh_done{true};
    std::thread gather_refresh_thread;

    auto retry_metadata = [this]() {
        auto metadata = transfer_engine_->getMetadata();
        if (!metadata) return;

        if (segment_desc_publish_pending_.load()) {
            int rc = metadata->updateLocalSegmentDesc();
            if (rc != 0) {
                LOG(ERROR) << "Retry: failed to re-publish segment "
                           << "descriptor to metadata server, rc=" << rc;
            } else {
                LOG(INFO) << "Retry: successfully re-published segment "
                          << "descriptor to metadata server";
                segment_desc_publish_pending_.store(false);
            }
        }
        if (rpc_meta_publish_pending_.load()) {
            int rc = metadata->rePublishRpcMetaEntry(local_hostname_);
            if (rc != 0) {
                LOG(ERROR) << "Retry: failed to re-publish RPC "
                           << "meta entry to metadata server, rc=" << rc;
            } else {
                LOG(INFO) << "Retry: successfully re-published "
                          << "RPC meta entry to metadata server";
                rpc_meta_publish_pending_.store(false);
            }
        }
    };

    while (storage_heartbeat_running_.load()) {
        // Join the remount segment thread if it is ready
        if (remount_segment_future.valid() &&
            remount_segment_future.wait_for(std::chrono::seconds(0)) ==
                std::future_status::ready) {
            remount_segment_future = std::future<void>();
        }
        auto ping_result = metrics_
                               ? metrics_->master_heartbeat_metric.ObservePing(
                                     [this] { return master_client_.Ping(); })
                               : master_client_.Ping();
        if (ping_result) {
            // Skip refreshes while a publication is still in flight.
            if (gather_refresh_done.load()) {
                if (gather_refresh_thread.joinable()) {
                    gather_refresh_thread.join();
                }
                std::string endpoint;
                {
                    std::lock_guard<std::mutex> lock(gather_endpoint_mutex_);
                    endpoint = gather_endpoint_;
                }
                if (!endpoint.empty()) {
                    gather_refresh_done.store(false);
                    gather_refresh_thread =
                        std::thread([this, endpoint = std::move(endpoint),
                                     &gather_refresh_done] {
                            try {
                                (void)master_client_.PublishGatherEndpoint(
                                    GetSegmentEndpoint(), endpoint);
                            } catch (const std::exception& e) {
                                LOG(WARNING)
                                    << "Failed to refresh gather endpoint: "
                                    << e.what();
                            }
                            gather_refresh_done.store(true);
                        });
                }
            }
            // Reset ping failure count
            ping_fail_count = 0;
            last_ping_success_.store(true);
            auto& ping_response = ping_result.value();
            ScheduleKvcsPrefixRegistration(
                ping_response.kvcs_index_epoch.value_or(UUID{}));
            ScheduleKvcsProbeRegistration(
                ping_response.kvcs_index_epoch.has_value()
                    ? ping_response.kvcs_index_epoch.value()
                    : UUID{});
            if (ping_response.client_status == ClientStatus::NEED_REMOUNT &&
                !remount_segment_future.valid()) {
                // Ensure at most one remount segment thread is running
                remount_segment_future =
                    std::async(std::launch::async, remount_segment);
            } else if ((segment_desc_publish_pending_.load() ||
                        rpc_meta_publish_pending_.load()) &&
                       !remount_segment_future.valid()) {
                // Serialize retries with remount so an older attempt cannot
                // clear the pending status of a newer publication.
                remount_segment_future =
                    std::async(std::launch::async, retry_metadata);
            }

            std::this_thread::sleep_for(
                std::chrono::milliseconds(success_ping_interval_ms));
            continue;
        }

        ping_fail_count++;
        last_ping_success_.store(false);
        if (ping_fail_count < max_ping_fail_count) {
            LOG(ERROR) << "Failed to ping master";
            std::this_thread::sleep_for(
                std::chrono::milliseconds(fail_ping_interval_ms));
            continue;
        }

        // Exceeded ping failure threshold. Reconnect based on mode.
        if (leader_coordinator_) {
            LOG(ERROR)
                << "Failed to ping master for " << ping_fail_count
                << " times; fetching latest master view and reconnecting";
            auto current_view = leader_coordinator_->ReadCurrentView();
            if (!current_view) {
                LOG(ERROR) << "Failed to get new master view: "
                           << toString(current_view.error());
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(fail_ping_interval_ms));
                continue;
            }
            if (!current_view.value().has_value()) {
                LOG(WARNING) << "No active master view is published yet";
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(fail_ping_interval_ms));
                continue;
            }

            const auto& next_view = current_view.value().value();
            auto err = SwitchLeader(next_view);
            if (err != ErrorCode::OK) {
                LOG(ERROR) << "Failed to connect to master "
                           << next_view.leader_address << ": " << toString(err);
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(fail_ping_interval_ms));
                continue;
            }

            LOG(INFO) << "Reconnected to master " << next_view.leader_address;
            ping_fail_count = 0;
        } else {
            const std::string current_master_address = direct_master_address_;
            LOG(ERROR) << "Failed to ping master for " << ping_fail_count
                       << " times (non-HA); reconnecting to "
                       << current_master_address;
            auto err = ConnectMasterEndpoint(current_master_address);
            if (err != ErrorCode::OK) {
                LOG(ERROR) << "Reconnect failed to " << current_master_address
                           << ": " << toString(err);
                std::this_thread::sleep_for(
                    std::chrono::milliseconds(fail_ping_interval_ms));
                continue;
            }
            LOG(INFO) << "Reconnected to master " << current_master_address;
            last_ping_success_.store(true);
            ping_fail_count = 0;
        }
    }
    if (gather_refresh_thread.joinable()) {
        gather_refresh_thread.join();
    }
    // Finish remounts and metadata retries before destroying the client.
    if (remount_segment_future.valid()) {
        remount_segment_future.wait();
    }
}

ErrorCode Client::FindFirstCompleteReplica(
    const std::vector<Replica::Descriptor>& replica_list,
    Replica::Descriptor& replica) const {
    // Find the first complete replica
    for (size_t i = 0; i < replica_list.size(); ++i) {
        if (replica_list[i].status == ReplicaStatus::COMPLETE) {
            replica = replica_list[i];
            return ErrorCode::OK;
        }
    }

    // No complete replica found
    return ErrorCode::INVALID_REPLICA;
}

tl::expected<Replica::Descriptor, ErrorCode> Client::GetPreferredReplica(
    const std::vector<Replica::Descriptor>& replica_list) {
    if (replica_list.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (mounted_segments_.empty() || replica_list.size() == 1) {
        return replica_list[0];
    }

    std::unordered_set<std::string> local_endpoints;
    {
        std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
        for (const auto& [segment_id, segment] : mounted_segments_) {
            local_endpoints.insert(segment.te_endpoint);
        }
    }

    // Prefer local MEMORY replicas first
    for (const auto& rep : replica_list) {
        if (rep.is_memory_replica()) {
            const auto& mem_desc = rep.get_memory_descriptor();
            const std::string& endpoint =
                mem_desc.buffer_descriptor.transport_endpoint_;
            if (local_endpoints.count(endpoint)) {
                return rep;
            }
        }
    }

    // Then prefer local NOF_SSD replicas
    for (const auto& rep : replica_list) {
        if (rep.is_nof_replica()) {
            const auto& nof_desc = rep.get_nof_descriptor();
            const std::string& endpoint =
                nof_desc.buffer_descriptor.transport_endpoint_;
            if (local_endpoints.count(endpoint)) {
                return rep;
            }
        }
    }

    return replica_list[0];
}

ErrorCode Client::InitLocalHotCache() {
    hot_cache_handler_.reset();
    UnregisterLocalHotCacheMemory();
    hot_cache_.reset();
    admission_sketch_.reset();

    if (object_checksum_enabled_) {
        return ErrorCode::OK;
    }

    const auto config = LocalHotCacheConfig::FromEnvironment();
    if (config.total_size_bytes == 0) {
        return ErrorCode::OK;
    }

    size_t thread_num = 2;

    // Enable hot cache
    {
        hot_cache_ = std::make_shared<LocalHotCache>(
            config.total_size_bytes, config.block_size_bytes, config.use_shm);
        // Check if cache initialization was successful
        if (hot_cache_->GetCacheSize() == 0) {
            LOG(ERROR)
                << "Local hot cache creation failed: no blocks allocated. "
                << "total_cache=" << config.total_size_bytes;
            hot_cache_.reset();
            hot_cache_handler_.reset();
            admission_sketch_.reset();
            return ErrorCode::INVALID_PARAMS;
        }

        // For shm-backed (HugeTLB) hot caches, ShmHelper::allocate rounds the
        // mapping up to hugepage granularity while GetTotalSize() reports the
        // logical size, so registering the logical size could end an MR inside
        // the last huge page (madvise MADV_DONTFORK then fails with EINVAL).
        // Register the full segment instead, same rule as
        // RealClient::register_buffer_internal.
        size_t hot_cache_reg_size = hot_cache_->GetTotalSize();
        if (auto shm_seg = hot_cache_->GetShmSegment()) {
            hot_cache_reg_size = shm_seg->size;
        }
        int rc = transfer_engine_->registerLocalMemory(
            hot_cache_->GetBaseAddress(), hot_cache_reg_size, kWildcardLocation,
            true, true);
        if (rc != 0) {
            LOG(ERROR)
                << "Failed to register local hot cache memory with transfer "
                   "engine, base="
                << hot_cache_->GetBaseAddress()
                << ", size=" << hot_cache_->GetTotalSize() << ", ret=" << rc;
            hot_cache_.reset();
            hot_cache_handler_.reset();
            admission_sketch_.reset();
            hot_cache_memory_registered_ = false;
            return ErrorCode::INVALID_PARAMS;
        }
        hot_cache_memory_registered_ = true;

        LOG(INFO) << "Local hot cache enabled with cache size="
                  << config.total_size_bytes
                  << ", block size=" << config.block_size_bytes
                  << ", block amount=" << hot_cache_->GetCacheSize()
                  << ", shm=" << (config.use_shm ? "on" : "off")
                  << ", transfer engine registered=on";
        // Create async handler with 2 worker threads
        hot_cache_handler_ =
            std::make_unique<LocalHotCacheHandler>(hot_cache_, thread_num);
        admission_sketch_ = std::make_unique<CountMinSketch>();
        admission_threshold_ = config.admission_threshold;
    }
    return ErrorCode::OK;
}

void Client::UnregisterLocalHotCacheMemory() {
    if (!(hot_cache_ && hot_cache_memory_registered_)) {
        return;
    }
    if (!transfer_engine_) {
        hot_cache_memory_registered_ = false;
        return;
    }

    int rc = transfer_engine_->unregisterLocalMemory(
        hot_cache_->GetBaseAddress(), true);
    if (rc != 0 && rc != ERR_ADDRESS_NOT_REGISTERED) {
        LOG(ERROR)
            << "Failed to unregister local hot cache memory from transfer "
               "engine, base="
            << hot_cache_->GetBaseAddress()
            << ", size=" << hot_cache_->GetTotalSize() << ", ret=" << rc;
    }
    hot_cache_memory_registered_ = false;
}

void Client::ProcessSlicesAsync(const std::string& key,
                                const std::vector<Slice>& slices,
                                const Replica::Descriptor& replica,
                                HotCachePutToken token) {
    if (!token.cache_epoch || !hot_cache_ || !replica.is_memory_replica()) {
        return;
    }

    // Skip local data unless hot cache is in shm mode (shared with dummy
    // clients who need local data cached for zero-copy access).
    if (!hot_cache_->IsShm() && IsReplicaOnLocalMemory(replica)) {
        return;
    }

    // The writeback copies out of the read destination with a host memcpy
    // (LocalHotCacheHandler::SubmitPutTask), so a slice that landed in device
    // memory (e.g. batch_get_into into CUDA buffers) would fault the reader.
    // Device-resident results are not cached through this path.
    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    size_t device_dest_slices = 0;
    // Identify TE transfer slices (non-local) and submit async put tasks
    for (size_t i = 0; i < slices.size(); ++i) {
        if (runtime_accelerator.FindDeviceForPointer(slices[i].ptr) !=
            nullptr) {
            ++device_dest_slices;
            continue;
        }
        if (!hot_cache_handler_->SubmitPutTask(key, slices[i], token)) {
            LOG(ERROR) << "Failed to submit hot cache put task for key=" << key
                       << " slice_idx=" << i;
            return;
        }
    }
    if (device_dest_slices > 0) {
        LOG(INFO) << "Skipped hot-cache writeback for " << device_dest_slices
                  << " device-resident slice(s), key=" << key;
    }
}

bool Client::IsReplicaOnLocalMemory(const Replica::Descriptor& replica) {
    if (!replica.is_memory_replica()) {
        return false;
    }
    const auto replica_transfer_endpoint =
        replica.get_memory_descriptor().buffer_descriptor.transport_endpoint_;
    // Fast paths first: lock-free comparisons against this client's own
    // endpoint/hostname.
    if (metadata_connstring_ == P2PHANDSHAKE) {
        if (replica_transfer_endpoint == GetTransportEndpoint()) {
            return true;
        }
    } else if (local_hostname_ == replica_transfer_endpoint) {
        return true;
    }
    // Fallback: the replica's endpoint may address one of this client's
    // mounted segments by segment name or TE endpoint (e.g. when the writer
    // published the segment under a name different from local_hostname_).
    std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
    for (const auto& [segment_id, segment] : mounted_segments_) {
        if (replica_transfer_endpoint == segment.name ||
            replica_transfer_endpoint == segment.te_endpoint) {
            return true;
        }
    }
    return false;
}

std::optional<store::GatherReadOperation> Client::SubmitGatherRead(
    const std::string& endpoint,
    const std::vector<store::GatherReadRange>& ranges, void* destination,
    size_t capacity) {
    if (!SupportsGatherRead() || endpoint.empty()) return std::nullopt;
    std::shared_ptr<GatherPeer> peer_ptr;
    {
        std::lock_guard lock(gather_clients_mutex_);
        auto& slot = gather_clients_[endpoint];
        if (!slot) slot = std::make_shared<GatherPeer>();
        peer_ptr = slot;
    }
    auto& peer = *peer_ptr;
    std::lock_guard lock(peer.mutex);
    const auto now = std::chrono::steady_clock::now();
    if (now >= peer.refresh_at) {
        auto discovered = master_client_.ResolveGatherEndpoint(endpoint);
        const std::string resolved = discovered ? *discovered : "";
        if (resolved != peer.endpoint) peer.clients.clear();
        peer.endpoint = resolved;
        peer.refresh_at = now + std::chrono::seconds(resolved.empty() ? 5 : 30);
    }
    if (peer.endpoint.empty()) return std::nullopt;
    auto& clients = peer.clients;
    std::erase_if(clients,
                  [](const auto& client) { return client->retired(); });
    auto it =
        std::find_if(clients.begin(), clients.end(),
                     [](const auto& client) { return client->available(); });
    if (it == clients.end()) {
        if (clients.size() >= 64) return std::nullopt;
        try {
            clients.push_back(std::make_unique<store::GatherReadClient>(
                transfer_engine_, peer.endpoint, std::chrono::seconds(60),
                endpoint));
        } catch (const std::exception& e) {
            peer.refresh_at = now + std::chrono::seconds(5);
            peer.endpoint.clear();
            clients.clear();
            LOG(WARNING) << "Store gather connection unavailable: " << e.what();
            return std::nullopt;
        }
        it = std::prev(clients.end());
    }
    // The synchronous get_into_ranges caller owns the destination and its
    // registration until all operations (including recovery fences) finish.
    return (*it)->submitGatherRead(ranges, destination, capacity,
                                   transfer_engine_);
}

}  // namespace mooncake
