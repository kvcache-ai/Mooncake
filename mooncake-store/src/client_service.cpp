#include "client_service.h"
#include <stdexcept>
#include <cstdint>

#include <boost/algorithm/string.hpp>
#include <glog/logging.h>

#include "ascii_string.h"
#include "allocator.h"
#include "segment/status.h"
#include "nof/nof_runtime.h"

#include <csignal>
#include <algorithm>
#include <cassert>
#include <cctype>
#include <charconv>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <future>
#include <iomanip>
#include <limits>
#if defined(__linux__)
#include <numa.h>
#endif
#include <optional>
#include <ranges>
#include <span>
#include <stdexcept>
#include <string_view>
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
#include "client_master_address.h"
#include "ha/leadership/leader_coordinator_factory.h"
#include "types.h"
#include "client_buffer.h"
#include "common/network.h"
#include "common/prefix_matcher.h"
#include "config/client_host_identity_config.h"
#include "config/client_object_checksum_config.h"
#include "remote_buffer_grouping.h"
#include "replica_selection.h"
#include "rpc_types.h"
#include "local_hot_cache.h"
#include "config/client_auto_discovery_config.h"
#include "config/egm_store_pool_config.h"
#include "device/accelerator_registry.h"
#ifdef USE_INTRA_NVLINK
#include "gpu_vendor/intra_nvlink.h"
#endif
#include "crc_checksum.h"
#include "error.h"
#include "config/client_numa_config.h"
#include "config/shared_nvme_kv_config.h"
#include "shared_nvme_kv_backend.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "piece_put_validation.h"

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

std::vector<RemoteBufferRange> QueryRemoteBufferRanges(
    TransferEngine* transfer_engine, const std::string& endpoint) {
    if (!transfer_engine) {
        return {};
    }
    const SegmentHandle handle = transfer_engine->openSegment(endpoint);
    if (handle == static_cast<SegmentHandle>(ERR_INVALID_ARGUMENT)) {
        return {};
    }
    std::vector<SegmentBufferInfo> buffers;
    if (transfer_engine->getSegmentBuffers(handle, buffers) != 0) {
        return {};
    }
    return BuildDisjointRemoteBufferRanges(buffers);
}

// Partition a per-endpoint transfer group by remote registered buffer range
// when a single Ascend endpoint hosts multiple disjoint buffers (e.g. a
// multi-device standalone segment holder). Non-Ascend protocols, local-memcpy
// targets, and single-buffer peers stay on the zero-copy fast path.
template <typename Group, typename SubmitFn>
void ForEachRemoteBufferSubGroup(TransferEngine* transfer_engine,
                                 const TransferSubmitter* transfer_submitter,
                                 std::string_view protocol,
                                 const std::string& endpoint, Group& group,
                                 SubmitFn&& submit_group) {
    const size_t n = group.replicas.size();
    if (n <= 1 || !ShouldPartitionRemoteBuffers(protocol) ||
        (transfer_submitter &&
         transfer_submitter->canUseLocalMemcpy(endpoint))) {
        submit_group(group);
        return;
    }
    const auto ranges = QueryRemoteBufferRanges(transfer_engine, endpoint);
    if (ranges.empty()) {
        submit_group(group);
        return;
    }
    const size_t bucket_count = ranges.size() + 1;
    std::vector<size_t> bucket_ids(n);
    std::vector<size_t> counts(bucket_count, 0);
    size_t non_empty_buckets = 0;
    for (size_t i = 0; i < n; ++i) {
        const auto& bd =
            group.replicas[i].get_memory_descriptor().buffer_descriptor;
        const size_t b =
            FindRemoteBufferBucket(ranges, bd.buffer_address_, bd.size_);
        bucket_ids[i] = b;
        if (counts[b]++ == 0) {
            ++non_empty_buckets;
        }
    }
    if (non_empty_buckets <= 1) {
        submit_group(group);
        return;
    }
    std::vector<Group> sub_groups(bucket_count);
    for (size_t b = 0; b < bucket_count; ++b) {
        if (counts[b] > 0) {
            sub_groups[b].reserve(counts[b]);
        }
    }
    for (size_t i = 0; i < n; ++i) {
        sub_groups[bucket_ids[i]].appendFrom(group, i);
    }
    for (size_t b = 0; b < bucket_count; ++b) {
        if (counts[b] > 0) {
            submit_group(sub_groups[b]);
        }
    }
}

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

struct ScatterEntryState {
    size_t expected_fragments{0};
    size_t completed_ok_fragments{0};
    std::optional<ErrorCode> error;
};

void MarkScatterOperationFailure(
    std::vector<tl::expected<int64_t, ErrorCode>>& results,
    const std::vector<ScatterEntryState>& entry_states, const Status& status) {
    const auto error = ScatterFragmentError(status);
    for (size_t i = 0; i < results.size(); ++i) {
        const auto& state = entry_states[i];
        if (results[i].has_value() && !state.error.has_value() &&
            state.completed_ok_fragments < state.expected_fragments) {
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

    // `entry_state` is shared by every fragment of one entry, tracking how
    // many fragments succeeded and keeping the first failure. Callbacks run on
    // the waiting thread, so no locking is needed.
    void Add(TransferRequest::OpCode opcode, const std::string& remote_segment,
             uint64_t remote_base, size_t remote_size, const Slice& slice,
             uint64_t remote_offset, ScatterEntryState* entry_state) {
        const size_t index = remote_offsets_.size();
        remote_offsets_.push_back(static_cast<size_t>(remote_offset));
        lengths_.push_back(slice.size);
        ++entry_state->expected_fragments;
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
                [entry_state](size_t, const Status& status) {
                    if (status.ok()) {
                        ++entry_state->completed_ok_fragments;
                    } else if (!entry_state->error.has_value()) {
                        entry_state->error = ScatterFragmentError(status);
                    }
                },
        });
    }

    void Add(TransferRequest::OpCode opcode,
             const AllocatedBuffer::Descriptor& handle, const Slice& slice,
             uint64_t remote_offset, ScatterEntryState* entry_state) {
        Add(opcode, handle.transport_endpoint_, handle.buffer_address_,
            static_cast<size_t>(handle.size_), slice, remote_offset,
            entry_state);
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
    const std::vector<ScatterEntryState>& entry_states,
    const char* submit_fail_msg, const char* wait_fail_prefix,
    const char* entry_fail_prefix,
    TransferIntent intent = TransferIntent::kUnspecified) {
    if (builder.empty()) {
        return;
    }
    auto operation = client.SubmitScatterNative(builder.ranges(), intent);
    if (!operation) {
        LOG(ERROR) << submit_fail_msg;
        for (size_t i = 0; i < results.size(); ++i) {
            if (results[i] && entry_states[i].expected_fragments)
                results[i] = tl::unexpected(ErrorCode::TRANSFER_FAIL);
        }
        return;
    }
    const auto status = operation->wait();
    if (!status.ok()) {
        LOG(ERROR) << wait_fail_prefix << status.ToString();
        MarkScatterOperationFailure(results, entry_states, status);
    }
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i].has_value() || !entry_states[i].error.has_value()) {
            continue;
        }
        LOG(ERROR) << entry_fail_prefix << ", entry=" << i << ", error="
                   << static_cast<int>(entry_states[i].error.value());
        results[i] = tl::unexpected(entry_states[i].error.value());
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

struct Client::StorageHeartbeatState {
    int ping_fail_count{0};
    // Remounts and metadata retries share one slot.
    std::future<void> remount_segment_future;
    std::atomic<bool> gather_refresh_done{true};
    std::thread gather_refresh_thread;

    void Drain() {
        if (gather_refresh_thread.joinable()) {
            gather_refresh_thread.join();
        }
        // Finish remounts and metadata retries before destroying the client.
        if (remount_segment_future.valid()) {
            remount_segment_future.wait();
        }
    }
};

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

void Client::StopStoreWorkers() {
    std::lock_guard<std::mutex> lock(stop_workers_mutex_);
    if (store_workers_stopped_) return;
    store_workers_stopped_ = true;
    control_plane_scheduler_.Stop();
    storage_heartbeat_timer_.reset();
    task_poll_timer_.reset();
    if (storage_heartbeat_state_) {
        storage_heartbeat_state_->Drain();
        storage_heartbeat_state_.reset();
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
    task_thread_pool_.stop();
    write_thread_pool_.stop();
    hot_cache_handler_.reset();
}

Client::~Client() {
    StopStoreWorkers();

    // Unmount callbacks must finish before the service and sources are drained.
    gather_service_.reset();
    decltype(gather_clients_) pools;
    {
        std::lock_guard lock(gather_clients_mutex_);
        pools.swap(gather_clients_);
    }
    for (auto& [_, pool] : pools) {
        std::lock_guard lock(pool->mutex);
        pool->stopping = true;
        pool->cv.notify_all();
    }
    gather_prewarm_.reset();
    pools.clear();
    gather_staging_.reset();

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
    std::unordered_set<UUID, boost::hash<UUID>> failed_mnnvl_cleanup;
    for (auto& segment : gracefully_unmounting_segments_copy) {
        if (protocol_ == "mnnvl") {
            std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
            auto result = CleanupMnnvlMount(segment);
            if (!result) failed_mnnvl_cleanup.insert(segment.id);
            continue;
        }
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
        if (entry.second && !failed_mnnvl_cleanup.contains(entry.first)) {
            entry.second(entry.first);
        } else if (entry.second) {
            LOG(ERROR) << "Skipping graceful unmount callback for segment "
                       << UuidToString(entry.first)
                       << ": MNNVL cleanup still unconfirmed";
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
        // KVCS is represented by one Mooncake DFS descriptor. The adapter
        // independently handles target placement and provider replicas, so a
        // Mooncake replica count greater than one must not create a policy the
        // single target descriptor cannot satisfy.
        client_cfg.dfs_replica_num = 1;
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
        // Invalid HA entries may contain credentials; omit the raw input.
        LOG(ERROR) << "Invalid HA backend entry: error="
                   << toString(ha_backend_spec.error());
        return ha_backend_spec.error();
    }

    if (ha_backend_spec.value().has_value()) {
        auto coordinator =
            ha::CreateLeaderCoordinator(ha_backend_spec.value().value());
        if (!coordinator) {
            LOG(ERROR) << "Failed to create HA backend coordinator: "
                       << "backend="
                       << ha::HABackendTypeToString(
                              ha_backend_spec.value()->type)
                       << " error=" << toString(coordinator.error());
            return coordinator.error();
        }

        const auto diagnostics = coordinator.value()->GetDiscoveryDiagnostics();
        auto master_view = ha::ReadCurrentViewOrWaitForReady(
            *coordinator.value(), kInitialLeaderReadyTimeout);
        if (!master_view) {
            LOG(ERROR) << "Failed to discover a ready master view: "
                       << "error=" << toString(master_view.error());
            if (!diagnostics.empty()) {
                LOG(ERROR) << "HA discovery details: " << diagnostics;
            }
            return master_view.error();
        }
        if (!master_view->has_value()) {
            // An absent ready view can mean either no elected leader or an
            // elected leader whose endpoint is still hidden during recovery.
            if (diagnostics.empty()) {
                LOG(ERROR) << "No master became ready within "
                           << kInitialLeaderReadyTimeout.count() << " seconds";
            } else {
                LOG(ERROR) << "No master became ready within "
                           << kInitialLeaderReadyTimeout.count() << " seconds; "
                           << diagnostics
                           << ". Verify the HA endpoints and ensure Master "
                              "--cluster_id matches client "
                              "MC_STORE_CLUSTER_ID.";
            }
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }

        auto err = SwitchLeader(master_view->value());
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "Failed to connect to master";
            return err;
        }

        leader_coordinator_ = std::move(coordinator.value());
        direct_master_address_.clear();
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

    // Failed initialization attempts must not join a blocking backend watch
    // before RealClient can retry with a different Store endpoint.
    if (!leader_monitor_running_.exchange(true)) {
        leader_monitor_thread_ =
            std::thread([this]() { this->LeaderMonitorThreadMain(); });
    }
}

ErrorCode Client::ConnectMasterEndpoint(const std::string& address) {
    const auto err =
        metrics_
            ? metrics_->master_heartbeat_metric.ObserveConnect(
                  [this, &address] { return master_client_.Connect(address); })
            : master_client_.Connect(address);
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "Master ServiceReady RPC failed: endpoint='" << address
                   << "' error=" << toString(err);
    }
    return err;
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
    std::call_once(storage_control_plane_once_, [this]() {
        storage_heartbeat_state_ = std::make_unique<StorageHeartbeatState>();
        storage_heartbeat_timer_ = control_plane_scheduler_.CreateTimer(
            [this](TimerScheduler::Timer& self) {
                self.Enable(RunStorageHeartbeatTick());
            });
        storage_heartbeat_timer_->Enable();

        task_poll_timer_ = control_plane_scheduler_.CreateTimer(
            [this](TimerScheduler::Timer& self) {
                PollAndDispatchTasks();
                self.Enable(std::chrono::milliseconds(1000));
            });
        task_poll_timer_->Enable();

        control_plane_scheduler_.Start();
    });
}

ErrorCode Client::InitTransferEngine(
    const std::string& local_hostname, const std::string& metadata_connstring,
    const std::string& protocol, const std::optional<std::string>& device_names,
    bool& retryable_on_new_endpoint) {
    retryable_on_new_endpoint = false;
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
    int rc = protocol == "mnnvl"
                 ? transfer_engine_->init(metadata_connstring, local_hostname,
                                          hostname, port, protocol)
                 : transfer_engine_->init(metadata_connstring, local_hostname,
                                          hostname, port);
    if (rc != 0) {
        LOG(ERROR) << "Failed to initialize transfer engine, rc=" << rc;
        retryable_on_new_endpoint = rc == ERR_RPC_META_CONFLICT;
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
    if (store::ForceReadViaWrite() && SupportsGatherRead()) {
        const bool strict = store::ForceReadViaWriteStrict();
        LOG(INFO) << "Store read-via-write enabled, strict=" << strict;
        transfer_submitter_->setWriteReadBatchSubmitter(
            [this, strict](
                const std::string& endpoint,
                const std::vector<TransferSubmitter::WriteReadBatchTarget>&
                    targets,
                const TransferSubmitter::WriteReadFallback& fallback)
                -> std::optional<TransferFuture> {
                std::vector<store::GatherReadTarget> gather_targets;
                gather_targets.reserve(targets.size());
                for (const auto& target : targets) {
                    gather_targets.push_back(
                        {reinterpret_cast<uint64_t>(target.destination),
                         target.length,
                         {{target.source_offset, target.length}},
                         uint8_t{1}});
                }
                auto operation =
                    SubmitGatherReadBatch(endpoint, gather_targets);
                if (!operation)
                    return strict ? store::MakeFailedReadFuture(
                                        ErrorCode::TRANSFER_FAIL)
                                  : std::nullopt;
                return store::MakeWriteReadBatchFuture(
                    std::move(*operation),
                    strict ? TransferSubmitter::WriteReadFallback{} : fallback);
            });
    }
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
    std::shared_ptr<NVMeoFInitiator> nof_initiator,
    const EgmStorePoolConfig* egm_config) {
    auto result = CreateWithError(local_hostname, metadata_connstring, protocol,
                                  device_names, master_server_entry,
                                  transfer_engine, std::move(labels), tenant_id,
                                  std::move(nof_initiator), egm_config);
    if (!result) {
        return std::nullopt;
    }
    return std::move(result.value());
}

tl::expected<std::shared_ptr<Client>, Client::CreateFailure>
Client::CreateWithError(const std::string& local_hostname,
                        const std::string& metadata_connstring,
                        const std::string& protocol,
                        const std::optional<std::string>& device_names,
                        const std::string& master_server_entry,
                        const std::shared_ptr<TransferEngine>& transfer_engine,
                        std::map<std::string, std::string> labels,
                        const std::string& tenant_id,
                        std::shared_ptr<NVMeoFInitiator> nof_initiator,
                        const EgmStorePoolConfig* egm_config) {
    const auto normalized_protocol = NormalizeEgmStoreProtocol(protocol);
    if (normalized_protocol == "mnnvl") {
        const auto placement =
            ClientHostIdentityConfig::PhysicalFromEnvironment(local_hostname);
        if (!placement || !placement->Valid()) {
            LOG(ERROR) << "MNNVL requires MOONCAKE_FABRIC_DOMAIN, MC_RACK, "
                          "MC_TRAY (or host identity), and MC_PHYSICAL_GPU "
                          "(or a single numeric CUDA_VISIBLE_DEVICES)";
            return tl::make_unexpected(
                CreateFailure{ErrorCode::INVALID_PARAMS});
        }
        // Re-parsing an empty dict here would consult MC_FABRIC_NUMA a second
        // time and let it override (or reject) a setup whose explicit
        // egm_numa_nodes already won during the first parse. Only validate
        // against the environment when the caller carried no configuration.
        if (!egm_config) {
            auto parsed = ParseEgmStorePoolConfig({}, protocol, 0);
            if (!parsed) {
                LOG(ERROR) << "MNNVL EGM pool configuration is invalid";
                return tl::make_unexpected(
                    CreateFailure{ErrorCode::INVALID_PARAMS});
            }
        }
        if (transfer_engine && !transfer_engine->isUsingTent()) {
            LOG(ERROR) << "MNNVL requires a TENT transfer engine; each mounted "
                          "range is then registered with a remote export";
            return tl::make_unexpected(
                CreateFailure{ErrorCode::INVALID_PARAMS});
        }
    }
    // Reused engines retain their metadata mode. In particular, P2PHANDSHAKE
    // must publish the engine's actual endpoint rather than the Store hostname.
    const auto& resolved_metadata =
        transfer_engine && metadata_connstring.empty()
            ? transfer_engine->getMetadataConnectionString()
            : metadata_connstring;
    auto client = std::shared_ptr<Client>(
        new Client(local_hostname, resolved_metadata, normalized_protocol,
                   labels, tenant_id));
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
        return tl::make_unexpected(CreateFailure{err});
    }

    // Initialize storage backend if storage_root_dir is valid
    auto config_response = client->master_client_.GetStorageConfig();
    if (!config_response) {
        LOG(ERROR) << "Failed to get storage config from master";
        // Fallback to GetFsdir for backward compatibility
        auto response = client->master_client_.GetFsdir();
        if (!response) {
            LOG(ERROR) << "Failed to get fsdir from master";
            if (normalized_protocol == "mnnvl") {
                LOG(ERROR) << "Cannot verify host-memory-only MNNVL setup "
                              "without the master's storage configuration";
                return tl::make_unexpected(
                    CreateFailure{ErrorCode::INVALID_PARAMS});
            }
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
                    return tl::make_unexpected(CreateFailure{prep_err});
                }
            } else {
                LOG(ERROR) << "Invalid fsdir format: " << dir_string;
                return tl::make_unexpected(
                    CreateFailure{ErrorCode::INVALID_PARAMS});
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
                    return tl::make_unexpected(CreateFailure{prep_err});
                }
            } else {
                LOG(ERROR) << "Invalid fsdir format: " << config.fsdir;
                return tl::make_unexpected(
                    CreateFailure{ErrorCode::INVALID_PARAMS});
            }
        }
    }

    auto shared_kv = client->InitSharedNvmeKv();
    if (!shared_kv) {
        LOG(ERROR) << "Failed to initialize shared NVMe KV: "
                   << shared_kv.error();
        return tl::make_unexpected(CreateFailure{shared_kv.error()});
    }

    // this only performs RPC calls
    if (protocol == "rpc_only") {
        LOG(INFO) << "Use rpc only. Skip initializing transfer engine.";
        client->EnterHaRuntimeMode();
        return client;
    }

    // Initialize transfer engine
    if (transfer_engine == nullptr) {
        client->transfer_engine_ = std::make_shared<TransferEngine>();
        bool retryable_on_new_endpoint = false;
        err = client->InitTransferEngine(local_hostname, metadata_connstring,
                                         normalized_protocol, device_names,
                                         retryable_on_new_endpoint);
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "Failed to initialize transfer engine";
            return tl::make_unexpected(
                CreateFailure{err, retryable_on_new_endpoint});
        }
    } else {
        client->owns_transfer_engine_ = false;
        client->transfer_engine_ = transfer_engine;
        LOG(INFO) << "Use existing transfer engine instance. Skip its "
                     "initialization.";
    }

    if (normalized_protocol == "mnnvl" &&
        !client->transfer_engine_->isUsingTent()) {
        LOG(ERROR) << "MNNVL requires a TENT transfer engine";
        return tl::make_unexpected(CreateFailure{ErrorCode::INVALID_PARAMS});
    }
    client->InitTransferSubmitter();
    // Initialize local hot cache
    err = client->InitLocalHotCache();
    if (err != ErrorCode::OK) {
        LOG(ERROR) << "Failed to initialize local hot cache";
    }

    client->EnterHaRuntimeMode();
    return client;
}

AsyncMemoryBatchGet::AsyncMemoryBatchGet(std::shared_ptr<Client> owner,
                                         std::vector<Entry> entries)
    : owner_(std::move(owner)),
      pending_(false),
      key_count_(entries.size()),
      entries_(std::move(entries)) {}

AsyncMemoryBatchGet::AsyncMemoryBatchGet(std::shared_ptr<Client> owner,
                                         size_t key_count)
    : owner_(std::move(owner)), pending_(true), key_count_(key_count) {}

AsyncMemoryBatchGet::~AsyncMemoryBatchGet() {
    // Backend futures must drain before their state and Client are freed.
    // A pending handle owns no DMA itself; the manager retains a reference
    // until it has completed every accepted operation.
    if (pending_) return;
    try {
        (void)wait();
    } catch (...) {
        // A destructor must never let an exception escape: that would call
        // std::terminate. wait() isolates per-entry failures, so this is a
        // last-resort guard (for example allocation failure while publishing
        // the result vector). DrainTransfers() is noexcept and still releases
        // every already-submitted future.
        DrainTransfers();
    }
}

bool AsyncMemoryBatchGet::ready() {
    if (completed_flag_.load(std::memory_order_acquire)) return true;
    if (pending_) return false;
    std::lock_guard<std::mutex> lock(mutex_);
    if (completed_) return true;
    for (auto& entry : entries_) {
        if (entry.transfer && !entry.transfer->isReady()) return false;
    }
    return true;
}

void AsyncMemoryBatchGet::Complete(std::vector<int64_t> results) {
    if (results.size() != key_count_) {
        results.assign(key_count_,
                       static_cast<int64_t>(ErrorCode::INTERNAL_ERROR));
    }
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (completed_) return;
        completed_.emplace(std::move(results));
        completed_flag_.store(true, std::memory_order_release);
    }
    cv_.notify_all();
}

int64_t AsyncMemoryBatchGet::FinishEntry(Entry& entry) {
    if (!entry.transfer) return entry.result;

    ErrorCode status = ErrorCode::TRANSFER_FAIL;
    try {
        status = entry.transfer->get();
    } catch (const std::exception& e) {
        LOG(ERROR) << "async get transfer wait failed for key " << entry.key
                   << ": " << e.what();
        entry.result = static_cast<int64_t>(ErrorCode::INTERNAL_ERROR);
        return entry.result;
    } catch (...) {
        LOG(ERROR) << "async get transfer wait raised an unknown error for key "
                   << entry.key;
        entry.result = static_cast<int64_t>(ErrorCode::INTERNAL_ERROR);
        return entry.result;
    }

    if (status != ErrorCode::OK) {
        entry.result = static_cast<int64_t>(status);
        return entry.result;
    }
    if (!entry.query || !owner_) {
        entry.result = static_cast<int64_t>(ErrorCode::INTERNAL_ERROR);
        return entry.result;
    }
    try {
        // A successful transfer is not consumable until its checksum and
        // lease have also been validated.
        auto verified = owner_->VerifyObjectChecksum(
            entry.key, entry.slices, entry.bytes, entry.query->object_checksum);
        if (!verified) {
            entry.result = static_cast<int64_t>(verified.error());
        } else if (entry.query->IsLeaseExpired()) {
            entry.result = static_cast<int64_t>(ErrorCode::LEASE_EXPIRED);
        } else {
            entry.result = static_cast<int64_t>(entry.bytes);
        }
    } catch (const std::exception& e) {
        LOG(ERROR) << "async get validation failed for key " << entry.key
                   << ": " << e.what();
        entry.result = static_cast<int64_t>(ErrorCode::INTERNAL_ERROR);
    } catch (...) {
        LOG(ERROR) << "async get validation raised an unknown error for key "
                   << entry.key;
        entry.result = static_cast<int64_t>(ErrorCode::INTERNAL_ERROR);
    }
    return entry.result;
}

void AsyncMemoryBatchGet::DrainTransfers() noexcept {
    for (auto& entry : entries_) {
        if (!entry.transfer) continue;
        try {
            // get() waits for the batch to reach a terminal state. Releasing a
            // future whose DMA is still in flight could free the batch ID
            // underneath the transport, so wait before reset().
            if (!entry.transfer->isReady()) (void)entry.transfer->get();
        } catch (...) {
            // Already waited as far as the transport allows; the future still
            // has to be released, and this path must not propagate.
        }
        entry.transfer.reset();
    }
}

std::vector<int64_t> AsyncMemoryBatchGet::wait() {
    std::unique_lock<std::mutex> lock(mutex_);
    if (pending_) {
        cv_.wait(lock, [this] { return completed_.has_value(); });
        return *completed_;
    }
    if (completed_) return *completed_;

    // Each key is finished independently: a transport or validation exception
    // is recorded for that key and does not prevent the other submitted
    // transfers from being drained below.
    for (auto& entry : entries_) (void)FinishEntry(entry);
    // All futures are terminal at this point; release them before allocating
    // the result vector so that a later allocation failure cannot leave DMA
    // outstanding.
    DrainTransfers();

    std::vector<int64_t> results;
    results.reserve(entries_.size());
    for (const auto& entry : entries_) results.push_back(entry.result);
    completed_.emplace(std::move(results));
    completed_flag_.store(true, std::memory_order_release);
    const std::vector<int64_t> published = *completed_;
    lock.unlock();
    cv_.notify_all();
    return published;
}

std::optional<std::vector<int64_t>> AsyncMemoryBatchGet::wait_for(
    std::chrono::milliseconds timeout) {
    if (timeout.count() < 0) {
        throw std::invalid_argument("wait timeout must be nonnegative");
    }
    if (!pending_) {
        // Raw backend handles are not exposed to Python. Avoid claiming a
        // deadline guarantee on their blocking transport completion.
        if (!ready()) return std::nullopt;
        return wait();
    }
    std::unique_lock<std::mutex> lock(mutex_);
    if (!cv_.wait_for(lock, timeout,
                      [this] { return completed_.has_value(); })) {
        return std::nullopt;
    }
    return *completed_;
}

AsyncMemoryGetManager::AsyncMemoryGetManager(std::shared_ptr<Client> owner,
                                             size_t max_operations,
                                             size_t max_bytes,
                                             SubmitFunction submit)
    : owner_(std::move(owner)),
      submit_(std::move(submit)),
      max_operations_(max_operations),
      max_bytes_(max_bytes) {
    if (max_operations_ == 0 || max_bytes_ == 0) {
        throw std::invalid_argument("async get budgets must be positive");
    }
    if (!submit_) {
        if (!owner_) {
            throw std::invalid_argument("async get requires a Store client");
        }
        submit_ = [owner = owner_](const auto& keys, const auto& destinations) {
            return owner->SubmitAsyncMemoryBatchGet(owner, keys, destinations);
        };
    }
    submission_thread_ = std::thread([this] { RunSubmissions(); });
    try {
        completion_thread_ = std::thread([this] { RunCompletions(); });
    } catch (...) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopping_ = true;
        }
        cv_.notify_all();
        submission_thread_.join();
        throw;
    }
}

AsyncMemoryGetManager::~AsyncMemoryGetManager() { CloseAndDrain(); }

std::pair<size_t, size_t> AsyncMemoryGetManager::InFlight() {
    std::lock_guard<std::mutex> lock(mutex_);
    return {active_.size(), used_bytes_};
}

std::shared_ptr<AsyncMemoryBatchGet> AsyncMemoryGetManager::Submit(
    const std::vector<std::string>& keys,
    const std::vector<std::vector<Slice>>& destinations) {
    if (keys.empty() || keys.size() != destinations.size()) {
        throw std::invalid_argument(
            "async get requires nonempty matching keys");
    }
    size_t bytes = 0;
    std::vector<MemoryRange> ranges;
    std::unordered_set<std::string> seen;
    for (size_t i = 0; i < keys.size(); ++i) {
        if (!seen.insert(keys[i]).second || destinations[i].empty()) {
            throw std::invalid_argument(
                "async get requires unique keys and slices");
        }
        for (const auto& slice : destinations[i]) {
            const uintptr_t ptr = reinterpret_cast<uintptr_t>(slice.ptr);
            if (ptr == 0 || slice.size == 0 ||
                slice.size > std::numeric_limits<uintptr_t>::max() - ptr ||
                slice.size > max_bytes_ - std::min(bytes, max_bytes_)) {
                throw std::invalid_argument(
                    "invalid or oversized async get slice");
            }
            bytes += slice.size;
            ranges.emplace_back(ptr, ptr + slice.size);
        }
    }
    std::sort(ranges.begin(), ranges.end());
    for (size_t i = 1; i < ranges.size(); ++i) {
        if (ranges[i].first < ranges[i - 1].second) {
            throw std::invalid_argument("overlapping async destinations");
        }
    }
    std::unique_lock<std::mutex> lock(mutex_);
    if (stopping_) throw std::runtime_error("async get is closed");
    if (active_.size() >= max_operations_ || bytes > max_bytes_ - used_bytes_) {
        throw std::runtime_error("async get admission budget exhausted");
    }
    for (const auto& active : active_) {
        for (const auto& region : ranges) {
            for (const auto& existing : active.ranges) {
                if (region.first < existing.second &&
                    existing.first < region.second) {
                    throw std::invalid_argument(
                        "destination already used by an in-flight async read");
                }
            }
        }
    }
    auto operation = std::make_shared<AsyncMemoryBatchGet>(owner_, keys.size());
    // Reserve the tracking slot first. A failed queue allocation must not
    // leave a pending operation without a manager to complete it.
    active_.push_back({operation, nullptr, std::move(ranges), bytes});
    try {
        queue_.push_back({operation, keys, destinations});
    } catch (...) {
        active_.pop_back();
        throw;
    }
    used_bytes_ += bytes;
    lock.unlock();
    cv_.notify_all();
    return operation;
}

void AsyncMemoryGetManager::RunSubmissions() {
    for (;;) {
        Pending pending;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            cv_.wait(lock, [this] { return stopping_ || !queue_.empty(); });
            if (queue_.empty() && stopping_) return;
            pending = std::move(queue_.front());
            queue_.pop_front();
        }
        std::shared_ptr<AsyncMemoryBatchGet> backend;
        // Preserve the real failure class. A rejected replica route or an
        // unsupported descriptor is a caller-visible precondition failure, not
        // an RDMA data-path failure, so it must not be reported as
        // TRANSFER_FAIL.
        ErrorCode failure = ErrorCode::TRANSFER_FAIL;
        try {
            backend = submit_(pending.keys, pending.destinations);
        } catch (const AsyncMemoryBatchGetError& e) {
            failure = e.code();
            LOG(ERROR) << "async get submission rejected: " << e.what()
                       << " (code " << static_cast<int>(failure) << ")";
        } catch (const std::invalid_argument& e) {
            failure = ErrorCode::INVALID_PARAMS;
            LOG(ERROR) << "async get submission rejected: " << e.what();
        } catch (const std::exception& e) {
            LOG(ERROR) << "async get submission failed: " << e.what();
        } catch (...) {
            LOG(ERROR) << "async get submission raised an unknown error";
        }
        if (!backend) {
            try {
                pending.operation->Complete(std::vector<int64_t>(
                    pending.keys.size(), static_cast<int64_t>(failure)));
            } catch (...) {
                // Publishing the result allocates; an escaping exception here
                // would terminate the dispatcher thread.
                LOG(ERROR) << "async get failed to publish submission failure";
            }
        }
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto it = std::find_if(
                active_.begin(), active_.end(), [&](const Active& active) {
                    return active.operation == pending.operation;
                });
            if (it != active_.end()) {
                if (backend) {
                    it->backend = std::move(backend);
                } else {
                    used_bytes_ -= it->bytes;
                    active_.erase(it);
                }
            }
        }
        cv_.notify_all();
    }
}

void AsyncMemoryGetManager::RunCompletions() {
    // TransferFuture exposes no completion callback, so discovery is poll
    // based. Poll tightly at first, then back off, but keep the cap well below
    // the ~444-451us gap between adjacent layer transfers reported in RFC
    // #5668: a fixed 1ms interval could delay completion detection past the
    // next layer's submission and cancel out the prefetch overlap.
    constexpr auto kMinPollInterval = std::chrono::microseconds(25);
    constexpr auto kMaxPollInterval = std::chrono::microseconds(250);
    std::chrono::microseconds poll_interval{0};

    for (;;) {
        std::shared_ptr<AsyncMemoryBatchGet> backend;
        std::shared_ptr<AsyncMemoryBatchGet> operation;
        bool backend_in_flight = false;
        {
            std::unique_lock<std::mutex> lock(mutex_);
            // Sleep without polling while no backend is submitted. Pending
            // metadata requests are handled by the submission thread.
            cv_.wait(lock, [this] {
                return (stopping_ && active_.empty() && queue_.empty()) ||
                       std::any_of(active_.begin(), active_.end(),
                                   [](const Active& item) {
                                       return item.backend != nullptr;
                                   });
            });
            if (stopping_ && active_.empty() && queue_.empty()) return;
            for (auto& active : active_) {
                if (!active.backend) continue;
                backend_in_flight = true;
                if (active.backend->ready()) {
                    backend = std::move(active.backend);
                    operation = active.operation;
                    // Null backend marks a completion in progress; keep
                    // the range reservation and its credits until drain.
                    break;
                }
            }
        }
        if (!backend) {
            std::unique_lock<std::mutex> lock(mutex_);
            if (!backend_in_flight) {
                if (stopping_) {
                    // Shutdown with no published backend: the submission
                    // thread is finishing its last queue entry. Yield instead
                    // of blocking so the join in CloseAndDrain can proceed.
                    lock.unlock();
                    std::this_thread::yield();
                    continue;
                }
                // Only queued work: wait for the submission thread to publish
                // a backend instead of polling.
                cv_.wait(lock, [this] {
                    return stopping_ ||
                           std::any_of(active_.begin(), active_.end(),
                                       [](const Active& item) {
                                           return item.backend != nullptr;
                                       });
                });
                poll_interval = std::chrono::microseconds{0};
                continue;
            }
            if (poll_interval == std::chrono::microseconds{0}) {
                // First pass after a submission: give the transport a chance
                // without burning the scheduler quantum.
                lock.unlock();
                std::this_thread::yield();
                poll_interval = kMinPollInterval;
            } else {
                cv_.wait_for(lock, poll_interval);
                poll_interval = std::min(poll_interval * 2, kMaxPollInterval);
            }
            continue;
        }
        poll_interval = std::chrono::microseconds{0};
        std::vector<int64_t> results;
        try {
            results = backend->wait();
        } catch (const std::exception& e) {
            LOG(ERROR) << "async get completion failed: " << e.what();
        } catch (...) {
            LOG(ERROR) << "async get completion raised an unknown error";
        }
        try {
            operation->Complete(std::move(results));
        } catch (...) {
            // Same rationale as the submission path: never let a publication
            // allocation failure terminate the completion thread.
            LOG(ERROR) << "async get failed to publish completion result";
        }
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto it = std::find_if(active_.begin(), active_.end(),
                                   [&](const Active& active) {
                                       return active.operation == operation;
                                   });
            if (it != active_.end()) {
                used_bytes_ -= it->bytes;
                active_.erase(it);
            }
        }
        cv_.notify_all();
    }
}

void AsyncMemoryGetManager::Drain() {
    std::unique_lock<std::mutex> lock(mutex_);
    cv_.wait(lock, [this] { return active_.empty() && queue_.empty(); });
}

void AsyncMemoryGetManager::CloseAndDrain() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
    }
    cv_.notify_all();
    if (submission_thread_.joinable()) submission_thread_.join();
    if (completion_thread_.joinable()) completion_thread_.join();
}

std::shared_ptr<AsyncMemoryBatchGet> Client::SubmitAsyncMemoryBatchGet(
    std::shared_ptr<Client> owner, const std::vector<std::string>& keys,
    const std::vector<std::vector<Slice>>& destinations) {
    if (owner.get() != this || keys.empty() ||
        keys.size() != destinations.size() || !transfer_submitter_ ||
        protocol_ != "rdma") {
        throw AsyncMemoryBatchGetError(
            ErrorCode::INVALID_PARAMS,
            "async memory batch get requires RDMA and matching descriptors");
    }
    const auto queries = BatchQuery(keys);
    if (queries.size() != keys.size()) {
        throw AsyncMemoryBatchGetError(
            ErrorCode::INTERNAL_ERROR,
            "async batch read metadata count mismatch");
    }
    std::unordered_set<std::string> seen;
    std::vector<AsyncMemoryBatchGet::Entry> entries;
    entries.reserve(keys.size());
    auto select = MakeReadReplicaSelector();

    // All-key preflight before the first DMA submission.
    for (size_t i = 0; i < keys.size(); ++i) {
        if (!seen.insert(keys[i]).second || destinations[i].empty()) {
            throw AsyncMemoryBatchGetError(
                ErrorCode::INVALID_PARAMS,
                "async get requires unique keys and valid destination slices");
        }
        AsyncMemoryBatchGet::Entry entry;
        entry.key = keys[i];
        entry.slices = destinations[i];
        for (const auto& slice : entry.slices) {
            if (!slice.ptr || slice.size == 0 ||
                slice.size > SIZE_MAX - entry.bytes) {
                throw AsyncMemoryBatchGetError(
                    ErrorCode::INVALID_PARAMS,
                    "async batch read invalid slice");
            }
            entry.bytes += slice.size;
        }
        if (!queries[i]) {
            // A cache miss is a key-level failure, not a malformed operation.
            // Preserve the input index while other memory replicas advance.
            entry.result = static_cast<int64_t>(queries[i].error());
            entries.emplace_back(std::move(entry));
            continue;
        }
        const auto& query = queries[i].value();
        if (query.IsLeaseExpired()) {
            entry.result = static_cast<int64_t>(ErrorCode::LEASE_EXPIRED);
            entries.emplace_back(std::move(entry));
            continue;
        }
        const ErrorCode error =
            select(query.replicas, entry.slices, entry.replica);
        if (error != ErrorCode::OK) {
            // Keep the selector's own class (for example REPLICA_NOT_FOUND)
            // instead of reporting a data-path failure.
            throw AsyncMemoryBatchGetError(
                error, "async batch get found no usable read replica");
        }
        if (!entry.replica.is_memory_replica() ||
            entry.replica.get_memory_descriptor().buffer_descriptor.protocol_ !=
                "rdma") {
            // A supported local SSD/DFS/NoF replica is a routing limitation,
            // not a transfer failure.
            throw AsyncMemoryBatchGetError(
                ErrorCode::INVALID_PARAMS,
                "async batch get supports only RDMA memory replicas");
        }
        if (entry.bytes != calculate_total_size(entry.replica)) {
            throw AsyncMemoryBatchGetError(ErrorCode::INVALID_PARAMS,
                                           "async batch read size mismatch");
        }
        entry.query.emplace(query);
        entries.emplace_back(std::move(entry));
    }

    // The owning handle exists BEFORE any transfer submission. If a submit
    // raises, its destructor drains all previously submitted operations.
    auto backend = std::make_shared<AsyncMemoryBatchGet>(std::move(owner),
                                                         std::move(entries));
    for (auto& entry : backend->entries_) {
        if (!entry.query) continue;
        auto submitted = SubmitSingleTransfer(entry.replica, entry.slices,
                                              TransferRequest::READ,
                                              TransferIntent::kForegroundGet);
        if (submitted) {
            entry.transfer.emplace(std::move(submitted.value()));
        } else {
            entry.result = static_cast<int64_t>(submitted.error());
        }
    }
    return backend;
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
    const std::string& object_key) {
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
    const std::vector<std::string>& object_keys) {
    return BatchQuery(object_keys, master_client_.tenant_id());
}

std::vector<tl::expected<QueryResult, ErrorCode>> Client::BatchQuery(
    const std::vector<std::string>& object_keys, const std::string& tenant_id) {
    const auto tokens = hot_cache_ ? hot_cache_->AcquirePutTokens(object_keys)
                                   : std::vector<HotCachePutToken>{};
    std::chrono::steady_clock::time_point start_time =
        std::chrono::steady_clock::now();
    auto response = master_client_.BatchGetReplicaList(object_keys, tenant_id);

    // Check if we got the expected number of responses
    if (response.size() != object_keys.size()) {
        LOG(ERROR) << "BatchQuery response size mismatch. Expected: "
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
            results.emplace_back(
                tl::in_place, std::move(response[i].value().replicas),
                start_time +
                    std::chrono::milliseconds(response[i].value().lease_ttl_ms),
                response[i].value().object_checksum,
                response[i].value().resolved_tenant_id,
                tokens.empty() ? HotCachePutToken{} : tokens[i]);
        } else {
            results.emplace_back(tl::unexpected(response[i].error()));
        }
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
    if (query_result.IsLeaseExpired()) {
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

    // Check local hot cache and update replica descriptor if cache hit
    bool cache_used = false;
    if (hot_cache_ && replica.is_memory_replica()) {
        cache_used = RedirectToHotCache(object_key, replica);
    }

    auto t0_get = std::chrono::steady_clock::now();
    if (replica.is_dfs_replica()) {
        err = ReadDfsReplica(object_key, replica, slices);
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
        return tl::unexpected(err);
    }

    auto checksum_result =
        VerifyObjectChecksum(object_key, slices, calculate_total_size(replica),
                             query_result.object_checksum);
    if (!checksum_result) {
        // add checksum err for single-key
        auto* dfs_metric = GetDfsMetricPtr();
        if (replica.is_dfs_replica() && dfs_metric) {
            dfs_metric->RecordReadErrors(toString(checksum_result.error()));
        }
        return tl::unexpected(checksum_result.error());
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
        return tl::unexpected(ErrorCode::LEASE_EXPIRED);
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
    if (query_result.IsLeaseExpired()) {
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
    if (!replica.is_memory_replica()) {
        LOG(ERROR) << "Range read only supported for memory replicas, key="
                   << object_key;
        return tl::unexpected(ErrorCode::INVALID_REPLICA);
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
        return tl::unexpected(err);
    }
    if (query_result.IsLeaseExpired()) {
        LOG(WARNING) << "lease_expired_before_data_transfer_completed key="
                     << object_key;
        return tl::unexpected(ErrorCode::LEASE_EXPIRED);
    }
    return {};
}

bool Client::CanReadDirectToDevice(const Replica::Descriptor& replica,
                                   bool destination_registered) const {
    return CanTransferDirectMemory(replica, destination_registered, true);
}

bool Client::CanTransferDirectMemory(const Replica::Descriptor& replica,
                                     bool registered, bool allow_nvlink) const {
    if (!replica.is_memory_replica() || !transfer_engine_ ||
        transfer_engine_->isUsingTent()) {
        return false;
    }
    const auto& endpoint =
        replica.get_memory_descriptor().buffer_descriptor.transport_endpoint_;
    auto metadata = transfer_engine_->getMetadata();
    auto segment = metadata->getSegmentDescByName(endpoint);
    // Only homogeneous transports with a direct device-memory path qualify.
    // Mixed-protocol selection is address-dependent; do not guess its route.
    return segment &&
           ((allow_nvlink && segment->protocol == "nvlink") ||
            (segment->protocol == "rdma" && registered)) &&
           HasClassicTransport(segment->protocol);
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

        void reserve(size_t count) {
            indexes.reserve(count);
            replicas.reserve(count);
            slices.reserve(count);
            cache_used.reserve(count);
        }

        void appendFrom(TargetReadGroup& src, size_t idx) {
            indexes.push_back(src.indexes[idx]);
            replicas.push_back(std::move(src.replicas[idx]));
            slices.push_back(std::move(src.slices[idx]));
            cache_used.push_back(src.cache_used[idx]);
        }
    };
    std::unordered_map<std::string, TargetReadGroup> target_groups;
    std::vector<DfsReadRequest> dfs_read_requests;
    std::vector<size_t> dfs_read_indices;
    std::vector<Replica::Descriptor> dfs_read_replicas;
    std::vector<SharedKvIORequest> shared_read_requests;
    std::vector<size_t> shared_read_indices;
    std::vector<tl::expected<void, ErrorCode>> results(object_keys.size());
    // Record batch get transfer latency (Submit + Wait)
    auto t0_batch_get = std::chrono::steady_clock::now();

    // Collect cache hit statistics for the entire batch
    size_t total_cache_hits = 0;

    auto select_replica = MakeReadReplicaSelector();
    const bool group_reads = group_by_target || store::ForceReadViaWrite();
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
        } else if (group_reads && replica.is_memory_replica()) {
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
        ForEachRemoteBufferSubGroup(
            transfer_engine_.get(), transfer_submitter_.get(), protocol_,
            endpoint, group, [&](TargetReadGroup& sub_group) {
                auto future = transfer_submitter_->submit_batch(
                    sub_group.replicas, sub_group.slices, TransferRequest::READ,
                    TransferIntent::kForegroundGet);
                for (size_t j = 0; j < sub_group.indexes.size(); ++j) {
                    const size_t index = sub_group.indexes[j];
                    const auto& key = object_keys[index];
                    if (!future) {
                        if (hot_cache_ && sub_group.cache_used[j]) {
                            hot_cache_->ReleaseHotKey(key);
                        }
                        LOG(ERROR) << "Failed to submit batch transfer to "
                                   << endpoint << " for key: " << key;
                        results[index] =
                            tl::unexpected(ErrorCode::TRANSFER_FAIL);
                        continue;
                    }
                    pending_transfers.emplace_back(index, key, future->share(),
                                                   sub_group.replicas[j],
                                                   sub_group.cache_used[j]);
                }
                VLOG(1) << "Submitted batch read of "
                        << sub_group.indexes.size() << " keys from "
                        << endpoint;
            });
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

tl::expected<void, ErrorCode> Client::Put(const ObjectKey& key,
                                          std::vector<Slice>& slices,
                                          const ReplicateConfig& config,
                                          bool require_direct) {
    return Put(key, slices, config, {}, require_direct);
}

tl::expected<void, ErrorCode> Client::Put(
    const ObjectKey& key, std::vector<Slice>& slices,
    const ReplicateConfig& config, const WriteBufferStager& prepare_memory,
    bool require_direct) {
    if (require_direct &&
        (object_checksum_enabled_ || !HasClassicTransport("rdma"))) {
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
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
    if (require_direct &&
        std::any_of(start_result->begin(), start_result->end(),
                    [this](const auto& replica) {
                        return !CanTransferDirectMemory(replica, true, false);
                    })) {
        auto revoked = master_client_.PutRevoke(key, ReplicaType::ALL);
        if (!revoked) {
            LOG(ERROR) << "Strict direct put revoke failed for key=" << key
                       << ": " << toString(revoked.error());
        }
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    }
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

    for (const auto& [replica_type, transfer_err] : WriteMemoryAndNofReplicas(
             start_result.value(), slices, require_direct)) {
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

namespace {

bool IsLegacyTcpProtoForced() noexcept {
    const char* tcp_proto = std::getenv("MC_TCP_PROTO");
    return tcp_proto != nullptr && std::strcmp(tcp_proto, "1") == 0;
}

}  // namespace

template <typename SlicesAt>
void Client::AttachBatchHcaAffinity(ReplicateConfig& request, size_t count,
                                    SlicesAt&& slices_at) const {
    if (!StoreHcaAffinityEnabled() || request.preferred_hca_names ||
        request.per_key_preferred_hca_names) {
        return;
    }
    if (auto infer = MakeHcaAffinity()) {
        std::vector<std::vector<std::string>> hints;
        hints.reserve(count);
        bool has_hint = false;
        for (size_t i = 0; i < count; ++i) {
            hints.push_back(infer(slices_at(i)));
            has_hint |= !hints.back().empty();
        }
        if (has_hint) {
            request.per_key_preferred_hca_names = std::move(hints);
        }
    }
}

template <typename SlicesAt>
std::optional<ReplicateConfig> Client::PrepareBatchStartConfig(
    const ReplicateConfig& base_config, size_t active_count,
    std::span<const size_t> subset_indices, SlicesAt&& slices_at) const {
    const bool need_subset =
        !subset_indices.empty() && base_config.HasPerKeyHints();
    const bool need_hca = StoreHcaAffinityEnabled() &&
                          !base_config.preferred_hca_names &&
                          !base_config.per_key_preferred_hca_names;
    if (!need_subset && !need_hca) {
        return std::nullopt;
    }
    ReplicateConfig request =
        need_subset ? base_config.ForKeySubset(subset_indices) : base_config;
    if (need_hca) {
        AttachBatchHcaAffinity(request, active_count,
                               std::forward<SlicesAt>(slices_at));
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

    const auto subset_indices = active_indices.size() != ops.size()
                                    ? std::span<const size_t>(active_indices)
                                    : std::span<const size_t>{};
    auto active_config = PrepareBatchStartConfig(
        base_config, active_indices.size(), subset_indices,
        [&](size_t i) -> std::span<const Slice> {
            return ops[active_indices[i]].slices;
        });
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

    const auto subset_indices = active_indices.size() != ops.size()
                                    ? std::span<const size_t>(active_indices)
                                    : std::span<const size_t>{};
    auto active_config = PrepareBatchStartConfig(
        base_config, active_indices.size(), subset_indices,
        [&](size_t i) -> std::span<const Slice> {
            return ops[active_indices[i]].slices;
        });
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

        void reserve(size_t count) {
            replicas.reserve(count);
            slices.reserve(count);
            ops.reserve(count);
        }

        void appendFrom(TargetWriteGroup& src, size_t idx) {
            replicas.push_back(std::move(src.replicas[idx]));
            slices.push_back(std::move(src.slices[idx]));
            ops.push_back(src.ops[idx]);
        }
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
        ForEachRemoteBufferSubGroup(
            transfer_engine_.get(), transfer_submitter_.get(), protocol_,
            endpoint, group, [&](TargetWriteGroup& sub_group) {
                auto submit_result = transfer_submitter_->submit_batch(
                    sub_group.replicas, sub_group.slices,
                    TransferRequest::WRITE, TransferIntent::kUnspecified);
                for (auto* op : sub_group.ops) {
                    if (!submit_result) {
                        op->transfer_summary.RecordFailure(
                            ReplicaType::MEMORY, ErrorCode::TRANSFER_FAIL);
                        op->AppendFailureContext(
                            "Failed to submit batch transfer to " + endpoint);
                        continue;
                    }
                    op->pending_transfers.emplace_back(ReplicaType::MEMORY,
                                                       submit_result->share());
                }
                VLOG(1) << "Submitted batch write of " << sub_group.ops.size()
                        << " replicas to " << endpoint;
            });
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
    const std::vector<DistributedFSDescriptor>& descriptors) {
    if (keys.size() != slice_lists.size() ||
        keys.size() != descriptors.size()) {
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

        requests.push_back(
            DfsWriteRequest{keys[i], descriptors[i], std::move(host_slices)});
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
    return CollectResults(ops);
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
    return CollectResults(ops);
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
    // if (storage_backend_) {
    //     storage_backend_->RemoveFile(key);
    // }
    if (!result) {
        return tl::unexpected(result.error());
    }
    if (hot_cache_) {
        hot_cache_->RemoveHotKey(key);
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
                results[index] = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
            }
        } else {
            for (size_t i = 0; i < deleted.size(); ++i) {
                if (!deleted[i]) results[removed_indices[i]] = deleted[i];
            }
        }
    }

    if (hot_cache_ && !removed_keys.empty())
        hot_cache_->RemoveHotKeys(removed_keys);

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
    const std::string& location,
    std::shared_ptr<MnnvlMountState> cleanup_state) {
    auto result = MountSegmentAndGetId(buffer, size, protocol, location,
                                       std::move(cleanup_state));
    if (!result) {
        return tl::unexpected(result.error());
    }
    return {};
}

tl::expected<void, ErrorCode> Client::CleanupMnnvlMount(
    const Segment& segment) {
    auto it = mnnvl_mount_states_.find(segment.id);
    if (it == mnnvl_mount_states_.end())
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    auto& state = *it->second;
    // Never let a heartbeat re-publish an uncertain removal.
    state.remountable = false;
    if (state.publication_pending) {
        auto result = mnnvl_ops_for_test_
                          ? mnnvl_ops_for_test_->unmount(segment.id)
                          : master_client_.UnmountSegment(segment.id);
        if (!result && result.error() != ErrorCode::SEGMENT_NOT_FOUND)
            return tl::unexpected(result.error());
        state.publication_pending = false;
    }
    if (state.registration_pending) {
        int rc = mnnvl_ops_for_test_
                     ? mnnvl_ops_for_test_->unregister_memory(
                           reinterpret_cast<void*>(segment.base))
                     : transfer_engine_->unregisterLocalMemory(
                           reinterpret_cast<void*>(segment.base));
        if (rc != 0 && rc != ERR_ADDRESS_NOT_REGISTERED)
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        state.registration_pending = false;
    }
    // A live unmount must not stop transports that still serve other
    // segments: quiesce() shuts TCP/RDMA down permanently. With the export
    // already removed, drain what this range still has in flight so the
    // caller may release the memory.
    const int drain_rc =
        mnnvl_ops_for_test_
            ? mnnvl_ops_for_test_->drain()
            : transfer_engine_->drainLocalMemoryRange(
                  reinterpret_cast<void*>(segment.base), segment.size);
    if (drain_rc != 0) return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    state.cleanup_confirmed.store(true, std::memory_order_release);
    mnnvl_mount_states_.erase(it);
    return {};
}

tl::expected<void, ErrorCode> Client::UnmountSegmentImpl(
    std::unordered_map<UUID, Segment, boost::hash<UUID>>::iterator it) {
    if (protocol_ == "mnnvl") {
        auto result = CleanupMnnvlMount(it->second);
        if (!result) return result;
        mounted_segments_.erase(it);
        return {};
    }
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
    std::unique_lock<std::mutex> lock(mounted_segments_mutex_);
    auto segment = mounted_segments_.end();

    for (auto it = mounted_segments_.begin(); it != mounted_segments_.end();
         ++it) {
        if (it->second.base == reinterpret_cast<uintptr_t>(buffer) &&
            it->second.size == size) {
            segment = it;
            break;
        }
    }
    if (segment == mounted_segments_.end() && protocol_ == "mnnvl") {
        for (auto it = gracefully_unmounting_segments_.begin();
             it != gracefully_unmounting_segments_.end(); ++it) {
            if (it->second.base == reinterpret_cast<uintptr_t>(buffer) &&
                it->second.size == size) {
                auto result = CleanupMnnvlMount(it->second);
                if (!result) return result;
                const auto id = it->first;
                std::function<void(const UUID&)> callback;
                auto saved = graceful_unmount_cleanup_callbacks_.find(id);
                if (saved != graceful_unmount_cleanup_callbacks_.end()) {
                    callback = std::move(saved->second);
                    graceful_unmount_cleanup_callbacks_.erase(saved);
                }
                gracefully_unmounting_segments_.erase(it);
                lock.unlock();
                if (callback) callback(id);
                return {};
            }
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
    const std::string& location,
    std::shared_ptr<MnnvlMountState> cleanup_state) {
    const auto normalized_protocol = NormalizeEgmStoreProtocol(protocol);
    const bool strict = protocol_ == "mnnvl";
    if (strict && (!physical_placement_ || !physical_placement_->Valid()))
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    if (strict && protocol == "nvlink_host") {
        ConfigDict alias_config;
        if (location.starts_with("cpu:"))
            alias_config[CONFIG_KEY_EGM_NUMA_NODES] = location.substr(4);
        if (!ParseEgmStorePoolConfig(alias_config, protocol, 0))
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (cleanup_state && !cleanup_state->cleanup_confirmed.load())
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    if ((normalized_protocol == "mnnvl") != strict)
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    auto check_result =
        CheckRegisterMemoryParams(buffer, size, normalized_protocol);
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

        if (strict) {
            const uintptr_t base = reinterpret_cast<uintptr_t>(buffer);
            if (size > UINTPTR_MAX - base)
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
            for (const auto& [id, segment] : gracefully_unmounting_segments_) {
                if (segment.base < base + size &&
                    base < segment.base + segment.size)
                    return tl::unexpected(ErrorCode::INVALID_PARAMS);
            }
        }
        Segment pending;
        if (strict) {
            if (!cleanup_state)
                cleanup_state = std::make_shared<MnnvlMountState>();
            pending.id = generate_uuid();
            pending.base = reinterpret_cast<uintptr_t>(buffer);
            pending.size = size;
            pending.protocol = normalized_protocol;
            cleanup_state->id = pending.id;
            // Nothing is acquired yet; the registration below decides whether
            // this attempt owns an export.
            cleanup_state->registration_pending = false;
            cleanup_state->cleanup_confirmed.store(false,
                                                   std::memory_order_release);
            mounted_segments_[pending.id] = pending;
            mnnvl_mount_states_[pending.id] = cleanup_state;
        }
        int rc;
        if (strict) {
            // The recorded mapping extent lets the exporter bound a HOST_NUMA
            // VMM allocation the driver will not report. Zero keeps the
            // driver query.
            rc = mnnvl_ops_for_test_
                     ? mnnvl_ops_for_test_->register_memory((void*)buffer, size,
                                                            location)
                     : transfer_engine_->registerLocalMemory(
                           (void*)buffer, size, location, true, true, true,
                           cleanup_state->allocation_base,
                           cleanup_state->allocation_length);
        } else {
            rc = transfer_engine_->registerLocalMemory((void*)buffer, size,
                                                       location, true, true);
        }
        if (rc != 0) {
            LOG(ERROR) << "register_local_memory_failed base=" << buffer
                       << " size=" << size << ", error=" << rc;
            if (strict) {
                // The engine installs an export all-or-nothing and keeps its
                // own retry markers for cleanup it could not finish, so a
                // failed registration acquired nothing owned by this mount.
                // Tearing the segment down here would unregister a range the
                // caller had already registered locally-only.
                cleanup_state->registration_pending = false;
                mnnvl_mount_states_.erase(pending.id);
                mounted_segments_.erase(mounted_segments_.find(pending.id));
                cleanup_state->cleanup_confirmed.store(
                    true, std::memory_order_release);
            }
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (strict) cleanup_state->registration_pending = true;
        // The real engine refuses a registration that published no export, so
        // this confirmation covers only an injected fake engine, which has no
        // export to verify.
        if (strict && mnnvl_ops_for_test_ &&
            !mnnvl_ops_for_test_->exported((void*)buffer, size)) {
            LOG(ERROR) << "mnnvl_export_confirmation_failed base=" << buffer
                       << ", size=" << size;
            auto rollback =
                UnmountSegmentImpl(mounted_segments_.find(pending.id));
            if (!rollback) {
                LOG(ERROR) << "mnnvl_export_rollback_failed base=" << buffer
                           << ", size=" << size
                           << ", error=" << toString(rollback.error())
                           << "; segment state retained";
            }
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }

        Segment segment;
        segment.id = strict ? pending.id : generate_uuid();
        segment.name = local_hostname_;
        segment.base = reinterpret_cast<uintptr_t>(buffer);
        segment.size = size;
        segment.protocol = normalized_protocol;
        segment.host_id = host_id_;
        if (protocol == "mnnvl") {
            segment.physical_placement = *physical_placement_;
        }
        if (protocol == "rdma" && StoreHcaAffinityEnabled()) {
            if (auto topology = transfer_engine_->getLocalTopology()) {
                segment.locality = DiscoverSegmentLocality(*topology, location);
            }
        }
        if (strict) {
            auto placement = *physical_placement_;
            if (location.starts_with("cpu:")) {
                const auto node = std::string_view(location).substr(4);
                auto [end, ec] =
                    std::from_chars(node.data(), node.data() + node.size(),
                                    placement.numa_node);
                if (ec != std::errc{} || end != node.data() + node.size())
                    placement.numa_node = -1;
            }
            segment.physical_placement = placement;
            segment.name = placement.rack + "." + placement.tray + "#g" +
                           std::to_string(placement.physical_gpu) + "/numa" +
                           std::to_string(placement.numa_node);
        }
        if (metadata_connstring_ == P2PHANDSHAKE) {
            segment.te_endpoint = transfer_engine_->getLocalIpAndPort();
        } else {
            segment.te_endpoint = local_hostname_;
        }

        // Only CPU memory on classic RDMA owners enables gather.
        // Service setup failure leaves the existing direct path available.
        if (SupportsGatherRead() && store::IsOwnerPushProtocol(protocol) &&
            !device::GetAcceleratorRegistry()
                 .RuntimeAccelerators()
                 .FindDeviceForPointer(buffer)) {
            try {
                if (!gather_service_) {
                    auto service = std::make_unique<store::GatherReadService>(
                        transfer_engine_, store::GetOwnerPushSettings().service,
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
        if (strict) {
            mounted_segments_[segment.id] = segment;
            cleanup_state->publication_pending = true;
        }
        auto mount_result = strict && mnnvl_ops_for_test_
                                ? mnnvl_ops_for_test_->mount(segment)
                                : master_client_.MountSegment(segment);
        if (!mount_result) {
            ErrorCode err = mount_result.error();
            if (gather_service_)
                gather_service_->removeSource(const_cast<void*>(buffer));
            LOG(ERROR) << "mount_segment_to_master_failed base=" << buffer
                       << " size=" << size << ", error=" << err;
            if (strict) {
                auto rollback =
                    UnmountSegmentImpl(mounted_segments_.find(segment.id));
                if (!rollback) {
                    // Master still believes this range is mounted or the TE
                    // registration survives; do not let the plain mount error
                    // hide that.
                    LOG(ERROR) << "mnnvl_mount_rollback_failed base=" << buffer
                               << ", size=" << size
                               << ", error=" << toString(rollback.error())
                               << "; segment state retained";
                }
            }
            return tl::unexpected(err);
        }

        if (strict) {
            cleanup_state->remountable = true;
            LOG(INFO) << "MNNVL_SEGMENT_READY name=" << segment.name
                      << " te_endpoint=" << segment.te_endpoint
                      << " domain=" << segment.physical_placement->fabric_domain
                      << " gpu=" << segment.physical_placement->physical_gpu
                      << " numa=" << segment.physical_placement->numa_node
                      << " exported=1 metadata_published=1 master_mounted=1";
        }
        segment_id = segment.id;
        mounted_segments_[segment_id] = segment;
    }

    if (!mnnvl_ops_for_test_) EnsureStorageControlPlaneStarted();
    return segment_id;
}

tl::expected<void, ErrorCode> Client::UnmountSegmentById(
    const UUID& segment_id, uint64_t grace_period_ms,
    std::function<void(const UUID&)> cleanup_callback) {
    std::unique_lock<std::mutex> lock(mounted_segments_mutex_);
    auto segment = mounted_segments_.find(segment_id);
    if (segment == mounted_segments_.end() && protocol_ == "mnnvl") {
        auto graceful = gracefully_unmounting_segments_.find(segment_id);
        if (graceful != gracefully_unmounting_segments_.end()) {
            if (grace_period_ms != 0) {
                // A repeated graceful request must not drop its callback:
                // chain it after the stored one so both fire on cleanup.
                if (cleanup_callback) {
                    auto saved =
                        graceful_unmount_cleanup_callbacks_.find(segment_id);
                    if (saved != graceful_unmount_cleanup_callbacks_.end()) {
                        auto previous = std::move(saved->second);
                        saved->second =
                            [previous = std::move(previous),
                             cleanup_callback =
                                 std::move(cleanup_callback)](const UUID& id) {
                                if (previous) previous(id);
                                if (cleanup_callback) cleanup_callback(id);
                            };
                    } else {
                        graceful_unmount_cleanup_callbacks_[segment_id] =
                            std::move(cleanup_callback);
                    }
                }
                return {};
            }
            auto result = CleanupMnnvlMount(graceful->second);
            if (!result) return result;
            std::function<void(const UUID&)> callback;
            auto saved = graceful_unmount_cleanup_callbacks_.find(segment_id);
            if (saved != graceful_unmount_cleanup_callbacks_.end()) {
                callback = std::move(saved->second);
                graceful_unmount_cleanup_callbacks_.erase(saved);
            }
            gracefully_unmounting_segments_.erase(graceful);
            lock.unlock();
            if (callback) callback(segment_id);
            return {};
        }
    }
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
    try {
        task_thread_pool_.enqueue([this, segment_id, delay]() {
            if (this->WaitForGracefulUnmountDelay(delay)) {
                return;
            }
            this->OnGracefulUnmountTimer(segment_id, /*retry_left=*/3);
        });
    } catch (const std::runtime_error& e) {
        // Workers were stopped (close path). The segment stays in
        // gracefully_unmounting_segments_ for the teardown retry.
        LOG(ERROR) << "Skip graceful unmount timer, segment="
                   << UuidToString(segment_id) << ": " << e.what();
    }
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
        bool cleanup_failed = false;
        std::function<void(const UUID&)> cleanup_callback;
        {
            std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
            auto it = gracefully_unmounting_segments_.find(segment_id);
            if (it != gracefully_unmounting_segments_.end()) {
                if (gather_service_)
                    gather_service_->removeSource(
                        reinterpret_cast<void*>(it->second.base));
                int rc = 0;
                if (protocol_ == "mnnvl") {
                    // Master removal is confirmed; keep state/callback on any
                    // unregister or drain failure so close can retry it.
                    auto state = mnnvl_mount_states_.find(segment_id);
                    if (state == mnnvl_mount_states_.end()) {
                        LOG(ERROR) << "Missing MNNVL mount state for segment "
                                   << UuidToString(segment_id);
                        cleanup_failed = true;
                    } else {
                        state->second->publication_pending = false;
                        auto result = CleanupMnnvlMount(it->second);
                        cleanup_failed = !result;
                    }
                } else {
                    rc = transfer_engine_->unregisterLocalMemory(
                        reinterpret_cast<void*>(it->second.base));
                }
                if (rc != 0 && rc != ERR_ADDRESS_NOT_REGISTERED) {
                    LOG(ERROR)
                        << "Failed to unregister TE MR for graceful unmount: "
                        << rc;
                }
                if (!cleanup_failed) gracefully_unmounting_segments_.erase(it);
            }
            auto callback_it =
                graceful_unmount_cleanup_callbacks_.find(segment_id);
            if (!cleanup_failed &&
                callback_it != graceful_unmount_cleanup_callbacks_.end()) {
                cleanup_callback = std::move(callback_it->second);
                graceful_unmount_cleanup_callbacks_.erase(callback_it);
            }
        }
        if (!cleanup_failed) {
            if (cleanup_callback) cleanup_callback(segment_id);
            return;
        }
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
        std::string base = "unknown";
        {
            std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
            auto it = gracefully_unmounting_segments_.find(segment_id);
            if (it != gracefully_unmounting_segments_.end())
                base = std::to_string(it->second.base);
        }
        LOG(ERROR) << "Graceful unmount cleanup timeout, segment="
                   << UuidToString(segment_id) << ", base=" << base
                   << "; state retained until close, where the destructor "
                      "retries CleanupMnnvlMount before the backing is freed";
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

WeightRpcResult<WeightRevisionMetadata> Client::BeginWeightUpsert(
    const BeginWeightUpsertRequest& request) {
    return master_client_.BeginWeightUpsert(request);
}

WeightRpcResult<WeightLineageMetadata> Client::CommitWeightUpsert(
    const CommitWeightUpsertRequest& request) {
    return master_client_.CommitWeightUpsert(request);
}

WeightRpcResult<WeightLineageMetadata> Client::AbortWeightUpsert(
    const AbortWeightUpsertRequest& request) {
    return master_client_.AbortWeightUpsert(request);
}

WeightRpcResult<WeightLineageMetadata> Client::GetWeightLineage(
    const GetWeightLineageRequest& request) {
    return master_client_.GetWeightLineage(request);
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

void Client::SetDfsStorageBackend(
    std::shared_ptr<DistributedStorageBackend> backend) {
    dfs_storage_backend_ = std::move(backend);
    EnsureStorageControlPlaneStarted();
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

    // Fence Store-owned copy/move workers against strict segment cleanup.
    // Queued tasks must revalidate the range after acquiring this lock.
    // The lock is held while the data plane runs so cleanup cannot
    // unregister the source range mid-flight; every exit path releases it
    // before issuing master RPCs (cancellation queries stay under the
    // fence). Known limitation: mount and unmount bookkeeping serialize
    // behind in-flight copy/move I/O; a per-range pin would relax this but
    // is deferred until the strict cleanup contract has hardware coverage.
    std::unique_lock<std::mutex> segment_lock(mounted_segments_mutex_,
                                              std::defer_lock);
    auto release_fence = [&]() {
        if (segment_lock.owns_lock()) segment_lock.unlock();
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

        // Validate that source replica is in local memory. This must run
        // before the fence takes mounted_segments_mutex_: the predicate's
        // segment-name fallback acquires the same non-recursive mutex.
        if (!IsReplicaOnLocalMemory(source)) {
            LOG(ERROR) << "action=replica_" << action_name << "_failed"
                       << ", key=" << key
                       << ", error=source_replica_not_in_local_memory";
            revoke_lambda();
            return tl::unexpected(ErrorCode::REPLICA_NOT_IN_LOCAL_MEMORY);
        }

        if (protocol_ == "mnnvl") {
            segment_lock.lock();
            const auto& range =
                source.get_memory_descriptor().buffer_descriptor;
            auto covers = [&](const auto& entry) {
                const auto& segment = entry.second;
                auto state = mnnvl_mount_states_.find(entry.first);
                return state != mnnvl_mount_states_.end() &&
                       state->second->remountable &&
                       range.buffer_address_ >= segment.base &&
                       range.buffer_address_ - segment.base <= segment.size &&
                       range.size_ <= segment.size - (range.buffer_address_ -
                                                      segment.base);
            };
            // Revalidate under the lock: cleanup may have removed the
            // segment between the check above and acquiring the fence.
            if (std::none_of(mounted_segments_.begin(), mounted_segments_.end(),
                             covers) &&
                std::none_of(gracefully_unmounting_segments_.begin(),
                             gracefully_unmounting_segments_.end(), covers)) {
                release_fence();
                revoke_lambda();
                return tl::unexpected(ErrorCode::REPLICA_NOT_IN_LOCAL_MEMORY);
            }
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
            release_fence();
            return cancel_and_revoke();
        }
        if (task_id && slices.size() > 1 && target.is_memory_replica()) {
            uint64_t offset = 0;
            std::vector<Slice> chunk(1);
            for (const auto& slice : slices) {
                if (offset != 0 && IsTaskCancellationRequested(task_id)) {
                    release_fence();
                    return cancel_and_revoke();
                }
                chunk.front() = slice;
                if (TransferWriteRange(target, chunk, offset,
                                       TransferIntent::kMigration) !=
                    ErrorCode::OK) {
                    release_fence();
                    revoke_lambda();
                    return tl::unexpected(ErrorCode::TRANSFER_FAIL);
                }
                offset += slice.size;
            }
        } else if (TransferWrite(target, slices, TransferIntent::kMigration) !=
                   ErrorCode::OK) {
            release_fence();
            revoke_lambda();
            return tl::unexpected(ErrorCode::TRANSFER_FAIL);
        }
    }

    // The data plane is done: release the fence before the master-side
    // commit/revoke RPCs so segment bookkeeping is not blocked behind them.
    release_fence();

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
    // Covers both GetStorageConfig and the legacy GetFsdir fallback before
    // creating persistent storage, a transfer engine, or exported capacity.
    if (protocol_ == "mnnvl") {
        LOG(ERROR) << "MNNVL Store supports host-memory EGM only; "
                      "master-configured persistence is unsupported";
        return ErrorCode::INVALID_PARAMS;
    }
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

    const bool push = store::ForceReadViaWrite();
    const bool strict = push && store::ForceReadViaWriteStrict();
    struct Fragment {
        size_t entry;
        Slice slice;
        uint64_t base;
        uint64_t size;
        uint64_t offset;
    };
    struct Batch {
        std::string endpoint;
        std::vector<Fragment> fragments;
        std::optional<store::GatherReadBatchOperation> operation;
    };
    std::unordered_map<std::string, std::vector<Fragment>> groups;
    std::vector<Batch> pending;
    std::vector<std::pair<size_t, TransferFuture>> local;
    auto select_replica = MakeReadReplicaSelector();
    // Coalesce all fragments that need the native scatter path.
    ScatterRangeBuilder builder(fragment_count);
    std::vector<ScatterEntryState> entry_states(replicas.size());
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
                    entry_states[i].error = ErrorCode::INVALID_REPLICA;
                    break;
                }
                selected_replica = &selected;
            }
            const auto& handle =
                selected_replica->get_memory_descriptor().buffer_descriptor;
            const auto& slice = slices[i][j];
            const auto offset = src_offsets[i][j];
            if (!slice.size) continue;
            if (!slice.ptr || offset > handle.size_ ||
                slice.size > handle.size_ - offset ||
                handle.buffer_address_ > UINT64_MAX - offset - slice.size ||
                slice.size > static_cast<uint64_t>(INT64_MAX - transferred)) {
                entry_states[i].error = ErrorCode::INVALID_PARAMS;
                break;
            }
            transferred += static_cast<int64_t>(slice.size);
            if (push && CanUseLocalMemcpy(*selected_replica)) {
                std::vector<Slice> one{slice};
                auto future = transfer_submitter_->submitRangeRead(
                    *selected_replica, one, offset, intent);
                if (!future) {
                    entry_states[i].error = ErrorCode::TRANSFER_FAIL;
                    break;
                }
                local.emplace_back(i, std::move(*future));
            } else if (push && store::IsOwnerPushProtocol(handle.protocol_) &&
                       !handle.transport_endpoint_.empty()) {
                groups[handle.transport_endpoint_].push_back(
                    {i, slice, handle.buffer_address_, handle.size_, offset});
            } else if (strict) {
                entry_states[i].error = ErrorCode::TRANSFER_FAIL;
                break;
            } else {
                builder.Add(TransferRequest::READ, handle, slice, offset,
                            &entry_states[i]);
            }
        }
        results[i] = entry_states[i].error
                         ? tl::expected<int64_t, ErrorCode>(
                               tl::unexpected(*entry_states[i].error))
                         : tl::expected<int64_t, ErrorCode>(transferred);
    }

    // Submit every owner before waiting for completions. Keep the fragment
    // mapping so a rejected target can fall back without replaying siblings.
    for (auto& [endpoint, fragments] : groups) {
        std::erase_if(fragments,
                      [&](const auto& f) { return !results[f.entry]; });
        for (size_t begin = 0; begin < fragments.size();
             begin += store::kOwnerPushTargetsPerRpc) {
            size_t end = std::min(fragments.size(),
                                  begin + store::kOwnerPushTargetsPerRpc);
            std::vector<store::GatherReadTarget> targets;
            targets.reserve(end - begin);
            for (size_t j = begin; j < end; ++j) {
                const auto& f = fragments[j];
                targets.push_back({reinterpret_cast<uint64_t>(f.slice.ptr),
                                   f.slice.size,
                                   {{f.base + f.offset, f.slice.size}},
                                   1});
            }
            pending.push_back(
                {endpoint,
                 {fragments.begin() + begin, fragments.begin() + end},
                 SubmitGatherReadBatch(endpoint, targets)});
            if (strict && !pending.back().operation) {
                for (size_t j = end; j < fragments.size(); ++j)
                    results[fragments[j].entry] =
                        tl::unexpected(ErrorCode::TRANSFER_FAIL);
                break;
            }
        }
    }
    for (auto& [i, future] : local) {
        auto code = future.get();
        if (code != ErrorCode::OK && results[i])
            results[i] = tl::unexpected(code);
    }
    for (auto& batch : pending) {
        store::GatherReadBatchResult result;
        if (batch.operation) result = batch.operation->wait();
        for (size_t j = 0; j < batch.fragments.size(); ++j) {
            const auto& f = batch.fragments[j];
            const bool valid = result.drained() && !result.rejected() &&
                               result.targets.size() == batch.fragments.size();
            if (valid && result.targets[j].ok()) continue;
            if (!strict && (result.rejected() ||
                            (valid && result.targets[j].rejected()))) {
                builder.Add(TransferRequest::READ, batch.endpoint, f.base,
                            f.size, f.slice, f.offset, &entry_states[f.entry]);
            } else if (results[f.entry]) {
                results[f.entry] = tl::unexpected(ErrorCode::TRANSFER_FAIL);
            }
        }
    }

    CompleteScatterRanges(*this, builder, results, entry_states,
                          "Failed to submit batch range read",
                          "Batch range read scatter operation failed: ",
                          "Range read failed", intent);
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
    const bool strict = store::ForceReadViaWriteNoFallback();

    size_t fragment_count = 0;
    for (const auto& entry : slices) {
        fragment_count += entry.size();
    }

    ScatterRangeBuilder builder(fragment_count);
    std::vector<ScatterEntryState> entry_states(remote_bases.size());
    for (size_t i = 0; i < remote_bases.size(); ++i) {
        if (slices[i].size() != src_offsets[i].size()) {
            LOG(ERROR)
                << "BatchTransferReadOffloadRanges fragment count mismatch, "
                << "entry=" << i << ", slices=" << slices[i].size()
                << ", offsets=" << src_offsets[i].size();
            continue;
        }
        if (strict) {
            results[i] = tl::unexpected(ErrorCode::TRANSFER_FAIL);
            continue;
        }
        int64_t transferred = 0;
        for (size_t j = 0; j < slices[i].size(); ++j) {
            builder.Add(TransferRequest::READ, transfer_engine_addr,
                        remote_bases[i], remote_sizes[i], slices[i][j],
                        src_offsets[i][j], &entry_states[i]);
            transferred += static_cast<int64_t>(slices[i][j].size);
        }
        results[i] = transferred;  // optimistic; corrected on await
    }

    CompleteScatterRanges(*this, builder, results, entry_states,
                          "Failed to submit batch offload range read",
                          "Batch offload range read scatter operation failed: ",
                          "Offload range read failed");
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
    std::vector<ScatterEntryState> entry_states(replicas_per_entry.size());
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
                            dst_offsets[i][j], &entry_states[i]);
                submitted = true;
            }
        }
        if (!submitted) {
            results[i] = tl::unexpected(ErrorCode::INVALID_REPLICA);
            continue;
        }
        results[i] = transferred;  // optimistic; corrected on await
    }

    CompleteScatterRanges(*this, builder, results, entry_states,
                          "Failed to submit batch range write",
                          "Batch range write scatter operation failed: ",
                          "Range write failed", intent);
    return results;
}

struct Client::PiecePutPipeline {
    struct PendingPiecePut {
        size_t item_index{0};
        uint64_t length{0};
        std::optional<WriteToken> token{std::nullopt};
        ErrorCode error{ErrorCode::OK};
    };

    struct PiecePutBatch {
        std::vector<PendingPiecePut> pending;
        std::vector<PiecePutStartItem> start_items;
        std::optional<ReplicateConfig> request_config;
    };

    struct PieceTransferPlan {
        std::vector<size_t> pending_indices;
        std::vector<std::vector<Replica::Descriptor>> replicas;
        std::vector<std::vector<Slice>> slices;
        std::vector<std::vector<uint64_t>> offsets;
    };

    Client& client;

    std::vector<tl::expected<void, ErrorCode>> Run(
        std::span<const PutItem> items, const ReplicateConfig& client_config) {
        std::vector<tl::expected<void, ErrorCode>> results(
            items.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
        auto batch = Prepare(items, client_config, results);
        if (batch.pending.empty()) {
            return results;
        }
        auto plan = Start(items, batch, client_config, results);
        Transfer(plan, batch.pending);
        Finish(items, batch.pending, results);
        return results;
    }

    PiecePutBatch Prepare(std::span<const PutItem> items,
                          const ReplicateConfig& client_config,
                          std::vector<tl::expected<void, ErrorCode>>& results) {
        PiecePutBatch batch;
        if (client_config.HasPerKeyHints() &&
            !client_config.HasValidBatchPerKeyHints(items.size())) {
            return batch;
        }

        batch.pending.reserve(items.size());
        batch.start_items.reserve(items.size());
        for (size_t index = 0; index < items.size(); ++index) {
            const auto& item = items[index];
            const auto length = item.buffer.ValidatedTotalBytes();
            if (!length ||
                detail::ValidatePiecePutStartItem(
                    item.key, *length, item.target) != ErrorCode::OK) {
                results[index] = tl::unexpected(ErrorCode::INVALID_PARAMS);
                continue;
            }
            batch.start_items.push_back(PiecePutStartItem{
                .key = item.key,
                .size = *length,
                .target = item.target,
            });
            batch.pending.push_back(PendingPiecePut{
                .item_index = index,
                .length = *length,
            });
        }
        if (batch.pending.empty()) {
            return batch;
        }

        std::vector<size_t> active_indices;
        if (batch.pending.size() != items.size() &&
            client_config.HasPerKeyHints()) {
            active_indices.reserve(batch.pending.size());
            for (const auto& p : batch.pending) {
                active_indices.push_back(p.item_index);
            }
        }
        batch.request_config = client.PrepareBatchStartConfig(
            client_config, batch.pending.size(), active_indices,
            [&](size_t i) -> std::span<const Slice> {
                return items[batch.pending[i].item_index].buffer.slices;
            });
        return batch;
    }

    PieceTransferPlan Start(
        std::span<const PutItem> items, PiecePutBatch& batch,
        const ReplicateConfig& client_config,
        std::vector<tl::expected<void, ErrorCode>>& results) {
        const bool legacy_tcp_proto_forced = IsLegacyTcpProtoForced();
        std::unordered_map<std::string, std::optional<int>> tcp_proto_cache;
        auto lookup_tcp_proto_version =
            [metadata = client.transfer_engine_
                            ? client.transfer_engine_->getMetadata()
                            : nullptr,
             &tcp_proto_cache](
                const std::string& endpoint) -> std::optional<int> {
            if (!metadata) {
                return std::nullopt;
            }
            if (const auto it = tcp_proto_cache.find(endpoint);
                it != tcp_proto_cache.end()) {
                return it->second;
            }
            const auto target = metadata->getSegmentDescByName(endpoint);
            const std::optional<int> version =
                target ? std::optional<int>(target->tcp_proto_version)
                       : std::nullopt;
            tcp_proto_cache.emplace(endpoint, version);
            return version;
        };

        const auto& request_config =
            batch.request_config ? *batch.request_config : client_config;
        auto starts = client.master_client_.BatchPiecePutStart(
            batch.start_items, request_config);
        if (starts.size() != batch.pending.size()) {
            LOG(ERROR) << "BatchPiecePutStart response size mismatch: expected "
                       << batch.pending.size() << ", got " << starts.size();
        }
        PieceTransferPlan plan;
        for (size_t i = 0; i < batch.pending.size(); ++i) {
            auto& p = batch.pending[i];
            if (i >= starts.size()) {
                results[p.item_index] = tl::unexpected(ErrorCode::RPC_FAIL);
                continue;
            }
            if (!starts[i]) {
                results[p.item_index] = tl::unexpected(starts[i].error());
                continue;
            }
            auto& start = *starts[i];
            p.token = std::move(start.token);
            p.error = detail::ValidateAllocatedWriteReplicas(
                start.replicas, p.length, lookup_tcp_proto_version,
                legacy_tcp_proto_forced);
            if (p.error != ErrorCode::OK) {
                continue;
            }

            // Master already sliced PieceTarget descriptors to
            // `[base + offset, length)`, so each piece writes from offset 0.
            const auto& buffer = items[p.item_index].buffer;
            plan.pending_indices.push_back(i);
            plan.replicas.push_back(std::move(start.replicas));
            plan.slices.push_back(buffer.slices);
            plan.offsets.push_back(buffer.ZeroBasedOffsets());
        }
        return plan;
    }

    void Transfer(PieceTransferPlan& plan,
                  std::vector<PendingPiecePut>& pending) {
        if (plan.pending_indices.empty()) {
            return;
        }
        auto writes = client.BatchTransferWriteRanges(
            plan.replicas, plan.slices, plan.offsets);
        const size_t count = plan.pending_indices.size();
        if (writes.size() != count) {
            LOG(ERROR) << "BatchTransferWriteRanges result size mismatch: "
                       << "expected " << count << ", got " << writes.size();
        }
        for (size_t i = 0; i < count; ++i) {
            auto& p = pending[plan.pending_indices[i]];
            if (i >= writes.size()) {
                p.error = ErrorCode::TRANSFER_FAIL;
            } else if (!writes[i].has_value()) {
                p.error = writes[i].error();
            }
        }
    }

    void Finish(std::span<const PutItem> items,
                std::vector<PendingPiecePut>& pending,
                std::vector<tl::expected<void, ErrorCode>>& results) {
        std::vector<size_t> finish_idx;
        std::vector<PiecePutFinishRequest> finish_reqs;
        finish_idx.reserve(pending.size());
        finish_reqs.reserve(pending.size());
        for (size_t i = 0; i < pending.size(); ++i) {
            auto& p = pending[i];
            if (!p.token.has_value()) {
                continue;
            }
            const bool commit = (p.error == ErrorCode::OK);
            if (!commit) {
                results[p.item_index] = tl::unexpected(p.error);
            }
            finish_idx.push_back(i);
            finish_reqs.push_back(PiecePutFinishRequest{
                .token = std::move(*p.token),
                .commit = commit,
            });
        }
        if (finish_reqs.empty()) {
            return;
        }

        auto confirmed = client.master_client_.BatchPiecePutFinish(finish_reqs);
        if (confirmed.size() != finish_idx.size()) {
            LOG(ERROR) << "BatchPiecePutFinish response size mismatch: "
                       << "expected " << finish_idx.size() << ", got "
                       << confirmed.size();
        }

        std::vector<std::string> committed_keys;
        if (client.hot_cache_) {
            committed_keys.reserve(finish_idx.size());
        }
        for (size_t i = 0; i < finish_idx.size(); ++i) {
            const auto& p = pending[finish_idx[i]];
            if (p.error != ErrorCode::OK) {
                if (i >= confirmed.size()) {
                    LOG(WARNING)
                        << "BatchPiecePutFinish abort missing response for key="
                        << items[p.item_index].key;
                } else if (!confirmed[i]) {
                    LOG(WARNING) << "BatchPiecePutFinish abort failed for key="
                                 << items[p.item_index].key << ": "
                                 << toString(confirmed[i].error());
                }
                continue;
            }
            if (i >= confirmed.size()) {
                results[p.item_index] = tl::unexpected(ErrorCode::RPC_FAIL);
                continue;
            }
            results[p.item_index] = confirmed[i];
            if (client.hot_cache_ && results[p.item_index]) {
                committed_keys.push_back(items[p.item_index].key);
            }
        }
        if (client.hot_cache_ && !committed_keys.empty()) {
            client.hot_cache_->RemoveHotKeys(committed_keys);
        }
    }
};

std::vector<tl::expected<void, ErrorCode>> Client::BatchPut(
    std::span<const PutItem> items, const ReplicateConfig& config) {
    if (items.empty()) {
        return {};
    }
    const detail::PiecePutClientCaps client_caps{
        .has_transfer_engine = transfer_engine_ != nullptr,
        .protocol = protocol_,
        .is_using_tent = transfer_engine_ && transfer_engine_->isUsingTent(),
        .uses_kvcs = dfs_storage_backend_ && dfs_storage_backend_->UsesKvcs(),
        .object_checksum_enabled = object_checksum_enabled_,
        .legacy_tcp_proto_forced = IsLegacyTcpProtoForced(),
    };
    if (const auto reason = detail::CheckClientPiecePutSupport(client_caps)) {
        LOG(WARNING) << "BatchPut(PiecePut) not supported: " << *reason;
        return std::vector<tl::expected<void, ErrorCode>>(
            items.size(), tl::unexpected(ErrorCode::NOT_SUPPORTED));
    }
    if (const auto validation = detail::ValidatePiecePutConfig(config);
        !validation.ok()) {
        VLOG(1) << "BatchPut(PiecePut) rejected: " << toString(validation.error)
                << ", reason=" << validation.reason;
        return std::vector<tl::expected<void, ErrorCode>>(
            items.size(), tl::unexpected(validation.error));
    }

    const ReplicateConfig client_config = AttachHostId(config);
    return PiecePutPipeline{*this}.Run(items, client_config);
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
    std::vector<Slice>& slices, bool require_direct) {
    if (require_direct) {
        // The strict Put preflight accepts only direct MEMORY replicas.
        // One scatter submit covers all replicas so their writes overlap and
        // wait for physical completion collectively. Each replica keeps its
        // own entry so one failed replica does not mask another.
        std::vector<uint64_t> offsets;
        offsets.reserve(slices.size());
        uint64_t offset = 0;
        for (const auto& slice : slices) {
            offsets.push_back(offset);
            offset += slice.size;
        }
        std::vector<std::vector<Replica::Descriptor>> replicas_per_entry;
        std::vector<std::vector<Slice>> slices_per_entry;
        std::vector<std::vector<uint64_t>> offsets_per_entry;
        replicas_per_entry.reserve(replicas.size());
        slices_per_entry.reserve(replicas.size());
        offsets_per_entry.reserve(replicas.size());
        for (const auto& replica : replicas) {
            replicas_per_entry.push_back({replica});
            slices_per_entry.push_back(slices);
            offsets_per_entry.push_back(offsets);
        }
        auto transferred = BatchTransferWriteRanges(
            replicas_per_entry, slices_per_entry, offsets_per_entry);
        std::vector<std::pair<ReplicaType, ErrorCode>> results;
        results.reserve(transferred.size());
        for (const auto& result : transferred) {
            results.emplace_back(ReplicaType::MEMORY,
                                 result ? ErrorCode::OK : result.error());
        }
        return results;
    }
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
                                 std::vector<Slice>& slices) {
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
            task_running_.load() && !target_allocation_failed &&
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

TimerScheduler::Duration Client::RunStorageHeartbeatTick() {
    // How many failed pings before reconnecting via the HA coordinator
    constexpr int max_ping_fail_count = 3;
    // How long to wait for next ping after success
    constexpr auto success_ping_interval = std::chrono::milliseconds(1000);
    // How long to wait for next ping after failure
    constexpr auto fail_ping_interval = std::chrono::milliseconds(1000);

    auto& state = *storage_heartbeat_state_;

    auto remount_segment = [this]() {
        // This lock must be held until the remount rpc is finished,
        // otherwise there will be corner cases, e.g., a segment is
        // unmounted successfully first, and then remounted again in
        // this thread.
        std::lock_guard<std::mutex> lock(mounted_segments_mutex_);
        std::vector<Segment> segments;
        for (auto it : mounted_segments_) {
            auto& segment = it.second;
            if (protocol_ == "mnnvl") {
                auto state = mnnvl_mount_states_.find(segment.id);
                if (state == mnnvl_mount_states_.end() ||
                    !state->second->remountable)
                    continue;
            }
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

    // Join the remount segment thread if it is ready
    if (state.remount_segment_future.valid() &&
        state.remount_segment_future.wait_for(std::chrono::seconds(0)) ==
            std::future_status::ready) {
        state.remount_segment_future = std::future<void>();
    }
    auto ping_result = metrics_ ? metrics_->master_heartbeat_metric.ObservePing(
                                      [this] { return master_client_.Ping(); })
                                : master_client_.Ping();
    if (ping_result) {
        // Skip refreshes while a publication is still in flight.
        if (state.gather_refresh_done.load()) {
            if (state.gather_refresh_thread.joinable()) {
                state.gather_refresh_thread.join();
            }
            std::string endpoint;
            {
                std::lock_guard<std::mutex> lock(gather_endpoint_mutex_);
                endpoint = gather_endpoint_;
            }
            if (!endpoint.empty()) {
                state.gather_refresh_done.store(false);
                state.gather_refresh_thread =
                    std::thread([this, endpoint = std::move(endpoint),
                                 &done = state.gather_refresh_done] {
                        try {
                            (void)master_client_.PublishGatherEndpoint(
                                GetSegmentEndpoint(), endpoint);
                        } catch (const std::exception& e) {
                            LOG(WARNING)
                                << "Failed to refresh gather endpoint: "
                                << e.what();
                        }
                        done.store(true);
                    });
            }
        }
        // Reset ping failure count
        state.ping_fail_count = 0;
        last_ping_success_.store(true);
        auto& ping_response = ping_result.value();
        if (ping_response.client_status == ClientStatus::NEED_REMOUNT &&
            !state.remount_segment_future.valid()) {
            // Ensure at most one remount segment thread is running
            state.remount_segment_future =
                std::async(std::launch::async, remount_segment);
        } else if ((segment_desc_publish_pending_.load() ||
                    rpc_meta_publish_pending_.load()) &&
                   !state.remount_segment_future.valid()) {
            // Serialize retries with remount so an older attempt cannot
            // clear the pending status of a newer publication.
            state.remount_segment_future =
                std::async(std::launch::async, retry_metadata);
        }

        return success_ping_interval;
    }

    state.ping_fail_count++;
    last_ping_success_.store(false);
    if (state.ping_fail_count < max_ping_fail_count) {
        LOG(ERROR) << "Failed to ping master";
        return fail_ping_interval;
    }

    // Exceeded ping failure threshold. Reconnect based on mode.
    if (leader_coordinator_) {
        LOG(ERROR) << "Failed to ping master for " << state.ping_fail_count
                   << " times; fetching latest master view and reconnecting";
        auto current_view = leader_coordinator_->ReadCurrentView();
        if (!current_view) {
            LOG(ERROR) << "Failed to get new master view: "
                       << toString(current_view.error());
            return fail_ping_interval;
        }
        if (!current_view.value().has_value()) {
            LOG(WARNING) << "No active master view is published yet";
            return fail_ping_interval;
        }

        const auto& next_view = current_view.value().value();
        auto err = SwitchLeader(next_view);
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "Failed to connect to master "
                       << next_view.leader_address << ": " << toString(err);
            return fail_ping_interval;
        }

        LOG(INFO) << "Reconnected to master " << next_view.leader_address;
        state.ping_fail_count = 0;
    } else {
        const std::string current_master_address = direct_master_address_;
        LOG(ERROR) << "Failed to ping master for " << state.ping_fail_count
                   << " times (non-HA); reconnecting to "
                   << current_master_address;
        auto err = ConnectMasterEndpoint(current_master_address);
        if (err != ErrorCode::OK) {
            LOG(ERROR) << "Reconnect failed to " << current_master_address
                       << ": " << toString(err);
            return fail_ping_interval;
        }
        LOG(INFO) << "Reconnected to master " << current_master_address;
        last_ping_success_.store(true);
        state.ping_fail_count = 0;
    }
    return TimerScheduler::Duration::zero();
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
    if (protocol_ == "mnnvl") {
        // Plain host cache buffers are not exported EGM replicas. Keep both
        // single and batch reads on the original MNNVL-addressable replica.
        LOG(WARNING)
            << "Local hot cache is disabled for MNNVL EGM; ignoring "
               "MC_STORE_LOCAL_HOT_CACHE_SIZE and reading EGM replicas";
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
        // Hot cache never initializes under MNNVL (early return above), so
        // the buffer is always ordinary host memory registered local-only.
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
    // StopStoreWorkers() resets the handler but keeps the cache object, so
    // both must be present before submitting a writeback, and a stale epoch
    // must not repopulate a stopped cache.
    if (!token.cache_epoch ||
        !(hot_cache_ && hot_cache_handler_ && replica.is_memory_replica())) {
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

std::shared_ptr<store::GatherReadClient> Client::GatherReadClientPool::Reserve(
    const std::string& owner, std::shared_ptr<TransferEngine> engine,
    MasterClient& master, ThreadPool& workers) {
    using Clock = std::chrono::steady_clock;
    const auto deadline =
        Clock::now() + store::GetOwnerPushSettings().wait_timeout;
    // Drop old sessions outside the pool mutex (close can initiate an RPC).
    std::vector<std::shared_ptr<store::GatherReadClient>> discarded;
    std::unique_lock lock(mutex);
    if (!refreshing && Clock::now() >= refresh_at) {
        struct RefreshGuard {
            GatherReadClientPool& pool;
            std::unique_lock<std::mutex>& lock;
            ~RefreshGuard() {
                if (!lock.owns_lock()) lock.lock();
                pool.refreshing = false;
                pool.cv.notify_all();
            }
        } guard{*this, lock};
        refreshing = true;
        lock.unlock();
        auto discovered = master.ResolveGatherEndpoint(owner);
        lock.lock();
        const std::string resolved = discovered ? *discovered : endpoint;
        if (resolved != endpoint) {
            ++generation;
            discarded.swap(clients);
            endpoint = resolved;
            prewarming = false;
            prewarm_retry_at = {};
        }
        refresh_at =
            Clock::now() +
            std::chrono::seconds(!discovered || endpoint.empty() ? 5 : 30);
    }

    auto prewarm = [&] {
        prewarming = true;
        workers.enqueue([weak = weak_from_this(), engine, owner,
                         target = endpoint, epoch = generation] {
            for (;;) {
                auto pool = weak.lock();
                if (!pool) return;
                {
                    std::lock_guard guard(pool->mutex);
                    if (pool->stopping || epoch != pool->generation) return;
                    if (pool->clients.size() >= pool->target_clients) {
                        pool->prewarming = false;
                        pool->cv.notify_all();
                        return;
                    }
                }
                std::shared_ptr<store::GatherReadClient> client;
                try {
                    client = std::make_shared<store::GatherReadClient>(
                        engine, target, store::OwnerPushExecTimeout(), owner);
                } catch (const std::exception& e) {
                    std::lock_guard guard(pool->mutex);
                    if (epoch != pool->generation || pool->stopping) return;
                    pool->prewarming = false;
                    pool->refresh_at = pool->prewarm_retry_at =
                        Clock::now() + std::chrono::seconds(5);
                    pool->cv.notify_all();
                    LOG_EVERY_N(WARNING, 100) << "Gather connect failed for "
                                              << owner << ": " << e.what();
                    return;
                }
                client->setOnRelease([weak] {
                    if (auto pool = weak.lock()) {
                        // Pair with reserve + wait under the same mutex.
                        std::lock_guard guard(pool->mutex);
                        pool->cv.notify_all();
                    }
                });
                std::lock_guard guard(pool->mutex);
                if (pool->stopping || epoch != pool->generation) return;
                pool->clients.push_back(std::move(client));
                pool->cv.notify_all();
            }
        });
    };

    while (!stopping) {
        if (!refreshing && endpoint.empty()) return {};
        std::erase_if(clients, [&](auto& client) {
            if (!client->retired()) return false;
            discarded.push_back(client);
            return true;
        });
        if (!endpoint.empty() && !prewarming &&
            clients.size() < target_clients && Clock::now() >= prewarm_retry_at)
            prewarm();
        for (auto& client : clients)
            if (client->tryReserve()) return client;
        if ((!refreshing && !prewarming && clients.empty()) ||
            Clock::now() >= deadline)
            return {};
        cv.wait_until(lock, deadline);
    }
    return {};
}

std::optional<store::GatherReadOperation> Client::SubmitGatherRead(
    const std::string& endpoint,
    const std::vector<store::GatherReadRange>& ranges, void* destination,
    size_t capacity) {
    size_t bytes = 0;
    for (const auto& range : ranges) {
        if (range.length > capacity - bytes) return std::nullopt;
        bytes += range.length;
    }
    auto batch = SubmitGatherReadBatch(
        endpoint, {{reinterpret_cast<uint64_t>(destination), bytes, ranges,
                    ranges.size() <= 8 ? uint8_t{1} : uint8_t{0}}});
    if (!batch) return std::nullopt;
    return store::GatherReadOperation(std::move(*batch));
}

void Client::GatherOutputs::add(const std::shared_ptr<BufferHandle>& buffer) {
    const auto address = reinterpret_cast<uintptr_t>(buffer->ptr());
    addresses.push_back(address);
    std::lock_guard lock(client.gather_clients_mutex_);
    client.gather_outputs_.emplace(address, buffer);
}

Client::GatherOutputs::~GatherOutputs() {
    if (addresses.empty()) return;
    std::lock_guard lock(client.gather_clients_mutex_);
    for (auto address : addresses) client.gather_outputs_.erase(address);
}

// Called under gather_clients_mutex_. Registration alone does not prevent
// the caller from reusing a borrowed pointer after a failed fence.
std::shared_ptr<void> Client::RetainGatherOutputs(
    const std::vector<store::GatherReadTarget>& targets) const {
    if (gather_outputs_.empty()) return {};
    std::vector<std::shared_ptr<BufferHandle>> handles;
    for (const auto& target : targets) {
        auto it = gather_outputs_.upper_bound(target.destination);
        if (it == gather_outputs_.begin()) return {};
        --it;
        const auto& handle = it->second;
        const auto offset = target.destination - it->first;
        if (offset >= handle->size() ||
            target.capacity > handle->size() - offset)
            return {};
        if (targets.size() == 1) return handle;
        if (handles.empty() || handles.back() != handle)
            handles.push_back(handle);
    }
    return std::make_shared<decltype(handles)>(std::move(handles));
}

std::optional<store::GatherReadBatchOperation> Client::SubmitGatherReadBatch(
    const std::string& endpoint,
    const std::vector<store::GatherReadTarget>& targets) {
    if (endpoint.empty() || targets.empty() ||
        targets.size() > store::kOwnerPushTargetsPerRpc ||
        !SupportsGatherRead())
        return std::nullopt;
    std::shared_ptr<GatherReadClientPool> pool;
    std::shared_ptr<void> lifetime;
    std::shared_ptr<store::GatherReadStagingPool> staging;
    {
        std::lock_guard lock(gather_clients_mutex_);
        lifetime = RetainGatherOutputs(targets);
        if (!lifetime) {
            if (!gather_staging_)
                gather_staging_ =
                    std::make_shared<store::GatherReadStagingPool>(
                        transfer_engine_);
            staging = gather_staging_;
        }
        if (!gather_prewarm_)
            gather_prewarm_ = std::make_unique<ThreadPool>(
                store::GetOwnerPushSettings().prewarm_threads);
        auto& slot = gather_clients_[endpoint];
        if (!slot) {
            slot = std::make_shared<GatherReadClientPool>();
            slot->target_clients = store::GetOwnerPushSettings().clients;
        }
        pool = slot;
    }
    auto client = pool->Reserve(endpoint, transfer_engine_, master_client_,
                                *gather_prewarm_);
    if (!client) return std::nullopt;
    if (lifetime)
        return client->submitReservedGatherReadBatch(targets,
                                                     std::move(lifetime));
    return client->submitReservedStagedBatch(targets, *staging);
}

}  // namespace mooncake
