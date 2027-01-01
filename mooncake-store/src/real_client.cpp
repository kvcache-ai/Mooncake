#include <unistd.h>
#include <fcntl.h>
#include <sys/mman.h>
#include <numa.h>
#include <numaif.h>
#include <pthread.h>
#include <signal.h>
#include <thread>
#include <stop_token>

#include <asio/executor_work_guard.hpp>
#include <asio/io_context.hpp>
#include <asio/post.hpp>
#include <asio/strand.hpp>
#include <asio/thread_pool.hpp>
#include <gflags/gflags.h>
#include <dlfcn.h>  // for dlsym (Python detection)
#include <cstdlib>  // for atexit
#include <cstring>
#include <algorithm>
#include <atomic>
#include <climits>
#include <condition_variable>
#include <functional>
#include <future>
#include <limits>
#include <map>
#include <mutex>
#include <new>
#include <optional>
#include <span>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "real_client.h"
#include "http_body_limit.h"
#include "embedded_master.h"
#include "environ.h"
#include "environment_variables.h"
#include "common/client_buffer_allocation.h"
#include "common/mmap_aligned.h"
#include "registered_pinned_memory.h"
#include "client_buffer.h"
#include "replica_selection.h"
#include "batch_read_fanout.h"
#include "offload_read_scheduler.h"
#include "common.h"
#include "config.h"
#include "config/distributed_storage_config.h"
#include "config/rpc_protocol_config.h"
#include "store_rpc_client_io_context.h"
#include "offload_read_executor_config.h"
#include "bool_parser.h"
#include "client_auto_port_config.h"
#include "config/cxl_segment_config.h"
#include "config/egm_store_pool_config.h"
#include "config/hugepage_config.h"
#include "integer_parser.h"
#include "mutex.h"
#include "rpc_helper.h"
#include "types.h"
#include "common/network.h"
#include "common/result.h"
#include "rpc_types.h"
#include "file_storage.h"
#include "device/accelerator_registry.h"
#include "default_config.h"
#include "uds_transport.h"
#include "device/cuda_ipc_buffer.h"
#include "shm_helper.h"
#include "memory_location.h"
#include "nof/nof_runtime.h"
#include "version.h"
#include "transport/nvlink_transport/nvlink_host_numa_allocation.h"
#if defined(USE_ASCEND_DIRECT) || defined(USE_MEMFABRIC)
#include "acl/acl_rt.h"
#endif
#ifdef USE_ASCEND_DIRECT
#include "transport/ascend_transport/ascend_direct_transport/context_manager.h"
#endif
#ifdef USE_CUDA
#include <cuda_runtime.h>
#endif
#ifdef USE_INTRA_NVLINK
#include "gpu_vendor/intra_nvlink.h"
#endif
#if defined(USE_ASCEND_DIRECT) || defined(USE_UBSHMEM)
#include "ascend_allocator.h"
#endif
#ifdef USE_MEMFABRIC
#include "memfabric_allocator.h"
#endif

DEFINE_bool(enable_http_server, false,
            "Enable embedded HTTP server for health check and metrics.");
DEFINE_int32(http_port, 9300,
             "Port for client HTTP server "
             "(only effective when --enable_http_server=true).");

namespace mooncake {

class RealClient::OffloadReadThreadPool {
   public:
    OffloadReadThreadPool(size_t thread_count, const char *thread_name)
        : io_ctx_(static_cast<int>(std::max<size_t>(thread_count, 1))),
          work_guard_(asio::make_work_guard(io_ctx_)) {
        const size_t count = std::max<size_t>(thread_count, 1);
        workers_.reserve(count);
        try {
            for (size_t i = 0; i < count; ++i) {
                workers_.emplace_back([this, thread_name] {
#if defined(__linux__)
                    if (thread_name != nullptr && *thread_name != '\0') {
                        (void)pthread_setname_np(pthread_self(), thread_name);
                    }
#else
                    (void)thread_name;
#endif
                    io_ctx_.run();
                });
            }
        } catch (...) {
            Stop();
            throw;
        }
    }

    ~OffloadReadThreadPool() { Stop(); }

    OffloadReadThreadPool(const OffloadReadThreadPool &) = delete;
    OffloadReadThreadPool &operator=(const OffloadReadThreadPool &) = delete;

    asio::io_context::executor_type executor() noexcept {
        return io_ctx_.get_executor();
    }

    void Stop() noexcept {
        // Reset the initial work guard without calling io_ctx_.stop() so all
        // already-posted tasks execute to completion before io_ctx_.run()
        // returns on each worker thread, never stranding an awaiting coroutine.
        work_guard_.reset();
        for (auto &worker : workers_) {
            if (worker.joinable()) {
                worker.join();
            }
        }
        workers_.clear();
    }

   private:
    asio::io_context io_ctx_;
    std::optional<asio::executor_work_guard<asio::io_context::executor_type>>
        work_guard_;
    std::vector<std::thread> workers_;
};

RealClient::OffloadReadThreadPool *RealClient::GetOrCreateOffloadReadPool() {
    if (auto *fast = offload_read_pool_fast_.load(std::memory_order_acquire)) {
        return fast;
    }
    std::lock_guard lock(offload_read_pool_mutex_);
    if (!offload_read_pool_) {
        const auto env_value = Environ::Process().Get(
            FileStorageEnvironmentVariables::MOONCAKE_OFFLOAD_READ_IO_THREADS
                .name);
        const char *value = env_value ? env_value->c_str() : nullptr;
        const uint32_t default_threads = detail::DefaultOffloadReadIoThreads();
        const auto configured =
            detail::ParseOffloadReadIoThreads(value, default_threads);
        const auto threads = configured.value_or(default_threads);
        if (!configured) {
            LOG(WARNING) << "Invalid MOONCAKE_OFFLOAD_READ_IO_THREADS; using "
                         << threads << " threads";
        }
        try {
            offload_read_pool_ = std::make_unique<OffloadReadThreadPool>(
                threads, "mc_offload_rd");
            offload_read_pool_fast_.store(offload_read_pool_.get(),
                                          std::memory_order_release);
        } catch (const std::exception &e) {
            LOG(ERROR) << "Failed to initialize offload read thread pool: "
                       << e.what();
            return nullptr;
        }
    }
    return offload_read_pool_.get();
}

RealClient::OffloadReadThreadPool *RealClient::GetOrCreateOffloadVerifyPool() {
    if (auto *fast =
            offload_verify_pool_fast_.load(std::memory_order_acquire)) {
        return fast;
    }
    std::lock_guard lock(offload_read_pool_mutex_);
    if (!offload_verify_pool_) {
        try {
            offload_verify_pool_ = std::make_unique<OffloadReadThreadPool>(
                detail::kOffloadVerifyIoThreads, "mc_offload_vf");
            offload_verify_pool_fast_.store(offload_verify_pool_.get(),
                                            std::memory_order_release);
        } catch (const std::exception &e) {
            LOG(ERROR) << "Failed to initialize offload verify thread pool: "
                       << e.what();
            return nullptr;
        }
    }
    return offload_verify_pool_.get();
}

void RealClient::StopOffloadReadPool() {
    std::unique_ptr<OffloadReadThreadPool> pool;
    {
        std::lock_guard lock(offload_read_pool_mutex_);
        offload_read_pool_fast_.store(nullptr, std::memory_order_release);
        pool = std::move(offload_read_pool_);
    }
    if (pool) {
        pool->Stop();
    }
}

void RealClient::StopOffloadVerifyPool() {
    std::unique_ptr<OffloadReadThreadPool> pool;
    {
        std::lock_guard lock(offload_read_pool_mutex_);
        offload_verify_pool_fast_.store(nullptr, std::memory_order_release);
        pool = std::move(offload_verify_pool_);
    }
    if (pool) {
        pool->Stop();
    }
}

tl::expected<void, ErrorCode>
RealClient::InitFileStorageAndOpenOffloadAdmission(
    std::chrono::milliseconds drain_log_interval) {
    auto rollback_failed_init = [this, drain_log_interval]() {
        offload_rpc_drain_.set_admitting(false);
        if (client_) {
            client_->SetColdWriteHandler({});
        }
        StopColdWrites();
        if (file_storage_) {
            // Unregister LOCAL_DISK and sweep any partially published
            // ScanMeta() replicas on Master before closing offload_rpc_server_
            // so Master never routes readers to a closed port.
            file_storage_->UnmountLocalDiskForRollback();
        }
        // Drain all in-flight offload read/verify/prefetch/cold-write RPCs to 0
        // so no new staging leases can be handed out and worker continuations
        // finish on a live rpc_exec.
        while (!offload_rpc_drain_.drain_for(drain_log_interval)) {
            LOG(WARNING) << "Waiting for in-flight offload RPCs to drain "
                            "after failed FileStorage init";
        }
        StopColdWrites();
        // Keep offload_rpc_server_ and release_offload_buffer open until any
        // staging buffer leases already granted during ScanMeta() are released
        // by remote readers or expire, before Shutdown() unregisters staging.
        if (file_storage_) {
            file_storage_->WaitForActiveBufferLeases();
        }
        while (!offload_release_drain_.drain_for(drain_log_interval)) {
            LOG(WARNING) << "Waiting for in-flight offload buffer releases "
                            "after failed FileStorage init";
        }
        if (offload_rpc_server_) {
            offload_rpc_server_->stop();
            offload_rpc_server_.reset();
        }
        StopOffloadReadPool();
        StopOffloadVerifyPool();
        if (file_storage_) {
            auto shutdown_result = file_storage_->Shutdown();
            if (!shutdown_result) {
                storage_shutdown_error_ = shutdown_result.error();
            }
            file_storage_.reset();
        }
        this->local_rpc_addr.clear();
        this->offload_rpc_port_ = 0;
    };

    // Open RPC admission inside FileStorage::Init() right after staging memory
    // registration, backend initialization, and local disk mounting succeed,
    // immediately before ScanMeta() publishes local_rpc_addr to Master so
    // warm-restart readers never hit a closed gate.
    tl::expected<void, ErrorCode> init_result;
    try {
        init_result = file_storage_->Init([this] {
            offload_release_drain_.set_admitting(true);
            offload_rpc_drain_.set_admitting(true);
        });
    } catch (const std::exception &e) {
        LOG(ERROR) << "FileStorage::Init threw exception: " << e.what();
        rollback_failed_init();
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    } catch (...) {
        LOG(ERROR) << "FileStorage::Init threw unknown exception";
        rollback_failed_init();
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (!init_result) {
        LOG(ERROR) << "file storage init failed with error: "
                   << init_result.error();
        rollback_failed_init();
        return init_result;
    }
    return {};
}

namespace {
constexpr std::chrono::seconds kIpcRequestRecvTimeout{5};

std::string CudaAllocationKey(const CudaIpcBufferHandle &handle) {
    std::string key(reinterpret_cast<const char *>(handle.device_uuid.data()),
                    handle.device_uuid.size());
    key.append(reinterpret_cast<const char *>(handle.handle.data()),
               handle.handle.size());
    return key;
}

// Unconditionally hops execution back to the caller's executor even if the
// coroutine's cancellation slot was signaled while blocked on a worker thread.
// Unlike async_simple::coro::Yield{}, await_ready() does not short-circuit on
// cancellation so unwinding and coro_rpc cleanup always run on the I/O thread.
struct RescheduleOnExecutor {
    async_simple::Executor *executor;

    auto coAwait(async_simple::Executor *) const noexcept { return *this; }
    bool await_ready() const noexcept { return executor == nullptr; }
    bool await_suspend(std::coroutine_handle<> handle) const noexcept {
        try {
            return executor->schedule(std::move(handle));
        } catch (...) {
            return false;
        }
    }
    void await_resume() const noexcept {}
};

size_t DivideRoundUp(size_t value, size_t divisor) {
    return value / divisor + (value % divisor != 0);
}

size_t GetNextSegmentSize(size_t remaining,
                          const std::optional<size_t> &split_limit,
                          size_t alignment) {
    if (!split_limit.has_value()) return remaining;
    const size_t aligned_limit = (*split_limit / alignment) * alignment;
    if (aligned_limit == 0) return 0;
    const size_t segment_count = DivideRoundUp(remaining, aligned_limit);
    const size_t balanced_size = DivideRoundUp(remaining, segment_count);
    return std::min(remaining,
                    DivideRoundUp(balanced_size, alignment) * alignment);
}

bool IsHostStoreSegmentProtocol(const std::string &protocol) {
    return protocol.empty() || protocol == "tcp" || protocol == "rdma" ||
           protocol == "efa" || protocol == "cxi" || protocol == "rpc_only";
}

#ifdef USE_ASCEND_DIRECT
// Split standalone store capacity across NPUs: cap each mount at total/n.
size_t AgentModeStoreChunkCap(size_t total_size) {
    return ascend_agent_mode_store_chunk_cap(total_size);
}

bool RestoreAgentModeDeviceZero() {
    if (!ContextManager::getInstance().setCurrentContext(0)) {
        LOG(ERROR) << "Failed to restore current context for device 0";
        return false;
    }
    return true;
}

void *AllocateAscendStoreSegment(size_t segment_size,
                                 const std::string &protocol, bool use_hugepage,
                                 bool defer_hugetlb, bool prefer_host_mmap,
                                 size_t *mapped_size) {
    size_t actual_size = 0;
    AscendHostAllocFn host_alloc = nullptr;
    size_t host_align = 0;
    size_t alloc_size = segment_size;
    if (use_hugepage && protocol != "ubshmem" &&
        !globalConfig().ascend_use_fabric_mem) {
        host_align = get_hugepage_size_from_env();
        alloc_size = align_up(segment_size, host_align);
        host_alloc =
            static_cast<AscendHostAllocFn>(allocate_buffer_mmap_memory);
    }
    void *ptr = ascend_allocate_memory_best_effort(
        alloc_size, protocol, &actual_size, host_alloc, host_align,
        defer_hugetlb, prefer_host_mmap);
    if (ptr != nullptr) {
        *mapped_size = actual_size;
    }
    return ptr;
}
#endif

std::shared_ptr<RegisteredPinnedRegion> TryPinStoreSegment(
    void *ptr, size_t size, const std::string &protocol,
    const char *segment_owner) {
    if (!IsHostStoreSegmentProtocol(protocol)) return nullptr;
    return RegisteredPinnedMemoryManager::instance().try_pin(
        ptr, size,
        std::string("Store segment ") + segment_owner +
            " protocol=" + protocol);
}

bool ReleasePinnedRegionForFree(
    std::shared_ptr<RegisteredPinnedRegion> &pinned_region,
    const char *segment_owner) {
    if (!pinned_region) return true;
    const bool safe_to_free = pinned_region->release();
    pinned_region.reset();
    if (!safe_to_free) {
        LOG(ERROR) << "Leaking " << segment_owner
                   << " backing memory because cudaHostUnregister failed";
    }
    return safe_to_free;
}

bool ReleasePinnedRegionsForFree(
    std::vector<std::shared_ptr<RegisteredPinnedRegion>> &pinned_regions,
    const char *segment_owner) {
    bool safe_to_free = true;
    for (auto &pinned_region : pinned_regions) {
        safe_to_free &=
            ReleasePinnedRegionForFree(pinned_region, segment_owner);
    }
    pinned_regions.clear();
    return safe_to_free;
}

template <typename T>
std::vector<int> ToPyResults(
    const std::vector<tl::expected<T, ErrorCode>> &results) {
    std::vector<int> converted;
    converted.reserve(results.size());
    for (const auto &result : results) converted.push_back(to_py_ret(result));
    return converted;
}

tl::expected<std::vector<std::vector<Slice>>, ErrorCode>
BuildNestedSlicesFromBuffers(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes) {
    if (keys.size() != all_buffers.size() ||
        all_buffers.size() != all_sizes.size()) {
        LOG(ERROR) << "Mismatched sizes for keys, buffers, and sizes";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::vector<std::vector<Slice>> batched_slices(keys.size());
    for (size_t i = 0; i < all_buffers.size(); ++i) {
        const auto &buffers = all_buffers[i];
        const auto &sizes = all_sizes[i];
        if (buffers.size() != sizes.size()) {
            LOG(ERROR) << "Mismatched buffers and sizes of key:" << keys[i];
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        batched_slices[i].reserve(buffers.size());
        for (size_t j = 0; j < buffers.size(); ++j) {
            batched_slices[i].emplace_back(Slice{buffers[j], sizes[j]});
        }
    }
    return batched_slices;
}

tl::expected<std::vector<Slice>, ErrorCode> StageWriteSlices(
    const std::shared_ptr<ClientBufferAllocator> &allocator,
    const std::vector<Slice> &slices,
    std::vector<BufferHandle> &staging_handles) {
    if (!allocator) {
        LOG(ERROR) << "Client buffer allocator is not provided";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    size_t total_size = 0;
    for (const auto &slice : slices) {
        if (slice.size > std::numeric_limits<size_t>::max() - total_size) {
            return tl::unexpected(ErrorCode::BUFFER_OVERFLOW);
        }
        total_size += slice.size;
    }
    auto allocation = allocator->allocate(total_size);
    if (!allocation) {
        return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }

    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    char *destination = static_cast<char *>(allocation->ptr());
    std::vector<Slice> staged_slices;
    staged_slices.reserve(slices.size());
    size_t offset = 0;
    for (const auto &slice : slices) {
        if (!runtime_accelerator.CopyToHost(destination + offset, slice.ptr,
                                            slice.size)) {
            LOG(ERROR) << "Failed to stage non-local write buffer";
            return tl::unexpected(ErrorCode::TRANSFER_FAIL);
        }
        staged_slices.emplace_back(destination + offset, slice.size);
        offset += slice.size;
    }
    staging_handles.emplace_back(std::move(*allocation));
    return staged_slices;
}

// prefer_alloc_in_same_node on the multi-buffer APIs selects group-by-target.
// Ascend protocols group by default when the caller leaves that flag false.
bool GroupMultiBufferTransfers(const std::string &protocol,
                               bool prefer_alloc_in_same_node) {
    return prefer_alloc_in_same_node || protocol == "ascend" ||
           protocol == "ascend_direct";
}

using BatchWriteMethod = std::vector<tl::expected<void, ErrorCode>> (Client::*)(
    const std::vector<ObjectKey> &, std::vector<std::vector<Slice>> &,
    const ReplicateConfig &, const Client::WriteBufferStager &, bool);

std::vector<tl::expected<void, ErrorCode>> BatchWriteFromMultiBuffers(
    const std::shared_ptr<Client> &client, const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const ReplicateConfig &config,
    const std::shared_ptr<ClientBufferAllocator> &allocator,
    bool stage_nonlocal, BatchWriteMethod write) {
    if (!client) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    auto batched_slices =
        BuildNestedSlicesFromBuffers(keys, all_buffers, all_sizes);
    if (!batched_slices) {
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(batched_slices.error()));
    }

    std::vector<BufferHandle> staging_handles;
    staging_handles.reserve(stage_nonlocal ? keys.size() : 0);
    Client::WriteBufferStager stager;
    if (stage_nonlocal) {
        stager = [&](const std::vector<Slice> &slices) {
            return StageWriteSlices(allocator, slices, staging_handles);
        };
    }
    const bool group_by_target = GroupMultiBufferTransfers(
        client->GetProtocol(), config.prefer_alloc_in_same_node);
    return ((*client).*write)(keys, batched_slices.value(), config, stager,
                              group_by_target);
}

// Backing slot for RealClient::SetNofRuntimeFactoryForTesting.
std::function<NofRuntime()> &NofRuntimeFactoryForTestingSlot() {
    static std::function<NofRuntime()> factory;
    return factory;
}

// Backing slot for RealClient::SetTeUnregisterHookForTesting.
std::function<tl::expected<void, ErrorCode>(void *)> &
TeUnregisterHookForTestingSlot() {
    static std::function<tl::expected<void, ErrorCode>(void *)> hook;
    return hook;
}

#ifdef USE_ASCEND_DIRECT
bool checkAcl(aclError result, const char *message) {
    if (result != ACL_ERROR_NONE) {
        const char *errMsg = aclGetRecentErrMsg();
        LOG(ERROR) << message << " (Error code: " << result << " - " << errMsg
                   << ")";
        return false;
    }
    return true;
}

tl::expected<void, ErrorCode> set_context_if_needed(const std::string &protocol,
                                                    int32_t physical_device_id,
                                                    const char *action) {
    if (protocol != "ascend" || !globalConfig().ascend_agent_mode) {
        return {};
    }
    if (physical_device_id == kInvalidPhysicalDeviceId) {
        LOG(ERROR) << "Missing physical device id for " << action;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!ContextManager::getInstance().setCurrentContextByPhysicalId(
            physical_device_id)) {
        LOG(ERROR) << "Failed to set current context for physical device "
                   << physical_device_id << " during " << action;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return {};
}

// DummyClient copy RPCs do not carry device_id; setup_dummy already stored it
// on each mapped SHM. Use that so the RPC thread has an ACL context before TE
// submitTransfer / aclrtGetDevice.
template <typename MappedShms>
tl::expected<void, ErrorCode> set_context_from_dummy_shms(
    const std::string &protocol, const MappedShms &mapped_shms,
    const char *action) {
    int32_t device_id = kInvalidPhysicalDeviceId;
    for (const auto &shm : mapped_shms) {
        if (shm.device_id != kInvalidPhysicalDeviceId) {
            device_id = shm.device_id;
            break;
        }
    }
    return set_context_if_needed(protocol, device_id, action);
}
#endif

#ifdef USE_MEMFABRIC
void *AllocateMemFabricStoreSegment(size_t segment_size,
                                    const std::string &protocol,
                                    bool use_hugepage, bool defer_hugetlb,
                                    size_t *mapped_size) {
    size_t actual_size = 0;
    MemFabricHostAllocFn host_alloc = nullptr;
    size_t host_align = 0;
    size_t alloc_size = segment_size;
    if (use_hugepage && !memfabric_use_fabric_mem(protocol)) {
        host_align = get_hugepage_size_from_env();
        alloc_size = align_up(segment_size, host_align);
        host_alloc =
            static_cast<MemFabricHostAllocFn>(allocate_buffer_mmap_memory);
    }
    void *ptr = memfabric_allocate_memory_best_effort(
        alloc_size, protocol, &actual_size, host_alloc, host_align,
        defer_hugetlb);
    if (ptr != nullptr) {
        *mapped_size = actual_size;
    }
    return ptr;
}
#endif

size_t sum_value_sizes(const std::vector<std::span<const char>> &values) {
    size_t total = 0;
    for (const auto &value : values) {
        total += value.size_bytes();
    }
    return total;
}

size_t sum_sizes(const std::vector<size_t> &sizes) {
    size_t total = 0;
    for (size_t size : sizes) {
        total += size;
    }
    return total;
}

size_t sum_successful_sizes(const std::vector<int> &results,
                            const std::vector<size_t> &sizes) {
    size_t total = 0;
    for (size_t i = 0; i < results.size() && i < sizes.size(); ++i) {
        if (results[i] == 0) {
            total += sizes[i];
        }
    }
    return total;
}

size_t sum_successful_nested_sizes(
    const std::vector<int> &results,
    const std::vector<std::vector<size_t>> &nested_sizes) {
    size_t total = 0;
    for (size_t i = 0; i < results.size() && i < nested_sizes.size(); ++i) {
        if (results[i] == 0) {
            total += sum_sizes(nested_sizes[i]);
        }
    }
    return total;
}

size_t sum_successful_item_sizes(
    const std::vector<tl::expected<void, ErrorCode>> &results,
    std::span<const Client::PutItem> items) {
    size_t total = 0;
    for (size_t i = 0; i < results.size() && i < items.size(); ++i) {
        if (results[i].has_value()) {
            total += static_cast<size_t>(items[i].buffer.TotalBytes());
        }
    }
    return total;
}

size_t sum_positive_results(const std::vector<int64_t> &results) {
    size_t total = 0;
    for (int64_t result : results) {
        if (result > 0) {
            total += static_cast<size_t>(result);
        }
    }
    return total;
}

size_t sum_positive_results(const std::vector<int> &results) {
    size_t total = 0;
    for (int result : results) {
        if (result > 0) {
            total += static_cast<size_t>(result);
        }
    }
    return total;
}

size_t sum_positive_ranges(
    const std::vector<std::vector<std::vector<int64_t>>> &results) {
    size_t total = 0;
    for (const auto &key_rows : results) {
        for (const auto &row : key_rows) {
            total += sum_positive_results(row);
        }
    }
    return total;
}

size_t sum_buffer_handle_sizes(
    const std::vector<std::shared_ptr<BufferHandle>> &buffers) {
    size_t total = 0;
    for (const auto &buffer : buffers) {
        if (buffer != nullptr) {
            total += buffer->size();
        }
    }
    return total;
}

ErrorCode scatter_transfer_error(const Status &status) {
    return status.IsInvalidArgument() ? ErrorCode::INVALID_PARAMS
                                      : ErrorCode::TRANSFER_FAIL;
}

// Scatter host (CPU) memory to a destination that may be GPU or host.
// Returns tl::expected<void, ErrorCode> for use in functions returning
// tl::expected<int64_t, ErrorCode>.
inline tl::expected<void, ErrorCode> scatter_host_to_maybe_device(
    void *dst, const void *src, size_t size, const std::string &context) {
    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    if (!runtime_accelerator.CopyFromHost(dst, src, size)) {
        LOG(ERROR) << "H2D copy failed: " << context;
        return tl::unexpected(ErrorCode::TRANSFER_FAIL);
    }
    return {};
}

// Gather memory that may be GPU or host into a host destination.
inline tl::expected<void, ErrorCode> gather_maybe_device_to_host(
    void *dst, const void *src, size_t size, const std::string &context) {
    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    if (!runtime_accelerator.CopyToHost(dst, src, size)) {
        LOG(ERROR) << "D2H copy failed: " << context;
        return tl::unexpected(ErrorCode::TRANSFER_FAIL);
    }
    return {};
}

// SelectBestReplica and the replica-scoring helpers live in
// replica_selection.h (included above) so they can be unit-tested directly.
using mooncake::SelectBestReplica;

// Preserve the selected medium and lease. Affinity-enabled memory reads retain
// their candidates until the actual destination of each read is known.
inline QueryResult FilterQueryResult(const QueryResult &qr,
                                     const Replica::Descriptor &replica,
                                     bool include_object_checksum = true) {
    return QueryResult(
        RetainMemoryReadCandidates(qr.replicas, replica,
                                   StoreHcaAffinityEnabled()),
        qr.lease_timeout,
        include_object_checksum ? qr.object_checksum : std::nullopt,
        qr.resolved_tenant_id, qr.hot_cache_token);
}

const Replica::Descriptor *SelectLocalDiskFallback(const QueryResult &query,
                                                   uint64_t total_size) {
    for (const auto &replica : query.replicas) {
        if (replica.status == ReplicaStatus::COMPLETE &&
            replica.is_local_disk_replica() &&
            calculate_total_size(replica) == total_size) {
            return &replica;
        }
    }
    return nullptr;
}

bool IsLocalDiskMasterLeaseExpired(const QueryResult &query_result,
                                   const std::string &key) {
    if (!query_result.IsLeaseExpired()) return false;
    LOG(WARNING) << "lease_expired_before_data_transfer_completed key=" << key;
    return true;
}

// Shared object-byte range overflow check (same semantics as
// execute_ranged_read / session ranged get-put).
inline bool is_object_range_overflow(size_t offset, size_t size, size_t limit) {
    return size > limit || offset > limit - size;
}

inline const Replica::Descriptor *SelectCompleteMemoryReplica(
    const std::vector<Replica::Descriptor> &replicas,
    const std::unordered_set<std::string> &local_endpoints) {
    const Replica::Descriptor *first_memory = nullptr;
    for (const auto &r : replicas) {
        if (r.status != ReplicaStatus::COMPLETE || !r.is_memory_replica()) {
            continue;
        }
        if (local_endpoints.count(r.get_memory_descriptor()
                                      .buffer_descriptor.transport_endpoint_)) {
            return &r;
        }
        if (!first_memory) {
            first_memory = &r;
        }
    }
    return first_memory;
}

inline const Replica::Descriptor *SelectSessionReplica(
    const std::vector<Replica::Descriptor> &replicas,
    const std::unordered_set<std::string> &local_endpoints) {
    if (const auto *memory =
            SelectCompleteMemoryReplica(replicas, local_endpoints)) {
        return memory;
    }

    for (const auto &replica : replicas) {
        if (replica.status == ReplicaStatus::COMPLETE &&
            replica.is_dfs_replica()) {
            return &replica;
        }
    }
    for (const auto &replica : replicas) {
        if (replica.status == ReplicaStatus::COMPLETE &&
            (replica.is_local_disk_replica() || replica.is_disk_replica())) {
            return &replica;
        }
    }
    return nullptr;
}

std::shared_ptr<BufferHandle> AcquireSessionStaging(
    const std::shared_ptr<FileStorage> &file_storage,
    const std::shared_ptr<ClientBufferAllocator> &fallback_allocator,
    size_t size, bool prefer_pinned) {
    if (size == 0) return nullptr;

    try {
        std::optional<BufferHandle> allocation;
        if (prefer_pinned && file_storage) {
            allocation = file_storage->AllocatePinnedStagingBuffer(size);
            if (!allocation) {
                VLOG(1) << "Pinned session staging arena unavailable or "
                           "exhausted; using default client buffer arena";
            }
        }
        if (!allocation && fallback_allocator) {
            allocation = fallback_allocator->allocate(size);
        }
        if (!allocation) return nullptr;
        return std::make_shared<BufferHandle>(std::move(*allocation));
    } catch (const std::bad_alloc &) {
        return nullptr;
    }
}

inline bool HasMemoryReplica(const std::vector<Replica::Descriptor> &replicas) {
    for (const auto &r : replicas) {
        if (r.is_memory_replica()) {
            return true;
        }
    }
    return false;
}

}  // namespace

class RealClient::OffloadRestoreLease {
   public:
    OffloadRestoreLease(
        std::unique_ptr<RpcDrainGuard::ScopedCall> local_inflight,
        std::shared_ptr<Client> client,
        std::shared_ptr<ClientRequester> requester,
        std::shared_ptr<FileStorage> local_storage, std::string endpoint,
        bool local_batch, bool use_local_address,
        std::optional<FileStorage::LocalBatchResult> local_owner,
        BatchGetOffloadObjectResponse response,
        std::chrono::steady_clock::time_point start_time)
        : local_inflight_(std::move(local_inflight)),
          client_(std::move(client)),
          requester_(std::move(requester)),
          local_storage_(std::move(local_storage)),
          endpoint_(std::move(endpoint)),
          local_batch_(local_batch),
          use_local_address_(use_local_address),
          local_owner_(std::move(local_owner)),
          response_(std::move(response)),
          start_time_(start_time) {}

    ~OffloadRestoreLease() {
        if (local_batch_ || requester_ == nullptr) {
            return;
        }
        requester_->release_offload_buffer(endpoint_, response_.batch_id);
    }

    OffloadRestoreLease(const OffloadRestoreLease &) = delete;
    OffloadRestoreLease &operator=(const OffloadRestoreLease &) = delete;
    OffloadRestoreLease(OffloadRestoreLease &&) = delete;
    OffloadRestoreLease &operator=(OffloadRestoreLease &&) = delete;

    bool local_batch() const { return local_batch_; }
    bool use_local_address() const { return use_local_address_; }
    const std::shared_ptr<Client> &client() const { return client_; }
    BatchGetOffloadObjectResponse &response() { return response_; }
    const BatchGetOffloadObjectResponse &response() const { return response_; }

    uint64_t ElapsedMs() const {
        return static_cast<uint64_t>(
            std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - start_time_)
                .count());
    }

    bool LeaseExpired() const {
        return !local_batch_ && ElapsedMs() >= response_.gc_ttl_ms;
    }

   private:
    // Member order matters on local_batch_: C++ destroys local_owner_ first
    // (returning sub-allocations to pinned_restore_arena_allocator_), then
    // local_storage_ (which owns the backing pinned_restore_arena_ memory),
    // requester_, client_, and finally local_inflight_ to unblock drain_for().
    std::unique_ptr<RpcDrainGuard::ScopedCall> local_inflight_;
    std::shared_ptr<Client> client_;
    std::shared_ptr<ClientRequester> requester_;
    std::shared_ptr<FileStorage> local_storage_;
    std::string endpoint_;
    bool local_batch_;
    bool use_local_address_;
    std::optional<FileStorage::LocalBatchResult> local_owner_;
    BatchGetOffloadObjectResponse response_;
    std::chrono::steady_clock::time_point start_time_;
};

PyClient::~PyClient() {}

namespace {
void MarkCudaBufferInUse(int &result) {
    result = toInt(ErrorCode::CUDA_BUFFER_IN_USE);
}
template <typename T>
void MarkCudaBufferInUse(tl::expected<T, ErrorCode> &result) {
    result = tl::unexpected(ErrorCode::CUDA_BUFFER_IN_USE);
}

template <typename T>
void MarkCudaBufferInUse(std::vector<T> &results) {
    for (auto &result : results) MarkCudaBufferInUse(result);
}
}  // namespace

bool RealClient::dummy_cuda_io_pending(const ShmContext &context) const {
    if (!client_) return false;
    for (const auto &[address, buffer] : context.cuda_buffers) {
        auto base =
            reinterpret_cast<uintptr_t>(buffer.allocation->mapping.base());
        if (client_->HasPendingTransfer(
                reinterpret_cast<void *>(base + buffer.handle.offset),
                buffer.handle.size))
            return true;
    }
    return false;
}

template <typename Buffers, typename Sizes, typename Result>
Result RealClient::confirm_dummy_cuda_io(bool used_cuda, const Buffers &buffers,
                                         const Sizes &sizes,
                                         Result result) const {
    if (!used_cuda || !client_) return result;
    // A replica may have satisfied the write policy while a timed-out
    // transfer still owns one of the caller's slices. Check only the
    // destinations or sources in this operation, preserving unrelated rows.
    if constexpr (std::is_pointer_v<Buffers>) {
        if (client_->HasPendingTransfer(buffers, sizes))
            MarkCudaBufferInUse(result);
    } else {
        const size_t count =
            std::min({result.size(), buffers.size(), sizes.size()});
        for (size_t i = 0; i < count; ++i) {
            if constexpr (std::is_pointer_v<typename Buffers::value_type>) {
                if (client_->HasPendingTransfer(buffers[i], sizes[i]))
                    MarkCudaBufferInUse(result[i]);
            } else {
                const size_t fragments =
                    std::min(buffers[i].size(), sizes[i].size());
                for (size_t j = 0; j < fragments; ++j) {
                    if (client_->HasPendingTransfer(buffers[i][j],
                                                    sizes[i][j])) {
                        MarkCudaBufferInUse(result[i]);
                        break;
                    }
                }
            }
        }
    }
    return result;
}

tl::expected<void, ErrorCode> RealClient::register_cuda_buffer_with_fd(
    uint64_t dummy_addr, const CudaIpcBufferHandle &handle,
    const UUID &client_id, int fd) {
    std::shared_lock table_lock(dummy_client_mutex_);
    auto ctx = shm_contexts_.find(client_id);
    if (ctx == shm_contexts_.end())
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    std::unique_lock io_lock(ctx->second.io_mutex);
    std::lock_guard registration_lock(dummy_registration_mutex_);
    if (closed_.load() || !client_ || ctx->second.sessions_closing ||
        !handle.has_device_uuid || dummy_addr == 0 || handle.size == 0 ||
        handle.size > std::numeric_limits<uint64_t>::max() - dummy_addr) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (fd >= 0 && !client_->SupportsExternalDmabuf())
        return tl::unexpected(ErrorCode::NOT_SUPPORTED);
    auto &buffers = ctx->second.cuda_buffers;
    const std::string key = CudaAllocationKey(handle);
    auto next = buffers.lower_bound(dummy_addr);
    if (next != buffers.end()) {
        const auto &[base, buffer] = *next;
        if (base == dummy_addr && buffer.handle.size == handle.size &&
            buffer.handle.offset == handle.offset &&
            CudaAllocationKey(buffer.handle) == key) {
            if (buffer.allocation->state != CudaRegistrationState::kRegistered)
                return tl::unexpected(ErrorCode::INTERNAL_ERROR);
            return {};  // An RPC retry must not acquire another reference.
        }
        if (base < dummy_addr + handle.size) {
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
    }
    if (next != buffers.begin()) {
        const auto &[base, buffer] = *std::prev(next);
        if (dummy_addr - base < buffer.handle.size)
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    // Allocate both registry nodes before exposing an MR to TE.
    auto new_allocation = std::make_shared<CudaRegisteredAllocation>();
    auto [allocation_it, inserted] =
        cuda_allocations_.try_emplace(key, new_allocation);
    auto &allocation = allocation_it->second;
    if (!inserted) {
        if (allocation->state != CudaRegistrationState::kRegistered) {
            if (allocation->state == CudaRegistrationState::kQuarantined)
                clients_with_quarantined_cuda_.insert(client_id);
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
        // OpenInto validates the first registration. Check alias bounds
        // against the previously imported physical allocation.
        const size_t capacity = allocation->mapping.allocation_size();
        if (handle.offset > capacity || handle.size > capacity - handle.offset)
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    decltype(buffers.begin()) buffer_it;
    try {
        buffer_it =
            buffers
                .emplace(dummy_addr, CudaRegisteredBuffer{handle, allocation})
                .first;
    } catch (...) {
        if (inserted) cuda_allocations_.erase(allocation_it);
        throw;
    }
    if (inserted) {
        auto opened = allocation->mapping.OpenInto(handle);
        if (!opened) {
            allocation->state = CudaRegistrationState::kClosePending;
            if (auto closed = allocation->mapping.Close(); !closed)
                return closed;
            buffers.erase(buffer_it);
            cuda_allocations_.erase(allocation_it);
            return opened;
        }
        // Only TE owns imported GPU addresses. They cannot be registered
        // with SPDK or released by a normal Store unregister_buffer call.
        auto registered = client_->RegisterLocalMemory(
            allocation->mapping.base(), allocation->mapping.allocation_size(),
            kWildcardLocation, client_->SupportsGatherRead(), true,
            RegisterMemoryOptions{.dmabuf_fd = fd, .exclusive = true});
        if (!registered) {
            // TE does not distinguish overlap with an existing MR from an
            // incomplete rollback. Deregistering by VA could remove another
            // owner's MR. Keep only the import and the negative
            // acknowledgement.
            clients_with_quarantined_cuda_.insert(client_id);
            buffers.erase(buffer_it);
            return registered;
        }
        {
            std::unique_lock range_lock(registered_buffer_mutex_);
            cuda_import_ranges_.emplace(
                reinterpret_cast<uintptr_t>(allocation->mapping.base()),
                allocation->mapping.allocation_size());
        }
        allocation->state = CudaRegistrationState::kRegistered;
        LOG(INFO) << "Persistent CUDA IPC MR registered: base="
                  << allocation->mapping.base()
                  << ", bytes=" << allocation->mapping.allocation_size();
    }
    return {};
}

tl::expected<void, ErrorCode> RealClient::unregister_cuda_buffer_locked(
    ShmContext &context, uint64_t dummy_addr) {
    auto it = context.cuda_buffers.find(dummy_addr);
    if (it == context.cuda_buffers.end()) return {};
    const auto &allocation = it->second.allocation;
    if (allocation->state == CudaRegistrationState::kQuarantined)
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    // One global owner plus this final logical registration.
    if (allocation.use_count() == 2) {
        auto owner =
            cuda_allocations_.find(CudaAllocationKey(it->second.handle));
        if (allocation->state != CudaRegistrationState::kClosePending) {
            allocation->state = CudaRegistrationState::kUnregisterPending;
            auto &hook = TeUnregisterHookForTestingSlot();
            auto *base = allocation->mapping.base();
            {
                std::unique_lock range_lock(registered_buffer_mutex_);
                cuda_import_ranges_.erase(reinterpret_cast<uintptr_t>(base));
            }
            auto result =
                hook ? hook(base) : client_->unregisterLocalMemory(base, true);
            if (!result && result.error() != ErrorCode::NOT_REGISTERED)
                return result;
            allocation->state = CudaRegistrationState::kClosePending;
            LOG(INFO) << "Persistent CUDA IPC MR unregistered: base="
                      << allocation->mapping.base();
        }
        auto closed = allocation->mapping.Close();
        if (!closed) return closed;
        cuda_allocations_.erase(owner);
    }
    context.cuda_buffers.erase(it);
    return {};
}

tl::expected<void, ErrorCode> RealClient::unregister_cuda_buffer_internal(
    uint64_t dummy_addr, const CudaIpcBufferHandle &handle,
    const UUID &client_id) {
    std::shared_lock table_lock(dummy_client_mutex_);
    auto ctx = shm_contexts_.find(client_id);
    std::unique_lock<std::shared_mutex> io_lock;
    if (ctx != shm_contexts_.end())
        io_lock = std::unique_lock(ctx->second.io_mutex);
    std::lock_guard registration_lock(dummy_registration_mutex_);
    auto allocation = cuda_allocations_.find(CudaAllocationKey(handle));
    if (allocation != cuda_allocations_.end() &&
        allocation->second->state == CudaRegistrationState::kQuarantined)
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    if (ctx == shm_contexts_.end()) return {};
    auto it = ctx->second.cuda_buffers.find(dummy_addr);
    if (it != ctx->second.cuda_buffers.end() &&
        (CudaAllocationKey(it->second.handle) != CudaAllocationKey(handle) ||
         it->second.handle.offset != handle.offset ||
         it->second.handle.size != handle.size)) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (dummy_cuda_io_pending(ctx->second))
        return tl::unexpected(ErrorCode::CUDA_BUFFER_IN_USE);
    return unregister_cuda_buffer_locked(ctx->second, dummy_addr);
}

bool RealClient::map_dummy_range_in_shm(const MappedShm &shm,
                                        uint64_t dummy_addr, size_t offset,
                                        size_t size, void *&out_real) const {
    if (dummy_addr < shm.dummy_base_addr) {
        return false;
    }
    const uint64_t base_offset = dummy_addr - shm.dummy_base_addr;
    if (base_offset > shm.shm_size || offset > shm.shm_size - base_offset) {
        return false;
    }
    const size_t write_offset = static_cast<size_t>(base_offset) + offset;
    if (write_offset < base_offset || write_offset > shm.shm_size ||
        size > shm.shm_size - write_offset) {
        return false;
    }
    out_real = reinterpret_cast<void *>(dummy_addr + shm.shm_addr_offset +
                                        static_cast<uint64_t>(offset));
    return true;
}

bool RealClient::map_dummy_buffer_to_real(const ShmContext &shm_ctx,
                                          uint64_t dummy_addr, size_t buf_size,
                                          const MappedShm *&last_hit_shm,
                                          void *&out_real, size_t *out_capacity,
                                          bool *used_cuda) const {
    if (closed_.load() || shm_ctx.sessions_closing) return false;
    auto next = shm_ctx.cuda_buffers.upper_bound(dummy_addr);
    if (next != shm_ctx.cuda_buffers.begin()) {
        const auto &[base, buffer] = *std::prev(next);
        if (dummy_addr - base < buffer.handle.size) {
            if (buffer.allocation->state !=
                    CudaRegistrationState::kRegistered ||
                buf_size > buffer.handle.size - (dummy_addr - base))
                return false;
            out_real = reinterpret_cast<void *>(
                reinterpret_cast<uintptr_t>(buffer.allocation->mapping.base()) +
                buffer.handle.offset + (dummy_addr - base));
            if (used_cuda) *used_cuda = true;
            VLOG(1) << "Persistent CUDA IPC direct buffer: bytes=" << buf_size;
            if (out_capacity)
                *out_capacity = buffer.handle.size - (dummy_addr - base);
            return true;
        }
    }
    if (last_hit_shm && map_dummy_range_in_shm(*last_hit_shm, dummy_addr, 0,
                                               buf_size, out_real)) {
        if (out_capacity) {
            *out_capacity = last_hit_shm->shm_size -
                            (dummy_addr - last_hit_shm->dummy_base_addr);
        }
        return true;
    }
    for (const auto &shm : shm_ctx.mapped_shms) {
        if (map_dummy_range_in_shm(shm, dummy_addr, 0, buf_size, out_real)) {
            last_hit_shm = &shm;
            if (out_capacity) {
                *out_capacity =
                    shm.shm_size - (dummy_addr - shm.dummy_base_addr);
            }
            return true;
        }
    }
    return false;
}

bool RealClient::map_dummy_buffer_range_to_real(const ShmContext &shm_ctx,
                                                uint64_t dummy_addr,
                                                size_t dst_offset, size_t size,
                                                void *&out_real,
                                                bool *used_cuda) const {
    if (dst_offset > std::numeric_limits<size_t>::max() - size) return false;
    const MappedShm *last = nullptr;
    void *base = nullptr;
    if (!map_dummy_buffer_to_real(shm_ctx, dummy_addr, dst_offset + size, last,
                                  base, nullptr, used_cuda))
        return false;
    out_real = static_cast<char *>(base) + dst_offset;
    return true;
}

tl::expected<std::vector<void *>, ErrorCode>
RealClient::map_dummy_addrs_to_real_ptrs(
    const ShmContext &context, const std::vector<uint64_t> &dummy_addrs,
    const std::vector<size_t> &sizes, const UUID &client_id,
    std::vector<size_t> *capacities, bool *used_cuda) const {
    if (dummy_addrs.size() != sizes.size()) {
        LOG(ERROR) << "Mismatched dummy_addrs and sizes, client_id="
                   << client_id;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::vector<void *> buffers;
    buffers.reserve(dummy_addrs.size());
    if (capacities) {
        capacities->clear();
        capacities->reserve(dummy_addrs.size());
    }
    const MappedShm *last_hit_shm = nullptr;
    for (size_t i = 0; i < dummy_addrs.size(); ++i) {
        void *real_ptr = nullptr;
        size_t capacity = 0;
        if (!map_dummy_buffer_to_real(
                context, dummy_addrs[i], sizes[i], last_hit_shm, real_ptr,
                capacities ? &capacity : nullptr, used_cuda)) {
            LOG(ERROR) << "Dummy buffer at " << dummy_addrs[i] << " (size "
                       << sizes[i]
                       << ") not found in any mapped shared memory, client_id="
                       << client_id;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        buffers.push_back(real_ptr);
        if (capacities) capacities->push_back(capacity);
    }
    return buffers;
}

tl::expected<std::vector<std::vector<void *>>, ErrorCode>
RealClient::map_dummy_nested_addrs_to_real_ptrs(
    const ShmContext &context,
    const std::vector<std::vector<uint64_t>> &dummy_all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const std::vector<std::string> &keys, const UUID &client_id,
    bool *used_cuda) const {
    if (keys.size() != dummy_all_buffers.size() ||
        keys.size() != all_sizes.size()) {
        LOG(ERROR) << "Mismatched sizes for keys, dummy buffers, and sizes";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::vector<std::vector<void *>> real_all_buffers;
    real_all_buffers.reserve(keys.size());
    const MappedShm *last_hit_shm = nullptr;
    for (size_t ki = 0; ki < keys.size(); ++ki) {
        const auto &row_addrs = dummy_all_buffers[ki];
        const auto &row_sizes = all_sizes[ki];
        if (row_addrs.size() != row_sizes.size()) {
            LOG(ERROR) << "Mismatched buffers and sizes for key: " << keys[ki];
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        std::vector<void *> row_real;
        row_real.reserve(row_addrs.size());
        for (size_t j = 0; j < row_addrs.size(); ++j) {
            void *real_ptr = nullptr;
            if (!map_dummy_buffer_to_real(context, row_addrs[j], row_sizes[j],
                                          last_hit_shm, real_ptr, nullptr,
                                          used_cuda)) {
                LOG(ERROR)
                    << "Dummy buffer at " << row_addrs[j]
                    << " not found in any mapped shared memory for client "
                    << client_id;
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
            }
            row_real.push_back(real_ptr);
        }
        real_all_buffers.push_back(std::move(row_real));
    }
    return real_all_buffers;
}

// ResourceTracker implementation using singleton pattern
// Use a deliberately leaked heap object to avoid static destruction
// order issues with atexit/signal handlers during process teardown.
ResourceTracker &ResourceTracker::getInstance() {
    static ResourceTracker *instance = new ResourceTracker();
    return *instance;
}

ResourceTracker::ResourceTracker() {
    // In embedded environments (e.g. Python), the host runtime owns signal
    // handling.  Blocking SIGINT with pthread_sigmask (done inside
    // startSignalThread) would prevent Python from raising KeyboardInterrupt,
    // causing the process to hang on Ctrl-C.  Detect Python at runtime via
    // dlsym so we don't need to include <Python.h> or change any public API.
    if (!dlsym(RTLD_DEFAULT, "Py_IsInitialized")) {
        // Standalone C/C++ process – install our own signal handling.
        startSignalThread();
    }

    // Register exit handler as a backstop (works in both standalone and
    // embedded modes).
    std::atexit(exitHandler);
}

ResourceTracker::~ResourceTracker() {
    // Cleanup is handled by exitHandler
}

void ResourceTracker::registerInstance(
    const std::shared_ptr<PyClient> &instance) {
    MutexLocker locker(&mutex_);
    instances_.push_back(instance);
}

void ResourceTracker::cleanupAllResources() {
    // Ensure this runs only once
    bool expected = false;
    if (!cleaned_.compare_exchange_strong(expected, true,
                                          std::memory_order_acq_rel)) {
        return;
    }

    MutexLocker locker(&mutex_);

    for (auto &wp : instances_) {
        if (auto sp = wp.lock()) {
            LOG(INFO) << "Cleaning up DistributedObjectStore instance";
            sp->tearDownAll();
        }
    }
}

void ResourceTracker::signalHandler(int signal) {
    // Legacy path (kept for compatibility if handlers are ever installed).
    // Prefer dedicated signal thread; avoid doing heavy work here.
    getInstance().cleanupAllResources();
    struct sigaction sa;
    sa.sa_handler = SIG_DFL;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(signal, &sa, nullptr);
    raise(signal);
}

void ResourceTracker::exitHandler() { getInstance().cleanupAllResources(); }

void ResourceTracker::startSignalThread() {
    std::call_once(signal_once_, [this]() {
        // Wait signal thread start
        std::promise<void> ready;
        auto ready_future = ready.get_future();

        // Block signals in this thread; new threads inherit this mask
        sigset_t set;
        sigemptyset(&set);
        sigaddset(&set, SIGINT);
        sigaddset(&set, SIGTERM);
        sigaddset(&set, SIGHUP);
        sigaddset(&set, SIGUSR1);  // used to interrupt sigwait on stop
        pthread_sigmask(SIG_BLOCK, &set, nullptr);

        signal_thread_ = std::jthread([set, ready = std::move(ready)](
                                          const std::stop_token &st) mutable {
            // Register a stop callback to interrupt sigwait via SIGUSR1
            pthread_t self = pthread_self();
            std::stop_callback cb(st,
                                  [self]() { pthread_kill(self, SIGUSR1); });
            ready.set_value();
            for (;;) {
                int sig = 0;
                int rc = sigwait(&set, &sig);
                if (rc != 0) {
                    LOG(ERROR) << "sigwait failed: " << strerror(rc);
                    continue;
                }

                if (sig == SIGUSR1) {
                    if (st.stop_requested()) {
                        break;  // graceful stop
                    }
                    continue;  // spurious
                }

                // Perform cleanup in normal thread context
                LOG(INFO) << "Received signal " << sig
                          << ", cleaning up resources";
                ResourceTracker::getInstance().cleanupAllResources();

                // Restore default action and re-raise to terminate normally
                struct sigaction sa;
                sa.sa_handler = SIG_DFL;
                sigemptyset(&sa.sa_mask);
                sa.sa_flags = 0;
                sigaction(sig, &sa, nullptr);

                // Unblock the signal before raising it so it can be
                // delivered immediately
                sigset_t unblock_set;
                sigemptyset(&unblock_set);
                sigaddset(&unblock_set, sig);
                int ret = pthread_sigmask(SIG_UNBLOCK, &unblock_set, nullptr);
                if (ret != 0) {
                    LOG(ERROR) << "Failed to unblock signal " << sig
                               << " before raising: " << strerror(ret);
                    _exit(EXIT_FAILURE);
                }
                raise(sig);

                break;  // Should not reach due to process termination
            }
        });
        ready_future.wait();  // Ensure thread is ready
    });
}

// Serialize each client's controls in accept order. In particular a lost
// registration reply must not let a later unmap overtake the registration.
// Bound queued descriptors and keep the socket acceptor free for other ranks.
class RealClient::CudaIpcWorkers {
   public:
    CudaIpcWorkers() {
        for (size_t i = 0; i < 16; ++i)
            queues_.push_back(asio::make_strand(pool_));
    }
    ~CudaIpcWorkers() { pool_.join(); }

    template <class Fn>
    bool Submit(const UUID &client, Fn &&fn) {
        if (pending_.fetch_add(1) >= 128) {
            pending_.fetch_sub(1);
            return false;
        }
        auto &queue = queues_[boost::hash<UUID>{}(client) % queues_.size()];
        asio::post(queue, [this, work = std::forward<Fn>(fn)]() mutable {
            work();
            pending_.fetch_sub(1);
        });
        return true;
    }

   private:
    std::atomic<size_t> pending_{0};
    asio::thread_pool pool_{4};
    std::vector<asio::strand<asio::thread_pool::executor_type>> queues_;
};

RealClient::RealClient() : prefetcher_(std::make_unique<SsdPrefetcher>()) {
    // Initialize logging severity (leave as before)
    mooncake::init_ylt_log_level();
    use_hugepage_ = HugepageConfig::IsEnabledFromEnvironment();
}

RealClient::~RealClient() {
    // All close paths share the same ordered teardown owner.
    // A destructor cannot propagate errors, but a teardown failure (e.g.
    // unconfirmed NoF cleanup) must still leave a trace.
    if (!tearDownAll_internal(/*final_teardown=*/true)) {
        LOG(ERROR) << "RealClient teardown completed with cleanup failures";
    }
    // An unconfirmed MR can outlive Client (e.g. with a borrowed TE). Keep
    // its CUDA import even if explicit close already released other state.
    for (auto &[key, allocation] : cuda_allocations_) {
        allocation->mapping.Abandon();
    }
}

std::shared_ptr<RealClient> RealClient::create() {
    auto sp = std::shared_ptr<RealClient>(new RealClient());
    ResourceTracker::getInstance().registerInstance(sp);
    return sp;
}

tl::expected<void, ErrorCode> RealClient::setup_ascend_internal(
    size_t local_buffer_size) {
#ifdef USE_ASCEND_DIRECT
    // Initialize ContextManager for dummy-real mode
    if (!ContextManager::getInstance().initialize()) {
        LOG(ERROR) << "Failed to initialize ContextManager";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    LOG(INFO) << "ContextManager initialized with "
              << ContextManager::getInstance().getDeviceCount() << " device(s)";
#endif
    return {};
}

tl::expected<std::string, ErrorCode> RealClient::StartEmbeddedMaster(
    bool enable_ssd_offload) {
    if (embedded_master_) {
        return embedded_master_->master_address();
    }

    InProcMasterConfig config;
    // In-process master uses P2PHANDSHAKE by default; skip the unused HTTP
    // metadata listener unless an explicit port is requested by tests.
    config.http_metadata_port = 0;
    config.enable_offload = enable_ssd_offload;
    // master_server_addr names an external service. In embedded mode each
    // client needs its own kernel-assigned port, including callers that keep
    // setup_real's legacy default external address.

    auto master = std::make_unique<EmbeddedMaster>();
    if (!master->Start(config)) {
        LOG(ERROR) << "Failed to start in-process master";
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    LOG(INFO) << "In-process master listening at " << master->master_address();
    embedded_master_ = std::move(master);
    return embedded_master_->master_address();
}

void RealClient::SetNofRuntimeFactoryForTesting(
    std::function<NofRuntime()> factory) {
    NofRuntimeFactoryForTestingSlot() = std::move(factory);
}

void RealClient::SetTeUnregisterHookForTesting(
    std::function<tl::expected<void, ErrorCode>(void *)> hook) {
    TeUnregisterHookForTestingSlot() = std::move(hook);
}

tl::expected<void, ErrorCode> RealClient::setup_internal(
    const std::string &local_hostname, const std::string &metadata_server,
    size_t global_segment_size, size_t local_buffer_size,
    const std::string &protocol, const std::string &rdma_devices,
    const std::string &master_server_addr,
    const std::shared_ptr<TransferEngine> &transfer_engine,
    const std::string &ipc_socket_path, int local_rpc_port,
    bool enable_ssd_offload, bool start_offload_rpc_server,
    const std::string &ssd_offload_path, const std::string &tenant_id,
    bool enable_client_http_server, int client_http_port,
    bool enable_embedded_master, bool enable_ssd_prefetch,
    int64_t ssd_prefetch_cooldown_sec, int64_t ssd_prefetch_dedup_ttl_sec) {
    // Python's positional setup() and the C API reach this overload without a
    // config dict, but the defaults must match the ConfigDict entry point:
    // for nvlink_host/mnnvl the EGM selection still comes from the
    // environment (e.g. MC_FABRIC_NUMA). Passing EgmStorePoolConfig{} here
    // disabled EGM, allocated plain host memory, and strict registration then
    // rejected that memory.
    auto egm_config =
        ParseEgmStorePoolConfig({}, protocol, global_segment_size);
    if (!egm_config) return tl::unexpected(egm_config.error());
    try {
        auto result = setup_internal(
            *egm_config, local_hostname, metadata_server, global_segment_size,
            local_buffer_size, protocol, rdma_devices, master_server_addr,
            transfer_engine, ipc_socket_path, local_rpc_port,
            enable_ssd_offload, start_offload_rpc_server, ssd_offload_path,
            tenant_id, enable_client_http_server, client_http_port,
            enable_embedded_master, enable_ssd_prefetch,
            ssd_prefetch_cooldown_sec, ssd_prefetch_dedup_ttl_sec);
        // A half-initialized EGM client still owns VMM allocations and the
        // registrations that reference them; unwind as the ConfigDict
        // overload does so the caller can retry or exit cleanly.
        if (!result && egm_config->enabled) (void)tearDownAll_internal();
        return result;
    } catch (...) {
        if (egm_config->enabled) (void)tearDownAll_internal();
        throw;
    }
}

tl::expected<void, ErrorCode> RealClient::setup_internal(
    const EgmStorePoolConfig &egm_config, const std::string &local_hostname,
    const std::string &metadata_server, size_t global_segment_size,
    size_t local_buffer_size, const std::string &protocol,
    const std::string &rdma_devices, const std::string &master_server_addr,
    const std::shared_ptr<TransferEngine> &transfer_engine,
    const std::string &ipc_socket_path, int local_rpc_port,
    bool enable_ssd_offload, bool start_offload_rpc_server,
    const std::string &ssd_offload_path, const std::string &tenant_id,
    bool enable_client_http_server, int client_http_port,
    bool enable_embedded_master, bool enable_ssd_prefetch,
    int64_t ssd_prefetch_cooldown_sec, int64_t ssd_prefetch_dedup_ttl_sec) {
    // Re-entry guard (mirrors initAll_internal): a second setup would
    // overwrite client_ and skip the first instance's ordered cleanup.
    if (client_) {
        LOG(ERROR) << "Client is already initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    constexpr int64_t max_prefetch_seconds =
        std::numeric_limits<int64_t>::max() / 1000;
    if (ssd_prefetch_cooldown_sec < 0 || ssd_prefetch_dedup_ttl_sec < 0 ||
        ssd_prefetch_cooldown_sec > max_prefetch_seconds ||
        ssd_prefetch_dedup_ttl_sec > max_prefetch_seconds) {
        LOG(ERROR) << "SSD prefetch durations must be non-negative seconds "
                      "representable in milliseconds";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    const bool should_start_http_server =
        enable_client_http_server || FLAGS_enable_http_server;
    const int selected_http_port =
        enable_client_http_server ? client_http_port : FLAGS_http_port;
    if (should_start_http_server &&
        (selected_http_port <= 0 || selected_http_port > 65535)) {
        LOG(ERROR) << "Invalid client HTTP server port: " << selected_http_port;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    enable_ssd_prefetch_ = enable_ssd_prefetch;
    ssd_prefetch_cooldown_sec_ = ssd_prefetch_cooldown_sec;
    ssd_prefetch_dedup_ttl_sec_ = ssd_prefetch_dedup_ttl_sec;
    // A previous teardown that could not release NoF registrations leaves
    // caller-owned buffers whose DMA translation may still be live under the
    // OLD initiator's owner token. Re-init installs a fresh initiator whose
    // UnregisterMemory no-ops on them, so a later teardown would erase the
    // records and falsely report success. nof_buffer_cleanup_failed_ is the
    // precise signal: it is set only when CleanupNofRegisteredBuffers fails
    // to release a record, and stays false when NoF is unavailable — a clean
    // non-NoF teardown that leaves register_buffer() records behind is NOT
    // refused. Refuse to re-init this object; create a new client instead.
    if (nof_buffer_cleanup_failed_.load(std::memory_order_acquire)) {
        LOG(ERROR) << "Cannot re-initialize: a previous teardown left "
                      "un-released NoF registrations; create a new client "
                      "instead";
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    // Likewise refuse when a previous teardown quarantined a mapping (a
    // failed TE or NoF unregister): it stays pinned because its registration
    // state is uncertain, and a re-initialized client's teardown could
    // munmap it while an old registration is still live.
    {
        std::unique_lock lock(dummy_client_mutex_);
        if (!quarantine_shms_.empty() || !cuda_allocations_.empty()) {
            LOG(ERROR) << "Cannot re-initialize: a previous teardown left "
                          "quarantined shared mappings that must stay pinned; "
                          "create a new client instead";
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }
    // Reset the teardown latch so this instance can be torn down again, and
    // close offload RPC admission until local state is ready to serve (leaving
    // it closed if setup fails).
    closed_.store(false, std::memory_order_release);
    session_cleanup_drain_.set_admitting(true);
    offload_rpc_drain_.set_admitting(false);
    offload_release_drain_.set_admitting(false);
    storage_shutdown_error_ = ErrorCode::OK;

    this->protocol = protocol;
    this->ipc_socket_path_ = ipc_socket_path;
    if (!enable_embedded_master &&
        Environ::Process().GetTypedOr(
            EmbeddedMasterEnvironmentVariables::MOONCAKE_ENABLE_EMBEDDED_MASTER,
            false)) {
        LOG(INFO) << "enable_embedded_master inferred from "
                     "MOONCAKE_ENABLE_EMBEDDED_MASTER";
        enable_embedded_master = true;
    }
#ifdef USE_ASCEND_DIRECT
    if (protocol == "ascend" && globalConfig().ascend_agent_mode) {
        auto ascend_setup = setup_ascend_internal(local_buffer_size);
        if (!ascend_setup) return ascend_setup;
        if (!ContextManager::getInstance().setCurrentContext(0)) {
            LOG(ERROR) << "Failed to set current context for device " << 0;
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
    }
#endif

    // The SPDK env initializes lazily on first use, so setup no longer
    // fail-fasts.
    auto &nof_factory = NofRuntimeFactoryForTestingSlot();
    nof_runtime_ = nof_factory ? nof_factory() : CreateNofRuntime();

    std::optional<std::string> device_name =
        ((rdma_devices.empty() || rdma_devices == "auto-discovery")
             ? std::nullopt
             : std::make_optional(rdma_devices));

    // Validate required parameters
    if (local_hostname.empty()) {
        LOG(ERROR) << "local_hostname is empty";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::string resolved_master_server_addr = master_server_addr;
    std::string resolved_metadata_server = metadata_server;
    if (enable_embedded_master) {
        auto started = StartEmbeddedMaster(enable_ssd_offload);
        if (!started) {
            return tl::unexpected(started.error());
        }
        resolved_master_server_addr = started.value();
        if (resolved_metadata_server.empty() && !transfer_engine) {
            resolved_metadata_server = "P2PHANDSHAKE";
        }
    } else if (resolved_metadata_server.empty() && !transfer_engine) {
        // An existing transfer engine already owns its metadata connection;
        // Client::Create reuses it without initialization.
        LOG(ERROR) << "metadata_server is empty";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Check if hostname already contains a port
    const std::string &hostname = local_hostname;
    bool user_specified_port = hasExplicitPort(hostname);

    this->local_rpc_addr.clear();
    this->offload_rpc_port_ = 0;

    if (user_specified_port) {
        // User specified port, no retry needed
        this->local_hostname = local_hostname;
        auto client_result = mooncake::Client::CreateWithError(
            this->local_hostname, resolved_metadata_server, protocol,
            device_name, resolved_master_server_addr, transfer_engine,
            {{"client_mode", "real"}}, tenant_id, nof_runtime_.initiator,
            &egm_config);
        if (!client_result) {
            const auto failure = client_result.error();
            LOG(ERROR) << "Failed to create client: error="
                       << toString(failure.code);
            return tl::unexpected(failure.code);
        }
        client_ = std::move(client_result.value());
    } else {
        // Retry when no local port can be reserved or the metadata service
        // rejects a duplicate rpc_meta key. Other setup errors are not fixed
        // by selecting another Store endpoint.
        const auto auto_port_config = ClientAutoPortConfig::FromEnvironment();
        bool success = false;
        ErrorCode last_error = ErrorCode::INTERNAL_ERROR;

        for (int retry = 0; retry < auto_port_config.max_retries; ++retry) {
            // Create port binder to hold a port
            port_binder_ = std::make_unique<AutoPortBinder>(
                auto_port_config.min_port, auto_port_config.max_port);
            int port = port_binder_->getPort();
            if (port < 0) {
                LOG(WARNING)
                    << "Failed to bind available port, retry " << (retry + 1)
                    << "/" << auto_port_config.max_retries;
                port_binder_.reset();
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
                continue;
            }

            this->local_hostname = buildHostNameWithPort(hostname, port);
            auto client_result = mooncake::Client::CreateWithError(
                this->local_hostname, resolved_metadata_server, protocol,
                device_name, resolved_master_server_addr, transfer_engine,
                {{"client_mode", "real"}}, tenant_id, nof_runtime_.initiator,
                &egm_config);
            if (client_result) {
                client_ = std::move(client_result.value());
                success = true;
                LOG(INFO) << "Successfully created client on port " << port
                          << " after " << (retry + 1) << " attempt(s)";
                break;
            }

            const auto failure = client_result.error();
            last_error = failure.code;
            if (!failure.retryable_on_new_endpoint) {
                LOG(ERROR) << "Client setup failed on port " << port
                           << ": error=" << toString(failure.code)
                           << "; a different endpoint cannot recover this "
                              "failure";
                port_binder_.reset();
                return tl::unexpected(failure.code);
            }

            LOG(WARNING) << "RPC metadata key conflict on port " << port
                         << ", retry " << (retry + 1) << "/"
                         << auto_port_config.max_retries
                         << " with a new Store endpoint";
            port_binder_.reset();
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }

        if (!success) {
            LOG(ERROR) << "Failed to create client after "
                       << auto_port_config.max_retries
                       << " retries: error=" << toString(last_error);
            return tl::unexpected(last_error);
        }
    }

    if (egm_config.enabled && client_->GetProtocol() != "mnnvl" &&
        !client_->HasClassicTransport("nvlink")) {
        // Classic NVLink pools need the classic transport. A TENT MNNVL pool
        // has no engine-wide flag to check: each mounted range is registered
        // with a remote export and the mount fails if the fabric cannot
        // publish it.
        LOG(ERROR) << "EGM Store requires the classic NVLink transport; "
                      "check MC_MS_AUTO_DISC and MC_FORCE_MNNVL";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Local_buffer_size is allowed to be 0, but we only register memory when
    // local_buffer_size > 0. Invoke ibv_reg_mr() with size=0 is UB, and may
    // fail in some rdma implementations.
    // Dummy Client can create shm and share it with Real Client, so Real Client
    // can create client buffer allocator on the shared memory later.
    bool use_hugepage_for_client_buffer = use_hugepage_ &&
                                          this->protocol != "ubshmem" &&
                                          !globalConfig().ascend_use_fabric_mem;
#ifdef USE_MEMFABRIC
    use_hugepage_for_client_buffer &= !memfabric_use_fabric_mem(this->protocol);
#endif
    // Inject the SPDK DMA allocator only when NoF is actually available;
    // otherwise pass nullptr so allocate_buffer_allocator_memory falls
    // through to exactly the same path as use_spdk_dma=false today
    // (protocol-specific allocation -> VRAM -> aligned_alloc).
    try {
        client_buffer_allocator_ = ClientBufferAllocator::create(
            local_buffer_size, this->protocol, use_hugepage_for_client_buffer,
            nof_runtime_.initiator ? nof_runtime_.dma_allocator : nullptr);
    } catch (const std::bad_alloc &) {
        // The NoF DMA allocator yields nullptr when the SPDK env is
        // unavailable; report an error instead of a silent generic-allocation
        // fallback that would surface later as NoF registration failures.
        LOG(ERROR) << "Failed to allocate client buffer memory (NoF DMA "
                      "allocator unavailable or out of memory; check the "
                      "hugepage/SPDK environment)";
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (local_buffer_size > 0 && protocol != "cxl") {
        LOG(INFO) << "Registering local memory: " << local_buffer_size
                  << " bytes";
        auto result = client_->RegisterLocalMemory(
            client_buffer_allocator_->getBase(), local_buffer_size,
            kWildcardLocation, client_->SupportsGatherRead(), true);
        if (!result.has_value()) {
            LOG(ERROR) << "Failed to register local memory: "
                       << toString(result.error());
            return tl::unexpected(result.error());
        }
        {
            std::unique_lock<std::shared_mutex> lock(registered_buffer_mutex_);
            local_buffer_region_ = WritableBufferRegion{
                .base = client_buffer_allocator_->getBase(),
                .size = local_buffer_size,
                .offset = 0,
            };
        }
    } else {
        LOG(INFO) << "Local buffer size is 0, skip registering local memory";
    }

    prefer_direct_io_host_mmap_ =
        enable_ssd_offload &&
        FileStorage::NeedsDirectIOMemory(FileStorageConfig::FromEnvironment());

    // If global_segment_size is 0, skip mount segment and its EGM capacity
    // planning. Transports with a registration limit split it into balanced
    // chunks; other transports use one segment.
    if (protocol == "cxl") {
        const auto cxl_config = CxlSegmentConfig::FromEnvironment();
        if (!cxl_config.device_size.has_value()) {
            LOG(FATAL) << "MC_CXL_DEV_SIZE not set";
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        const size_t cxl_dev_size = *cxl_config.device_size;

        void *ptr = client_->GetBaseAddr();
        LOG(INFO) << "Mounting CXL segment: " << cxl_dev_size << " bytes, "
                  << ptr;
        auto mount_result = client_->MountSegment(ptr, cxl_dev_size, protocol);
        if (!mount_result.has_value()) {
            LOG(ERROR) << "Failed to mount segment: "
                       << toString(mount_result.error());
            return tl::unexpected(mount_result.error());
        }

    } else {
        uint64_t total_glbseg_size = global_segment_size;  // For logging
        uint64_t current_glbseg_size = 0;                  // For logging

        auto split_limit = GetTransportRegistrationLimit(protocol);
        size_t alignment = facebook::cachelib::Slab::kSize;
        std::vector<int> egm_numa_nodes;
        std::vector<size_t> egm_node_sizes;
        size_t egm_node_index = 0;
        if (egm_config.enabled && global_segment_size > 0) {
            if (egm_config.auto_numa_nodes) {
                auto status = NvlinkHostNumaAllocation::DiscoverHostNumaNodes(
                    egm_numa_nodes);
                if (!status.ok()) {
                    LOG(ERROR) << "EGM NUMA discovery failed: " << status;
                    return tl::unexpected(ErrorCode::INTERNAL_ERROR);
                }
            } else {
                egm_numa_nodes = egm_config.numa_nodes;
            }
            std::vector<size_t> granularities;
            for (int node : egm_numa_nodes) {
                size_t granularity = 0;
                auto status =
                    NvlinkHostNumaAllocation::GetAllocationGranularity(
                        node, granularity);
                if (!status.ok()) {
                    LOG(ERROR) << "EGM granularity query failed for NUMA node "
                               << node << ": " << status;
                    return tl::unexpected(ErrorCode::INTERNAL_ERROR);
                }
                granularities.push_back(granularity);
            }
            auto capacity = CalculateEgmStorePoolCapacity(
                global_segment_size, granularities, alignment,
                static_cast<size_t>(globalConfig().max_mr_size));
            if (!capacity) return tl::unexpected(capacity.error());
            alignment = capacity->alignment;
            split_limit = capacity->max_chunk_size;
            egm_node_sizes = std::move(capacity->node_sizes);
            global_segment_size = (global_segment_size / alignment) * alignment;
            LOG(INFO) << "EGM Store capacity: requested=" << total_glbseg_size
                      << " effective=" << global_segment_size
                      << " alignment=" << alignment;
            total_glbseg_size = global_segment_size;
        }
#ifdef USE_ASCEND_DIRECT
        if (protocol == "ascend" && globalConfig().ascend_agent_mode) {
            const size_t cap = AgentModeStoreChunkCap(global_segment_size);
            if (cap > 0) {
                if (!split_limit.has_value() || cap < *split_limit) {
                    split_limit = cap;
                }
                LOG(INFO) << "Agent mode splits the store segment of "
                          << global_segment_size << " bytes across "
                          << ContextManager::getInstance().getDeviceCount()
                          << " devices, at most " << cap
                          << " bytes on each device";
            }
        }
#endif

        // NUMA partitioning changes the largest contiguous allocation domain.
        // Keep the original layout unless explicitly requested on storage
        // hosts.
        const bool partition_numa =
            ReplicaSelectionConfig::FromEnvironment().hca_numa_segments_enabled;
        std::vector<int> seg_numa_nodes;
        if (protocol == "rdma") {
            // Only the NIC nodes this process may allocate from: binding a
            // region to a node outside its cpuset fails setup with EINVAL.
            seg_numa_nodes =
                FilterNumaNodesToAllowed(client_->GetNicNumaNodes());
            if (seg_numa_nodes.size() > 1 ||
                (partition_numa && !seg_numa_nodes.empty())) {
                std::string nodes_str;
                for (size_t i = 0; i < seg_numa_nodes.size(); ++i) {
                    if (i) nodes_str += ",";
                    nodes_str += std::to_string(seg_numa_nodes[i]);
                }
                LOG(INFO) << "NUMA-segmented mode: NIC NUMA nodes=["
                          << nodes_str << "]";
            } else {
                seg_numa_nodes.clear();
            }
        }

        if (partition_numa && !seg_numa_nodes.empty()) {
            const auto numa_limit = align_up(
                DivideRoundUp(global_segment_size, seg_numa_nodes.size()),
                alignment);
            if (!split_limit || numa_limit < *split_limit) {
                split_limit = numa_limit;
            }
        }
        size_t next_numa_node = 0;

        const bool parallel_hugetlb_population =
            (protocol == "rdma" || protocol == "efa") && use_hugepage_;

        while (global_segment_size > 0) {
            size_t segment_size = GetNextSegmentSize(
                egm_config.enabled ? egm_node_sizes[egm_node_index]
                                   : global_segment_size,
                split_limit, alignment);
            if (segment_size == 0) {
                LOG(ERROR) << "Registration limit is smaller than segment "
                              "alignment";
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
            }
            global_segment_size -= segment_size;

            size_t mapped_size = segment_size;
            void *ptr = nullptr;
            std::unique_ptr<NvlinkHostNumaAllocation> egm_owner;
            std::string seg_location = kWildcardLocation;
            bool use_mmap_segment = !seg_numa_nodes.empty() || use_hugepage_;
            std::vector<int> segment_numa_nodes;

            if (egm_config.enabled) {
                auto status = NvlinkHostNumaAllocation::Create(
                    egm_numa_nodes[egm_node_index], segment_size, alignment,
                    egm_owner);
                if (!status.ok()) {
                    LOG(ERROR) << "EGM allocation failed: " << status;
                    if (egm_owner) {
                        auto cleanup = egm_owner->Release();
                        if (!cleanup.ok()) {
                            LOG(ERROR)
                                << "EGM partial allocation cleanup failed: "
                                << cleanup << "; retaining until process exit";
                            (void)egm_owner.release();
                        }
                    }
                    return tl::unexpected(ErrorCode::INTERNAL_ERROR);
                }
                ptr = egm_owner->base();
                mapped_size = egm_owner->length();
                if (client_->GetProtocol() == "mnnvl") {
                    // Strict segments derive their placement (and the
                    // ".../numaN" suffix) from this location; kWildcardLocation
                    // would leave numa_node at -1 for every chunk.
                    seg_location =
                        "cpu:" + std::to_string(egm_numa_nodes[egm_node_index]);
                }
            } else if (!seg_numa_nodes.empty()) {
                // NUMA-segmented allocation: contiguous VMA, per-region binding
                segment_numa_nodes =
                    partition_numa
                        ? std::vector<
                              int>{seg_numa_nodes[next_numa_node++ %
                                                  seg_numa_nodes.size()]}
                        : seg_numa_nodes;
                size_t page_sz = use_hugepage_
                                     ? get_hugepage_size_from_env()
                                     : static_cast<size_t>(getpagesize());
                // Base pages are THP-advised: keep every region and the tail
                // on 2MB boundaries, so no huge page straddles two bindings.
                const size_t region_align = use_hugepage_ ? page_sz : SZ_2MB;
                mapped_size = align_up(
                    segment_size, region_align * segment_numa_nodes.size());
                ptr = allocate_buffer_numa_segments(
                    mapped_size, segment_numa_nodes, page_sz);
                seg_location =
                    partition_numa
                        ? "cpu:" + std::to_string(segment_numa_nodes[0])
                        : buildSegmentsLocation(page_sz, segment_numa_nodes);
#ifdef USE_ASCEND_DIRECT
            } else if (protocol == "ascend" || protocol == "ubshmem") {
                ptr = AllocateAscendStoreSegment(
                    segment_size, this->protocol, use_hugepage_,
                    parallel_hugetlb_population, prefer_direct_io_host_mmap_,
                    &mapped_size);
#elif defined(USE_MEMFABRIC)
            } else if (protocol == "ascend") {
                ptr = AllocateMemFabricStoreSegment(
                    segment_size, this->protocol, use_hugepage_,
                    parallel_hugetlb_population, &mapped_size);
#endif
            } else if (use_hugepage_) {
                mapped_size =
                    align_up(segment_size, get_hugepage_size_from_env());
                ptr = allocate_buffer_mmap_memory(mapped_size,
                                                  get_hugepage_size_from_env(),
                                                  parallel_hugetlb_population);
#ifndef USE_VRAM_SEGMENT
            } else if (protocol == "efa") {
                // EFA host segments must be THP backed and must not pile up
                // on one NUMA node; see allocate_buffer_thp().
                mapped_size = align_up(segment_size, SZ_2MB);
                ptr = allocate_buffer_thp(mapped_size,
                                          ThpNumaPolicy::kInterleaveIfDefault);
                use_mmap_segment = true;
            } else if (protocol == "rdma") {
                // At most one usable NIC NUMA node: THP backed like the
                // NUMA-segmented path, under the task's own NUMA policy.
                mapped_size = align_up(segment_size, SZ_2MB);
                ptr = allocate_buffer_thp(mapped_size,
                                          ThpNumaPolicy::kInheritTask);
                use_mmap_segment = true;
#endif
            } else {
                ptr = allocate_buffer_allocator_memory(
                    segment_size, this->protocol,
                    facebook::cachelib::Slab::kSize, /*dma_allocator=*/nullptr,
                    prefer_direct_io_host_mmap_);
            }

            if (!ptr) {
                LOG(ERROR) << "Failed to allocate segment memory";
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
            }
            const size_t mount_size =
                egm_config.enabled || !split_limit.has_value()
                    ? mapped_size
                    : std::min(mapped_size, segment_size);
            current_glbseg_size += mount_size;
            LOG(INFO) << "Mounting segment: " << mount_size << " bytes, "
                      << current_glbseg_size << " of " << total_glbseg_size;

            if (egm_config.enabled) {
                EgmSegmentRecord record;
                record.mount_state =
                    std::make_shared<Client::MnnvlMountState>();
                // The exporter cannot always recover a HOST_NUMA VMM extent:
                // cuMemGetAddressRange is documented for cuMemAlloc memory and
                // may report a zero base for a cuMemCreate/cuMemMap mapping.
                // Record what this allocator actually mapped.
                record.mount_state->allocation_base =
                    reinterpret_cast<uint64_t>(egm_owner->base());
                record.mount_state->allocation_length = egm_owner->length();
                record.allocation = std::move(egm_owner);
                egm_segments_.push_back(std::move(record));
            } else if (this->protocol == "ascend" ||
                       this->protocol == "ubshmem") {
#ifdef USE_MEMFABRIC
                if (use_hugepage_ &&
                    !memfabric_use_fabric_mem(this->protocol)) {
                    hugepage_segment_ptrs_.emplace_back(
                        ptr, HugepageSegmentDeleter{mapped_size});
                } else {
                    memfabric_segment_ptrs_.emplace_back(
                        ptr, MemFabricSegmentDeleter{this->protocol});
                }
#else
                if (use_hugepage_ && this->protocol != "ubshmem" &&
                    !globalConfig().ascend_use_fabric_mem) {
                    hugepage_segment_ptrs_.emplace_back(
                        ptr, HugepageSegmentDeleter{mapped_size});
                } else {
                    ascend_segment_ptrs_.emplace_back(
                        ptr, AscendSegmentDeleter{this->protocol});
                }
#endif
            } else if (this->protocol == "sunrise_link") {
#if defined(USE_SUNRISE)
                sunrise_segment_ptrs_.emplace_back(ptr,
                                                   SunriseSegmentDeleter{});
#else
                LOG(ERROR)
                    << "sunrise_link protocol requires USE_SUNRISE build";
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
#endif
            } else if (this->protocol == "ub" && !use_mmap_segment) {
                // Only allocate_buffer_allocator_memory() memory goes back
                // through the UB free path; hugepage mmaps fall through to
                // munmap below.
                ub_segment_ptrs_.emplace_back(ptr,
                                              UbSegmentDeleter{mapped_size});
            } else if (use_mmap_segment) {
                // NUMA-segmented, hugepage or EFA/RDMA THP: track as mmap
                // allocation for munmap cleanup
                hugepage_segment_ptrs_.emplace_back(
                    ptr, HugepageSegmentDeleter{mapped_size});
            } else {
#ifdef USE_VRAM_SEGMENT
                vram_segment_ptrs_.emplace_back(ptr);
#else
                segment_ptrs_.emplace_back(ptr);
#endif
            }

            // Populate HugeTLB pages in parallel immediately before transfer-
            // engine registration. NUMA mappings use node-local workers for
            // each mbind region; direct mappings use the generic worker pool.
            if (parallel_hugetlb_population) {
                if (!seg_numa_nodes.empty()) {
                    populate_hugetlb_numa_mapping(ptr, mapped_size,
                                                  segment_numa_nodes);
                } else if (!is_mmap_arena_allocation(ptr)) {
                    populate_hugetlb_mapping(ptr, mapped_size);
                }
            }

            auto pinned_region =
                TryPinStoreSegment(ptr, mapped_size, this->protocol, "setup");
            auto mount_result = client_->MountSegment(
                ptr, mount_size, protocol, seg_location,
                egm_config.enabled ? egm_segments_.back().mount_state
                                   : nullptr);
            if (!mount_result.has_value()) {
                if (!ReleasePinnedRegionForFree(pinned_region,
                                                "Store setup segment")) {
                    setup_segment_memory_must_leak_ = true;
                }
                LOG(ERROR) << "Failed to mount segment: "
                           << toString(mount_result.error());
                return tl::unexpected(mount_result.error());
            }
            if (pinned_region) {
                setup_segment_pinned_regions_.push_back(
                    std::move(pinned_region));
            }
            if (egm_config.enabled) {
                egm_node_sizes[egm_node_index] -= segment_size;
                if (egm_node_sizes[egm_node_index] == 0) ++egm_node_index;
            }
        }
        if (total_glbseg_size == 0) {
            LOG(INFO) << "Global segment size is 0, skip mounting segment";
        }
#ifdef USE_ASCEND_DIRECT
        if (protocol == "ascend" && globalConfig().ascend_agent_mode &&
            !RestoreAgentModeDeviceZero()) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
#endif
    }

    // Start IPC server to accept FD from dummy clients
    if (!ipc_socket_path_.empty()) {
        if (start_ipc_server() != 0) {
            LOG(ERROR) << "Failed to start IPC server at " << ipc_socket_path_;
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
        LOG(INFO) << "Starting IPC server at " << ipc_socket_path_;
    }
    const auto distributed_config = DistributedStorageConfig::FromEnvironment();
    const bool enable_kvcs = distributed_config.UsesKvcs();
    FileStorageConfig file_storage_config;
    if (enable_ssd_offload || enable_kvcs) {
        file_storage_config = FileStorageConfig::FromEnvironment();
        if (enable_kvcs) {
            file_storage_config.storage_backend_type =
                StorageBackendType::kDistributed;
        }
        if (!ssd_offload_path.empty()) {
            file_storage_config.storage_filepath = ssd_offload_path;
        }
        if (!file_storage_config.Validate()) {
            LOG(ERROR) << "Invalid FileStorageConfig during setup";
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
    }
    InitColdWrites();
    if (enable_ssd_offload && start_offload_rpc_server) {
        // Start RPC server for offload operations (batch_get / release_buffer).
        // Admission was closed at setup_internal() entry and reopens inside
        // FileStorage::Init() right before ScanMeta() publishes local_rpc_addr.
        // Use port 0 to let the OS auto-allocate an available port.
        offload_rpc_server_ =
            std::make_unique<coro_rpc::coro_rpc_server>(1, 0, "0.0.0.0");
        offload_rpc_server_->register_handler<&RealClient::cold_write_begin>(
            this);
        offload_rpc_server_->register_handler<&RealClient::cold_write_chunk>(
            this);
        offload_rpc_server_->register_handler<&RealClient::cold_write_finish>(
            this);
        offload_rpc_server_->register_handler<&RealClient::cold_write_cancel>(
            this);
        offload_rpc_server_
            ->register_handler<&RealClient::batch_get_offload_object>(this);
        offload_rpc_server_
            ->register_handler<&RealClient::batch_get_offload_object_ranges>(
                this);
        offload_rpc_server_
            ->register_handler<&RealClient::release_offload_buffer>(this);
        offload_rpc_server_->register_handler<&RealClient::verify_disk_replica>(
            this);
        offload_rpc_server_
            ->register_handler<&RealClient::prefetch_offload_object>(this);
        offload_rpc_server_->async_start();
        auto err = offload_rpc_server_->get_errc();
        if (err) {
            LOG(ERROR) << "Failed to start offload RPC server: "
                       << err.message();
            offload_rpc_server_.reset();
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
        offload_rpc_port_ = offload_rpc_server_->port();
        LOG(INFO) << "Offload RPC server started on port " << offload_rpc_port_;

        // Build local_rpc_addr from hostname + auto-allocated port
        this->local_rpc_addr = buildHostNameWithPort(
            getHostNameWithoutPort(this->local_hostname), offload_rpc_port_);
    }
    if (this->local_rpc_addr.empty()) {
        this->local_rpc_addr = buildHostNameWithPort(
            getHostNameWithoutPort(this->local_hostname), local_rpc_port);
    }
    if (enable_ssd_offload || enable_kvcs) {
        try {
            file_storage_ = std::make_shared<FileStorage>(
                file_storage_config, client_, this->local_rpc_addr,
                client_->GetSsdMetricPtr());
        } catch (const std::invalid_argument &e) {
            LOG(ERROR) << "Invalid FileStorage parameters: " << e.what();
            if (offload_rpc_server_) {
                offload_rpc_server_->stop();
                offload_rpc_server_.reset();
            }
            this->local_rpc_addr.clear();
            this->offload_rpc_port_ = 0;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        } catch (const std::exception &e) {
            LOG(ERROR) << "Failed to construct FileStorage: " << e.what();
            if (offload_rpc_server_) {
                offload_rpc_server_->stop();
                offload_rpc_server_.reset();
            }
            this->local_rpc_addr.clear();
            this->offload_rpc_port_ = 0;
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
        auto init_result = InitFileStorageAndOpenOffloadAdmission();
        if (!init_result) {
            return init_result;
        }
    } else {
        offload_release_drain_.set_admitting(true);
        offload_rpc_drain_.set_admitting(true);
    }
    if (enable_ssd_offload) {
        // The dangling-replica heal in Client::Put needs an existence check
        // against this process's offload files, which only the FileStorage
        // owns. true: backing file is gone, false: present, nullopt: unknown.
        // Offload storage keys are tenant-scoped (the default tenant
        // included), so probe with the scoped key: a raw object key never
        // hits the scoped index and would report every healthy file gone.
        std::weak_ptr<FileStorage> weak_storage = file_storage_;
        client_->SetLocalDiskProbe(
            [weak_storage,
             tenant_id](const std::string &key) -> std::optional<bool> {
                auto storage = weak_storage.lock();
                if (!storage) {
                    return std::nullopt;
                }
                auto exists =
                    storage->Exists(TenantId(tenant_id).MakeScopedKey(key));
                if (!exists) {
                    return std::nullopt;
                }
                return !*exists;
            });
    }
    client_requester_ = std::make_shared<ClientRequester>();
    client_->SetColdWriteHandler([this](const auto &key, const auto &replica,
                                        const auto &slices, auto checksum) {
        return WriteColdObject(key, replica, slices, checksum);
    });
    if (enable_ssd_prefetch_) {
        // Prefetch needs the master-facing client for metadata and task
        // registration; local promotion additionally needs file_storage_.
        // A read-only client (no local SSD offload) can still trigger remote
        // holders.
        prefetcher_->throttle()->configure(ssd_prefetch_cooldown_sec_,
                                           ssd_prefetch_dedup_ttl_sec_);
        prefetcher_->Init(client_, file_storage_, client_requester_,
                          local_rpc_addr);
        LOG(INFO) << "SSD prefetch enabled: "
                  << CONFIG_KEY_SSD_PREFETCH_COOLDOWN_SEC << "="
                  << ssd_prefetch_cooldown_sec_ << "s, "
                  << CONFIG_KEY_SSD_PREFETCH_DEDUP_TTL_SEC << "="
                  << ssd_prefetch_dedup_ttl_sec_ << "s";
    }
    if (should_start_http_server) {
        if (start_http_server(selected_http_port) != 0) {
            LOG(WARNING) << "Failed to start client HTTP server on port "
                         << selected_http_port
                         << "; continuing without HTTP endpoints";
        }
    }

    {
        std::lock_guard<std::mutex> lock(dummy_heartbeat_mutex_);
        dummy_ping_client_ = client_;
    }

    return {};
}

int RealClient::setup_real(
    const std::string &local_hostname, const std::string &metadata_server,
    size_t global_segment_size, size_t local_buffer_size,
    const std::string &protocol, const std::string &rdma_devices,
    const std::string &master_server_addr,
    const std::shared_ptr<TransferEngine> &transfer_engine,
    const std::string &ipc_socket_path, bool enable_ssd_offload,
    const std::string &ssd_offload_path, const std::string &tenant_id,
    bool enable_client_http_server, int client_http_port) {
    return to_py_ret(setup_internal(
        local_hostname, metadata_server, global_segment_size, local_buffer_size,
        protocol, rdma_devices, master_server_addr, transfer_engine,
        ipc_socket_path, 50052, enable_ssd_offload, true, ssd_offload_path,
        tenant_id, enable_client_http_server, client_http_port));
}

namespace {
// Helper to get value from config dict with default
inline std::string get_config(const ConfigDict &config, const std::string &key,
                              const std::string &default_value = "") {
    auto it = config.find(key);
    return (it != config.end()) ? it->second : default_value;
}

inline std::optional<size_t> get_config_size(const ConfigDict &config,
                                             const std::string &key,
                                             size_t default_value) {
    auto it = config.find(key);
    if (it == config.end()) {
        return default_value;
    }

    auto parsed_size_opt = try_string_to_byte_size(it->second);
    if (!parsed_size_opt.has_value()) {
        LOG(ERROR) << "Invalid size value for config key '" << key
                   << "': " << it->second;
        return std::nullopt;
    }
    return static_cast<size_t>(parsed_size_opt.value());
}

inline bool get_config_bool(const ConfigDict &config, const std::string &key,
                            bool default_value) {
    auto it = config.find(key);
    if (it == config.end()) {
        return default_value;
    }

    const auto parsed = TryParseBool(it->second);
    if (parsed.has_value()) {
        return *parsed;
    }

    LOG(WARNING) << "Invalid boolean value for config key '" << key
                 << "': " << it->second << ", using default: " << default_value;
    return default_value;
}

inline std::optional<int> get_config_int(const ConfigDict &config,
                                         const std::string &key,
                                         int default_value) {
    auto it = config.find(key);
    if (it == config.end()) {
        return default_value;
    }

    const auto parsed_value =
        TryParseInteger<int>(it->second, {.trim_ascii_whitespace = true});
    if (!parsed_value.has_value()) {
        LOG(ERROR) << "Invalid integer value for config key '" << key
                   << "': " << it->second;
        return std::nullopt;
    }
    return *parsed_value;
}
}  // namespace

tl::expected<void, ErrorCode> RealClient::setup_internal(
    const ConfigDict &config) {
    // Extract required parameters (no defaults)
    std::string local_hostname = get_config(config, CONFIG_KEY_LOCAL_HOSTNAME);
    std::string metadata_server =
        get_config(config, CONFIG_KEY_METADATA_SERVER);
    bool enable_embedded_master =
        get_config_bool(config, CONFIG_KEY_ENABLE_EMBEDDED_MASTER, false);
    if (!enable_embedded_master) {
        enable_embedded_master = Environ::Process().GetTypedOr(
            EmbeddedMasterEnvironmentVariables::MOONCAKE_ENABLE_EMBEDDED_MASTER,
            false);
    }

    // Validate required parameters
    if (local_hostname.empty()) {
        LOG(ERROR) << "Missing required config: " << CONFIG_KEY_LOCAL_HOSTNAME;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (metadata_server.empty()) {
        if (enable_embedded_master) {
            metadata_server = "P2PHANDSHAKE";
        } else {
            LOG(ERROR) << "Missing required config: "
                       << CONFIG_KEY_METADATA_SERVER;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
    }

    // Extract optional parameters with defaults
    auto global_segment_size_opt = get_config_size(
        config, CONFIG_KEY_GLOBAL_SEGMENT_SIZE, DEFAULT_GLOBAL_SEGMENT_SIZE);
    if (!global_segment_size_opt.has_value()) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto local_buffer_size_opt = get_config_size(
        config, CONFIG_KEY_LOCAL_BUFFER_SIZE, DEFAULT_LOCAL_BUFFER_SIZE);
    if (!local_buffer_size_opt.has_value()) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    size_t global_segment_size = global_segment_size_opt.value();
    size_t local_buffer_size = local_buffer_size_opt.value();
    std::string protocol =
        get_config(config, CONFIG_KEY_PROTOCOL, DEFAULT_PROTOCOL);
    std::string rdma_devices = get_config(config, CONFIG_KEY_RDMA_DEVICES);
    std::string master_server_addr = get_config(
        config, CONFIG_KEY_MASTER_SERVER_ADDR,
        enable_embedded_master ? std::string() : DEFAULT_MASTER_SERVER_ADDR);
    std::string ipc_socket_path =
        get_config(config, CONFIG_KEY_IPC_SOCKET_PATH);

    // A size of 0 keeps the pure client/server setup semantics.
    // global_segment_size is a total capacity; protocols with a registration
    // limit split it into mountable chunks below.
    auto validate_min_size = [](const char *key, size_t value) {
        if (value != 0 && value < MIN_SEGMENT_SIZE) {
            LOG(ERROR) << "Invalid " << key << ": " << value
                       << ", must be 0 or at least " << MIN_SEGMENT_SIZE;
            return false;
        }
        return true;
    };
    auto validate_single_segment_size = [](const char *key, size_t value) {
        if ((value != 0 && value < MIN_SEGMENT_SIZE) ||
            value > MAX_SEGMENT_SIZE) {
            LOG(ERROR) << "Invalid " << key << ": " << value
                       << ", must be 0 or between " << MIN_SEGMENT_SIZE
                       << " and " << MAX_SEGMENT_SIZE;
            return false;
        }
        return true;
    };
    if (!validate_min_size(CONFIG_KEY_GLOBAL_SEGMENT_SIZE,
                           global_segment_size) ||
        !validate_single_segment_size(CONFIG_KEY_LOCAL_BUFFER_SIZE,
                                      local_buffer_size)) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::string ssd_offload_path = get_config(config, "ssd_offload_path");
    std::string tenant_id = get_config(config, CONFIG_KEY_TENANT_ID, "default");
    bool enable_ssd_offload =
        get_config_bool(config, "enable_ssd_offload", false);
    bool enable_client_http_server =
        get_config_bool(config, CONFIG_KEY_ENABLE_CLIENT_HTTP_SERVER, false);
    auto client_http_port_opt = get_config_int(
        config, CONFIG_KEY_CLIENT_HTTP_PORT, DEFAULT_CLIENT_HTTP_PORT);
    if (!client_http_port_opt.has_value()) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    int client_http_port = client_http_port_opt.value();

    // SSD prefetch knobs (all default off; see
    // docs/source/design/store/ssd-prefetch.md).
    const bool enable_ssd_prefetch =
        get_config_bool(config, CONFIG_KEY_ENABLE_SSD_PREFETCH, false);
    auto prefetch_cooldown_opt =
        get_config_size(config, CONFIG_KEY_SSD_PREFETCH_COOLDOWN_SEC,
                        DEFAULT_SSD_PREFETCH_COOLDOWN_SEC);
    auto prefetch_dedup_ttl_opt =
        get_config_size(config, CONFIG_KEY_SSD_PREFETCH_DEDUP_TTL_SEC,
                        DEFAULT_SSD_PREFETCH_DEDUP_TTL_SEC);
    if (!prefetch_cooldown_opt.has_value() ||
        !prefetch_dedup_ttl_opt.has_value()) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto egm_config =
        ParseEgmStorePoolConfig(config, protocol, global_segment_size);
    if (!egm_config) return tl::unexpected(egm_config.error());
    try {
        auto result = setup_internal(
            *egm_config, local_hostname, metadata_server, global_segment_size,
            local_buffer_size, protocol, rdma_devices, master_server_addr,
            nullptr, ipc_socket_path, 50052, enable_ssd_offload, true,
            ssd_offload_path, tenant_id, enable_client_http_server,
            client_http_port, enable_embedded_master, enable_ssd_prefetch,
            static_cast<int64_t>(*prefetch_cooldown_opt),
            static_cast<int64_t>(*prefetch_dedup_ttl_opt));
        if (!result && egm_config->enabled) {
            (void)tearDownAll_internal();
        }
        return result;
    } catch (...) {
        // The Python wrapper still owns this client when setup throws.
        if (egm_config->enabled) (void)tearDownAll_internal();
        throw;
    }
}

tl::expected<void, ErrorCode> RealClient::initAll_internal(
    const std::string &protocol_, const std::string &device_name,
    size_t mount_segment_size) {
    if (client_) {
        LOG(ERROR) << "Client is already initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    uint64_t buffer_allocator_size = 1024 * 1024 * 1024;
    return setup_internal("localhost:12345", "127.0.0.1:2379",
                          mount_segment_size, buffer_allocator_size, protocol_,
                          device_name);
}

int RealClient::initAll(const std::string &protocol_,
                        const std::string &device_name,
                        size_t mount_segment_size) {
    return to_py_ret(
        initAll_internal(protocol_, device_name, mount_segment_size));
}

tl::expected<void, ErrorCode> RealClient::tearDownAll_internal(
    bool final_teardown) {
    std::lock_guard teardown_lock(teardown_mutex_);
    // Serialize complete cleanup, including retries after a failed unregister.
    closed_.store(true, std::memory_order_release);
    stop_dummy_client_monitor();
    stop_http_server();
    while (!session_cleanup_drain_.drain_for(std::chrono::seconds(30))) {
        LOG(WARNING) << "Waiting for outstanding dummy session revokes";
    }
    std::unique_lock<std::shared_mutex> lock(dummy_client_mutex_);
    {
        std::lock_guard<std::mutex> heartbeat_lock(dummy_heartbeat_mutex_);
        dummy_ping_client_.reset();
        dummy_heartbeats_.clear();
    }
    // A local cold-write session cancels through our own offload server.
    // Keep it admitting calls until revokes have completed, including retries.
    std::vector<std::unique_ptr<SessionState>> detached;
    for (auto &[id, context] : shm_contexts_) {
        context.sessions_closing = true;
        if (context.sessions) detached.push_back(std::move(context.sessions));
    }
    lock.unlock();
    ErrorCode cleanup_error = cleanup_session_state(real_sessions_);
    auto record_error = [&](ErrorCode result) {
        if (cleanup_error == ErrorCode::OK) cleanup_error = result;
    };
    record_error(retry_closing_sessions(true));
    for (auto &sessions : detached)
        record_error(cleanup_detached_sessions({std::move(sessions)}));
    lock.lock();
    for (auto &[id, context] : shm_contexts_) {
        const auto result = unregister_dummy_cuda_buffers(context);
        if (result != ErrorCode::OK) cleanup_error = result;
    }
    // Keep the control socket available for cleanup retries. A successor
    // rejects cleanup requests addressed to this daemon.
    const bool has_cuda_imports = !cuda_allocations_.empty();
    const bool retain_dummy_staging =
        final_teardown && has_cuda_imports &&
        std::any_of(shm_contexts_.begin(), shm_contexts_.end(),
                    [this](const auto &entry) {
                        return dummy_cuda_io_pending(entry.second);
                    });
    if (!has_cuda_imports || cleanup_error == ErrorCode::OK || final_teardown) {
        lock.unlock();
        stop_ipc_server();
        lock.lock();
    }
    if (cleanup_error != ErrorCode::OK && !final_teardown) {
        session_cleanup_drain_.set_admitting(true);
        return tl::unexpected(cleanup_error);
    }
    lock.unlock();
    // Stop new offload work before draining any pool it can submit to.
    offload_rpc_drain_.set_admitting(false);
    if (client_) client_->SetColdWriteHandler({});
    StopColdWrites();
    while (!offload_rpc_drain_.drain_for(std::chrono::seconds(30))) {
        LOG(WARNING) << "Waiting for in-flight offload RPCs during teardown";
    }
    while (!offload_release_drain_.drain_for(std::chrono::seconds(30))) {
        LOG(WARNING)
            << "Waiting for in-flight offload buffer releases during teardown";
    }

    // Drain the prefetch pool before any resource release below. Pool jobs
    // capture shared_ptrs locked at submission, so a job blocked on its
    // metadata RPC keeps Client alive past client_.reset(); segment memory
    // must not be released (and must not stay registered with TE / published
    // on the master) while such a job is still running.
    if (prefetcher_) {
        prefetcher_->Shutdown();
    }

    if (offload_rpc_server_) {
        offload_rpc_server_->stop();
        offload_rpc_server_.reset();
    }
    StopOffloadReadPool();
    StopOffloadVerifyPool();
    if (file_storage_) {
        auto result = file_storage_->Shutdown();
        if (!result) storage_shutdown_error_ = result.error();
    }
    lock.lock();
    if (cleanup_error == ErrorCode::OK) cleanup_error = storage_shutdown_error_;
    if (client_) {
        for (auto it = egm_segments_.rbegin(); it != egm_segments_.rend();
             ++it) {
            auto &owner = it->allocation;
            if (!owner) continue;
            auto result =
                client_->UnmountSegment(owner->base(), owner->length());
            if (!result) {
                // A mount that rolled back already erased its Client record,
                // so unmount reports "not found" for a range that carries no
                // publication and no export. The retained state proves that;
                // release the backing in the pass below instead of leaking it
                // until process exit.
                if (it->mount_state && it->mount_state->cleanup_confirmed.load(
                                           std::memory_order_acquire)) {
                    LOG(INFO) << "EGM allocation has no live mount record ("
                              << toString(result.error())
                              << "); releasing confirmed allocation";
                    continue;
                }
                // Failed mounts may have no Client record even if
                // publication is uncertain. Retain memory unless unmount
                // confirms cleanup.
                LOG(ERROR) << "EGM unmount failed: " << toString(result.error())
                           << "; retaining allocation until process exit";
                if (cleanup_error == ErrorCode::OK)
                    cleanup_error = result.error();
                (void)owner.release();
            }
        }
        if (client_buffer_allocator_ && client_buffer_allocator_->size() > 0 &&
            protocol != "cxl") {
            auto unregister_result = client_->unregisterLocalMemory(
                client_buffer_allocator_->getBase(), true);
            if (!unregister_result) {
                LOG(WARNING)
                    << "Failed to unregister client local buffer on tear down: "
                    << toString(unregister_result.error());
            }
            std::unique_lock<std::shared_mutex> lock(registered_buffer_mutex_);
            local_buffer_region_.reset();
        }
        // Keep EGM Release separate from UnmountSegment above. Unmount only
        // removes Master metadata and TE registration; replica copy/move
        // workers may still hold local source slices. If reset drops the last
        // Client reference, its destructor stops and joins those workers before
        // we release backing memory. This is not a GPU completion barrier:
        // transfers that timed out may still require deferred cleanup.
        client_.reset();
    }
    // Free staging arenas only after the last storage-owned Client/TE owner.
    file_storage_.reset();
    if (embedded_master_) {
        embedded_master_->Stop();
        embedded_master_.reset();
    }
    // NoF I/O is drained by now (client_.reset() joined the worker pool).
    // Release this client's NoF registrations; on failure the caller-owned
    // buffers may still be DMA-translated and must not be freed or remapped.
    {
        const ErrorCode nof_rc = CleanupNofRegisteredBuffers();
        if (nof_rc != ErrorCode::OK && cleanup_error == ErrorCode::OK) {
            cleanup_error = nof_rc;
        }
    }
    for (auto it = egm_segments_.rbegin(); it != egm_segments_.rend(); ++it) {
        auto &owner = it->allocation;
        if (!owner) continue;
        auto status = owner->Release();
        if (!status.ok()) {
            LOG(ERROR) << "EGM release failed: " << status
                       << "; retaining allocation until process exit";
            if (cleanup_error == ErrorCode::OK)
                cleanup_error = ErrorCode::INTERNAL_ERROR;
            (void)owner.release();
        }
    }
    egm_segments_.clear();
    ReleaseAllMountedSegmentRecords();
    ReleaseAllAllocatedSegmentRecords();
    client_buffer_allocator_.reset();
    port_binder_.reset();
    const bool setup_segments_safe_to_free = ReleasePinnedRegionsForFree(
        setup_segment_pinned_regions_, "Store setup segment");
    if (!setup_segments_safe_to_free || setup_segment_memory_must_leak_) {
        for (auto &ptr : hugepage_segment_ptrs_) ptr.release();
        for (auto &ptr : segment_ptrs_) ptr.release();
#ifdef USE_MEMFABRIC
        for (auto &ptr : memfabric_segment_ptrs_) ptr.release();
#endif
        setup_segment_memory_must_leak_ = false;
    }
    hugepage_segment_ptrs_.clear();
    segment_ptrs_.clear();
#ifdef USE_MEMFABRIC
    memfabric_segment_ptrs_.clear();
#endif
    ub_segment_ptrs_.clear();
#ifdef USE_VRAM_SEGMENT
    vram_segment_ptrs_.clear();
#endif
#if defined(USE_SUNRISE)
    sunrise_segment_ptrs_.clear();
#endif
    local_hostname = "";
    local_rpc_addr.clear();
    offload_rpc_port_ = 0;
    device_name = "";
    protocol = "";
    prefer_direct_io_host_mmap_ = false;
    auto shm_it = shm_contexts_.begin();
    while (shm_it != shm_contexts_.end()) {
        auto &context = shm_it->second;
        context.client_buffer_allocator.reset();

        // A deferred mixed CUDA/SHM batch may outlive a borrowed engine.
        // Keep both sides mapped until process exit.
        if (retain_dummy_staging && !context.cuda_buffers.empty()) {
            shm_it = shm_contexts_.erase(shm_it);
            continue;
        }
        for (auto &seg : context.mapped_shms) {
            if (seg.shm_buffer == nullptr) {
                continue;
            }
#ifdef USE_NOF
            // Unregister the NoF registration before munmap (see
            // unmap_shm_internal). munmap is only safe once the translation is
            // gone; if unregister fails, retain the mapping (quarantine) so the
            // VA cannot be reused while the translation to it is live.
            if (seg.spdk_registered) {
                if (!nof_runtime_.initiator ||
                    nof_runtime_.initiator->UnregisterMemory(seg.shm_buffer) !=
                        ErrorCode::OK) {
                    LOG(ERROR) << "Failed to unregister received shm from the "
                                  "NoF initiator during teardown: "
                               << seg.shm_buffer
                               << "; quarantining mapping (never munmap)";
                    quarantine_shms_.push_back(std::move(seg));
                    seg.shm_buffer = nullptr;
                    continue;
                }
                seg.spdk_registered = false;
            }
#endif
            if (seg.is_ascend) {
                teardown_ascend_shm_buffer(seg);
            } else if (munmap(seg.shm_buffer, seg.shm_size) != 0) {
                LOG(ERROR) << "Failed to unmap shm: " << seg.shm_name
                           << ", error: " << strerror(errno);
            }
            seg.shm_buffer = nullptr;
        }
        context.mapped_shms.clear();

        shm_it = shm_contexts_.erase(shm_it);
    }
    // Re-attempt quarantined segments (unregister failed during this teardown
    // or an earlier one). Failures stay pinned (never munmapped) until process
    // exit, and are reported so teardown does not claim success while
    // translations stay live.
    if (RetryQuarantinedShmsLocked() != ErrorCode::OK &&
        cleanup_error == ErrorCode::OK) {
        cleanup_error = ErrorCode::INTERNAL_ERROR;
    }
    if (!cuda_allocations_.empty() && cleanup_error == ErrorCode::OK)
        cleanup_error = ErrorCode::INTERNAL_ERROR;
    {
        std::lock_guard sessions_lock(real_sessions_.mutex);
        real_sessions_.get_sessions.clear();
        real_sessions_.put_sessions.clear();
        real_sessions_.put_session_operations.clear();
        std::lock_guard owners_lock(session_put_owners_mutex_);
        session_put_owners_.clear();
    }
    closing_sessions_.clear();  // monitor stopped and unmap RPCs drained
    if (cleanup_error != ErrorCode::OK) return tl::unexpected(cleanup_error);
    return {};
}

ErrorCode RealClient::CleanupNofRegisteredBuffers() {
    if (!nof_runtime_.initiator) {
        nof_buffer_cleanup_failed_.store(false, std::memory_order_release);
        return ErrorCode::OK;
    }
    bool failed = false;
    std::unique_lock<std::shared_mutex> lock(registered_buffer_mutex_);
    for (auto it = registered_buffer_sizes_.begin();
         it != registered_buffer_sizes_.end();) {
        const ErrorCode rc =
            nof_runtime_.initiator->UnregisterMemory(it->first);
        if (rc != ErrorCode::OK) {
            // Keep the record: the DMA translation state is unconfirmed,
            // so the buffer must stay mapped.
            LOG(ERROR) << "NoF registration for buffer " << it->first
                       << " could not be released; its NoF pages stay "
                          "quarantined — do NOT free or remap this buffer "
                          "before process exit";
            failed = true;
            ++it;
        } else {
            it = registered_buffer_sizes_.erase(it);
        }
    }
    nof_buffer_cleanup_failed_.store(failed, std::memory_order_release);
    return failed ? ErrorCode::INTERNAL_ERROR : ErrorCode::OK;
}

ErrorCode RealClient::RetryQuarantinedShmsLocked() {
    auto it = quarantine_shms_.begin();
    while (it != quarantine_shms_.end()) {
        // The transfer engine may still hold this region (unregisterLocalMemory
        // failed earlier): retry it first, and never munmap while TE still has
        // the MR registered, or a later mmap reusing this VA would collide
        // (ERR_ADDRESS_OVERLAPPED) or DMA to unmapped memory.
        if (it->te_unregister_pending) {
            if (!client_) {
                // No client left to retry against (torn down). Conservatively
                // retain the mapping rather than risk a stale TE registration;
                // it is released by the OS at process exit.
                ++it;
                continue;
            }
            if (!client_->unregisterLocalMemory(it->shm_buffer, true)) {
                ++it;
                continue;
            }
            it->te_unregister_pending = false;
        }
#ifdef USE_NOF
        // A quarantined segment may still have a live NoF registration: only
        // munmap once the translation is actually released.
        if (it->spdk_registered) {
            if (!nof_runtime_.initiator ||
                nof_runtime_.initiator->UnregisterMemory(it->shm_buffer) !=
                    ErrorCode::OK) {
                ++it;
                continue;
            }
            it->spdk_registered = false;
        }
#endif
        if (munmap(it->shm_buffer, it->shm_size) != 0) {
            LOG(ERROR) << "Failed to munmap quarantined shm: " << it->shm_name
                       << ", error: " << strerror(errno);
            ++it;
            continue;
        }
        LOG(INFO) << "Released quarantined shared memory: " << it->shm_name
                  << ", size: " << it->shm_size;
        it = quarantine_shms_.erase(it);
    }
    return quarantine_shms_.empty() ? ErrorCode::OK : ErrorCode::INTERNAL_ERROR;
}

int RealClient::tearDownAll() { return to_py_ret(tearDownAll_internal()); }

int RealClient::mountSegment(const std::string &path, size_t offset,
                             size_t size, const std::string &protocol,
                             const std::string &location,
                             std::vector<std::string> &out_segment_ids) {
    if (!client_) {
        LOG(ERROR) << "Client not initialized";
        return -1;
    }

    size_t page_size = sysconf(_SC_PAGESIZE);

    int fd = open(path.c_str(), O_RDWR);
    if (fd < 0) {
        LOG(ERROR) << "open failed for " << path << ": " << strerror(errno);
        return -1;
    }

    struct stat st;
    if (fstat(fd, &st) != 0) {
        LOG(ERROR) << "fstat failed for " << path << ": " << strerror(errno);
        close(fd);
        return -1;
    }

    if (offset > (size_t)st.st_size || size > (size_t)st.st_size - offset) {
        LOG(ERROR) << "requested range [offset=" << offset << ", size=" << size
                   << "] exceeds file size " << st.st_size;
        close(fd);
        return -1;
    }

    if (offset % page_size != 0) {
        LOG(ERROR) << "offset " << offset
                   << " is not page-aligned (page_size=" << page_size << ")";
        close(fd);
        return -1;
    }

    const auto split_limit = GetTransportRegistrationLimit(protocol);
    size_t remaining = size;
    size_t current_offset = offset;
    std::vector<std::string> mounted_ids;
    std::vector<MountedSegmentRecord> mounted_records;

    while (remaining > 0) {
        size_t chunk_size =
            GetNextSegmentSize(remaining, split_limit, page_size);
        if (chunk_size == 0) break;

        void *ptr = mmap(nullptr, chunk_size, PROT_READ | PROT_WRITE,
                         MAP_SHARED, fd, current_offset);
        if (ptr == MAP_FAILED) {
            LOG(ERROR) << "mmap failed for " << path << ": " << strerror(errno);
            break;
        }

        auto result =
            client_->MountSegmentAndGetId(ptr, chunk_size, protocol, location);
        if (!result.has_value()) {
            LOG(ERROR) << "MountSegmentAndGetId failed";
            munmap(ptr, chunk_size);
            break;
        }

        std::string segment_id = UuidToString(result.value());
        mounted_ids.push_back(segment_id);
        mounted_records.push_back({ptr, chunk_size, path});

        remaining -= chunk_size;
        current_offset += chunk_size;
    }

    close(fd);

    // If not all chunks were mounted, roll back successfully mounted ones
    if (remaining > 0) {
        for (size_t i = 0; i < mounted_ids.size(); ++i) {
            UUID id;
            if (StringToUuid(mounted_ids[i], id)) {
                client_->UnmountSegmentById(id);
            }
            if (mounted_records[i].mmap_base) {
                munmap(mounted_records[i].mmap_base, mounted_records[i].size);
            }
        }
        out_segment_ids.clear();
        return -1;
    }

    {
        std::lock_guard<std::mutex> lock(mounted_segment_records_mutex_);
        for (size_t i = 0; i < mounted_ids.size(); ++i) {
            mounted_segment_records_[mounted_ids[i]] = mounted_records[i];
        }
    }
    out_segment_ids = std::move(mounted_ids);
    return 0;
}

void RealClient::ReleaseMountedSegmentRecord(const std::string &segment_id) {
    MountedSegmentRecord record;
    bool found = false;
    {
        std::lock_guard<std::mutex> lock(mounted_segment_records_mutex_);
        auto it = mounted_segment_records_.find(segment_id);
        if (it != mounted_segment_records_.end()) {
            record = it->second;
            mounted_segment_records_.erase(it);
            found = true;
        }
    }
    if (found && record.mmap_base) {
        munmap(record.mmap_base, record.size);
    }
}

void RealClient::ReleaseAllMountedSegmentRecords() {
    std::vector<MountedSegmentRecord> records;
    {
        std::lock_guard<std::mutex> lock(mounted_segment_records_mutex_);
        records.reserve(mounted_segment_records_.size());
        for (auto &entry : mounted_segment_records_) {
            records.push_back(entry.second);
        }
        mounted_segment_records_.clear();
    }
    for (auto &record : records) {
        if (record.mmap_base) {
            munmap(record.mmap_base, record.size);
        }
    }
}

void RealClient::FreeAllocatedStoreSegment(AllocatedSegmentRecord &record) {
    if (record.base && ReleasePinnedRegionForFree(record.pinned_region,
                                                  "allocated Store segment")) {
        free_memory(record.protocol, record.base);
    }
}

void RealClient::ReleaseAllocatedSegmentRecord(const std::string &segment_id) {
    AllocatedSegmentRecord record;
    bool found = false;
    {
        std::lock_guard<std::mutex> lock(allocated_segment_records_mutex_);
        auto it = allocated_segment_records_.find(segment_id);
        if (it != allocated_segment_records_.end()) {
            record = it->second;
            allocated_segment_records_.erase(it);
            found = true;
        }
    }
    if (found && record.base) {
        FreeAllocatedStoreSegment(record);
    }
}

void RealClient::ReleaseAllAllocatedSegmentRecords() {
    std::unordered_map<std::string, AllocatedSegmentRecord> records;
    {
        std::lock_guard<std::mutex> lock(allocated_segment_records_mutex_);
        records.swap(allocated_segment_records_);
    }
    for (auto &entry : records) {
        FreeAllocatedStoreSegment(entry.second);
    }
}

int RealClient::unmountSegment(const std::vector<std::string> &segment_ids,
                               uint64_t grace_period_seconds) {
    if (!client_) {
        LOG(ERROR) << "Client not initialized";
        return -1;
    }

    uint64_t grace_period_ms = grace_period_seconds * 1000;
    int first_error = 0;
    struct SegmentToUnmount {
        std::string segment_id;
        UUID id;
    };
    std::vector<SegmentToUnmount> to_unmount;
    std::vector<std::pair<std::string, MountedSegmentRecord>> to_cleanup;
    {
        std::lock_guard<std::mutex> lock(mounted_segment_records_mutex_);
        for (const auto &segment_id : segment_ids) {
            UUID id;
            if (!StringToUuid(segment_id, id)) {
                LOG(ERROR) << "Invalid segment_id: " << segment_id;
                if (first_error == 0) first_error = -1;
                continue;
            }

            auto it = mounted_segment_records_.find(segment_id);
            if (it == mounted_segment_records_.end()) {
                LOG(ERROR) << "segment_id not found in mounted records: "
                           << segment_id;
                if (first_error == 0) first_error = -1;
                continue;
            }
            if (grace_period_ms != 0 && it->second.caller_owned) {
                LOG(ERROR) << "caller-owned segment " << segment_id
                           << " cannot be unmounted with a grace period: its "
                              "owner may free it while it is still read";
                if (first_error == 0) first_error = -1;
                continue;
            }

            to_unmount.push_back({segment_id, id});
        }
    }

    for (auto &entry : to_unmount) {
        std::function<void(const UUID &)> cleanup_callback;
        if (grace_period_ms != 0) {
            cleanup_callback = [this](const UUID &cleanup_id) {
                ReleaseMountedSegmentRecord(UuidToString(cleanup_id));
            };
        }
        auto result = client_->UnmountSegmentById(entry.id, grace_period_ms,
                                                  std::move(cleanup_callback));
        if (!result.has_value()) {
            LOG(ERROR) << "UnmountSegmentById failed for " << entry.segment_id;
            if (first_error == 0) {
                first_error = static_cast<int>(result.error());
            }
            continue;  // Don't release local resources on failure
        }

        // For immediate unmount, clean up local mmap/fd right away.
        // For graceful unmount, local mmap/fd is kept until the segment
        // is actually removed or the client destructor runs.
        if (grace_period_ms == 0) {
            std::lock_guard<std::mutex> lock(mounted_segment_records_mutex_);
            auto it = mounted_segment_records_.find(entry.segment_id);
            if (it != mounted_segment_records_.end()) {
                to_cleanup.emplace_back(entry.segment_id, it->second);
                mounted_segment_records_.erase(it);
            }
        }
    }

    for (auto &p : to_cleanup) {
        if (p.second.mmap_base) {
            munmap(p.second.mmap_base, p.second.size);
        }
    }

    return first_error;
}

int RealClient::mountSegment(void *buffer, size_t size,
                             const std::string &protocol,
                             const std::string &location,
                             std::vector<std::string> &out_segment_ids) {
    if (!client_) {
        LOG(ERROR) << "Client not initialized";
        return -1;
    }
    if (!buffer || size == 0) {
        LOG(ERROR) << "invalid buffer " << buffer << " of size " << size;
        return -1;
    }

    const auto split_limit = GetTransportRegistrationLimit(protocol);
    std::vector<std::string> mounted_ids;
    size_t offset = 0;
    while (offset < size) {
        const size_t chunk_size = GetNextSegmentSize(
            size - offset, split_limit, facebook::cachelib::Slab::kSize);
        if (chunk_size == 0) break;
        auto result =
            client_->MountSegmentAndGetId(static_cast<char *>(buffer) + offset,
                                          chunk_size, protocol, location);
        if (!result.has_value()) {
            LOG(ERROR) << "MountSegmentAndGetId failed for buffer " << buffer
                       << " at offset " << offset << ": "
                       << toString(result.error());
            break;
        }
        mounted_ids.push_back(UuidToString(result.value()));
        offset += chunk_size;
    }

    if (offset < size) {
        for (const auto &segment_id : mounted_ids) {
            UUID id;
            if (StringToUuid(segment_id, id)) client_->UnmountSegmentById(id);
        }
        out_segment_ids.clear();
        return -1;
    }

    {
        std::lock_guard<std::mutex> lock(mounted_segment_records_mutex_);
        for (const auto &segment_id : mounted_ids) {
            mounted_segment_records_[segment_id].caller_owned = true;
        }
    }
    out_segment_ids = std::move(mounted_ids);
    return 0;
}

int RealClient::allocateAndMountSegment(
    size_t size, const std::string &protocol, const std::string &location,
    std::vector<std::string> &out_segment_ids, size_t *out_allocated_size) {
    if (!client_) {
        LOG(ERROR) << "Client not initialized";
        return -1;
    }

    if (size == 0) {
        LOG(ERROR) << "size is 0";
        return -1;
    }

    const size_t slab_size = facebook::cachelib::Slab::kSize;
    // Check overflow before aligning up to slab_size
    if (size > std::numeric_limits<size_t>::max() - (slab_size - 1)) {
        LOG(ERROR) << "size " << size
                   << " overflows when aligning to slab_size";
        return -1;
    }
    // Round up total size to slab_size multiple
    size_t aligned_total_size =
        ((size + slab_size - 1) / slab_size) * slab_size;
    const auto split_limit = GetTransportRegistrationLimit(protocol);
    size_t remaining = aligned_total_size;
    std::vector<std::string> mounted_ids;
    std::vector<AllocatedSegmentRecord> allocated_records;

    while (remaining > 0) {
        size_t chunk_size =
            GetNextSegmentSize(remaining, split_limit, slab_size);
        if (chunk_size == 0) break;

        void *ptr = allocate_buffer_allocator_memory(
            chunk_size, protocol, slab_size, /*dma_allocator=*/nullptr,
            prefer_direct_io_host_mmap_);
        if (!ptr) {
            LOG(ERROR) << "allocate_buffer_allocator_memory failed for size "
                       << chunk_size;
            break;
        }

        auto pinned_region =
            TryPinStoreSegment(ptr, chunk_size, protocol, "allocated");
        auto result =
            client_->MountSegmentAndGetId(ptr, chunk_size, protocol, location);
        if (!result.has_value()) {
            LOG(ERROR) << "MountSegmentAndGetId failed";
            if (ReleasePinnedRegionForFree(pinned_region,
                                           "allocated Store segment")) {
                free_memory(protocol, ptr);
            }
            break;
        }

        std::string segment_id = UuidToString(result.value());
        mounted_ids.push_back(segment_id);
        allocated_records.push_back(
            {ptr, chunk_size, protocol, std::move(pinned_region)});

        remaining -= chunk_size;
    }

    if (remaining > 0) {
        for (size_t i = 0; i < mounted_ids.size(); ++i) {
            UUID id;
            if (StringToUuid(mounted_ids[i], id)) {
                client_->UnmountSegmentById(id);
            }
            if (allocated_records[i].base) {
                FreeAllocatedStoreSegment(allocated_records[i]);
            }
        }
        out_segment_ids.clear();
        return -1;
    }

    {
        std::lock_guard<std::mutex> lock(allocated_segment_records_mutex_);
        for (size_t i = 0; i < mounted_ids.size(); ++i) {
            allocated_segment_records_[mounted_ids[i]] = allocated_records[i];
        }
    }
    if (out_allocated_size) {
        *out_allocated_size = aligned_total_size;
    }
    out_segment_ids = std::move(mounted_ids);
    return 0;
}

int RealClient::unmountAndFreeSegment(
    const std::vector<std::string> &segment_ids,
    uint64_t grace_period_seconds) {
    if (!client_) {
        LOG(ERROR) << "Client not initialized";
        return -1;
    }

    uint64_t grace_period_ms = grace_period_seconds * 1000;
    int first_error = 0;
    struct SegmentToUnmount {
        std::string segment_id;
        UUID id;
    };
    std::vector<SegmentToUnmount> to_unmount;
    std::vector<std::pair<std::string, AllocatedSegmentRecord>> to_cleanup;
    {
        std::lock_guard<std::mutex> lock(allocated_segment_records_mutex_);
        for (const auto &segment_id : segment_ids) {
            UUID id;
            if (!StringToUuid(segment_id, id)) {
                LOG(ERROR) << "Invalid segment_id: " << segment_id;
                if (first_error == 0) first_error = -1;
                continue;
            }

            auto it = allocated_segment_records_.find(segment_id);
            if (it == allocated_segment_records_.end()) {
                LOG(ERROR) << "segment_id not found in allocated records: "
                           << segment_id;
                if (first_error == 0) first_error = -1;
                continue;
            }

            to_unmount.push_back({segment_id, id});
        }
    }

    for (auto &entry : to_unmount) {
        std::function<void(const UUID &)> cleanup_callback;
        if (grace_period_ms != 0) {
            cleanup_callback = [this](const UUID &cleanup_id) {
                ReleaseAllocatedSegmentRecord(UuidToString(cleanup_id));
            };
        }
        auto result = client_->UnmountSegmentById(entry.id, grace_period_ms,
                                                  std::move(cleanup_callback));
        if (!result.has_value()) {
            LOG(ERROR) << "UnmountSegmentById failed for " << entry.segment_id;
            if (first_error == 0) {
                first_error = static_cast<int>(result.error());
            }
            continue;  // Don't release local resources on failure
        }

        if (grace_period_ms == 0) {
            std::lock_guard<std::mutex> lock(allocated_segment_records_mutex_);
            auto it = allocated_segment_records_.find(entry.segment_id);
            if (it != allocated_segment_records_.end()) {
                to_cleanup.emplace_back(entry.segment_id, it->second);
                allocated_segment_records_.erase(it);
            }
        }
    }

    for (auto &p : to_cleanup) {
        FreeAllocatedStoreSegment(p.second);
    }

    return first_error;
}

int RealClient::drainLocalDiskSegment(uint64_t grace_period_seconds) {
    if (!client_) {
        LOG(ERROR) << "Client not initialized";
        return -1;
    }
    if (!file_storage_) {
        LOG(WARNING) << "action=drain_local_disk_segment, "
                        "warn=ssd_offload_not_enabled";
        return 0;
    }
    auto result =
        file_storage_->DrainLocalDiskSegment(grace_period_seconds * 1000);
    return result ? 0 : -1;
}

int RealClient::health_check() {
    if (closed_.load()) return HC_NOT_INITIALIZED;
    if (!client_) return HC_NOT_INITIALIZED;
    if (!client_->is_ping_healthy()) return HC_MASTER_UNREACHABLE;
    return HC_HEALTHY;
}

int RealClient::start_http_server(int port) {
    using namespace coro_http;

    if (http_server_) {
        LOG(WARNING) << "Client HTTP server is already running";
        return 0;
    }

    http_server_ = std::make_unique<coro_http_server>(/*thread_num=*/1, port);
    // Copied onto each connection at accept time.
    http_server_->set_max_http_body_size(kMaxHttpBodyBytes);

    http_server_->set_http_handler<GET>(
        "/health", [this](coro_http_request &req, coro_http_response &resp) {
            int code = health_check();
            std::string status_str;
            switch (code) {
                case HC_HEALTHY:
                    status_str = "healthy";
                    break;
                case HC_NOT_INITIALIZED:
                    status_str = "not_initialized";
                    break;
                case HC_MASTER_UNREACHABLE:
                    status_str = "master_unreachable";
                    break;
                default:
                    status_str = "unknown";
                    break;
            }
            std::string body = "{\"status\":\"" + status_str +
                               "\",\"code\":" + std::to_string(code) + "}";
            resp.add_header("Content-Type", "application/json");
            auto http_status = (code == HC_HEALTHY)
                                   ? status_type::ok
                                   : status_type::service_unavailable;
            resp.set_status_and_content(http_status, std::move(body));
        });

    http_server_->set_http_handler<GET>(
        "/metrics", [this](coro_http_request &req, coro_http_response &resp) {
            if (!client_) {
                resp.set_status_and_content(status_type::service_unavailable,
                                            "client not initialized");
                return;
            }
            auto result = client_->SerializeMetrics();
            if (!result) {
                resp.set_status_and_content(status_type::service_unavailable,
                                            "metrics not available");
                return;
            }
            resp.add_header("Content-Type", "text/plain; version=0.0.4");
            resp.set_status_and_content(status_type::ok, std::move(*result));
        });

    http_server_->set_http_handler<GET>(
        "/metrics/summary",
        [this](coro_http_request &req, coro_http_response &resp) {
            if (!client_) {
                resp.set_status_and_content(status_type::service_unavailable,
                                            "client not initialized");
                return;
            }
            auto result = client_->GetSummaryMetrics();
            if (!result) {
                resp.set_status_and_content(status_type::service_unavailable,
                                            "metrics not available");
                return;
            }
            resp.add_header("Content-Type", "text/plain");
            resp.set_status_and_content(status_type::ok, std::move(*result));
        });

    http_server_->set_http_handler<GET>(
        "/version", [](coro_http_request &req, coro_http_response &resp) {
            std::string body = "{\"version\":\"" + GetMooncakeStoreVersion() +
                               "\",\"display_version\":\"" +
                               std::string(MOONCAKE_DISPLAY_VERSION) + "\"}";
            resp.add_header("Content-Type", "application/json");
            resp.set_status_and_content(status_type::ok, std::move(body));
        });

    auto ec = http_server_->async_start();
    if (ec.hasResult()) {
        LOG(WARNING) << "Failed to start HTTP server on port " << port;
        http_server_.reset();
        return -1;
    }
    LOG(INFO) << "Client HTTP server started on port " << port;
    return 0;
}

void RealClient::stop_http_server() {
    if (http_server_) {
        http_server_->stop();
        http_server_.reset();
        LOG(INFO) << "Client HTTP server stopped";
    }
}

tl::expected<void, ErrorCode> RealClient::put_internal(
    const std::string &key, std::span<const char> value,
    const ReplicateConfig &config,
    const std::shared_ptr<ClientBufferAllocator> &client_buffer_allocator) {
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_buffer_allocator) {
        LOG(ERROR) << "Client buffer allocator is not provided";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (config.data_type == ObjectDataType::WEIGHT) {
        auto slices = split_into_slices(const_cast<char *>(value.data()),
                                        value.size_bytes());
        std::vector<BufferHandle> staging_handles;
        return client_->Put(key, slices, config, [&](const auto &raw_slices) {
            return StageWriteSlices(client_buffer_allocator, raw_slices,
                                    staging_handles);
        });
    }
    auto alloc_result = client_buffer_allocator->allocate(value.size_bytes());
    if (!alloc_result) {
        LOG(ERROR) << "Failed to allocate buffer for put operation, key: "
                   << key << ", value size: " << value.size();
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &buffer_handle = *alloc_result;
    auto scatter_result = gather_maybe_device_to_host(
        buffer_handle.ptr(), value.data(), value.size_bytes(), "put:" + key);
    if (!scatter_result) {
        return tl::unexpected(scatter_result.error());
    }

    std::vector<Slice> slices = split_into_slices(buffer_handle);

    auto put_result = client_->Put(key, slices, config);
    if (!put_result) {
        return tl::unexpected(put_result.error());
    }

    return {};
}

tl::expected<void, ErrorCode> RealClient::put_dummy_helper(
    const std::string &key, std::span<const char> value,
    const ReplicateConfig &config, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *pinned = pin_dummy_context(client_id, io_lock);
    if (!pinned) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &context = *pinned;
#ifdef USE_ASCEND_DIRECT
    auto context_result =
        set_context_from_dummy_shms(protocol, context.mapped_shms, "put");
    if (!context_result) {
        return context_result;
    }
#endif

    return put_internal(key, value, config, context.client_buffer_allocator);
}

int RealClient::put(const std::string &key, std::span<const char> value,
                    const ReplicateConfig &config) {
    auto result = execute_timed_operation<tl::expected<void, ErrorCode>>(
        [&]() {
            return put_internal(key, value, config, client_buffer_allocator_);
        },
        [](const auto &ret) { return ret.has_value(); },
        [&](uint64_t latency_us, const auto &) {
            client_->ObserveTransferOperation(TransferOperationKind::kWrite,
                                              "put", value.size_bytes(),
                                              latency_us);
        });
    return to_py_ret(result);
}

tl::expected<void, ErrorCode> RealClient::put_batch_internal(
    const std::vector<std::string> &keys,
    const std::vector<std::span<const char>> &values,
    const ReplicateConfig &config,
    const std::shared_ptr<ClientBufferAllocator> &client_buffer_allocator) {
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (keys.size() != values.size()) {
        LOG(ERROR) << "Key and value size mismatch";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_buffer_allocator) {
        LOG(ERROR) << "Client buffer allocator is not provided";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (config.data_type == ObjectDataType::WEIGHT) {
        std::vector<std::vector<Slice>> raw_slices;
        for (const auto &value : values)
            raw_slices.push_back(split_into_slices(
                const_cast<char *>(value.data()), value.size_bytes()));
        std::vector<BufferHandle> staging_handles;
        auto results = client_->BatchPut(
            keys, raw_slices, config, [&](const auto &slices) {
                return StageWriteSlices(client_buffer_allocator, slices,
                                        staging_handles);
            });
        for (const auto &result : results)
            if (!result) return tl::make_unexpected(result.error());
        return {};
    }
    std::vector<BufferHandle> buffer_handles;
    std::unordered_map<std::string, std::vector<Slice>> batched_slices;
    batched_slices.reserve(keys.size());

    for (size_t i = 0; i < keys.size(); ++i) {
        auto &key = keys[i];
        auto &value = values[i];
        auto alloc_result =
            client_buffer_allocator->allocate(value.size_bytes());
        if (!alloc_result) {
            LOG(ERROR)
                << "Failed to allocate buffer for put_batch operation, key: "
                << key << ", value size: " << value.size();
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        auto &buffer_handle = *alloc_result;
        auto scatter_result =
            gather_maybe_device_to_host(buffer_handle.ptr(), value.data(),
                                        value.size_bytes(), "put_batch:" + key);
        if (!scatter_result) {
            return tl::unexpected(scatter_result.error());
        }
        auto slices = split_into_slices(buffer_handle);
        buffer_handles.emplace_back(std::move(*alloc_result));
        batched_slices.emplace(key, std::move(slices));
    }

    // Convert unordered_map to vector format expected by BatchPut
    std::vector<std::vector<mooncake::Slice>> ordered_batched_slices;
    ordered_batched_slices.reserve(keys.size());
    for (const auto &key : keys) {
        auto it = batched_slices.find(key);
        if (it != batched_slices.end()) {
            ordered_batched_slices.emplace_back(it->second);
        } else {
            LOG(ERROR) << "Missing slices for key: " << key;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
    }

    auto results = client_->BatchPut(keys, ordered_batched_slices, config);

    // Check if any operations failed
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i]) {
            return tl::unexpected(results[i].error());
        }
    }
    return {};
}

tl::expected<void, ErrorCode> RealClient::put_batch_dummy_helper(
    const std::vector<std::string> &keys,
    const std::vector<std::span<const char>> &values,
    const ReplicateConfig &config, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *pinned = pin_dummy_context(client_id, io_lock);
    if (!pinned) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &context = *pinned;
#ifdef USE_ASCEND_DIRECT
    auto context_result =
        set_context_from_dummy_shms(protocol, context.mapped_shms, "put_batch");
    if (!context_result) {
        return context_result;
    }
#endif

    return put_batch_internal(keys, values, config,
                              context.client_buffer_allocator);
}

int RealClient::put_batch(const std::vector<std::string> &keys,
                          const std::vector<std::span<const char>> &values,
                          const ReplicateConfig &config) {
    auto result = execute_timed_operation<tl::expected<void, ErrorCode>>(
        [&]() {
            return put_batch_internal(keys, values, config,
                                      client_buffer_allocator_);
        },
        [](const auto &ret) { return ret.has_value(); },
        [&](uint64_t latency_us, const auto &) {
            client_->ObserveTransferOperation(
                TransferOperationKind::kWrite, "put_batch",
                sum_value_sizes(values), latency_us);
        });
    return to_py_ret(result);
}

tl::expected<void, ErrorCode> RealClient::put_parts_internal(
    const std::string &key, const std::vector<std::span<const char>> &values,
    const ReplicateConfig &config,
    const std::shared_ptr<ClientBufferAllocator> &client_buffer_allocator) {
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_buffer_allocator) {
        LOG(ERROR) << "Client buffer allocator is not provided";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Calculate total size needed
    size_t total_size = 0;
    for (const auto &value : values) {
        total_size += value.size_bytes();
    }

    if (total_size == 0) {
        LOG(WARNING) << "Attempting to put empty data for key: " << key;
        return {};
    }

    // Allocate buffer using the new allocator
    auto alloc_result = client_buffer_allocator->allocate(total_size);
    if (!alloc_result) {
        LOG(ERROR) << "Failed to allocate buffer for put_parts operation, key: "
                   << key << ", total size: " << total_size;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto &buffer_handle = *alloc_result;

    // Copy all parts into the contiguous buffer
    size_t offset = 0;
    for (const auto &value : values) {
        auto scatter_result = gather_maybe_device_to_host(
            static_cast<char *>(buffer_handle.ptr()) + offset, value.data(),
            value.size_bytes(), "put_multi_value");
        if (!scatter_result) {
            return tl::unexpected(scatter_result.error());
        }
        offset += value.size_bytes();
    }

    // Split into slices
    std::vector<Slice> slices = split_into_slices(buffer_handle);

    // Perform the put operation - buffer_handle will be automatically released
    auto put_result = client_->Put(key, slices, config);
    if (!put_result) {
        LOG(ERROR) << "Put operation failed with error: "
                   << toString(put_result.error());
        return tl::unexpected(put_result.error());
    }

    return {};
}

tl::expected<void, ErrorCode> RealClient::put_parts_dummy_helper(
    const std::string &key, std::vector<std::span<const char>> values,
    const ReplicateConfig &config, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *pinned = pin_dummy_context(client_id, io_lock);
    if (!pinned) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &context = *pinned;
#ifdef USE_ASCEND_DIRECT
    auto context_result =
        set_context_from_dummy_shms(protocol, context.mapped_shms, "put_parts");
    if (!context_result) {
        return context_result;
    }
#endif

    return put_parts_internal(key, values, config,
                              context.client_buffer_allocator);
}

int RealClient::put_parts(const std::string &key,
                          std::vector<std::span<const char>> values,
                          const ReplicateConfig &config) {
    auto result = execute_timed_operation<tl::expected<void, ErrorCode>>(
        [&]() {
            return put_parts_internal(key, values, config,
                                      client_buffer_allocator_);
        },
        [](const auto &ret) { return ret.has_value(); },
        [&](uint64_t latency_us, const auto &) {
            client_->ObserveTransferOperation(
                TransferOperationKind::kWrite, "put_parts",
                sum_value_sizes(values), latency_us);
        });
    return to_py_ret(result);
}

tl::expected<void, ErrorCode> RealClient::remove_internal(
    const std::string &key, bool force) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto remove_result = client_->Remove(key, force);
    if (!remove_result) {
        return tl::unexpected(remove_result.error());
    }
    return {};
}

int RealClient::remove(const std::string &key, bool force) {
    return to_py_ret(remove_internal(key, force));
}

tl::expected<long, ErrorCode> RealClient::removeByRegex_internal(
    const std::string &str, bool force) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return client_->RemoveByRegex(str, force);
}

long RealClient::removeByRegex(const std::string &str, bool force) {
    return to_py_ret(removeByRegex_internal(str, force));
}

long RealClient::removeByPrefixes(const std::vector<std::string> &prefixes,
                                  bool force) {
    if (!client_) {
        return toInt(ErrorCode::INVALID_PARAMS);
    }
    return to_py_ret(client_->RemoveByPrefixes(prefixes, force));
}

tl::expected<int64_t, ErrorCode> RealClient::removeAll_internal(bool force) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return client_->RemoveAll(force);
}

long RealClient::removeAll(bool force) {
    return to_py_ret(removeAll_internal(force));
}

std::vector<tl::expected<void, ErrorCode>> RealClient::batchRemove_internal(
    const std::vector<std::string> &keys, bool force) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    return client_->BatchRemove(keys, force);
}

std::vector<int> RealClient::batchRemove(const std::vector<std::string> &keys,
                                         bool force) {
    auto results = batchRemove_internal(keys, force);
    std::vector<int> ret;
    ret.reserve(results.size());

    for (const auto &item : results) {
        if (item.has_value()) {
            ret.push_back(0);
        } else {
            ret.push_back(toInt(item.error()));
        }
    }
    return ret;
}

tl::expected<bool, ErrorCode> RealClient::isExist_internal(
    const std::string &key) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return client_->IsExist(key);
}

int RealClient::isExist(const std::string &key) {
    return isExist(key, ExistOptions{});
}

tl::expected<bool, ErrorCode> RealClient::isExistWithOptions_internal(
    const std::string &key, const ExistOptions &options) {
    auto result = isExist_internal(key);
    if (result && *result && options.prefetch_to_memory &&
        enable_ssd_prefetch_ && prefetcher_) {
        prefetcher_->TriggerPrefetch({key});
    }
    return result;
}

int RealClient::isExist(const std::string &key, const ExistOptions &options) {
    auto result = isExistWithOptions_internal(key, options);
    return result ? (*result ? 1 : 0) : toInt(result.error());
}

std::vector<tl::expected<bool, ErrorCode>>
RealClient::batchIsExistWithOptions_internal(
    const std::vector<std::string> &keys, const ExistOptions &options) {
    auto results = batchIsExist_internal(keys);
    if (options.prefetch_to_memory && enable_ssd_prefetch_ && prefetcher_) {
        std::vector<std::string> candidates;
        for (size_t i = 0; i < results.size(); ++i) {
            if (results[i] && *results[i]) {
                candidates.push_back(keys[i]);
            }
        }
        if (!candidates.empty()) {
            prefetcher_->TriggerPrefetch(candidates);
        }
    }
    return results;
}

std::vector<int> RealClient::batchIsExist(
    const std::vector<std::string> &keys) {
    return batchIsExist(keys, ExistOptions{});
}

std::vector<int> RealClient::batchIsExist(const std::vector<std::string> &keys,
                                          const ExistOptions &options) {
    auto internal_results = batchIsExistWithOptions_internal(keys, options);
    std::vector<int> results;
    results.reserve(internal_results.size());
    for (const auto &result : internal_results) {
        results.push_back(result ? (*result ? 1 : 0) : toInt(result.error()));
    }
    return results;
}

int RealClient::probeKey(const std::string &key) {
    auto result = probeKey_internal(key);

    if (result.has_value()) {
        return *result ? 1 : 0;  // 1 if exists, 0 if not
    } else {
        return toInt(result.error());
    }
}

std::vector<int> RealClient::batchProbeKey(const std::vector<std::string> &keys,
                                           const GrantLeasePolicy &policy) {
    auto internal_results = batchProbeKey_internal(keys, policy);
    std::vector<int> results;
    results.reserve(internal_results.size());

    for (const auto &result : internal_results) {
        if (result.has_value()) {
            results.push_back(result.value() ? 1 : 0);  // 1 if exists, 0 if not
        } else {
            results.push_back(toInt(result.error()));
        }
    }

    return results;
}

#define DEFINE_REAL_WEIGHT_METHOD(method, client_method, request_type, \
                                  result_type)                         \
    WeightRpcResult<result_type> RealClient::method(                   \
        const request_type &request) {                                 \
        if (!client_) {                                                \
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);     \
        }                                                              \
        return client_->client_method(request);                        \
    }

DEFINE_REAL_WEIGHT_METHOD(begin_weight_import, BeginWeightImport,
                          BeginWeightImportRequest, WeightRevisionMetadata)
DEFINE_REAL_WEIGHT_METHOD(commit_weight_import, CommitWeightImport,
                          CommitWeightImportRequest, WeightRevisionMetadata)
DEFINE_REAL_WEIGHT_METHOD(abort_weight_import, AbortWeightImport,
                          AbortWeightImportRequest, WeightRevisionMetadata)
DEFINE_REAL_WEIGHT_METHOD(get_weight_revision, GetWeightRevision,
                          GetWeightRevisionRequest, WeightRevisionView)
DEFINE_REAL_WEIGHT_METHOD(list_weight_revisions, ListWeightRevisions,
                          ListWeightRevisionsRequest,
                          ListWeightRevisionsResponse)
DEFINE_REAL_WEIGHT_METHOD(acquire_weight_revision_lease,
                          AcquireWeightRevisionLease,
                          AcquireWeightRevisionLeaseRequest,
                          WeightRevisionLease)
DEFINE_REAL_WEIGHT_METHOD(renew_weight_revision_lease, RenewWeightRevisionLease,
                          RenewWeightRevisionLeaseRequest, WeightRevisionLease)
DEFINE_REAL_WEIGHT_METHOD(start_weight_residency_operation,
                          StartWeightResidencyOperation,
                          StartWeightResidencyOperationRequest,
                          WeightResidencyOperation)
DEFINE_REAL_WEIGHT_METHOD(query_weight_operation, QueryWeightOperation,
                          QueryWeightOperationRequest, WeightResidencyOperation)
DEFINE_REAL_WEIGHT_METHOD(delete_weight_revision, DeleteWeightRevision,
                          DeleteWeightRevisionRequest, WeightRevisionMetadata)

#undef DEFINE_REAL_WEIGHT_METHOD

WeightRpcResult<void> RealClient::release_weight_revision_lease(
    const ReleaseWeightRevisionLeaseRequest &request) {
    if (!client_) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return client_->ReleaseWeightRevisionLease(request);
}

tl::expected<int64_t, ErrorCode> RealClient::getSize_internal(
    const std::string &key) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto query_result = client_->Query(key);

    if (!query_result) {
        return tl::unexpected(query_result.error());
    }

    const std::vector<Replica::Descriptor> &replica_list =
        query_result.value().replicas;

    // Calculate total size from all replicas' handles
    int64_t total_size = 0;
    if (!replica_list.empty()) {
        auto &replica = replica_list[0];
        total_size = calculate_total_size(replica);
    } else {
        LOG(ERROR) << "Internal error: replica_list is empty";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);  // Internal error
    }

    return total_size;
}

int64_t RealClient::getSize(const std::string &key) {
    return to_py_ret(getSize_internal(key));
}

tl::expected<void, ErrorCode> RealClient::map_shm_internal(
    int fd, uint64_t dummy_base_addr, size_t shm_size, bool is_local_buffer,
    const UUID &client_id) {
    return map_shm_internal_with_device(fd, dummy_base_addr, shm_size,
                                        is_local_buffer,
                                        kInvalidPhysicalDeviceId, client_id);
}

tl::expected<void, ErrorCode> RealClient::map_shm_internal_with_device(
    int fd, uint64_t dummy_base_addr, size_t shm_size, bool is_local_buffer,
    int32_t physical_device_id, const UUID &client_id) {
    if (fd < 0) {
        LOG(ERROR) << "Invalid file descriptor: " << fd;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    DummyRegistrationGuard registration(*this, client_id);
    std::stringstream addr_stream;
    addr_stream << "0x" << std::hex << dummy_base_addr;

    std::string shm_name =
        std::string(MOONCAKE_SHM_NAME) + "_" + std::to_string(client_id.first) +
        "_" + std::to_string(client_id.second) + "_" + addr_stream.str();
    std::unique_lock<std::shared_mutex> lock(dummy_client_mutex_);

    if (closed_.load()) {
        if (fd >= 0) close(fd);
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    // Check if this shm is already mapped
    auto context_it = shm_contexts_.find(client_id);
    if (context_it != shm_contexts_.end()) {
        if (context_it->second.sessions_closing) {
            if (fd >= 0) close(fd);
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        for (const auto &shm : context_it->second.mapped_shms) {
            if (shm.dummy_base_addr ==
                static_cast<uintptr_t>(dummy_base_addr)) {
                LOG(INFO) << "Segment already mapped: " << shm_name;
                close(fd);
                return {};
            }
        }
    }

    // Reject a second local buffer before mapping or registering its memory.
    // The exclusive lock also keeps this check valid through installation.
    if (is_local_buffer && context_it != shm_contexts_.end() &&
        context_it->second.client_buffer_allocator) {
        LOG(ERROR) << "A local buffer is already mapped for this "
                      "client shared memory.";
        close(fd);
        return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
    }

#ifdef USE_ASCEND_DIRECT
    auto context_result = set_context_if_needed(protocol, physical_device_id,
                                                "POSIX shm registration");
    if (!context_result) {
        close(fd);
        return context_result;
    }
#endif

    // Map shared memory from FD.
    void *shm_buffer = nullptr;
#ifdef USE_NOF
    // Register this receiver-side mapping with SPDK for NoF zero-copy.
    // spdk_mem_register is per-process: the sender (ShmHelper::allocate)
    // registers ITS mapping, and in the dummy/real split the NoF submit runs
    // HERE on our mapping of the shared fd, so it must be registered too. Gated
    // on the same env as the sender (MC_STORE_REGISTER_SPDK=1). On SPDK < 26.09
    // the base must be 2MB-aligned, so when we will register and the sender
    // padded shm_size to a 2MB multiple, map the fd at a 2MB-aligned address
    // (mmap_shm_2mb_aligned). If shm_size is not a 2MB multiple (env mismatch:
    // sender didn't pad), fall back to a plain mmap and let the registration
    // attempt fail non-fatally.
    const bool register_spdk = ShmHelper::is_register_spdk_enabled();
    if (register_spdk && (shm_size % SZ_2MB == 0)) {
        shm_buffer = mmap_shm_2mb_aligned(shm_size, fd);
        if (shm_buffer == MAP_FAILED) {
            // 2MB-aligned MAP_FIXED fails for HugeTLB fds whose base must be
            // hugepage-aligned (e.g. 1GB hugepages): fall back to a plain mmap,
            // which lets the kernel pick a hugepage-aligned base (2MB or 1GB,
            // both multiples of 2MB). Registration below then succeeds for
            // those fds; for non-hugetlb fds that fail alignment it degrades
            // non-fatally.
            shm_buffer = mmap(nullptr, shm_size, PROT_READ | PROT_WRITE,
                              MAP_SHARED, fd, 0);
        }
    } else
#endif
    {
        shm_buffer =
            mmap(nullptr, shm_size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    }
    if (shm_buffer == MAP_FAILED) {
        LOG(ERROR) << "Failed to map shared memory from fd: " << fd
                   << ", name: " << shm_name << ", error: " << strerror(errno);
        close(fd);
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    close(fd);  // Close FD after mapping

    MappedShm shm{};
    shm.owner = client_id;
    shm.shm_name = shm_name;
    shm.shm_buffer = shm_buffer;
    shm.shm_size = shm_size;
    shm.dummy_base_addr = static_cast<uintptr_t>(dummy_base_addr);
    shm.shm_addr_offset = reinterpret_cast<uintptr_t>(shm_buffer) -
                          reinterpret_cast<uintptr_t>(dummy_base_addr);
    shm.is_ascend =
        false;  // memfd/POSIX path; teardown differs from Ascend VMM/IPC
    shm.device_id = physical_device_id;

    auto &context = shm_contexts_[client_id];

    if (shm_size > 0) {
        auto result = client_->RegisterLocalMemory(
            shm.shm_buffer, shm_size, kWildcardLocation, false, true);
        if (!result.has_value()) {
            LOG(ERROR) << "Failed to register memory";
            munmap(shm_buffer, shm_size);
            return tl::unexpected(result.error());
        }
    }

    if (is_local_buffer) {
        context.client_buffer_allocator =
            ClientBufferAllocator::create(shm_buffer, shm_size, this->protocol);
    }

    // Ensure push_back below cannot reallocate and throw bad_alloc after the
    // NoF registration succeeded (which would leak the registration and the
    // mapping). If reserve itself throws it happens before registration.
    context.mapped_shms.reserve(context.mapped_shms.size() + 1);

#ifdef USE_NOF
    // Register this mapping with the NoF initiator for zero-copy. Non-fatal on
    // failure: the buffer stays usable for all non-NoF paths. Placed after the
    // error-returning paths above so no failure path leaves a dangling NoF
    // registration (the unregister below is symmetric on every teardown path).
    if (register_spdk && nof_runtime_.initiator) {
        if (!NofRangeIsRegistrable(shm.shm_buffer, shm.shm_size)) {
            // Reached by the fallback mmap above when it cannot place the
            // mapping at a 2MB-aligned base (e.g. a non-hugetlb fd). A range
            // rejected here is never touched by RegisterMemory, so the teardown
            // below stays able to munmap without a pairing unregister.
            LOG(WARNING) << "Received shm is not 2MB-aligned; not registering "
                            "for NoF zero-copy transfers: "
                         << shm.shm_buffer << ", size=" << shm.shm_size;
        } else {
            // Only NOF_REGISTRATION_STUCK (cleanup unconfirmed) must be
            // treated as registered; a plain failure owns no registration.
            const ErrorCode register_rc =
                nof_runtime_.initiator->RegisterMemory(shm.shm_buffer,
                                                       shm.shm_size);
            if (register_rc == ErrorCode::OK) {
                shm.spdk_registered = true;
            } else if (register_rc == ErrorCode::NOF_REGISTRATION_STUCK) {
                // Treat as registered so teardown retries the unregister and
                // quarantines the mapping instead of munmapping.
                LOG(ERROR) << "NoF registration of received shm left "
                              "unconfirmed translation state: "
                           << shm.shm_buffer << ", size=" << shm.shm_size
                           << "; treating as registered so teardown retries "
                              "the unregister and quarantines the mapping";
                shm.spdk_registered = true;
            } else {
                LOG(WARNING) << "Failed to register received shm with the NoF "
                                "initiator: "
                             << shm.shm_buffer << ", size=" << shm.shm_size
                             << "; NoF zero-copy transfers to this buffer will "
                                "be unavailable";
            }
        }
    }
#endif

    context.mapped_shms.push_back(std::move(shm));
    registration.mark_registered(is_local_buffer);

    LOG(INFO) << "Mapped new shared memory: " << shm_name
              << ", size: " << shm_size;
    return {};
}

bool RealClient::retry_dummy_quarantine_locked(const UUID &client_id) {
    (void)RetryQuarantinedShmsLocked();
    return !clients_with_quarantined_cuda_.count(client_id) &&
           std::none_of(
               quarantine_shms_.begin(), quarantine_shms_.end(),
               [&](const MappedShm &shm) { return shm.owner == client_id; });
}

tl::expected<void, ErrorCode> RealClient::unmap_shm_internal(
    const UUID &client_id) {
    bool expired = false;
    return unmap_dummy_client(client_id, false, false, expired);
}

tl::expected<void, ErrorCode> RealClient::unmap_shm_locked(
    const UUID &client_id, std::shared_lock<std::shared_mutex> &table_lock,
    std::unique_ptr<SessionState> &retiring) {
    {
        std::lock_guard heartbeat_lock(dummy_heartbeat_mutex_);
        auto heartbeat = dummy_heartbeats_.find(client_id);
        if (heartbeat != dummy_heartbeats_.end()) {
            heartbeat->second.persistent = false;
        }
    }
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        std::lock_guard registration_lock(dummy_registration_mutex_);
        if (!retry_dummy_quarantine_locked(client_id))
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        return {};
    }
    auto &context = it->second;
    context.sessions_closing = true;
    std::unique_lock io_lock(context.io_mutex);
    retiring = std::move(context.sessions);
    std::unique_lock registration_lock(dummy_registration_mutex_);
    bool failed = !retry_dummy_quarantine_locked(client_id);
    const ErrorCode cuda_error = unregister_dummy_cuda_buffers(context);
    // A mixed batch can also reference the client's staging buffers.
    if (cuda_error == ErrorCode::CUDA_BUFFER_IN_USE)
        return tl::unexpected(cuda_error);
    context.active_handles.clear();
    context.client_buffer_allocator.reset();

    // Keep the quarantine push_back below from reallocating (and throwing
    // bad_alloc) in the middle of tearing a context down.
    quarantine_shms_.reserve(quarantine_shms_.size() +
                             context.mapped_shms.size());
    for (auto &shm : context.mapped_shms) {
        if (!shm.shm_buffer) {
            continue;
        }
        // Unregister with the transfer engine first: TE retains its region
        // record when unregisterLocalMemory() fails and
        // RdmaTransport::unregisterLocalMemoryInternal returns before
        // deregistering the MR, so munmapping here would leave TE registered
        // for an address a later mmap can reuse (ERR_ADDRESS_OVERLAPPED, or DMA
        // to unmapped memory).
        const bool te_ok = static_cast<bool>(
            client_->unregisterLocalMemory(shm.shm_buffer, true));
#ifdef USE_NOF
        // Unregister the NoF registration BEFORE munmap, mirroring
        // ShmHelper::free()/cleanup(). munmap is only safe once the DMA
        // translation is gone.
        bool spdk_ok = true;
        if (shm.spdk_registered) {
            spdk_ok = !nof_runtime_.initiator ||
                      nof_runtime_.initiator->UnregisterMemory(
                          shm.shm_buffer) == ErrorCode::OK;
        }
#else
        const bool spdk_ok = true;
#endif
        if (te_ok && spdk_ok) {
#ifdef USE_NOF
            shm.spdk_registered = false;
#endif
            // Both unregisters succeeded, so the VA is no longer referenced by
            // TE or the NoF translation table and can be released. Siblings
            // that fail are handled by their own iterations, so a single
            // failure does not leak the rest.
            munmap(shm.shm_buffer, shm.shm_size);
            shm.shm_buffer = nullptr;
            continue;
        }
        // Unregister failed: retain the mapping (never munmap) so neither TE
        // nor the NoF translation table keeps a registration to a freed/reused
        // VA, and quarantine it for a retry on a later teardown entry point.
        if (!te_ok) {
            LOG(ERROR) << "Failed to unregister memory: " << shm.shm_name
                       << "; quarantining mapping (never munmap)";
        }
#ifdef USE_NOF
        if (!spdk_ok) {
            LOG(ERROR) << "Failed to unregister received shm from the NoF "
                          "initiator: "
                       << shm.shm_buffer
                       << "; quarantining mapping (never munmap)";
        }
#endif
        shm.te_unregister_pending = !te_ok;
#ifdef USE_NOF
        // Record only the side that is still registered. Clear spdk_registered
        // when the NoF unregister above succeeded even though the mapping stays
        // quarantined, so a later RetryQuarantinedShmsLocked() does not redo
        // the unregister (idempotent under the interface contract, but pure
        // noise).
        shm.spdk_registered = !spdk_ok;
#endif
        quarantine_shms_.push_back(std::move(shm));
        // std::move leaves raw pointer members unchanged; clear it so the
        // moved-from entry cannot be munmapped a second time.
        shm.shm_buffer = nullptr;
        failed = true;
    }
    context.mapped_shms.clear();
    if (cuda_error != ErrorCode::OK) return tl::unexpected(cuda_error);
    context.retired = true;
    registration_lock.unlock();
    io_lock.unlock();
    table_lock.unlock();
    // All resources are already drained. If another rank is still using
    // the table, the monitor will reap this empty, sealed entry later.
    std::unique_lock erase_lock(dummy_client_mutex_, std::try_to_lock);
    if (erase_lock.owns_lock()) {
        auto retired = shm_contexts_.find(client_id);
        if (retired != shm_contexts_.end() && retired->second.retired)
            shm_contexts_.erase(retired);
    }
    if (failed) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return {};
}

tl::expected<void, ErrorCode> RealClient::ascend_shm_internal(
    uint64_t dummy_base_addr, size_t vmm_size, bool is_local_buffer,
    const std::string &shareable_handle_bytes, int32_t device_id,
    const UUID &client_id) {
#ifdef USE_ASCEND_DIRECT
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (shareable_handle_bytes.size() != sizeof(aclrtMemFabricHandle)) {
        LOG(ERROR) << "Invalid fabric handle bytes size: "
                   << shareable_handle_bytes.size();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    DummyRegistrationGuard registration(*this, client_id);
    std::unique_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto &context = shm_contexts_[client_id];
    if (context.sessions_closing)
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    for (const auto &region : context.mapped_shms) {
        if (region.dummy_base_addr == static_cast<uintptr_t>(dummy_base_addr)) {
            LOG(INFO) << "VMM region already mapped for dummy address";
            return {};
        }
    }

    if (!ContextManager::getInstance().setCurrentContextByPhysicalId(
            device_id)) {
        LOG(ERROR) << "Failed to set current context for physical device "
                   << device_id;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    aclrtMemFabricHandle export_handle = {};
    memcpy(&export_handle, shareable_handle_bytes.data(),
           sizeof(export_handle));
    aclrtDrvMemHandle imported_handle = nullptr;
    if (!checkAcl(aclrtMemImportFromShareableHandleV2(
                      &export_handle, ACL_MEM_SHARE_HANDLE_TYPE_FABRIC,
                      ACL_RT_VMM_EXPORT_FLAG_DEFAULT, &imported_handle),
                  "Failed to import shareable handle")) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    void *mapped_va = nullptr;
    if (!checkAcl(aclrtReserveMemAddress(&mapped_va, vmm_size, 0, nullptr, 1),
                  "Failed to reserve VMM address")) {
        (void)aclrtFreePhysical(imported_handle);
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (!checkAcl(aclrtMapMem(mapped_va, vmm_size, 0, imported_handle, 0),
                  "Failed to map imported VMM handle")) {
        (void)aclrtReleaseMemAddress(mapped_va);
        (void)aclrtFreePhysical(imported_handle);
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    MappedShm region;
    region.owner = client_id;
    region.shm_name = "vmm_" + std::to_string(client_id.first) + "_" +
                      std::to_string(client_id.second);
    region.shm_buffer = mapped_va;
    region.shm_size = vmm_size;
    region.dummy_base_addr = static_cast<uintptr_t>(dummy_base_addr);
    region.shm_addr_offset = reinterpret_cast<uintptr_t>(mapped_va) -
                             reinterpret_cast<uintptr_t>(dummy_base_addr);
    region.is_ascend = true;
    region.is_ipc = false;
    region.vmm_handle = reinterpret_cast<uint64_t>(imported_handle);
    region.device_id = device_id;

    if (is_local_buffer) {
        if (context.client_buffer_allocator) {
            (void)aclrtUnmapMem(mapped_va);
            (void)aclrtReleaseMemAddress(mapped_va);
            (void)aclrtFreePhysical(imported_handle);
            return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
        }
        context.client_buffer_allocator =
            ClientBufferAllocator::create(mapped_va, vmm_size, this->protocol);
    }
    context.mapped_shms.push_back(std::move(region));
    registration.mark_registered(is_local_buffer);
#endif
    return {};
}

tl::expected<void, ErrorCode> RealClient::ascend_ipc_shm_internal(
    uint64_t dummy_base_addr, size_t mem_size, bool is_local_buffer,
    const std::string &ipc_key_bytes, int32_t device_id,
    const UUID &client_id) {
#ifdef USE_ASCEND_DIRECT
    constexpr size_t kIPCKeyLen = 65;
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (ipc_key_bytes.size() != kIPCKeyLen) {
        LOG(ERROR) << "Invalid IPC key size: " << ipc_key_bytes.size();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    DummyRegistrationGuard registration(*this, client_id);
    std::unique_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto &context = shm_contexts_[client_id];
    if (context.sessions_closing)
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    for (const auto &region : context.mapped_shms) {
        if (region.dummy_base_addr == static_cast<uintptr_t>(dummy_base_addr)) {
            LOG(INFO) << "IPC region already mapped for dummy address";
            return {};
        }
    }

    if (!ContextManager::getInstance().setCurrentContextByPhysicalId(
            device_id)) {
        LOG(ERROR) << "Failed to set current context for physical device "
                   << device_id;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    void *mapped_va = nullptr;
    auto ret =
        aclrtIpcMemImportByKey(&mapped_va, ipc_key_bytes.data(),
                               ACL_RT_IPC_MEM_IMPORT_FLAG_ENABLE_PEER_ACCESS);
    if (ret != ACL_ERROR_NONE) {
        LOG(ERROR) << "aclrtIpcMemImportByKey failed, ret=" << ret
                   << ", errmsg: " << aclGetRecentErrMsg();
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    if (!globalConfig().ascend_use_fabric_mem) {
        auto result = client_->RegisterLocalMemory(mapped_va, mem_size, "npu",
                                                   false, true);
        if (!result.has_value()) {
            LOG(ERROR) << "Failed to register memory";
            (void)aclrtIpcMemClose(ipc_key_bytes.data());
            return tl::unexpected(result.error());
        }
        LOG(INFO) << "RegisterLocalMemory for ipc shm, va:" << mapped_va;
    }

    MappedShm region;
    region.owner = client_id;
    region.shm_name = "ipc_" + std::to_string(client_id.first) + "_" +
                      std::to_string(client_id.second);
    region.shm_buffer = mapped_va;
    region.shm_size = mem_size;
    region.dummy_base_addr = static_cast<uintptr_t>(dummy_base_addr);
    region.shm_addr_offset = reinterpret_cast<uintptr_t>(mapped_va) -
                             static_cast<uintptr_t>(dummy_base_addr);
    region.is_ascend = true;
    region.is_ipc = true;
    region.ipc_key_data = ipc_key_bytes;
    region.device_id = device_id;

    if (is_local_buffer) {
        if (context.client_buffer_allocator) {
            (void)aclrtIpcMemClose(ipc_key_bytes.data());
            return tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS);
        }
        context.client_buffer_allocator =
            ClientBufferAllocator::create(mapped_va, mem_size, this->protocol);
    }

    context.mapped_shms.push_back(std::move(region));
    registration.mark_registered(is_local_buffer);
    LOG(INFO) << "IPC memory mapped: dummy_addr=0x" << std::hex
              << dummy_base_addr << ", real_addr=" << mapped_va << std::dec
              << ", size=" << mem_size << ", device_id=" << device_id;
#endif
    return {};
}

void RealClient::teardown_ascend_shm_buffer(MappedShm &shm) {
#ifdef USE_ASCEND_DIRECT
    (void)ContextManager::getInstance().setCurrentContextByPhysicalId(
        shm.device_id);
    if (shm.shm_size > 0 && client_) {
        auto res = client_->unregisterLocalMemory(shm.shm_buffer, true);
        if (!res) {
            LOG(WARNING)
                << "Failed to unregister local memory for shared memory: "
                << shm.shm_name << ", error: " << toString(res.error());
        }
    }
    if (shm.is_ipc) {
        if (!shm.ipc_key_data.empty()) {
            (void)aclrtIpcMemClose(shm.ipc_key_data.data());
        }
        LOG(INFO) << "Free ipc mem suc.";
        shm.ipc_key_data.clear();
    } else {
        aclrtUnmapMem(shm.shm_buffer);
        aclrtReleaseMemAddress(shm.shm_buffer);
        if (shm.vmm_handle != 0) {
            aclrtFreePhysical(
                reinterpret_cast<aclrtDrvMemHandle>(shm.vmm_handle));
        }
        shm.vmm_handle = 0;
        LOG(INFO) << "Free vmm mem suc.";
    }
#endif
}

tl::expected<void, ErrorCode> RealClient::ascend_unmap_shm_internal(
    const UUID &client_id) {
    bool expired = false;
    return unmap_dummy_client(client_id, true, false, expired);
}

tl::expected<void, ErrorCode> RealClient::ascend_unmap_shm_locked(
    const UUID &client_id, std::unique_ptr<SessionState> &retiring) {
    LOG(INFO) << "[ascend_unmap_shm] client_id=" << client_id
              << ", action=unmapping";
    bool failed = !retry_dummy_quarantine_locked(client_id);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        if (failed) return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        return {};
    }

    auto &context = it->second;
    context.sessions_closing = true;
    retiring = std::move(context.sessions);
    context.client_buffer_allocator.reset();

    // Move regions out before cleanup so failure paths cannot erase the map
    // entry while iterating (undefined behavior) or double-erase at the end.
    std::vector<MappedShm> shms = std::move(context.mapped_shms);
    context.mapped_shms.clear();

    for (auto &shm : shms) {
        if (!shm.shm_buffer) {
            continue;
        }
        if (shm.is_ascend) {
            teardown_ascend_shm_buffer(shm);
        } else {
            // Unregister with the transfer engine first: TE retains its region
            // record when unregisterLocalMemory() fails (see
            // unmap_shm_internal), so munmapping here would leave TE registered
            // for an address a later mmap can reuse.
            bool te_ok = true;
#ifdef USE_ASCEND_DIRECT
            auto context_result = set_context_if_needed(protocol, shm.device_id,
                                                        "POSIX shm cleanup");
            if (!context_result) {
                LOG(WARNING) << "Skip unregisterLocalMemory for POSIX shm: "
                             << shm.shm_name
                             << ", error: " << toString(context_result.error());
            } else
#endif
                // Host POSIX shm mapped via map_shm_internal (memfd); not
                // Ascend VMM/IPC.
                if (shm.shm_size > 0 && client_) {
                    const auto res =
                        client_->unregisterLocalMemory(shm.shm_buffer, true);
                    if (!res) {
                        te_ok = false;
                        LOG(ERROR) << "Failed to unregister local memory for "
                                      "POSIX shm: "
                                   << shm.shm_name
                                   << ", error: " << toString(res.error())
                                   << "; quarantining mapping (never munmap)";
                    }
                }
            // Unregister the NoF registration before munmap (see
            // unmap_shm_internal). munmap is only safe once the DMA
            // translation is gone.
            bool spdk_ok = true;
#ifdef USE_NOF
            if (shm.spdk_registered) {
                spdk_ok = !nof_runtime_.initiator ||
                          nof_runtime_.initiator->UnregisterMemory(
                              shm.shm_buffer) == ErrorCode::OK;
            }
#endif
            if (!te_ok || !spdk_ok) {
                // Unregister failed: retain the mapping (never munmap) so
                // neither TE nor the NoF translation table keeps a registration
                // to a freed/reused VA, and quarantine it for a retry on a
                // later teardown entry point.
                if (!spdk_ok) {
                    LOG(ERROR) << "Failed to unregister received shm from the "
                                  "NoF initiator during unmap: "
                               << shm.shm_buffer
                               << "; quarantining mapping (never munmap)";
                }
                shm.te_unregister_pending = !te_ok;
#ifdef USE_NOF
                // Clear spdk_registered when the NoF unregister above
                // succeeded: see unmap_shm_internal (a stale flag makes the
                // retry redo an already released unregister, which the
                // interface defines as a benign no-op, but keeps the
                // bookkeeping honest).
                shm.spdk_registered = !spdk_ok;
#endif
                quarantine_shms_.push_back(std::move(shm));
                // std::move leaves raw pointer members unchanged; clear it so
                // the moved-from entry cannot be munmapped a second time.
                shm.shm_buffer = nullptr;
                failed = true;
                continue;
            }
#ifdef USE_NOF
            shm.spdk_registered = false;
#endif
            if (munmap(shm.shm_buffer, shm.shm_size) != 0) {
                LOG(ERROR) << "Failed to munmap POSIX shared memory: "
                           << shm.shm_name << ", error: " << strerror(errno);
            } else {
                LOG(INFO) << "Unmapped POSIX shared memory: " << shm.shm_name
                          << ", size: " << shm.shm_size;
            }
        }
    }
    shm_contexts_.erase(it);
    if (failed) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return {};
}

tl::expected<bool, ErrorCode> RealClient::is_shm_mapped_internal(
    uint64_t dummy_base_addr, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *pinned = pin_dummy_context(client_id, io_lock);
    if (!pinned) {
        return false;
    }

    const auto target_addr = static_cast<uintptr_t>(dummy_base_addr);
    const auto &mapped_shms = pinned->mapped_shms;
    return std::any_of(mapped_shms.begin(), mapped_shms.end(),
                       [target_addr](const MappedShm &shm) {
                           return shm.dummy_base_addr == target_addr;
                       });
}

tl::expected<void, ErrorCode> RealClient::unregister_shm_buffer_internal(
    uint64_t dummy_base_addr, const UUID &client_id) {
    std::unique_lock<std::shared_mutex> lock(dummy_client_mutex_);
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end()) {
        // Per-buffer unregistration is idempotent so a DummyClient can safely
        // retry after the RealClient completed an earlier request but its
        // response was lost.
        return {};
    }
    auto &context = it->second;
    bool unregister_failed = false;

    // Retry previously quarantined segments (unregister failed earlier) before
    // handling this buffer. Failures stay quarantined for teardown.
    (void)RetryQuarantinedShmsLocked();

    // Find the shm corresponding to this dummy address
    auto shm_it = context.mapped_shms.end();
    for (auto sit = context.mapped_shms.begin();
         sit != context.mapped_shms.end(); ++sit) {
        if (dummy_base_addr == sit->dummy_base_addr) {
            shm_it = sit;
            break;
        }
    }

    if (shm_it == context.mapped_shms.end()) {
        return {};
    }

    // Unmap and clean up the shm
    if (shm_it->shm_buffer) {
        if (shm_it->is_ascend) {
            teardown_ascend_shm_buffer(*shm_it);
        } else {
#ifdef USE_ASCEND_DIRECT
            auto context_result = set_context_if_needed(
                protocol, shm_it->device_id, "POSIX shm unregister");
            if (!context_result) {
                // Nothing was torn down: the mapping, its TE region and its
                // SPDK registration are all still live here, and shm_it stays
                // in context.mapped_shms. Report RPC_FAIL instead of
                // propagating INVALID_PARAMS, which the two early returns above
                // use for "the receiver holds no such mapping": the caller must
                // be able to tell "nothing was registered here" apart from "the
                // teardown did not run", so that it keeps its local bookkeeping
                // and retries instead of leaking this mapping until process
                // exit. DummyClient::unregister_buffer() retains its local
                // registration on RPC_FAIL so that it can retry.
                LOG(ERROR) << "Cannot unregister shm buffer for client_id="
                           << client_id
                           << ": could not set the Ascend context for device "
                           << shm_it->device_id
                           << ", error: " << toString(context_result.error())
                           << "; no teardown performed, mapping retained";
                return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
#endif
            // Unregister with the transfer engine first: TE retains its region
            // record when unregisterLocalMemory() fails (see
            // unmap_shm_internal), so munmapping here would leave TE registered
            // for an address a later mmap can reuse.
            const bool te_ok = static_cast<bool>(
                client_->unregisterLocalMemory(shm_it->shm_buffer, true));
            if (!te_ok) {
                LOG(ERROR) << "Failed to unregister memory: "
                           << shm_it->shm_name
                           << "; quarantining mapping (never munmap)";
            }
            // Unregister the NoF registration before munmap (see
            // unmap_shm_internal). munmap is only safe once the DMA
            // translation is gone.
            bool spdk_ok = true;
#ifdef USE_NOF
            if (shm_it->spdk_registered) {
                spdk_ok = !nof_runtime_.initiator ||
                          nof_runtime_.initiator->UnregisterMemory(
                              shm_it->shm_buffer) == ErrorCode::OK;
            }
#endif
            if (!te_ok || !spdk_ok) {
                // Unregister failed: retain the mapping (never munmap) so
                // neither TE nor the NoF translation table keeps a registration
                // to a freed/reused VA, and quarantine it for a retry on a
                // later teardown entry point.
                if (!spdk_ok) {
                    LOG(ERROR) << "Failed to unregister received shm from the "
                                  "NoF initiator during unregister: "
                               << shm_it->shm_buffer
                               << "; quarantining mapping (never munmap)";
                }
                shm_it->te_unregister_pending = !te_ok;
#ifdef USE_NOF
                // Clear spdk_registered when the NoF unregister above
                // succeeded: see unmap_shm_internal (a stale flag makes the
                // retry redo an already released unregister, which the
                // interface defines as a benign no-op, but keeps the
                // bookkeeping honest).
                shm_it->spdk_registered = !spdk_ok;
#endif
                quarantine_shms_.push_back(std::move(*shm_it));
                // std::move leaves raw pointer members unchanged; clear it so
                // the moved-from entry cannot be munmapped again (the entry is
                // erased just below).
                shm_it->shm_buffer = nullptr;
                unregister_failed = true;
            } else {
#ifdef USE_NOF
                shm_it->spdk_registered = false;
#endif
                if (munmap(shm_it->shm_buffer, shm_it->shm_size) != 0) {
                    LOG(ERROR)
                        << "Failed to munmap shared memory: "
                        << shm_it->shm_name << ", error: " << strerror(errno);
                } else {
                    LOG(INFO)
                        << "Unmapped and cleaned up shared memory: "
                        << shm_it->shm_name << ", size: " << shm_it->shm_size;
                }
            }
        }
    }

    // Remove shm from list
    context.mapped_shms.erase(shm_it);

    if (unregister_failed) {
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    return {};
}

RealClient::DiskReadHealResult RealClient::heal_disk_replica_for_read(
    const std::string &key, const Replica::Descriptor &local_disk_replica,
    const std::optional<std::string> &resolved_tenant_id) {
    // The failed replica lives on a possibly remote owner: ask the owner over
    // the offload RPC to verify the backing file and, when it is proven gone,
    // evict its own replica (the master scopes LOCAL_DISK eviction to the
    // owning client, so the reader cannot evict it directly). Unlike the
    // Put-path guard, no "all replicas are this client's local disk"
    // restriction: a remote reader heals the owner's dangling replica, and a
    // key with a healthy DFS/DISK fallback still gets evicted so the fallback
    // can serve.
    if (!client_) {
        return DiskReadHealResult::kUnknown;
    }
    const auto &endpoint =
        local_disk_replica.get_local_disk_descriptor().transport_endpoint;
    // Ship this reader's tenant plus the tenant scope the master resolved for
    // the query that produced this replica. The resolved scope is the one the
    // write path used, so an owner that understands the field probes and
    // evicts under it exactly; older owners fall back to the reader's tenant.
    VerifyDiskReplicaRequest request{std::string(client_->tenant_id()), {key}};
    if (resolved_tenant_id && !resolved_tenant_id->empty()) {
        request.resolved_tenant_id = *resolved_tenant_id;
    }
    // Ship the id of the replica this read failed on: the owner forwards it
    // as the eviction precondition, so a replica replaced between our query
    // and the verify survives and the re-query discovers it.
    request.replica_ids = std::vector<uint64_t>{local_disk_replica.id};
    auto verify = client_requester_->verify_disk_replica(endpoint, request);
    if (!verify) {
        return DiskReadHealResult::kUnknown;
    }
    // Tri-state per key: 1 = backing file present (transient failure, the
    // caller retries the same replica), 0 = proven gone and evicted by the
    // owner, anything else or a missing slot = the owner could not determine.
    if (verify->states.empty() || verify->states[0] > 1) {
        return DiskReadHealResult::kUnknown;
    }
    if (verify->states[0] == 1) {
        return DiskReadHealResult::kPresent;
    }
    return DiskReadHealResult::kEvicted;
}

// Implementation of get_buffer_internal method
std::shared_ptr<BufferHandle> RealClient::get_buffer_internal(
    const std::string &key,
    const std::shared_ptr<ClientBufferAllocator> &client_buffer_allocator,
    bool heal_dangling_disk_replica) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return nullptr;
    }
    if (!client_buffer_allocator) {
        LOG(ERROR) << "Client buffer allocator is not provided";
        return nullptr;
    }

    // Query the object info
    auto query_result = client_->Query(key);
    if (!query_result) {
        if (query_result.error() == ErrorCode::OBJECT_NOT_FOUND ||
            query_result.error() == ErrorCode::REPLICA_IS_NOT_READY) {
            return nullptr;
        }
        LOG(ERROR) << "Query failed for key: " << key
                   << " with error: " << toString(query_result.error());
        return nullptr;
    }

    const std::vector<Replica::Descriptor> &replica_list =
        query_result.value().replicas;
    if (replica_list.empty()) {
        LOG(ERROR) << "Empty replica list for key: " << key;
        return nullptr;
    }

    // Select best replica: prefer local MEMORY, any MEMORY, local NOF, any NOF,
    // LOCAL_DISK, DFS, then DISK.
    // LOCAL_DISK data is on a remote node's SSD — must use offload RPC.
    // MEMORY / DISK / DFS are handled via client_->Get below.
    auto local_endpoints = client_->GetLocalEndpoints();
    const auto *best_replica = SelectBestReplica(replica_list, local_endpoints);
    if (!best_replica) {
        LOG(ERROR) << "No usable replica for key: " << key;
        return nullptr;
    }
    // Same demand-side kick as the batch path: a plain get headed for SSD is
    // the strongest hotness signal there is.
    KickPrefetchForDiskHeadedKeys({key}, {query_result}, local_endpoints);

    const auto &replica = *best_replica;
    uint64_t total_length = calculate_total_size(replica);

    if (total_length == 0) {
        return nullptr;
    }

    // Allocate buffer
    auto alloc_result = client_buffer_allocator->allocate(total_length);
    if (!alloc_result) {
        LOG(ERROR) << "Failed to allocate buffer for get_buffer, key: " << key;
        return nullptr;
    }

    auto buffer_handle =
        std::make_shared<BufferHandle>(std::move(*alloc_result));

    std::optional<QueryResult> disk_query;
    if (!best_replica->is_local_disk_replica()) {
        // MEMORY / DISK / DFS: use client_->Get. FilterQueryResult preserves
        // the selected medium while allowing memory affinity to follow the
        // destination.
        auto runtime_accelerator =
            device::GetAcceleratorRegistry().RuntimeAccelerators();
        if ((replica.is_disk_replica() || replica.is_dfs_replica()) &&
            runtime_accelerator.FindDeviceForPointer(buffer_handle->ptr())) {
            LOG(WARNING)
                << (replica.is_dfs_replica() ? "DFS" : "DISK")
                << " replica for key '" << key
                << "' received a device pointer from the allocator; "
                << "file I/O cannot write to GPU memory — read will fail. "
                << "Ensure client_buffer_allocator_ returns host memory.";
        }

        std::vector<Slice> slices;
        allocateSlices(slices, replica, buffer_handle->ptr());
        auto filtered_qr = FilterQueryResult(query_result.value(), replica);
        Client::GatherOutputs outputs(*client_);
        if (store::ForceReadViaWrite() && replica.is_memory_replica() &&
            client_buffer_allocator == client_buffer_allocator_ &&
            client_->SupportsGatherRead())
            outputs.add(buffer_handle);
        auto get_result = client_->Get(key, filtered_qr, slices);
        if (get_result) {
            return buffer_handle;
        }
        LOG(ERROR) << "Get failed for key: " << key
                   << " with error: " << toString(get_result.error());
        if (!replica.is_memory_replica() ||
            get_result.error() != ErrorCode::TRANSFER_FAIL) {
            return nullptr;
        }
        // The hot transfer may have outlived the original read lease.
        auto refreshed = client_->Query(key);
        if (!refreshed) {
            return nullptr;
        }
        disk_query.emplace(std::move(*refreshed));
        best_replica = SelectLocalDiskFallback(*disk_query, total_length);
        if (!best_replica) {
            return nullptr;
        }
    }

    if (best_replica->is_local_disk_replica()) {
        // LOCAL_DISK: data is on remote node's SSD. Use offload RPC.
        const auto &read_query = disk_query ? *disk_query : *query_result;
        const auto &endpoint =
            best_replica->get_local_disk_descriptor().transport_endpoint;
        std::unordered_map<std::string, std::vector<Slice>> objects;
        objects.emplace(
            key, std::vector<Slice>{{buffer_handle->ptr(), total_length}});
        auto read_result =
            batch_get_into_offload_object_internal(endpoint, objects);
        if (!read_result) {
            LOG(ERROR) << "SSD read failed for key '" << key
                       << "': " << toString(read_result.error());
            // Same heal as the batch path: the owner proves the backing file
            // gone (evict + re-query) or present (retry the same replica
            // once). kUnknown surfaces the plain miss.
            if (heal_dangling_disk_replica) {
                const auto heal = heal_disk_replica_for_read(
                    key, *best_replica, read_query.resolved_tenant_id);
                if (heal != DiskReadHealResult::kUnknown) {
                    return get_buffer_internal(key, client_buffer_allocator,
                                               /*heal_dangling_disk_replica=*/
                                               false);
                }
            }
            return nullptr;
        }
        auto checksum_result = client_->VerifyObjectChecksum(
            key, objects.at(key), total_length, read_query.object_checksum);
        if (!checksum_result) {
            LOG(ERROR) << "SSD checksum verification failed for key '" << key
                       << "': " << toString(checksum_result.error());
            return nullptr;
        }
        if (IsLocalDiskMasterLeaseExpired(read_query, key)) {
            return nullptr;
        }
        return buffer_handle;
    }

    return nullptr;
}

// Implementation of get_buffer method
std::shared_ptr<BufferHandle> RealClient::get_buffer(const std::string &key) {
    return execute_timed_operation<std::shared_ptr<BufferHandle>>(
        [&]() { return get_buffer_internal(key, client_buffer_allocator_); },
        [](const auto &buffer) { return buffer != nullptr; },
        [&](uint64_t latency_us, const auto &buffer) {
            client_->ObserveTransferOperation(TransferOperationKind::kRead,
                                              "get_buffer", buffer->size(),
                                              latency_us);
        });
}

tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>
RealClient::acquire_hot_cache(const std::string &key) {
    if (!client_ || !client_->IsHotCacheEnabled()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto hot_cache = client_->GetHotCache();
    HotMemBlock *blk = hot_cache->GetHotKey(key);
    if (!blk) {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    size_t offset = hot_cache->GetBlockOffset(blk->addr);
    if (offset == SIZE_MAX) {
        hot_cache->ReleaseHotKey(key);
        return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }

    return std::make_tuple(static_cast<uint64_t>(offset), blk->size);
}

tl::expected<void, ErrorCode> RealClient::release_hot_cache(
    const std::string &key) {
    if (!client_ || !client_->IsHotCacheEnabled()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    client_->GetHotCache()->ReleaseHotKey(key);
    return {};
}

tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>
RealClient::acquire_buffer_dummy(const std::string &key,
                                 const UUID &client_id) {
    // Pin mappings through I/O and publication without serializing readers.
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *pinned = pin_dummy_context(client_id, io_lock);
    if (!pinned) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &context = *pinned;
#ifdef USE_ASCEND_DIRECT
    auto context_result = set_context_from_dummy_shms(
        protocol, context.mapped_shms, "get_buffer");
    if (!context_result) {
        return tl::unexpected(context_result.error());
    }
#endif

    auto buffer_handle =
        get_buffer_internal(key, context.client_buffer_allocator);
    if (!buffer_handle) {
        return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
    }

    uint64_t real_addr = reinterpret_cast<uint64_t>(buffer_handle->ptr());
    size_t buf_size = buffer_handle->size();

    for (const auto &shm : context.mapped_shms) {
        uint64_t shm_start = reinterpret_cast<uint64_t>(shm.shm_buffer);
        uint64_t shm_end = shm_start + shm.shm_size;
        if (real_addr >= shm_start && real_addr < shm_end) {
            uint64_t dummy_addr = real_addr - shm.shm_addr_offset;
            std::lock_guard handles_lock(context.handles_mutex);
            context.active_handles[dummy_addr] = std::move(buffer_handle);
            return std::make_tuple(dummy_addr, buf_size);
        }
    }

    return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
}

tl::expected<void, ErrorCode> RealClient::release_buffer_dummy(
    uint64_t dummy_addr, const UUID &client_id) {
    std::shared_lock lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *pinned = pin_dummy_context(client_id, io_lock);
    if (!pinned) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    std::lock_guard handles_lock(pinned->handles_mutex);
    pinned->active_handles.erase(dummy_addr);
    return {};
}

tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>
RealClient::allocate_buffer_dummy(size_t size, const UUID &client_id) {
    std::shared_lock lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *pinned = pin_dummy_context(client_id, io_lock);
    if (!pinned) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto &context = *pinned;
    if (!context.client_buffer_allocator) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto alloc_result = context.client_buffer_allocator->allocate(size);
    if (!alloc_result) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }

    auto handle = std::make_shared<BufferHandle>(std::move(*alloc_result));
    const uint64_t real_addr = reinterpret_cast<uint64_t>(handle->ptr());
    const size_t allocated_size = handle->size();
    for (const auto &shm : context.mapped_shms) {
        const uint64_t shm_start = reinterpret_cast<uint64_t>(shm.shm_buffer);
        const uint64_t shm_end = shm_start + shm.shm_size;
        if (real_addr >= shm_start && real_addr < shm_end &&
            allocated_size <= shm_end - real_addr) {
            const uint64_t dummy_addr = real_addr - shm.shm_addr_offset;
            std::lock_guard handles_lock(context.handles_mutex);
            context.active_handles[dummy_addr] = std::move(handle);
            return std::make_tuple(dummy_addr, allocated_size);
        }
    }

    return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
}

std::vector<tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>>
RealClient::batch_acquire_hot_cache(const std::vector<std::string> &keys) {
    std::vector<tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>> results;
    results.reserve(keys.size());

    if (!client_ || !client_->IsHotCacheEnabled()) {
        for (size_t i = 0; i < keys.size(); ++i) {
            results.push_back(tl::make_unexpected(ErrorCode::INVALID_PARAMS));
        }
        return results;
    }

    auto hot_cache = client_->GetHotCache();
    for (const auto &key : keys) {
        HotMemBlock *blk = hot_cache->GetHotKey(key);
        if (!blk) {
            results.push_back(tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
            continue;
        }
        size_t offset = hot_cache->GetBlockOffset(blk->addr);
        if (offset == SIZE_MAX) {
            hot_cache->ReleaseHotKey(key);
            results.push_back(tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
            continue;
        }
        results.push_back(
            std::make_tuple(static_cast<uint64_t>(offset), blk->size));
    }
    return results;
}

tl::expected<void, ErrorCode> RealClient::batch_release_hot_cache(
    const std::vector<std::string> &keys) {
    if (!client_ || !client_->IsHotCacheEnabled()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto hot_cache = client_->GetHotCache();
    for (const auto &key : keys) {
        hot_cache->ReleaseHotKey(key);
    }
    return {};
}

std::vector<tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>>
RealClient::batch_acquire_buffer_dummy(const std::vector<std::string> &keys,
                                       const UUID &client_id) {
    std::vector<tl::expected<std::tuple<uint64_t, size_t>, ErrorCode>> results(
        keys.size(), tl::make_unexpected(ErrorCode::INTERNAL_ERROR));

    // The shared pin also keeps the allocator and mapped destinations alive.
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *pinned = pin_dummy_context(client_id, io_lock);
    if (!pinned) {
        for (auto &r : results)
            r = tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        return results;
    }
#ifdef USE_ASCEND_DIRECT
    auto context_result = set_context_from_dummy_shms(
        protocol, pinned->mapped_shms, "batch_get_buffer");
    if (!context_result) {
        for (auto &r : results) {
            r = tl::unexpected(context_result.error());
        }
        return results;
    }
#endif

    // Use batch_get_buffer_internal with dummy's allocator.
    auto handles =
        batch_get_buffer_internal(keys, pinned->client_buffer_allocator);
    auto &ctx = *pinned;
    std::lock_guard handles_lock(ctx.handles_mutex);

    for (size_t i = 0; i < keys.size(); ++i) {
        if (!handles[i]) {
            results[i] = tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
            continue;
        }
        uint64_t real_addr = reinterpret_cast<uint64_t>(handles[i]->ptr());
        size_t buf_size = handles[i]->size();

        bool found = false;
        for (const auto &shm : ctx.mapped_shms) {
            uint64_t start = reinterpret_cast<uint64_t>(shm.shm_buffer);
            if (real_addr >= start && real_addr < start + shm.shm_size) {
                uint64_t dummy_addr = real_addr - shm.shm_addr_offset;
                ctx.active_handles[dummy_addr] = std::move(handles[i]);
                results[i] = std::make_tuple(dummy_addr, buf_size);
                found = true;
                break;
            }
        }
        if (!found) {
            results[i] = tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }
    return results;
}

// Implementation of batch_get_buffer_internal method
std::vector<std::shared_ptr<BufferHandle>>
RealClient::batch_get_buffer_internal(
    const std::vector<std::string> &keys,
    const std::shared_ptr<ClientBufferAllocator> &client_buffer_allocator,
    bool heal_dangling_disk_replica) {
    std::vector<std::shared_ptr<BufferHandle>> final_results(keys.size(),
                                                             nullptr);

    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return final_results;
    }

    if (keys.empty()) {
        return final_results;
    }

    // 1. Query metadata for all keys
    auto query_results = client_->BatchQuery(keys);

    // 2. Prepare for batch get: filter valid keys and prepare buffers
    struct KeyOp {
        size_t original_index;
        std::string key;
        QueryResult query_result;
        std::shared_ptr<BufferHandle> buffer_handle;
        std::vector<Slice> slices;
        uint64_t total_size;
    };
    struct DiskKeyOp {
        size_t original_index;
        std::string key;
        QueryResult query_result;
        std::shared_ptr<BufferHandle> buffer_handle;
        uint64_t total_size;
    };
    std::vector<KeyOp> valid_ops;
    std::vector<DiskKeyOp> disk_ops;
    valid_ops.reserve(keys.size());

    auto local_endpoints = client_->GetLocalEndpoints();
    for (size_t i = 0; i < keys.size(); ++i) {
        const auto &key = keys[i];

        if (!query_results[i]) {
            if (query_results[i].error() != ErrorCode::OBJECT_NOT_FOUND &&
                query_results[i].error() != ErrorCode::REPLICA_IS_NOT_READY) {
                LOG(ERROR) << "Query failed for key '" << key
                           << "': " << toString(query_results[i].error());
            }
            continue;
        }

        const auto &query_result_values = query_results[i].value();
        if (query_result_values.replicas.empty()) {
            LOG(ERROR) << "Empty replica list for key: " << key;
            continue;
        }

        // Select best replica: prefer local MEMORY, any MEMORY, local NOF,
        // any NOF, LOCAL_DISK, DFS, then DISK.
        const auto *best_replica =
            SelectBestReplica(query_result_values.replicas, local_endpoints);
        if (!best_replica) {
            LOG(ERROR) << "No usable replica for key: " << key;
            continue;
        }
        const auto replica = *best_replica;
        uint64_t total_size = calculate_total_size(replica);
        if (total_size == 0) {
            continue;
        }

        auto &allocator = client_buffer_allocator ? client_buffer_allocator
                                                  : client_buffer_allocator_;
        auto alloc_result = allocator->allocate(total_size);
        if (!alloc_result) {
            LOG(ERROR) << "Failed to allocate buffer for key: " << key;
            continue;
        }

        auto buffer_handle =
            std::make_shared<BufferHandle>(std::move(*alloc_result));
        std::vector<Slice> slices;
        allocateSlices(slices, replica, buffer_handle->ptr());

        if (replica.is_local_disk_replica()) {
            // LOCAL_DISK: buffer is allocated and registered via
            // client_buffer_allocator_, route to SSD RPC path below.
            disk_ops.emplace_back(DiskKeyOp{
                .original_index = i,
                .key = key,
                .query_result = FilterQueryResult(query_result_values, replica),
                .buffer_handle = std::move(buffer_handle),
                .total_size = total_size});
            continue;
        }

        // File-backed replicas use file I/O which can only write to
        // CPU-addressable memory. If the allocator ever returns device memory,
        // the read will fail.
        auto runtime_accelerator =
            device::GetAcceleratorRegistry().RuntimeAccelerators();
        if ((replica.is_disk_replica() || replica.is_dfs_replica()) &&
            runtime_accelerator.FindDeviceForPointer(buffer_handle->ptr())) {
            LOG(WARNING)
                << (replica.is_dfs_replica() ? "DFS" : "DISK")
                << " replica for key '" << key
                << "' received a device pointer from the allocator; "
                << "file I/O cannot write to GPU memory — read will fail. "
                << "Ensure client_buffer_allocator_ returns host memory.";
        }

        valid_ops.emplace_back(KeyOp{
            .original_index = i,
            .key = key,
            .query_result = FilterQueryResult(query_result_values, replica),
            .buffer_handle = std::move(buffer_handle),
            .slices = std::move(slices),
            .total_size = total_size});
    }

    if (valid_ops.empty() && disk_ops.empty()) {
        return final_results;
    }

    // 3. Execute batch get for memory/disk replicas
    if (!valid_ops.empty()) {
        std::vector<std::string> batch_keys;
        std::vector<QueryResult> batch_query_results;
        std::unordered_map<std::string, std::vector<Slice>> batch_slices;
        batch_keys.reserve(valid_ops.size());
        batch_query_results.reserve(valid_ops.size());

        // The slice map is keyed by string, so duplicate keys would collapse
        // onto one destination. Transfer each unique key once (first
        // occurrence as primary) and fan the verified bytes out locally.
        const auto dedup = PlanDuplicateKeys(valid_ops);
        Client::GatherOutputs outputs(*client_);
        const bool retain_outputs =
            store::ForceReadViaWrite() &&
            (!client_buffer_allocator ||
             client_buffer_allocator == client_buffer_allocator_) &&
            client_->SupportsGatherRead();
        for (const size_t op_idx : dedup.primaries) {
            auto &op = valid_ops[op_idx];
            if (retain_outputs) outputs.add(op.buffer_handle);
            batch_keys.push_back(op.key);
            batch_query_results.push_back(op.query_result);
            batch_slices[op.key] = op.slices;
        }

        auto batch_get_results =
            client_->BatchGet(batch_keys, batch_query_results, batch_slices);

        std::vector<tl::expected<int64_t, ErrorCode>> op_status(
            valid_ops.size(), tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
        for (size_t i = 0; i < batch_get_results.size(); ++i) {
            const size_t op_idx = dedup.primaries[i];
            if (batch_get_results[i]) {
                op_status[op_idx] =
                    static_cast<int64_t>(valid_ops[op_idx].total_size);
            } else {
                LOG(ERROR) << "BatchGet failed for key '"
                           << valid_ops[op_idx].key
                           << "': " << toString(batch_get_results[i].error());
                op_status[op_idx] =
                    tl::make_unexpected(batch_get_results[i].error());
            }
        }

        std::vector<DuplicateFanOutJob> dup_jobs;
        for (const auto &[dup_idx, primary_idx] : dedup.duplicates) {
            const auto &dup_op = valid_ops[dup_idx];
            const auto &primary_op = valid_ops[primary_idx];
            dup_jobs.push_back(DuplicateFanOutJob{
                .dup_result_index = dup_idx,
                .primary_result_index = primary_idx,
                .key = dup_op.key,
                .dup_bytes = dup_op.total_size,
                .primary_bytes = primary_op.total_size,
                .copy = [dst = dup_op.slices, src = primary_op.slices,
                         size = primary_op.total_size, key = dup_op.key]() {
                    return CopySlicesMaybeDevice(
                        dst, src, size, "duplicate fan-out, key: " + key);
                }});
        }
        FanOutDuplicates(dup_jobs, op_status);

        std::vector<std::string> fallback_keys;
        std::unordered_map<std::string, size_t> fallback_query_indices;
        std::vector<std::pair<size_t, size_t>> fallback_ops;

        // 4. Process results and create BufferHandles. Duplicates copied from
        // their primary above, before any handle is moved out here.
        for (size_t i = 0; i < valid_ops.size(); ++i) {
            if (op_status[i]) {
                auto &op = valid_ops[i];
                final_results[op.original_index] = std::move(op.buffer_handle);
            } else if (op_status[i].error() == ErrorCode::TRANSFER_FAIL &&
                       valid_ops[i]
                           .query_result.replicas.front()
                           .is_memory_replica()) {
                auto &op = valid_ops[i];
                auto [entry, inserted] = fallback_query_indices.try_emplace(
                    op.key, fallback_keys.size());
                if (inserted) {
                    fallback_keys.push_back(op.key);
                }
                fallback_ops.emplace_back(i, entry->second);
            }
        }

        if (!fallback_keys.empty()) {
            auto disk_queries = client_->BatchQuery(fallback_keys);
            for (const auto &[op_index, query_index] : fallback_ops) {
                auto &op = valid_ops[op_index];
                const auto &disk_query = disk_queries[query_index];
                if (!disk_query) {
                    continue;
                }
                const auto *disk =
                    SelectLocalDiskFallback(*disk_query, op.total_size);
                if (disk) {
                    disk_ops.emplace_back(DiskKeyOp{
                        .original_index = op.original_index,
                        .key = op.key,
                        .query_result = FilterQueryResult(*disk_query, *disk),
                        .buffer_handle = std::move(op.buffer_handle),
                        .total_size = op.total_size});
                }
            }
        }
    }

    // 5. Execute batch get for LOCAL_DISK replicas via SSD RPC
    if (!disk_ops.empty()) {
        // Group by transport endpoint
        std::unordered_map<std::string,
                           std::unordered_map<std::string, std::vector<Slice>>>
            offload_objects;
        // Build key -> first disk_ops index for result lookup. The maps are
        // keyed by string, so duplicate keys transfer once via the first
        // occurrence and its verified bytes are fanned out locally below.
        std::unordered_map<std::string, size_t> disk_key_to_idx;
        std::vector<std::pair<size_t, size_t>> duplicate_disk_ops;

        for (size_t idx = 0; idx < disk_ops.size(); ++idx) {
            auto &op = disk_ops[idx];
            // Find the LOCAL_DISK replica — replicas may be in any order.
            const Replica::Descriptor *replica_ptr = nullptr;
            for (const auto &r : op.query_result.replicas) {
                if (r.is_local_disk_replica()) {
                    replica_ptr = &r;
                    break;
                }
            }
            if (!replica_ptr) {
                LOG(ERROR) << "No LOCAL_DISK replica found for key: " << op.key;
                continue;
            }
            auto [primary_it, first_seen] =
                disk_key_to_idx.emplace(op.key, idx);
            if (!first_seen) {
                duplicate_disk_ops.emplace_back(idx, primary_it->second);
                continue;
            }
            const auto &replica = *replica_ptr;
            offload_objects[replica.get_local_disk_descriptor()
                                .transport_endpoint]
                .emplace(op.key, std::vector<Slice>{
                                     {op.buffer_handle->ptr(), op.total_size}});
        }

        std::vector<tl::expected<int64_t, ErrorCode>> op_status(
            disk_ops.size(), tl::make_unexpected(ErrorCode::INTERNAL_ERROR));
        const auto lease_expired = [&disk_ops,
                                    &disk_key_to_idx](const std::string &key) {
            return IsLocalDiskMasterLeaseExpired(
                disk_ops[disk_key_to_idx.at(key)].query_result, key);
        };
        for (auto &[endpoint, objects] : offload_objects) {
            if (objects.empty()) continue;
            const auto read =
                read_local_disk_objects(endpoint, objects, lease_expired);
            for (auto &[key, slices] : objects) {
                auto idx_it = disk_key_to_idx.find(key);
                if (idx_it == disk_key_to_idx.end()) continue;
                auto &op = disk_ops[idx_it->second];
                const auto failed_it = read.failed_keys.find(key);
                const tl::expected<void, ErrorCode> read_result =
                    failed_it == read.failed_keys.end()
                        ? tl::expected<void, ErrorCode>{}
                        : tl::make_unexpected(failed_it->second);
                if (read_result) {
                    auto checksum_result = client_->VerifyObjectChecksum(
                        key, slices, op.total_size,
                        op.query_result.object_checksum);
                    if (!checksum_result) {
                        LOG(ERROR)
                            << "SSD checksum verification failed for key '"
                            << key
                            << "': " << toString(checksum_result.error());
                        op_status[idx_it->second] =
                            tl::make_unexpected(checksum_result.error());
                        continue;
                    }
                    if (!read.lease_checked &&
                        IsLocalDiskMasterLeaseExpired(op.query_result, key)) {
                        op_status[idx_it->second] =
                            tl::make_unexpected(ErrorCode::LEASE_EXPIRED);
                        continue;
                    }
                    op_status[idx_it->second] =
                        static_cast<int64_t>(op.total_size);
                } else {
                    LOG(ERROR) << "SSD read failed for key '" << key
                               << "': " << toString(read_result.error());
                    op_status[idx_it->second] =
                        tl::make_unexpected(read_result.error());
                    // A chunked read rechecks the master lease after each
                    // chunk and stops once it has run out. Like an expired
                    // lease found after an unsplit read above, that fails the
                    // key without healing: the replica is not suspect.
                    if (read_result.error() == ErrorCode::LEASE_EXPIRED) {
                        continue;
                    }
                    // A dead LOCAL_DISK replica must not stay failed forever:
                    // the owner is asked over the offload RPC whether the
                    // backing file is gone, a proven-gone answer evicts the
                    // dangling replica, and the key is retried once so a
                    // surviving replica can serve the read; when nothing
                    // survives, the retry surfaces a real miss. The failed
                    // replica is matched by the endpoint this batch read
                    // from, so a sibling replica on another owner is never
                    // blamed. A batch read (or one chunk of it) also dies
                    // wholesale, so a key whose file provably exists is
                    // retried as-is: its failure came from a sibling's wiped
                    // bucket file, not from its own data. The retry runs with
                    // healing off so a replica whose file exists but keeps
                    // failing (e.g. a truncated bucket) surfaces its error
                    // instead of recursing until the stack or the allocator
                    // gives out. On success the bytes land in this op's own
                    // buffer and op_status flips to success, so the duplicate
                    // fan-out and handle assembly below treat the healed key
                    // like any other successful read.
                    if (client_ && heal_dangling_disk_replica) {
                        const Replica::Descriptor *failed_replica = nullptr;
                        for (const auto &r : op.query_result.replicas) {
                            if (r.is_local_disk_replica() &&
                                r.get_local_disk_descriptor()
                                        .transport_endpoint == endpoint) {
                                failed_replica = &r;
                                break;
                            }
                        }
                        if (failed_replica == nullptr) {
                            for (const auto &r : op.query_result.replicas) {
                                if (r.is_local_disk_replica()) {
                                    failed_replica = &r;
                                    break;
                                }
                            }
                        }
                        const auto heal =
                            failed_replica
                                ? heal_disk_replica_for_read(
                                      key, *failed_replica,
                                      op.query_result.resolved_tenant_id)
                                : DiskReadHealResult::kUnknown;
                        if (heal == DiskReadHealResult::kEvicted ||
                            heal == DiskReadHealResult::kPresent) {
                            auto healed = batch_get_buffer_internal(
                                {key}, client_buffer_allocator,
                                /*heal_dangling_disk_replica=*/false);
                            if (!healed.empty() && healed[0] &&
                                healed[0]->size() == op.total_size) {
                                if (CopyMaybeDevice(
                                        op.buffer_handle->ptr(),
                                        healed[0]->ptr(), op.total_size,
                                        "healed SSD read retry, key: " + key)) {
                                    op_status[idx_it->second] =
                                        static_cast<int64_t>(op.total_size);
                                }
                            }
                        }
                    }
                }
            }
        }

        // Healed reads already checked their fresh lease in the recursive call.
        std::vector<DuplicateFanOutJob> dup_jobs;
        for (const auto &[dup_idx, primary_idx] : duplicate_disk_ops) {
            const auto &dup_op = disk_ops[dup_idx];
            const auto &primary_op = disk_ops[primary_idx];
            dup_jobs.push_back(DuplicateFanOutJob{
                .dup_result_index = dup_idx,
                .primary_result_index = primary_idx,
                .key = dup_op.key,
                .dup_bytes = dup_op.total_size,
                .primary_bytes = primary_op.total_size,
                .copy = [dst = dup_op.buffer_handle->ptr(),
                         src = primary_op.buffer_handle->ptr(),
                         size = primary_op.total_size, key = dup_op.key]() {
                    return CopyMaybeDevice(
                        dst, src, size, "duplicate SSD fan-out, key: " + key);
                }});
        }
        FanOutDuplicates(dup_jobs, op_status);

        // Duplicates copied from their primary above, before any handle is
        // moved out here.
        for (size_t idx = 0; idx < disk_ops.size(); ++idx) {
            if (op_status[idx]) {
                auto &op = disk_ops[idx];
                final_results[op.original_index] = std::move(op.buffer_handle);
            }
        }
    }

    return final_results;
}

// Implementation of batch_get_buffer method
std::vector<std::shared_ptr<BufferHandle>> RealClient::batch_get_buffer(
    const std::vector<std::string> &keys) {
    return execute_timed_operation<std::vector<std::shared_ptr<BufferHandle>>>(
        [&]() { return batch_get_buffer_internal(keys); },
        [this](const auto &) { return client_ != nullptr; },
        [&](uint64_t latency_us, const auto &buffers) {
            client_->ObserveTransferOperation(
                TransferOperationKind::kRead, "batch_get_buffer",
                sum_buffer_handle_sizes(buffers), latency_us);
        });
}

tl::expected<void, ErrorCode> RealClient::register_buffer_internal(
    void *buffer, size_t size) {
    std::shared_lock lifetime_lock(teardown_mutex_);
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    // Only a HugeTLB segment's base address is widened to the physical
    // segment. ShmHelper::allocate rounds the mapping up to hugepage
    // granularity, so the MR bounds must coincide with the mapping bounds;
    // otherwise madvise(MADV_DONTFORK) (active after ibv_fork_init) fails
    // with EINVAL when the kernel has to split the hugetlb VMA. An interior
    // sub-range is passed through as given: the RDMA transport tries it as
    // given first and widens it to its enclosing huge pages only if that is
    // rejected with EINVAL (see RdmaTransport::registerLocalMemoryInternal),
    // which also covers callers that never go through this function.
    // A zero-length request is left untouched so it keeps hitting the
    // existing length==0 rejection instead of being widened to the segment.
    size_t registration_size = size;
    auto *shm_helper = ShmHelper::getInstance();
    if (shm_helper->is_hugepage()) {
        auto shm = shm_helper->get_shm(buffer);
        if (shm && buffer == shm->base_addr && size > 0 && size < shm->size) {
            registration_size = shm->size;
            LOG(INFO) << "Registering HugeTLB shared-memory segment: base="
                      << buffer << ", segment_size=" << shm->size
                      << ", logical_size=" << size;
        }
    }

    {
        std::unique_lock<std::shared_mutex> lock(registered_buffer_mutex_);
        if (registered_buffer_sizes_.count(buffer) ||
            !registering_buffers_.insert(buffer).second) {
            LOG(ERROR) << "Buffer " << buffer << " is already registered or "
                       << "being registered";
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
    }

    // Gather reads are owner-initiated WRITEs. Publish Store output buffers
    // on supported classic transports; TE's registration defaults stay intact.
    auto result = client_->RegisterLocalMemory(
        buffer, registration_size, kWildcardLocation,
        client_->SupportsGatherRead(), true);
    // #3131: SPDK's RDMA transport keeps its own translation table, which TE
    // registration does not cover. Register the same (possibly widened) range
    // as TE; failure is non-fatal (same policy as the shm paths).
    if (result && nof_runtime_.initiator) {
        auto rc =
            nof_runtime_.initiator->RegisterMemory(buffer, registration_size);
        if (rc == ErrorCode::NOF_REGISTRATION_STUCK) {
            // The failed page is terminally quarantined (never unregistered,
            // never munmapped): the buffer must not be freed or remapped.
            LOG(ERROR) << "NoF memory registration left unconfirmed "
                          "translation state for buffer "
                       << buffer << ", size " << registration_size
                       << "; the affected NoF page is quarantined. Do not "
                          "free or remap this buffer.";
        } else if (rc != ErrorCode::OK) {
            LOG(WARNING) << "NoF memory registration failed for buffer "
                         << buffer << ", size " << registration_size << ": "
                         << toString(rc)
                         << "; buffer stays registered with the transfer "
                            "engine, but NoF I/O to it will fail. Use "
                            "hugepage-backed memory for NoF, or set "
                            "MC_NOF_BACKEND=none if NoF is not intended.";
        }
    }
    {
        std::unique_lock<std::shared_mutex> lock(registered_buffer_mutex_);
        registering_buffers_.erase(buffer);
        // The record keeps the logical size: writable-region resolution must
        // not expose the physical segment beyond what the caller registered.
        if (result) registered_buffer_sizes_[buffer] = {size};
    }
    return result;
}

int RealClient::register_buffer(void *buffer, size_t size) {
    return to_py_ret(register_buffer_internal(buffer, size));
}

tl::expected<void, ErrorCode> RealClient::unregister_buffer_internal(
    void *buffer) {
    std::shared_lock lifetime_lock(teardown_mutex_);
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::shared_ptr<BufferCleanup> cleanup;
    {
        std::unique_lock lock(registered_buffer_mutex_);
        auto it = registered_buffer_sizes_.find(buffer);
        if (it == registered_buffer_sizes_.end()) {
            return tl::unexpected(ErrorCode::NOT_REGISTERED);
        }
        auto &pending = it->second.cleanup;
        if (!pending) pending = std::make_shared<BufferCleanup>();
        cleanup = pending;
    }

    std::lock_guard cleanup_lock(cleanup->mutex);
    if (cleanup->stage == BufferCleanup::Stage::kComplete) {
        return tl::unexpected(ErrorCode::NOT_REGISTERED);
    }
    if (cleanup->stage == BufferCleanup::Stage::kTransferEngine) {
        auto &hook = TeUnregisterHookForTestingSlot();
        auto result =
            hook ? hook(buffer) : client_->unregisterLocalMemory(buffer, true);
        if (!result && result.error() != ErrorCode::NOT_REGISTERED) {
            LOG(ERROR) << "Unregister buffer failed with error: "
                       << toString(result.error());
            return result;
        }
        if (!result) {
            LOG(WARNING)
                << "TE reports buffer " << buffer
                << " as already unregistered; retrying the NoF cleanup";
        }
        cleanup->stage = BufferCleanup::Stage::kNof;
    }
    if (nof_runtime_.initiator) {
        auto rc = nof_runtime_.initiator->UnregisterMemory(buffer);
        if (rc != ErrorCode::OK) {
            // The backend may still hold a translation for this buffer:
            // propagate and keep the record so the NoF pages stay pinned.
            LOG(ERROR) << "NoF memory unregistration failed for buffer "
                       << buffer << ": " << toString(rc)
                       << "; buffer stays recorded and the NoF pages stay "
                          "quarantined. Do not free or remap this buffer.";
            return tl::unexpected(rc);
        }
    }
    std::unique_lock lock(registered_buffer_mutex_);
    registered_buffer_sizes_.erase(buffer);
    cleanup->stage = BufferCleanup::Stage::kComplete;
    return {};
}

int RealClient::unregister_buffer(void *buffer) {
    return to_py_ret(unregister_buffer_internal(buffer));
}

std::optional<RealClient::WritableBufferRegion>
RealClient::resolve_writable_buffer_region(void *buffer) const {
    std::shared_lock<std::shared_mutex> lock(registered_buffer_mutex_);
    const auto target = reinterpret_cast<uintptr_t>(buffer);
    for (const auto &[registered_buffer, record] : registered_buffer_sizes_) {
        const auto base = reinterpret_cast<uintptr_t>(registered_buffer);
        if (target < base) {
            continue;
        }
        const auto offset = target - base;
        if (offset < record.size && !record.cleanup) {
            return WritableBufferRegion{
                .base = registered_buffer,
                .size = record.size,
                .offset = static_cast<size_t>(offset),
            };
        }
    }
    // A CUDA/UVA address can numerically fall inside the host-side local
    // buffer range.  Only treat that range as an implicit writable region for
    // host pointers; device destinations must be explicitly registered.
    const bool is_device_pointer = device::GetAcceleratorRegistry()
                                       .RuntimeAccelerators()
                                       .FindDeviceForPointer(buffer) != nullptr;
    if (!is_device_pointer && local_buffer_region_.has_value()) {
        const auto base =
            reinterpret_cast<uintptr_t>(local_buffer_region_->base);
        if (target >= base) {
            const auto offset = target - base;
            if (offset < local_buffer_region_->size) {
                WritableBufferRegion region = *local_buffer_region_;
                region.offset = static_cast<size_t>(offset);
                return region;
            }
        }
    }
    return std::nullopt;
}

bool RealClient::can_use_direct_memory_read(const Replica::Descriptor &replica,
                                            void *buffer, size_t size) const {
    if (!replica.is_memory_replica()) return false;
    // The selected replica's descriptor controls Transfer Engine routing.
    // NVLink accepts ordinary CUDA allocations as local endpoints, while RDMA
    // requires the destination range to have a local memory registration.
    const std::string &replica_protocol =
        replica.get_memory_descriptor().buffer_descriptor.protocol_;
    if (replica_protocol == "nvlink") {
        return true;
    }
    if (replica_protocol != "rdma") {
        return false;
    }
    {
        std::shared_lock range_lock(registered_buffer_mutex_);
        const auto address = reinterpret_cast<uintptr_t>(buffer);
        auto next = cuda_import_ranges_.upper_bound(address);
        if (next != cuda_import_ranges_.begin()) {
            const auto &[base, length] = *std::prev(next);
            if (address - base < length)
                return size <= length - (address - base);
        }
    }
    auto region = resolve_writable_buffer_region(buffer);
    return region.has_value() && size <= region->size - region->offset;
}

bool RealClient::can_use_direct_dfs_read(
    const Replica::Descriptor &replica,
    const std::vector<void *> &buffers) const {
    if (!client_ || !client_->CanReadDfsReplicaIntoHostMemory(replica)) {
        return false;
    }
    // Each destination becomes one iovec, and preadv() rejects more than
    // IOV_MAX of them; the contiguous staging buffer has no such limit.
    if (buffers.size() > static_cast<size_t>(IOV_MAX)) return false;
    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    for (void *buffer : buffers) {
        if (runtime_accelerator.FindDeviceForPointer(buffer)) return false;
    }
    return true;
}

tl::expected<RealClient::RangedReadMetadata, ErrorCode>
RealClient::resolve_ranged_read_metadata(
    const std::string &key, const QueryResultCache *query_result_cache,
    bool allow_query_refresh) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    if (query_result_cache) {
        auto cached = query_result_cache->find(key);
        if (cached != query_result_cache->end() &&
            (!cached->second || !cached->second->IsLeaseExpired())) {
            return build_ranged_read_metadata_from_query_result(key,
                                                                cached->second);
        }
        if (!allow_query_refresh) {
            return tl::unexpected(cached == query_result_cache->end()
                                      ? ErrorCode::INVALID_PARAMS
                                      : ErrorCode::LEASE_EXPIRED);
        }
    }
    if (!allow_query_refresh) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return build_ranged_read_metadata_from_query_result(key,
                                                        client_->Query(key));
}

tl::expected<int64_t, ErrorCode> RealClient::execute_ranged_read(
    const std::string &key, void *buffer, size_t dst_offset, size_t src_offset,
    size_t size, const RangedReadMetadata &metadata,
    bool size_is_buffer_capacity, bool verify_checksum) {
    const auto &query_result = metadata.query_result;
    const auto &replica = metadata.replica;
    const uint64_t total_size = metadata.total_size;

    if (size_is_buffer_capacity) {
        if (size < total_size) {
            LOG(ERROR) << "User buffer too small. Required: " << total_size
                       << ", provided: " << size;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        size = total_size;
    } else if (is_object_range_overflow(src_offset, size,
                                        static_cast<size_t>(total_size))) {
        LOG(ERROR) << "Range overflow: src_offset=" << src_offset
                   << " + size=" << size << " > total=" << total_size;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    if (src_offset == 0 && size == total_size) {
        // LOCAL_DISK full-object read: destination buffer is passed
        // directly to SSD RPC (same pattern as single-buffer batch_get_into;
        // GPU buffers are pre-registered by vLLM via register_buffer).
        if (replica.is_local_disk_replica()) {
            const auto &endpoint =
                replica.get_local_disk_descriptor().transport_endpoint;
            std::unordered_map<std::string, std::vector<Slice>> objects;
            objects.emplace(
                key, std::vector<Slice>{
                         {static_cast<char *>(buffer) + dst_offset, size}});
            auto result =
                batch_get_into_offload_object_internal(endpoint, objects);
            if (!result) return tl::unexpected(result.error());
            if (verify_checksum) {
                auto checksum_result = client_->VerifyObjectChecksum(
                    key, objects.at(key), total_size,
                    query_result.object_checksum);
                if (!checksum_result) {
                    return tl::unexpected(checksum_result.error());
                }
            }
            return static_cast<int64_t>(total_size);
        }

        if (replica.is_dfs_replica() &&
            can_use_direct_dfs_read(
                replica, {static_cast<char *>(buffer) + dst_offset})) {
            // DFS into host memory: the adapter reads into the destination.
            std::vector<mooncake::Slice> slices;
            allocateSlices(slices, replica,
                           static_cast<char *>(buffer) + dst_offset);
            auto filtered_qr =
                FilterQueryResult(query_result, replica, verify_checksum);
            auto get_result = client_->Get(key, filtered_qr, slices);
            if (!get_result) {
                LOG(ERROR) << "DFS Get failed for key: " << key
                           << " with error: " << toString(get_result.error());
                return tl::unexpected(get_result.error());
            }
            return static_cast<int64_t>(total_size);
        }

        if (replica.is_disk_replica() || replica.is_dfs_replica()) {
            // File-backed full read: use a contiguous temp buffer, then
            // scatter to the requested destination.
            const char *replica_type =
                replica.is_dfs_replica() ? "DFS" : "DISK";
            auto alloc_result = client_buffer_allocator_->allocate(total_size);
            if (!alloc_result) {
                LOG(ERROR) << "Failed to allocate temp buffer for "
                           << replica_type << " full read, key: " << key
                           << ", size: " << total_size;
                return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            }
            BufferHandle tmp_handle(std::move(*alloc_result));
            std::vector<mooncake::Slice> tmp_slices;
            allocateSlices(tmp_slices, replica, tmp_handle.ptr());
            auto filtered_qr =
                FilterQueryResult(query_result, replica, verify_checksum);
            auto get_result = client_->Get(key, filtered_qr, tmp_slices);
            if (!get_result) {
                LOG(ERROR) << replica_type << " Get failed for key: " << key
                           << " with error: " << toString(get_result.error());
                return tl::unexpected(get_result.error());
            }
            void *dst = static_cast<char *>(buffer) + dst_offset;
            const void *src = tmp_handle.ptr();
            if (auto r = scatter_host_to_maybe_device(
                    dst, src, total_size,
                    std::string(replica_type) + " full read, key: " + key);
                !r) {
                return tl::unexpected(r.error());
            }
            return static_cast<int64_t>(total_size);
        }

        auto runtime_accelerator =
            device::GetAcceleratorRegistry().RuntimeAccelerators();
        void *dst = static_cast<char *>(buffer) + dst_offset;
        if (!replica.is_shared_kv_replica() &&
            runtime_accelerator.FindDeviceForPointer(dst) &&
            ((!client_->CanUseLocalMemcpy(replica) &&
              !can_use_direct_memory_read(replica, dst, total_size)) ||
             client_->IsHotCacheEnabled())) {
            if (!client_buffer_allocator_) {
                LOG(ERROR) << "Client buffer allocator is not provided";
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
            }
            auto alloc_result = client_buffer_allocator_->allocate(total_size);
            if (!alloc_result) {
                LOG(ERROR) << "Failed to allocate temp buffer for GPU memory "
                           << "read, key: " << key << ", size: " << total_size;
                return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            }
            BufferHandle tmp_handle(std::move(*alloc_result));
            std::vector<mooncake::Slice> tmp_slices;
            allocateSlices(tmp_slices, replica, tmp_handle.ptr());

            auto filtered_qr =
                FilterQueryResult(query_result, replica, verify_checksum);
            auto get_result = client_->Get(key, filtered_qr, tmp_slices);
            if (!get_result) {
                LOG(ERROR) << "Get failed for key: " << key
                           << " with error: " << toString(get_result.error());
                return tl::unexpected(get_result.error());
            }
            if (auto r = scatter_host_to_maybe_device(
                    dst, tmp_handle.ptr(), total_size,
                    "MEMORY full read, key: " + key);
                !r) {
                return tl::unexpected(r.error());
            }
            return static_cast<int64_t>(total_size);
        }

        std::vector<mooncake::Slice> slices;
        allocateSlices(slices, replica, dst);

        auto filtered_qr =
            FilterQueryResult(query_result, replica, verify_checksum);
        auto get_result = client_->Get(key, filtered_qr, slices);
        if (!get_result) {
            LOG(ERROR) << "Get failed for key: " << key
                       << " with error: " << toString(get_result.error());
            return tl::unexpected(get_result.error());
        }
        return static_cast<int64_t>(total_size);
    }

    // Partial file-backed read. read_op fills [0, size) of the temp buffer
    // with the object bytes at src_offset. The disk read is that window, not
    // the rest of the object.
    auto partial_disk_read =
        [&](auto &&read_op,
            size_t buf_size) -> tl::expected<int64_t, ErrorCode> {
        auto alloc_result = client_buffer_allocator_->allocate(buf_size);
        if (!alloc_result) {
            LOG(ERROR) << "Failed to allocate temp buffer for ranged "
                       << "file-backed "
                       << "read, key: " << key << ", size: " << buf_size;
            return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        BufferHandle tmp_handle(std::move(*alloc_result));
        auto read_result = read_op(tmp_handle.ptr());
        if (!read_result) return tl::unexpected(read_result.error());
        void *dst = static_cast<char *>(buffer) + dst_offset;
        if (auto r = scatter_host_to_maybe_device(
                dst, tmp_handle.ptr(), size,
                "ranged file-backed read, key: " + key);
            !r) {
            return tl::unexpected(r.error());
        }
        return static_cast<int64_t>(size);
    };

    if (replica.is_local_disk_replica()) {
        const auto &endpoint =
            replica.get_local_disk_descriptor().transport_endpoint;
        if (total_size > uint64_t(std::numeric_limits<int64_t>::max())) {
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        const OffloadReadRange read_range{src_offset,
                                          static_cast<int64_t>(total_size)};
        void *dst = static_cast<char *>(buffer) + dst_offset;
        std::unordered_map<std::string, std::vector<Slice>> objects{
            {key, {{dst, size}}}};
        bool use_pinned_restore = false;
        {
            RpcDrainGuard::ScopedCall inflight(offload_rpc_drain_);
            if (!inflight.ok() || !client_) {
                return tl::unexpected(ErrorCode::INTERNAL_ERROR);
            }
            auto storage = file_storage_;
            use_pinned_restore =
                can_use_pinned_restore_arena(storage.get(), endpoint, objects);
        }
        if (use_pinned_restore) {
            auto result = batch_get_into_offload_object_internal(
                endpoint, objects, &read_range);
            if (!result) return tl::unexpected(result.error());
            return static_cast<int64_t>(size);
        }

        return partial_disk_read(
            [&](void *tmp_buf) -> tl::expected<void, ErrorCode> {
                std::unordered_map<std::string, std::vector<Slice>> objects;
                objects.emplace(key, std::vector<Slice>{
                                         {static_cast<char *>(tmp_buf), size}});
                return batch_get_into_offload_object_internal(endpoint, objects,
                                                              &read_range);
            },
            size);
    }

    if (replica.is_disk_replica() || replica.is_dfs_replica()) {
        const char *replica_type = replica.is_dfs_replica() ? "DFS" : "DISK";
        auto read_window =
            [&](void *read_buf) -> tl::expected<void, ErrorCode> {
            auto read_results = client_->BatchReadFileReplicaRanges(
                {key}, {replica}, {Slice{read_buf, size}}, {src_offset});
            if (read_results.size() != 1) {
                return tl::unexpected(ErrorCode::INTERNAL_ERROR);
            }
            if (!read_results[0]) {
                LOG(ERROR) << replica_type
                           << " range read failed for key: " << key
                           << " with error: "
                           << toString(read_results[0].error());
                return tl::unexpected(read_results[0].error());
            }
            return {};
        };
        void *dst = static_cast<char *>(buffer) + dst_offset;
        tl::expected<int64_t, ErrorCode> result;
        if (replica.is_dfs_replica() &&
            can_use_direct_dfs_read(replica, {dst})) {
            auto read_result = read_window(dst);
            if (!read_result) return tl::unexpected(read_result.error());
            result = static_cast<int64_t>(size);
        } else {
            result = partial_disk_read(read_window, size);
        }
        if (!result) return result;
        // Same contract as Client::Get: the window may finish transferring
        // after the QueryResult lease deadline. Reject after the successful
        // read so a DFS/DISK allocation is not treated as still leased.
        if (query_result.IsLeaseExpired()) {
            LOG(WARNING) << "lease_expired_before_data_transfer_completed key="
                         << key;
            return tl::unexpected(ErrorCode::LEASE_EXPIRED);
        }
        return result;
    }

    if (!replica.is_memory_replica()) {
        LOG(ERROR) << "ranged reads only support memory/file-backed replicas";
        return tl::unexpected(ErrorCode::INVALID_REPLICA);
    }

    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    void *dst = static_cast<char *>(buffer) + dst_offset;
    auto filtered_qr = FilterQueryResult(query_result, replica, false);
    if (runtime_accelerator.FindDeviceForPointer(dst) &&
        !client_->CanUseLocalMemcpy(replica) &&
        !can_use_direct_memory_read(replica, dst, size)) {
        if (!client_buffer_allocator_) {
            LOG(ERROR) << "Client buffer allocator is not provided";
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        auto alloc_result = client_buffer_allocator_->allocate(size);
        if (!alloc_result) {
            LOG(ERROR) << "Failed to allocate temp buffer for GPU ranged "
                       << "read, key: " << key << ", size: " << size;
            return tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        BufferHandle tmp_handle(std::move(*alloc_result));
        std::vector<Slice> tmp_slices;
        tmp_slices.emplace_back(Slice{tmp_handle.ptr(), size});

        auto get_result =
            client_->Get(key, filtered_qr, tmp_slices, src_offset);
        if (!get_result) {
            return tl::unexpected(get_result.error());
        }
        if (auto r = scatter_host_to_maybe_device(
                dst, tmp_handle.ptr(), size, "MEMORY ranged read, key: " + key);
            !r) {
            return tl::unexpected(r.error());
        }
        return static_cast<int64_t>(size);
    }

    std::vector<Slice> slices;
    slices.emplace_back(Slice{dst, size});

    auto get_result = client_->Get(key, filtered_qr, slices, src_offset);
    if (!get_result) {
        return tl::unexpected(get_result.error());
    }
    return static_cast<int64_t>(size);
}

tl::expected<int64_t, ErrorCode> RealClient::get_into_range_internal(
    const std::string &key, void *buffer, size_t dst_offset, size_t src_offset,
    size_t size, bool size_is_buffer_capacity, bool verify_checksum) {
    auto metadata_result = resolve_ranged_read_metadata(key);
    if (!metadata_result) {
        if ((metadata_result.error() == ErrorCode::OBJECT_NOT_FOUND ||
             metadata_result.error() == ErrorCode::REPLICA_IS_NOT_READY) &&
            src_offset == 0) {
            VLOG(1) << "Object not found for key: " << key;
        }
        return tl::unexpected(metadata_result.error());
    }

    return execute_ranged_read(key, buffer, dst_offset, src_offset, size,
                               metadata_result.value(), size_is_buffer_capacity,
                               verify_checksum);
}

int64_t RealClient::get_into(const std::string &key, void *buffer,
                             size_t size) {
    auto result = execute_timed_operation<tl::expected<int64_t, ErrorCode>>(
        [&]() {
            return get_into_range_internal(key, buffer, 0, 0, size, true, true);
        },
        [](const auto &ret) { return ret.has_value(); },
        [&](uint64_t latency_us, const auto &ret) {
            client_->ObserveTransferOperation(
                TransferOperationKind::kRead, "get_into",
                static_cast<uint64_t>(ret.value()), latency_us);
        });
    return to_py_ret(result);
}

std::vector<std::vector<std::vector<tl::expected<int64_t, ErrorCode>>>>
RealClient::get_into_ranges_internal(
    const std::vector<void *> &buffers,
    const std::vector<std::vector<std::string>> &all_keys,
    const std::vector<std::vector<std::vector<size_t>>> &all_dst_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_src_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_sizes,
    const std::vector<size_t> *buffer_capacities,
    const QueryResultCache *query_result_cache, bool allow_query_refresh,
    bool direct_only) {
    auto results = build_ranged_read_internal_error_results(
        buffers.size(), all_keys, all_dst_offsets, ErrorCode::INVALID_PARAMS);
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return results;
    }

    auto select_replica = client_->MakeReadReplicaSelector();
    const size_t buffer_count = buffers.size();
    if (buffer_count != all_keys.size() ||
        buffer_count != all_dst_offsets.size() ||
        buffer_count != all_src_offsets.size() ||
        buffer_count != all_sizes.size() ||
        (buffer_capacities && buffer_capacities->size() != buffer_count)) {
        LOG(ERROR) << "get_into_ranges: top-level size mismatch";
        return results;
    }

    std::vector<size_t> capacities = buffer_capacities
                                         ? *buffer_capacities
                                         : std::vector<size_t>(buffer_count);
    if (!buffer_capacities) {
        for (size_t i = 0; i < buffer_count; ++i) {
            auto region = resolve_writable_buffer_region(buffers[i]);
            if (region) capacities[i] = region->size - region->offset;
        }
    }

    std::unordered_map<std::string, tl::expected<RangedReadMetadata, ErrorCode>>
        metadata_cache;
    auto metadata_for = [&](const std::string &key) -> auto & {
        auto found = metadata_cache.find(key);
        if (found != metadata_cache.end()) return found->second;
        return metadata_cache
            .emplace(key, resolve_ranged_read_metadata(key, query_result_cache,
                                                       allow_query_refresh))
            .first->second;
    };

    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    struct ScatterLease {
        std::chrono::steady_clock::time_point expires_at;
        std::unordered_map<ReplicaID, AllocatedBuffer::Descriptor> sources;
        std::optional<ErrorCode> error;
        bool renewable = true;
    };
    std::unordered_map<std::string, ScatterLease> scatter_leases;
    std::vector<TransferEngine::ScatterTransferRange> memory_transfers;
    const bool strict = store::ForceReadViaWriteNoFallback();
    std::vector<std::string> gather_endpoints;
    std::vector<const ScatterLease *> transfer_leases;
    auto append_memory_transfer =
        [&](TransferEngine::ScatterTransferRange transfer,
            const Replica::Descriptor &replica, ScatterLease &lease) {
            if (allow_query_refresh) {
                lease.sources.try_emplace(
                    replica.id,
                    replica.get_memory_descriptor().buffer_descriptor);
            }
            gather_endpoints.push_back(
                (buffer_capacities && !strict) ||
                        client_->CanUseLocalMemcpy(replica)
                    ? ""
                    : transfer.remote_segment);
            memory_transfers.push_back(std::move(transfer));
            transfer_leases.push_back(&lease);
        };
    for (size_t i = 0; i < buffer_count; ++i) {
        if (!buffers[i] || (!buffer_capacities && capacities[i] == 0)) {
            continue;
        }
        const auto &keys = all_keys[i];
        const auto &dst_groups = all_dst_offsets[i];
        const auto &src_groups = all_src_offsets[i];
        const auto &size_groups = all_sizes[i];
        if (keys.size() != dst_groups.size() ||
            keys.size() != src_groups.size() ||
            keys.size() != size_groups.size()) {
            continue;
        }

        for (size_t j = 0; j < keys.size(); ++j) {
            const auto &dst_offsets = dst_groups[j];
            const auto &src_offsets = src_groups[j];
            const auto &sizes = size_groups[j];
            auto &range_results = results[i][j];
            if (dst_offsets.size() != src_offsets.size() ||
                dst_offsets.size() != sizes.size()) {
                continue;
            }
            auto &metadata_result = metadata_for(keys[j]);
            if (!metadata_result) {
                std::fill(range_results.begin(), range_results.end(),
                          tl::unexpected(metadata_result.error()));
                continue;
            }

            const auto &metadata = metadata_result.value();
            if (direct_only &&
                (!metadata.replica.is_memory_replica() ||
                 (runtime_accelerator.FindDeviceForPointer(buffers[i]) &&
                  !client_->CanReadDirectToDevice(metadata.replica, true)))) {
                LOG(ERROR) << "Strict direct read has no supported memory path "
                           << "for key " << keys[j];
                std::fill(range_results.begin(), range_results.end(),
                          tl::unexpected(ErrorCode::INVALID_REPLICA));
                continue;
            }
            if (metadata.replica.is_memory_replica()) {
                // A local copy never issues a transport READ. Handle it before
                // the strict-mode check rejects unplanned scatter transfers.
                if (!direct_only &&
                    client_->CanUseLocalMemcpy(metadata.replica) &&
                    (strict ||
                     runtime_accelerator.FindDeviceForPointer(buffers[i]))) {
                    if (!allow_query_refresh) {
                        for (size_t k = 0; k < range_results.size(); ++k) {
                            if (dst_offsets[k] > capacities[i] ||
                                sizes[k] > capacities[i] - dst_offsets[k] ||
                                is_object_range_overflow(
                                    src_offsets[k], sizes[k],
                                    static_cast<size_t>(metadata.total_size))) {
                                continue;
                            }
                            if (metadata.query_result.IsLeaseExpired()) {
                                range_results[k] =
                                    tl::unexpected(ErrorCode::LEASE_EXPIRED);
                                continue;
                            }
                            // Even a full-object snapshot read must bypass
                            // the key-based hot cache, which may hold a newer
                            // version than the supplied replica descriptor.
                            std::vector<Slice> slices{
                                {static_cast<char *>(buffers[i]) +
                                     dst_offsets[k],
                                 sizes[k]}};
                            auto query_result = FilterQueryResult(
                                metadata.query_result, metadata.replica, false);
                            auto read = client_->Get(keys[j], query_result,
                                                     slices, src_offsets[k]);
                            range_results[k] =
                                read
                                    ? tl::expected<int64_t, ErrorCode>(sizes[k])
                                    : tl::unexpected(read.error());
                        }
                        continue;
                    }
                    // Planning cache entries may be close to expiry. Renew and
                    // reselect the replica before copying into the destination.
                    auto refresh_result = resolve_ranged_read_metadata(keys[j]);
                    if (!refresh_result) {
                        std::fill(range_results.begin(), range_results.end(),
                                  tl::unexpected(refresh_result.error()));
                        continue;
                    }
                    std::optional<RangedReadMetadata> refreshed_metadata;
                    refreshed_metadata.emplace(std::move(*refresh_result));
                    auto lease_refresh_at =
                        [](const RangedReadMetadata &value) {
                            const auto now = std::chrono::steady_clock::now();
                            return now +
                                   (value.query_result.lease_timeout - now) / 2;
                        };
                    auto refresh_at = lease_refresh_at(*refreshed_metadata);
                    for (size_t k = 0; k < range_results.size(); ++k) {
                        // Renew halfway through the remaining lease in long
                        // batches.
                        const size_t dst_offset = dst_offsets[k];
                        if (dst_offset > capacities[i] ||
                            sizes[k] > capacities[i] - dst_offset) {
                            continue;
                        }
                        if (std::chrono::steady_clock::now() >= refresh_at) {
                            auto next_refresh_result =
                                resolve_ranged_read_metadata(keys[j]);
                            if (!next_refresh_result) {
                                std::fill(range_results.begin() + k,
                                          range_results.end(),
                                          tl::unexpected(
                                              next_refresh_result.error()));
                                break;
                            }
                            refreshed_metadata.emplace(
                                std::move(*next_refresh_result));
                            refresh_at = lease_refresh_at(*refreshed_metadata);
                        }
                        range_results[k] = execute_ranged_read(
                            keys[j], buffers[i], dst_offset, src_offsets[k],
                            sizes[k], *refreshed_metadata, false, false);
                    }
                    continue;
                }
                const auto &handle =
                    metadata.replica.get_memory_descriptor().buffer_descriptor;
                auto [lease_it, inserted] = scatter_leases.try_emplace(keys[j]);
                if (inserted)
                    lease_it->second.expires_at =
                        metadata.query_result.lease_timeout;
                auto transfer = TransferEngine::ScatterTransferRange{
                    .opcode = TransferRequest::READ,
                    .remote_segment = handle.transport_endpoint_,
                    .remote_base_offset = handle.buffer_address_,
                    .remote_size = handle.size_,
                    .local_buffer = buffers[i],
                    .local_capacity = capacities[i],
                    .local_offsets = dst_offsets,
                    .remote_offsets = src_offsets,
                    .lengths = sizes,
                    .on_fragment_complete =
                        [results = &range_results, sizes = &sizes,
                         lease = &lease_it->second](size_t k,
                                                    const Status &status) {
                            const bool expired =
                                std::chrono::steady_clock::now() >=
                                lease->expires_at;
                            if (status.ok() && !lease->error && !expired) {
                                (*results)[k] =
                                    static_cast<int64_t>((*sizes)[k]);
                                return;
                            }
                            const auto error = lease->error.value_or(
                                expired ? ErrorCode::LEASE_EXPIRED
                                        : scatter_transfer_error(status));
                            (*results)[k] = tl::unexpected(error);
                        },
                };
                if (!StoreHcaAffinityEnabled() ||
                    metadata.query_result.replicas.size() == 1) {
                    append_memory_transfer(std::move(transfer),
                                           metadata.replica, lease_it->second);
                    continue;
                }
                auto candidates = FilterQueryResult(metadata.query_result,
                                                    metadata.replica, false);
                if (candidates.replicas.size() == 1) {
                    append_memory_transfer(std::move(transfer),
                                           metadata.replica, lease_it->second);
                    continue;
                }
                Replica::Descriptor selected;
                for (size_t k = 0; k < sizes.size(); ++k) {
                    if (dst_offsets[k] > capacities[i] ||
                        sizes[k] > capacities[i] - dst_offsets[k])
                        continue;
                    const Slice destination{
                        static_cast<char *>(buffers[i]) + dst_offsets[k],
                        sizes[k]};
                    if (select_replica(candidates.replicas,
                                       std::span<const Slice>(&destination, 1),
                                       selected) != ErrorCode::OK ||
                        !selected.is_memory_replica() ||
                        (direct_only &&
                         runtime_accelerator.FindDeviceForPointer(
                             destination.ptr) &&
                         !client_->CanReadDirectToDevice(selected, true))) {
                        range_results[k] =
                            tl::unexpected(ErrorCode::INVALID_REPLICA);
                        continue;
                    }
                    const auto &selected_handle =
                        selected.get_memory_descriptor().buffer_descriptor;
                    auto fragment = transfer;
                    fragment.remote_segment =
                        selected_handle.transport_endpoint_;
                    fragment.remote_base_offset =
                        selected_handle.buffer_address_;
                    fragment.remote_size = selected_handle.size_;
                    fragment.local_offsets =
                        transfer.local_offsets.subspan(k, 1);
                    fragment.remote_offsets =
                        transfer.remote_offsets.subspan(k, 1);
                    fragment.lengths = transfer.lengths.subspan(k, 1);
                    fragment.on_fragment_complete =
                        [complete = transfer.on_fragment_complete, k](
                            size_t, const Status &status) {
                            complete(k, status);
                        };
                    append_memory_transfer(std::move(fragment), selected,
                                           lease_it->second);
                }
                continue;
            }

            for (size_t k = 0; k < range_results.size(); ++k) {
                const size_t dst_offset = dst_offsets[k];
                if (dst_offset > capacities[i] ||
                    sizes[k] > capacities[i] - dst_offset) {
                    continue;
                }

                range_results[k] = execute_ranged_read(
                    keys[j], buffers[i], dst_offset, src_offsets[k], sizes[k],
                    metadata, false, false);
                if (!allow_query_refresh && range_results[k] &&
                    metadata.query_result.IsLeaseExpired()) {
                    range_results[k] = tl::unexpected(ErrorCode::LEASE_EXPIRED);
                }
            }
        }
    }

    auto next_refresh_delay = [&]() {
        const auto now = std::chrono::steady_clock::now();
        auto delay = std::chrono::nanoseconds::max();
        for (const auto &[key, lease] : scatter_leases) {
            (void)key;
            if (!lease.renewable || lease.error || now >= lease.expires_at) {
                continue;
            }
            const auto remaining =
                std::chrono::duration_cast<std::chrono::nanoseconds>(
                    lease.expires_at - now);
            delay = std::min(delay, std::max(remaining / 2,
                                             std::chrono::nanoseconds::zero()));
        }
        return delay;
    };
    auto refresh_leases = [&]() {
        std::vector<std::string> keys;
        keys.reserve(scatter_leases.size());
        const auto now = std::chrono::steady_clock::now();
        for (const auto &[key, lease] : scatter_leases) {
            if (lease.renewable && !lease.error && now < lease.expires_at) {
                keys.push_back(key);
            }
        }
        if (keys.empty()) return;
        auto refreshed = client_->BatchQuery(keys);
        for (size_t i = 0; i < refreshed.size(); ++i) {
            auto &lease = scatter_leases.at(keys[i]);
            if (!refreshed[i]) {
                lease.error = refreshed[i].error();
                continue;
            }
            // Only a query that still advertises the planned sources can
            // renew them. A retired source keeps its original deadline.
            lease.renewable =
                std::chrono::steady_clock::now() < lease.expires_at &&
                std::ranges::all_of(
                    lease.sources,
                    [&](const auto &source) {
                        return std::ranges::any_of(
                            refreshed[i]->replicas,
                            [&](const Replica::Descriptor &replica) {
                                if (replica.id != source.first ||
                                    !replica.is_memory_replica()) {
                                    return false;
                                }
                                const auto &buffer =
                                    replica.get_memory_descriptor()
                                        .buffer_descriptor;
                                return buffer.buffer_address_ ==
                                           source.second.buffer_address_ &&
                                       buffer.transport_endpoint_ ==
                                           source.second.transport_endpoint_ &&
                                       buffer.size_ == source.second.size_ &&
                                       buffer.protocol_ ==
                                           source.second.protocol_;
                            });
                    });
            if (lease.renewable) lease.expires_at = refreshed[i]->lease_timeout;
        }
    };

    // Planning may consume most of a short lease; renew before submission.
    if (allow_query_refresh && !scatter_leases.empty()) refresh_leases();
    // Choose only compatible contiguous-output groups. Both ordinary and
    // snapshot reads share this planner and preserve their lease semantics.
    auto plans =
        !direct_only && client_->SupportsGatherRead()
            ? store::PlanGatherReads(memory_transfers, gather_endpoints)
            : std::vector<store::GatherReadPlan>{};
    struct SubmittedBatch {
        std::vector<size_t> plans;
        store::GatherReadBatchOperation operation;
    };
    std::vector<SubmittedBatch> gathered;
    std::vector<bool> submitted(plans.size(), false);
    if (!plans.empty()) {
        // The worker only uses the leases already valid at launch. If one
        // expires while an earlier plan is submitted, leave it for scatter
        // to recheck against the latest lease.
        std::vector<std::chrono::steady_clock::time_point> submission_deadlines;
        submission_deadlines.reserve(transfer_leases.size());
        for (const auto *lease : transfer_leases) {
            submission_deadlines.push_back(
                lease->error ? std::chrono::steady_clock::time_point::min()
                             : lease->expires_at);
        }
        // Discovery, pool contention and session negotiation can all block.
        // Keep renewing every source lease, including earlier submissions,
        // while one worker prepares and submits the plans.
        auto submit_plans = [&] {
            std::unordered_map<std::string, std::vector<size_t>> groups;
            for (size_t i = 0; i < plans.size(); ++i) {
                const auto &plan = plans[i];
                const auto now = std::chrono::steady_clock::now();
                if (std::ranges::any_of(plan.transfers, [&](size_t index) {
                        return now >= submission_deadlines[index];
                    })) {
                    continue;
                }
                groups[plan.endpoint].push_back(i);
            }
            const bool batch_ranges =
                store::GetOwnerPushSettings().batch_ranges;
            for (auto &[endpoint, indices] : groups) {
                const size_t limit =
                    batch_ranges ? store::kOwnerPushTargetsPerRpc : 1;
                for (size_t begin = 0; begin < indices.size(); begin += limit) {
                    const size_t stop = std::min(indices.size(), begin + limit);
                    std::vector<size_t> part(indices.begin() + begin,
                                             indices.begin() + stop);
                    std::vector<store::GatherReadTarget> targets;
                    targets.reserve(part.size());
                    for (size_t index : part) {
                        const auto &plan = plans[index];
                        targets.push_back(
                            {reinterpret_cast<uint64_t>(plan.destination),
                             plan.bytes, plan.ranges,
                             plan.ranges.size() <= 8 ? uint8_t{1}
                                                     : uint8_t{0}});
                    }
                    auto operation =
                        client_->SubmitGatherReadBatch(endpoint, targets);
                    if (!operation && strict) break;
                    if (operation) {
                        for (size_t index : part) submitted[index] = true;
                        gathered.push_back(
                            {std::move(part), std::move(*operation)});
                    }
                }
            }
        };
        if (allow_query_refresh) {
            auto submitting = std::async(std::launch::async, submit_plans);
            while (true) {
                const auto delay = next_refresh_delay();
                if (delay == std::chrono::nanoseconds::max() ||
                    submitting.wait_for(delay) == std::future_status::ready)
                    break;
                refresh_leases();
            }
            submitting.get();
        } else {
            submit_plans();
        }
    }
    std::vector<bool> handled(memory_transfers.size(), false);
    const auto mark_plan_failed = [&](size_t index, const std::string &error) {
        for (size_t i : plans[index].transfers) {
            handled[i] = true;
            const auto &transfer = memory_transfers[i];
            const auto failure = Status::Socket(error);
            for (size_t k = 0; k < transfer.lengths.size(); ++k)
                transfer.on_fragment_complete(k, failure);
        }
    };
    if (strict) {
        for (size_t index = 0; index < plans.size(); ++index) {
            if (!submitted[index])
                mark_plan_failed(index, "owner-push batch unavailable");
        }
    }
    for (auto &batch : gathered) {
        store::GatherReadBatchResult result;
        for (;;) {
            // The data RPC owns its timeout. Keep leases live through fencing.
            const auto delay = allow_query_refresh
                                   ? next_refresh_delay()
                                   : std::chrono::nanoseconds::max();
            if (delay == std::chrono::nanoseconds::max()) {
                result = batch.operation.wait();
                break;
            }
            result = batch.operation.waitFor(
                std::max(std::chrono::milliseconds(1),
                         std::chrono::ceil<std::chrono::milliseconds>(delay)));
            if (result.completion != store::GatherReadCompletion::Pending)
                break;
            refresh_leases();
        }
        // Rejection guarantees no writes: unsupported/busy owners safely use
        // scatter. A submitted, drained failure must not silently retry.
        if (result.rejected()) {
            if (strict) {
                for (size_t index : batch.plans)
                    mark_plan_failed(index, result.error);
            }
            continue;
        }
        for (size_t i = 0; i < batch.plans.size(); ++i) {
            const size_t index = batch.plans[i];
            store::GatherReadResult target_result;
            if (i < result.targets.size())
                target_result = result.targets[i];
            else {
                target_result.completion = store::GatherReadCompletion::Unknown;
                target_result.error = "missing gather batch target result";
            }
            if (target_result.rejected()) {
                if (store::ForceReadViaWriteNoFallback())
                    mark_plan_failed(index, target_result.error);
                continue;
            }
            for (size_t transfer_index : plans[index].transfers) {
                handled[transfer_index] = true;
                const auto &transfer = memory_transfers[transfer_index];
                const auto failure = Status::Socket(target_result.error);
                for (size_t k = 0; k < transfer.lengths.size(); ++k) {
                    const auto offset =
                        reinterpret_cast<uintptr_t>(transfer.local_buffer) +
                        transfer.local_offsets[k] -
                        reinterpret_cast<uintptr_t>(plans[index].destination);
                    transfer.on_fragment_complete(
                        k, target_result.completedRange(offset,
                                                        transfer.lengths[k])
                               ? Status::OK()
                               : failure);
                }
            }
        }
    }
    if (strict) {
        for (size_t i = 0; i < memory_transfers.size(); ++i) {
            if (handled[i]) continue;
            handled[i] = true;
            const auto &transfer = memory_transfers[i];
            const auto failure =
                Status::Socket("owner-push unavailable without READ fallback");
            for (size_t k = 0; k < transfer.lengths.size(); ++k)
                transfer.on_fragment_complete(k, failure);
        }
    }
    size_t retained = 0;
    for (size_t i = 0; i < memory_transfers.size(); ++i) {
        if (handled[i]) continue;
        const auto &lease = *transfer_leases[i];
        if (lease.error ||
            std::chrono::steady_clock::now() >= lease.expires_at) {
            const auto &transfer = memory_transfers[i];
            const auto failure =
                Status::InvalidArgument("Read lease expired before submission");
            for (size_t k = 0; k < transfer.lengths.size(); ++k) {
                transfer.on_fragment_complete(k, failure);
            }
            continue;
        }
        if (retained != i)
            memory_transfers[retained] = std::move(memory_transfers[i]);
        ++retained;
    }
    memory_transfers.resize(retained);
    if (memory_transfers.empty()) return results;
    auto operation = client_->SubmitScatterNative(memory_transfers);
    if (!operation.has_value()) {
        const auto failure =
            Status::InvalidArgument("TransferSubmitter not initialized");
        for (const auto &transfer : memory_transfers) {
            for (size_t i = 0; i < transfer.lengths.size(); ++i)
                transfer.on_fragment_complete(i, failure);
        }
        return results;
    }

    while (true) {
        const auto delay = allow_query_refresh
                               ? next_refresh_delay()
                               : std::chrono::nanoseconds::max();
        const auto status = delay == std::chrono::nanoseconds::max()
                                ? operation->wait()
                                : operation->waitFor(delay);
        if (!status.IsClock()) break;
        refresh_leases();
    }
    return results;
}

std::vector<std::vector<std::vector<int64_t>>>
RealClient::get_into_ranges_direct(
    const std::vector<void *> &buffers,
    const std::vector<std::vector<std::string>> &all_keys,
    const std::vector<std::vector<std::vector<size_t>>> &all_dst_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_src_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_sizes) {
    // Strict reads must retain the caller's destination until physical drain.
    // The Store TENT scatter timeout currently releases its logical batch
    // first. Check the active engine, not whether TENT was compiled in.
    if (client_ && !client_->SupportsStrictDirectRead()) {
        return convert_ranged_read_results(
            build_ranged_read_internal_error_results(buffers.size(), all_keys,
                                                     all_dst_offsets,
                                                     ErrorCode::NOT_SUPPORTED));
    }
    return convert_ranged_read_results(get_into_ranges_internal(
        buffers, all_keys, all_dst_offsets, all_src_offsets, all_sizes, nullptr,
        nullptr, true, true));
}

std::vector<std::vector<std::vector<int64_t>>>
RealClient::get_into_ranges_from_snapshot(
    const std::vector<void *> &buffers,
    const std::vector<std::vector<std::string>> &all_keys,
    const std::vector<std::vector<std::vector<size_t>>> &all_dst_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_src_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_sizes,
    const QueryResultCache &query_result_cache) {
    return convert_ranged_read_results(get_into_ranges_internal(
        buffers, all_keys, all_dst_offsets, all_src_offsets, all_sizes, nullptr,
        &query_result_cache, false));
}

std::vector<std::vector<std::vector<int64_t>>> RealClient::get_into_ranges(
    const std::vector<void *> &buffers,
    const std::vector<std::vector<std::string>> &all_keys,
    const std::vector<std::vector<std::vector<size_t>>> &all_dst_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_src_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_sizes,
    const QueryResultCache *query_result_cache) {
    auto results =
        execute_timed_operation<std::vector<std::vector<std::vector<int64_t>>>>(
            [&]() {
                return convert_ranged_read_results(get_into_ranges_internal(
                    buffers, all_keys, all_dst_offsets, all_src_offsets,
                    all_sizes, nullptr, query_result_cache));
            },
            [this](const auto &) { return client_ != nullptr; },
            [&](uint64_t latency_us, const auto &ret) {
                client_->ObserveTransferOperation(
                    TransferOperationKind::kRead, "get_into_ranges",
                    sum_positive_ranges(ret), latency_us);
            });
    return results;
}

std::vector<tl::expected<QueryResult, ErrorCode>> RealClient::batch_query(
    const std::vector<std::string> &keys) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<QueryResult, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    return client_->BatchQuery(keys);
}

tl::expected<RealClient::RangedReadMetadata, ErrorCode>
RealClient::build_ranged_read_metadata_from_query_result(
    const std::string &key, tl::expected<QueryResult, ErrorCode> query_result) {
    if (!query_result) {
        if (query_result.error() == ErrorCode::OBJECT_NOT_FOUND ||
            query_result.error() == ErrorCode::REPLICA_IS_NOT_READY) {
            return tl::unexpected(query_result.error());
        }
        LOG(ERROR) << "Query failed for key: " << key
                   << " with error: " << toString(query_result.error());
        return tl::unexpected(query_result.error());
    }

    const auto &replica_list = query_result->replicas;
    if (replica_list.empty()) {
        LOG(ERROR) << "Internal error: replica_list is empty";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto local_endpoints = client_->GetLocalEndpoints();
    const auto *best_replica = SelectBestReplica(replica_list, local_endpoints);
    if (!best_replica) {
        LOG(ERROR) << "No usable replica for key: " << key;
        return tl::unexpected(ErrorCode::INVALID_REPLICA);
    }

    auto query_value = std::move(query_result.value());
    auto replica = *best_replica;
    return RangedReadMetadata{.query_result = std::move(query_value),
                              .replica = std::move(replica),
                              .total_size = calculate_total_size(replica)};
}

std::string RealClient::get_hostname() const { return local_hostname; }

std::vector<int> RealClient::batch_put_from(
    const std::vector<std::string> &keys, const std::vector<void *> &buffers,
    const std::vector<size_t> &sizes, const ReplicateConfig &config) {
    auto internal_results =
        execute_timed_operation<std::vector<tl::expected<void, ErrorCode>>>(
            [&]() {
                return batch_put_from_internal(keys, buffers, sizes, config);
            },
            [this](const auto &) { return client_ != nullptr; },
            [&](uint64_t latency_us, const auto &ret) {
                std::vector<int> py_results;
                py_results.reserve(ret.size());
                for (const auto &item : ret) {
                    py_results.push_back(to_py_ret(item));
                }
                client_->ObserveTransferOperation(
                    TransferOperationKind::kWrite, "batch_put_from",
                    sum_successful_sizes(py_results, sizes), latency_us);
            });
    std::vector<int> results;
    results.reserve(internal_results.size());

    for (const auto &result : internal_results) {
        results.push_back(to_py_ret(result));
    }

    return results;
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_put_from_dummy_helper(
    const std::vector<std::string> &keys,
    const std::vector<uint64_t> &dummy_buffers,
    const std::vector<size_t> &sizes, const ReplicateConfig &config,
    int32_t device_id, const UUID &client_id) {
    // Set the device context for the current thread
#ifdef USE_ASCEND_DIRECT
    if (!ContextManager::getInstance().setCurrentContextByPhysicalId(
            device_id)) {
        LOG(ERROR) << "Failed to set context for physical device " << device_id;
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
#endif

    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *pinned = pin_dummy_context(client_id, io_lock);
    if (!pinned) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    auto &context = *pinned;
    bool used_cuda = false;

    auto buffers_result = map_dummy_addrs_to_real_ptrs(
        context, dummy_buffers, sizes, client_id, nullptr, &used_cuda);
    if (!buffers_result) {
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(buffers_result.error()));
    }
    if (used_cuda) {
        // Preserve positional rows and placement policy for GPU writes.
        std::vector<std::vector<void *>> rows;
        std::vector<std::vector<size_t>> lengths;
        for (size_t i = 0; i < sizes.size(); ++i) {
            rows.push_back({(*buffers_result)[i]});
            lengths.push_back({sizes[i]});
        }
        return confirm_dummy_cuda_io(
            used_cuda, *buffers_result, sizes,
            batch_put_from_multi_buffers_internal(keys, rows, lengths, config,
                                                  config.nof_replica_num != 0));
    }
    return confirm_dummy_cuda_io(
        used_cuda, *buffers_result, sizes,
        batch_put_from_internal(keys, *buffers_result, sizes, config));
}

std::vector<tl::expected<void, ErrorCode>> RealClient::batch_put_from_internal(
    const std::vector<std::string> &keys, const std::vector<void *> &buffers,
    const std::vector<size_t> &sizes, const ReplicateConfig &config) {
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    if (keys.size() != buffers.size() || keys.size() != sizes.size()) {
        LOG(ERROR) << "Mismatched sizes for keys, buffers, and sizes";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    std::unordered_map<std::string, std::vector<mooncake::Slice>> all_slices;

    // Create slices from user buffers
    for (size_t i = 0; i < keys.size(); ++i) {
        const std::string &key = keys[i];
        void *buffer = buffers[i];
        size_t size = sizes[i];

        all_slices[key] = split_into_slices(buffer, size);
    }

    std::vector<std::vector<mooncake::Slice>> ordered_batched_slices;
    ordered_batched_slices.reserve(keys.size());
    for (const auto &key : keys) {
        auto it = all_slices.find(key);
        if (it != all_slices.end()) {
            ordered_batched_slices.emplace_back(it->second);
        } else {
            LOG(ERROR) << "Missing slices for key: " << key;
            return std::vector<tl::expected<void, ErrorCode>>(
                keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
        }
    }

    // Call client BatchPut and return the vector<expected> directly
    return client_->BatchPut(keys, ordered_batched_slices, config);
}

tl::expected<void, ErrorCode> RealClient::put_from_internal(
    const std::string &key, void *buffer, size_t size,
    const ReplicateConfig &config) {
    // NOTE: The buffer address must resolve to Store-managed registered
    // memory for zero-copy RDMA operations to work correctly
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    if (size == 0) {
        LOG(WARNING) << "Attempting to put empty data for key: " << key;
        return {};
    }

    // Create slices directly from the user buffer
    std::vector<mooncake::Slice> slices = split_into_slices(buffer, size);

    auto put_result = client_->Put(key, slices, config);
    if (!put_result) {
        return tl::unexpected(put_result.error());
    }

    return {};
}

int RealClient::put_from_direct(const std::string &key, void *buffer,
                                size_t size, const ReplicateConfig &config) {
    if (!client_ || config.prefer_alloc_in_same_node) {
        return static_cast<int>(ErrorCode::INVALID_PARAMS);
    }
    if (!client_->SupportsStrictDirectRead()) {
        return static_cast<int>(ErrorCode::NOT_SUPPORTED);
    }
    if (size == 0) return 0;
    const auto region = resolve_writable_buffer_region(buffer);
    if (!region || size > region->size - region->offset) {
        return static_cast<int>(ErrorCode::INVALID_PARAMS);
    }
    auto slices = split_into_slices(buffer, size);
    return to_py_ret(client_->Put(key, slices, config, true));
}

int RealClient::put_from(const std::string &key, void *buffer, size_t size,
                         const ReplicateConfig &config) {
    auto result = execute_timed_operation<tl::expected<void, ErrorCode>>(
        [&]() { return put_from_internal(key, buffer, size, config); },
        [](const auto &ret) { return ret.has_value(); },
        [&](uint64_t latency_us, const auto &) {
            client_->ObserveTransferOperation(TransferOperationKind::kWrite,
                                              "put_from", size, latency_us);
        });
    return to_py_ret(result);
}

// --- Upsert implementations ---

tl::expected<void, ErrorCode> RealClient::upsert_internal(
    const std::string &key, std::span<const char> value,
    const ReplicateConfig &config,
    std::shared_ptr<ClientBufferAllocator> client_buffer_allocator) {
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_buffer_allocator) {
        LOG(ERROR) << "Client buffer allocator is not provided";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto alloc_result = client_buffer_allocator->allocate(value.size_bytes());
    if (!alloc_result) {
        LOG(ERROR) << "Failed to allocate buffer for upsert operation, key: "
                   << key << ", value size: " << value.size();
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &buffer_handle = *alloc_result;
    auto scatter_result = gather_maybe_device_to_host(
        buffer_handle.ptr(), value.data(), value.size_bytes(), "upsert:" + key);
    if (!scatter_result) {
        return tl::unexpected(scatter_result.error());
    }

    std::vector<Slice> slices = split_into_slices(buffer_handle);

    auto result = client_->Upsert(key, slices, config);
    if (!result) {
        return tl::unexpected(result.error());
    }
    return {};
}

int RealClient::upsert(const std::string &key, std::span<const char> value,
                       const ReplicateConfig &config) {
    auto result = execute_timed_operation<tl::expected<void, ErrorCode>>(
        [&]() {
            return upsert_internal(key, value, config,
                                   client_buffer_allocator_);
        },
        [](const auto &ret) { return ret.has_value(); },
        [&](uint64_t latency_us, const auto &) {
            client_->ObserveTransferOperation(TransferOperationKind::kWrite,
                                              "upsert", value.size_bytes(),
                                              latency_us);
        });
    return to_py_ret(result);
}

tl::expected<void, ErrorCode> RealClient::upsert_dummy_helper(
    const std::string &key, std::span<const char> value,
    const ReplicateConfig &config, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *pinned = pin_dummy_context(client_id, io_lock);
    if (!pinned) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &context = *pinned;
    return upsert_internal(key, value, config, context.client_buffer_allocator);
}

tl::expected<void, ErrorCode> RealClient::upsert_from_internal(
    const std::string &key, void *buffer, size_t size,
    const ReplicateConfig &config) {
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (size == 0) {
        LOG(WARNING) << "Attempting to upsert empty data for key: " << key;
        return {};
    }

    std::vector<mooncake::Slice> slices = split_into_slices(buffer, size);

    auto result = client_->Upsert(key, slices, config);
    if (!result) {
        return tl::unexpected(result.error());
    }
    return {};
}

int RealClient::upsert_from(const std::string &key, void *buffer, size_t size,
                            const ReplicateConfig &config) {
    auto result = execute_timed_operation<tl::expected<void, ErrorCode>>(
        [&]() { return upsert_from_internal(key, buffer, size, config); },
        [](const auto &ret) { return ret.has_value(); },
        [&](uint64_t latency_us, const auto &) {
            client_->ObserveTransferOperation(TransferOperationKind::kWrite,
                                              "upsert_from", size, latency_us);
        });
    return to_py_ret(result);
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_upsert_from_internal(const std::vector<std::string> &keys,
                                       const std::vector<void *> &buffers,
                                       const std::vector<size_t> &sizes,
                                       const ReplicateConfig &config) {
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (keys.size() != buffers.size() || keys.size() != sizes.size()) {
        LOG(ERROR) << "Mismatched sizes for keys, buffers, and sizes";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    std::vector<std::vector<mooncake::Slice>> ordered_batched_slices;
    ordered_batched_slices.reserve(keys.size());

    for (size_t i = 0; i < keys.size(); ++i) {
        ordered_batched_slices.emplace_back(
            split_into_slices(buffers[i], sizes[i]));
    }

    return client_->BatchUpsert(keys, ordered_batched_slices, config);
}

std::vector<int> RealClient::batch_upsert_from(
    const std::vector<std::string> &keys, const std::vector<void *> &buffers,
    const std::vector<size_t> &sizes, const ReplicateConfig &config) {
    auto internal_results =
        execute_timed_operation<std::vector<tl::expected<void, ErrorCode>>>(
            [&]() {
                return batch_upsert_from_internal(keys, buffers, sizes, config);
            },
            [this](const auto &) { return client_ != nullptr; },
            [&](uint64_t latency_us, const auto &ret) {
                std::vector<int> py_results;
                py_results.reserve(ret.size());
                for (const auto &item : ret) {
                    py_results.push_back(to_py_ret(item));
                }
                client_->ObserveTransferOperation(
                    TransferOperationKind::kWrite, "batch_upsert_from",
                    sum_successful_sizes(py_results, sizes), latency_us);
            });
    std::vector<int> results;
    results.reserve(internal_results.size());
    for (const auto &result : internal_results) {
        results.push_back(to_py_ret(result));
    }
    return results;
}

tl::expected<void, ErrorCode> RealClient::upsert_from_dummy_helper(
    const std::string &key, uint64_t dummy_buffer, size_t size,
    const ReplicateConfig &config, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *pinned = pin_dummy_context(client_id, io_lock);
    if (!pinned) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &context = *pinned;

    bool used_cuda = false;
    void *real_buffer = nullptr;
    const MappedShm *last_hit_shm = nullptr;
    if (!map_dummy_buffer_to_real(context, dummy_buffer, size, last_hit_shm,
                                  real_buffer, nullptr, &used_cuda)) {
        LOG(ERROR) << "Dummy buffer at " << dummy_buffer << " (size " << size
                   << ") not found in any mapped shared memory for client "
                   << client_id;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    if (used_cuda && config.nof_replica_num) {
        auto result = batch_upsert_from_multi_buffers_internal(
            {key}, {{real_buffer}}, {{size}}, config, true);
        if (result.empty()) return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        return confirm_dummy_cuda_io(used_cuda, real_buffer, size,
                                     std::move(result.front()));
    }
    return confirm_dummy_cuda_io(
        used_cuda, real_buffer, size,
        upsert_from_internal(key, real_buffer, size, config));
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_upsert_from_dummy_helper(
    const std::vector<std::string> &keys,
    const std::vector<uint64_t> &dummy_buffers,
    const std::vector<size_t> &sizes, const ReplicateConfig &config,
    const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *pinned = pin_dummy_context(client_id, io_lock);
    if (!pinned) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    auto &context = *pinned;
    bool used_cuda = false;

    auto buffers = map_dummy_addrs_to_real_ptrs(context, dummy_buffers, sizes,
                                                client_id, nullptr, &used_cuda);
    if (!buffers)
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(buffers.error()));
    if (used_cuda && config.nof_replica_num) {
        std::vector<std::vector<void *>> rows;
        std::vector<std::vector<size_t>> lengths;
        for (size_t i = 0; i < sizes.size(); ++i) {
            rows.push_back({(*buffers)[i]});
            lengths.push_back({sizes[i]});
        }
        return confirm_dummy_cuda_io(used_cuda, *buffers, sizes,
                                     batch_upsert_from_multi_buffers_internal(
                                         keys, rows, lengths, config, true));
    }
    return confirm_dummy_cuda_io(
        used_cuda, *buffers, sizes,
        batch_upsert_from_internal(keys, *buffers, sizes, config));
}

tl::expected<void, ErrorCode> RealClient::upsert_parts_internal(
    const std::string &key, std::vector<std::span<const char>> values,
    const ReplicateConfig &config,
    std::shared_ptr<ClientBufferAllocator> client_buffer_allocator) {
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_buffer_allocator) {
        LOG(ERROR) << "Client buffer allocator is not provided";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    size_t total_size = 0;
    for (const auto &value : values) {
        total_size += value.size_bytes();
    }
    if (total_size == 0) {
        LOG(WARNING) << "Attempting to upsert empty data for key: " << key;
        return {};
    }

    auto alloc_result = client_buffer_allocator->allocate(total_size);
    if (!alloc_result) {
        LOG(ERROR)
            << "Failed to allocate buffer for upsert_parts operation, key: "
            << key << ", total size: " << total_size;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    auto &buffer_handle = *alloc_result;
    size_t offset = 0;
    for (const auto &value : values) {
        auto scatter_result = gather_maybe_device_to_host(
            static_cast<char *>(buffer_handle.ptr()) + offset, value.data(),
            value.size_bytes(), "upsert_parts:" + key);
        if (!scatter_result) {
            return tl::unexpected(scatter_result.error());
        }
        offset += value.size_bytes();
    }

    std::vector<Slice> slices = split_into_slices(buffer_handle);

    auto result = client_->Upsert(key, slices, config);
    if (!result) {
        LOG(ERROR) << "Upsert operation failed with error: "
                   << toString(result.error());
        return tl::unexpected(result.error());
    }
    return {};
}

int RealClient::upsert_parts(const std::string &key,
                             std::vector<std::span<const char>> values,
                             const ReplicateConfig &config) {
    auto result = execute_timed_operation<tl::expected<void, ErrorCode>>(
        [&]() {
            return upsert_parts_internal(key, values, config,
                                         client_buffer_allocator_);
        },
        [](const auto &ret) { return ret.has_value(); },
        [&](uint64_t latency_us, const auto &) {
            client_->ObserveTransferOperation(
                TransferOperationKind::kWrite, "upsert_parts",
                sum_value_sizes(values), latency_us);
        });
    return to_py_ret(result);
}

tl::expected<void, ErrorCode> RealClient::upsert_parts_dummy_helper(
    const std::string &key, std::vector<std::span<const char>> values,
    const ReplicateConfig &config, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *pinned = pin_dummy_context(client_id, io_lock);
    if (!pinned) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &context = *pinned;
    return upsert_parts_internal(key, values, config,
                                 context.client_buffer_allocator);
}

tl::expected<void, ErrorCode> RealClient::upsert_batch_internal(
    const std::vector<std::string> &keys,
    const std::vector<std::span<const char>> &values,
    const ReplicateConfig &config,
    std::shared_ptr<ClientBufferAllocator> client_buffer_allocator) {
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (keys.size() != values.size()) {
        LOG(ERROR) << "Key and value size mismatch";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (!client_buffer_allocator) {
        LOG(ERROR) << "Client buffer allocator is not provided";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::vector<BufferHandle> buffer_handles;
    std::unordered_map<std::string, std::vector<Slice>> batched_slices;
    batched_slices.reserve(keys.size());

    for (size_t i = 0; i < keys.size(); ++i) {
        auto &key = keys[i];
        auto &value = values[i];
        auto alloc_result =
            client_buffer_allocator->allocate(value.size_bytes());
        if (!alloc_result) {
            LOG(ERROR)
                << "Failed to allocate buffer for upsert_batch operation, key: "
                << key << ", value size: " << value.size();
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        auto &buffer_handle = *alloc_result;
        auto scatter_result = gather_maybe_device_to_host(
            buffer_handle.ptr(), value.data(), value.size_bytes(),
            "upsert_batch:" + key);
        if (!scatter_result) {
            return tl::unexpected(scatter_result.error());
        }
        auto slices = split_into_slices(buffer_handle);
        buffer_handles.emplace_back(std::move(*alloc_result));
        batched_slices.emplace(key, std::move(slices));
    }

    // Convert unordered_map to vector format expected by BatchUpsert
    std::vector<std::vector<mooncake::Slice>> ordered_batched_slices;
    ordered_batched_slices.reserve(keys.size());
    for (const auto &key : keys) {
        auto it = batched_slices.find(key);
        if (it != batched_slices.end()) {
            ordered_batched_slices.emplace_back(it->second);
        } else {
            LOG(ERROR) << "Missing slices for key: " << key;
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
    }

    auto results = client_->BatchUpsert(keys, ordered_batched_slices, config);

    // Check if any operations failed
    for (size_t i = 0; i < results.size(); ++i) {
        if (!results[i]) {
            return tl::unexpected(results[i].error());
        }
    }
    return {};
}

tl::expected<void, ErrorCode> RealClient::upsert_batch_dummy_helper(
    const std::vector<std::string> &keys,
    const std::vector<std::span<const char>> &values,
    const ReplicateConfig &config, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *pinned = pin_dummy_context(client_id, io_lock);
    if (!pinned) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &context = *pinned;

    return upsert_batch_internal(keys, values, config,
                                 context.client_buffer_allocator);
}

int RealClient::upsert_batch(const std::vector<std::string> &keys,
                             const std::vector<std::span<const char>> &values,
                             const ReplicateConfig &config) {
    auto result = execute_timed_operation<tl::expected<void, ErrorCode>>(
        [&]() {
            return upsert_batch_internal(keys, values, config,
                                         client_buffer_allocator_);
        },
        [](const auto &ret) { return ret.has_value(); },
        [&](uint64_t latency_us, const auto &) {
            client_->ObserveTransferOperation(
                TransferOperationKind::kWrite, "upsert_batch",
                sum_value_sizes(values), latency_us);
        });
    return to_py_ret(result);
}

// --- End Upsert implementations ---

std::vector<int64_t> RealClient::batch_get_into(
    const std::vector<std::string> &keys, const std::vector<void *> &buffers,
    const std::vector<size_t> &sizes) {
    auto internal_results =
        execute_timed_operation<std::vector<tl::expected<int64_t, ErrorCode>>>(
            [&]() { return batch_get_into_internal(keys, buffers, sizes); },
            [this](const auto &) { return client_ != nullptr; },
            [&](uint64_t latency_us, const auto &ret) {
                std::vector<int64_t> py_results;
                py_results.reserve(ret.size());
                for (const auto &item : ret) {
                    py_results.push_back(to_py_ret(item));
                }
                client_->ObserveTransferOperation(
                    TransferOperationKind::kRead, "batch_get_into",
                    sum_positive_results(py_results), latency_us);
            });
    std::vector<int64_t> results;
    results.reserve(internal_results.size());

    for (const auto &result : internal_results) {
        results.push_back(to_py_ret(result));
    }

    return results;
}

async_simple::coro::Lazy<std::vector<tl::expected<int64_t, ErrorCode>>>
RealClient::batch_get_into_dummy_helper(
    const std::vector<std::string> &keys,
    const std::vector<uint64_t> &dummy_buffers,
    const std::vector<size_t> &sizes, int32_t device_id,
    const UUID &client_id) {
    // Hold shared_lock for the entire operation to prevent SHM from being
    // unmapped while batch_get_into_internal is using the translated buffers.
    auto lock = std::make_shared<std::shared_lock<std::shared_mutex>>(
        dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *pinned = pin_dummy_context(client_id, io_lock);
    if (!pinned) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        co_return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    auto &context = *pinned;

    bool used_cuda = false;
    auto buffers_result = map_dummy_addrs_to_real_ptrs(
        context, dummy_buffers, sizes, client_id, nullptr, &used_cuda);
    if (!buffers_result) {
        co_return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(buffers_result.error()));
    }

    // Run batch_get_into_internal (which may block on offload RPC + SSD I/O)
    // on a dedicated thread pool so the coro_rpc IO thread stays free for ping.
    //
    // Pack everything the worker-thread call needs into a single heap-owned
    // state object so the lambda captures only a raw pointer (trivially
    // copyable, trivially destructible). Avoids GCC 11 coroutine + coro_io
    // double-destruction interactions when non-trivial captures end up in
    // both the OUTER coroutine frame and the post_helper chain.
    struct CallState {
        std::vector<std::string> keys;
        std::vector<size_t> sizes;
        std::vector<void *> buffers;
        std::shared_ptr<std::shared_lock<std::shared_mutex>> lock;
        int32_t device_id;
        bool stage_nof_device_reads;
    };
    auto state = std::make_unique<CallState>();
    state->keys = keys;
    state->sizes = sizes;
    state->buffers = std::move(buffers_result.value());
    state->lock = std::move(lock);
    state->device_id = device_id;
    state->stage_nof_device_reads = used_cuda;

    // Dummy-client SHM reads are coordinated via dummy_client_mutex_ and do not
    // touch this RealClient's FileStorage directly, so they remain on ylt's
    // general block pool rather than the SSD owner's offload_read_pool_.
    auto *s = state.get();
    auto try_result = co_await coro_io::post([this, s]() {
#ifdef USE_ASCEND_DIRECT
        auto context_result =
            set_context_if_needed(protocol, s->device_id, "batch_get worker");
        if (!context_result) {
            return std::vector<tl::expected<int64_t, ErrorCode>>(
                s->keys.size(), tl::unexpected(context_result.error()));
        }
#endif
        return batch_get_into_internal(s->keys, s->buffers, s->sizes,
                                       s->stage_nof_device_reads);
    });
    co_return confirm_dummy_cuda_io(used_cuda, state->buffers, sizes,
                                    std::move(try_result.value()));
}

template <typename ResultT, typename Fn>
std::vector<tl::expected<ResultT, ErrorCode>>
RealClient::WithMappedDummyMultiBuffers(
    const UUID &client_id, int32_t device_id,
    const std::vector<std::string> &keys,
    const std::vector<std::vector<uint64_t>> &dummy_all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes, Fn &&fn) {
#ifdef USE_ASCEND_DIRECT
    if (!ContextManager::getInstance().setCurrentContextByPhysicalId(
            device_id)) {
        LOG(ERROR) << "Failed to set context for physical device " << device_id;
        return std::vector<tl::expected<ResultT, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
#else
    (void)device_id;
#endif
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<ResultT, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    std::shared_lock<std::shared_mutex> io_lock;
    auto *pinned = pin_dummy_context(client_id, io_lock);
    if (!pinned) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return std::vector<tl::expected<ResultT, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    bool used_cuda = false;
    auto real_buffers_result = map_dummy_nested_addrs_to_real_ptrs(
        *pinned, dummy_all_buffers, all_sizes, keys, client_id, &used_cuda);
    if (!real_buffers_result) {
        return std::vector<tl::expected<ResultT, ErrorCode>>(
            keys.size(), tl::unexpected(real_buffers_result.error()));
    }

    return confirm_dummy_cuda_io(
        used_cuda, *real_buffers_result, all_sizes,
        std::forward<Fn>(fn)(real_buffers_result.value(), used_cuda));
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_put_from_multi_buffers_dummy_helper(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<uint64_t>> &dummy_all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const ReplicateConfig &config, int32_t device_id, const UUID &client_id) {
    return WithMappedDummyMultiBuffers<void>(
        client_id, device_id, keys, dummy_all_buffers, all_sizes,
        [&](const std::vector<std::vector<void *>> &real_buffers,
            bool has_cuda) {
            // Imported CUDA addresses cannot be used for SPDK NVMe I/O.
            const bool stage_nof = config.nof_replica_num && has_cuda;
            return batch_put_from_multi_buffers_internal(
                keys, real_buffers, all_sizes, config, stage_nof);
        });
}

std::vector<tl::expected<void, ErrorCode>> RealClient::batch_put_dummy_helper(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<uint64_t>> &dummy_all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const std::vector<PieceTarget> &targets, const ReplicateConfig &config,
    int32_t device_id, const UUID &client_id) {
    if (keys.size() != dummy_all_buffers.size() ||
        keys.size() != all_sizes.size() || keys.size() != targets.size()) {
        return std::vector<tl::expected<void, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (keys.empty()) {
        return {};
    }
    return WithMappedDummyMultiBuffers<void>(
        client_id, device_id, keys, dummy_all_buffers, all_sizes,
        [&](const std::vector<std::vector<void *>> &real_buffers, bool) {
            std::vector<Client::PutItem> put_items;
            put_items.reserve(keys.size());
            for (size_t i = 0; i < keys.size(); ++i) {
                SliceBuffer buffer;
                buffer.slices.reserve(real_buffers[i].size());
                for (size_t j = 0; j < real_buffers[i].size(); ++j) {
                    buffer.slices.push_back(
                        Slice{real_buffers[i][j], all_sizes[i][j]});
                }
                put_items.push_back(Client::PutItem{
                    .key = keys[i],
                    .buffer = std::move(buffer),
                    .target = targets[i],
                });
            }
            return client_->BatchPut(put_items, config);
        });
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_put_from_cuda_ipc_dummy_helper(
    const std::vector<CudaIpcWriteRequest> &requests,
    const ReplicateConfig &config, const UUID &client_id) {
    return batch_write_from_cuda_ipc_dummy_helper(requests, config, client_id,
                                                  false);
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_upsert_from_cuda_ipc_dummy_helper(
    const std::vector<CudaIpcWriteRequest> &requests,
    const ReplicateConfig &config, const UUID &client_id) {
    return batch_write_from_cuda_ipc_dummy_helper(requests, config, client_id,
                                                  true);
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_write_from_cuda_ipc_dummy_helper(
    const std::vector<CudaIpcWriteRequest> &requests,
    const ReplicateConfig &config, const UUID &client_id, bool is_upsert) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *pinned = pin_dummy_context(client_id, io_lock);
    if (!pinned) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return std::vector<tl::expected<void, ErrorCode>>(
            requests.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    const ShmContext &context = *pinned;
    const bool has_metadata =
        !requests.empty() && requests[0].metadata.size != 0;
    for (const auto &request : requests) {
        if ((request.metadata.size != 0) != has_metadata) {
            LOG(ERROR) << "Mixed cuda ipc metadata batches are not supported";
            return std::vector<tl::expected<void, ErrorCode>>(
                requests.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
        }
    }

    std::vector<device::CudaIpcBufferMapping> payload_mappings;
    std::vector<std::string> keys;
    std::vector<std::vector<void *>> all_buffers;
    std::vector<std::vector<size_t>> all_sizes;
    payload_mappings.reserve(requests.size());
    keys.reserve(requests.size());
    all_buffers.reserve(requests.size());
    all_sizes.reserve(requests.size());

    const MappedShm *last_hit_shm = nullptr;
    for (const auto &request : requests) {
        auto mapping = device::CudaIpcBufferMapping::Open(request.payload);
        if (!mapping) {
            return std::vector<tl::expected<void, ErrorCode>>(
                requests.size(), tl::unexpected(mapping.error()));
        }
        payload_mappings.push_back(std::move(*mapping));
        void *payload_ptr = payload_mappings.back().ptr();
        keys.push_back(request.key);
        if (has_metadata) {
            void *metadata_ptr = nullptr;
            if (!map_dummy_buffer_to_real(
                    context, request.metadata.ptr,
                    static_cast<size_t>(request.metadata.size), last_hit_shm,
                    metadata_ptr)) {
                LOG(ERROR) << "Dummy metadata buffer at "
                           << request.metadata.ptr << " (size "
                           << request.metadata.size
                           << ") not found in any mapped shared memory, "
                           << "client_id=" << client_id;
                return std::vector<tl::expected<void, ErrorCode>>(
                    requests.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
            }
            all_buffers.push_back({metadata_ptr, payload_ptr});
            all_sizes.push_back({static_cast<size_t>(request.metadata.size),
                                 static_cast<size_t>(request.payload.size)});
        } else {
            all_buffers.push_back({payload_ptr});
            all_sizes.push_back({static_cast<size_t>(request.payload.size)});
        }
    }

    if (is_upsert) {
        return batch_upsert_from_multi_buffers_internal(
            keys, all_buffers, all_sizes, config, true);
    }
    return batch_put_from_multi_buffers_internal(keys, all_buffers, all_sizes,
                                                 config, true);
}

std::vector<tl::expected<int64_t, ErrorCode>>
RealClient::batch_get_into_cuda_ipc_dummy_helper(
    const std::vector<CudaIpcReadRequest> &requests, const UUID &client_id) {
    {
        std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
        if (shm_contexts_.find(client_id) == shm_contexts_.end()) {
            LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
            return std::vector<tl::expected<int64_t, ErrorCode>>(
                requests.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
        }
    }

    std::vector<tl::expected<int64_t, ErrorCode>> results(
        requests.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));

    for (size_t i = 0; i < requests.size(); ++i) {
        const auto &request = requests[i];
        if (request.size == 0) {
            results[i] = 0;
            continue;
        }
        auto mapping = device::CudaIpcBufferMapping::Open(request.destination);
        if (!mapping) {
            results[i] = tl::unexpected(mapping.error());
            continue;
        }
        results[i] = get_into_range_internal(
            request.key, mapping->ptr(), 0,
            static_cast<size_t>(request.source_offset),
            static_cast<size_t>(request.size), false, false);
    }
    return results;
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_upsert_from_multi_buffers_dummy_helper(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<uint64_t>> &dummy_all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const ReplicateConfig &config, int32_t device_id, const UUID &client_id) {
    return WithMappedDummyMultiBuffers<void>(
        client_id, device_id, keys, dummy_all_buffers, all_sizes,
        [&](const std::vector<std::vector<void *>> &real_buffers,
            bool used_cuda) {
            return batch_upsert_from_multi_buffers_internal(
                keys, real_buffers, all_sizes, config,
                used_cuda && config.nof_replica_num);
        });
}

std::vector<tl::expected<int64_t, ErrorCode>>
RealClient::batch_get_into_multi_buffers_dummy_helper(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<uint64_t>> &dummy_all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    bool prefer_alloc_in_same_node, int32_t device_id, const UUID &client_id) {
    return WithMappedDummyMultiBuffers<int64_t>(
        client_id, device_id, keys, dummy_all_buffers, all_sizes,
        [&](const std::vector<std::vector<void *>> &real_buffers,
            bool used_cuda) {
            return batch_get_into_multi_buffers_internal(
                keys, real_buffers, all_sizes, prefer_alloc_in_same_node,
                used_cuda);
        });
}

tl::expected<int64_t, ErrorCode> RealClient::get_into_range_shm_helper(
    const std::string &key, uint64_t dummy_buffer, size_t dst_offset,
    size_t src_offset, size_t size, bool size_is_buffer_capacity,
    bool verify_checksum, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *pinned = pin_dummy_context(client_id, io_lock);
    if (!pinned) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto &context = *pinned;

    bool used_cuda = false;
    void *real_buffer = nullptr;
    if (!map_dummy_buffer_range_to_real(context, dummy_buffer, dst_offset, size,
                                        real_buffer, &used_cuda)) {
        LOG(ERROR) << "Dummy buffer at " << dummy_buffer
                   << " (dst_offset=" << dst_offset << ", size=" << size
                   << ") not found in any mapped shared memory for client "
                   << client_id;
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }

    return confirm_dummy_cuda_io(
        used_cuda, real_buffer, size,
        get_into_range_internal(key, real_buffer, 0, src_offset, size,
                                size_is_buffer_capacity, verify_checksum));
}

std::vector<std::vector<std::vector<tl::expected<int64_t, ErrorCode>>>>
RealClient::get_into_ranges_shm_helper(
    const std::vector<uint64_t> &dummy_buffers,
    const std::vector<std::vector<std::string>> &all_keys,
    const std::vector<std::vector<std::vector<size_t>>> &all_dst_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_src_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_sizes,
    const std::map<std::string, CachedQueryResultResponse>
        &cached_query_results,
    int32_t device_id, const UUID &client_id) {
    return get_into_ranges_shm_helper_impl(
        dummy_buffers, std::vector<size_t>(dummy_buffers.size()), nullptr,
        all_keys, all_dst_offsets, all_src_offsets, all_sizes,
        cached_query_results, device_id, client_id);
}

std::vector<std::vector<std::vector<tl::expected<int64_t, ErrorCode>>>>
RealClient::get_into_ranges_staged_shm_helper(
    const std::vector<uint64_t> &dummy_buffers,
    const std::vector<size_t> &dummy_buffer_sizes,
    const std::vector<std::vector<std::string>> &all_keys,
    const std::vector<std::vector<std::vector<size_t>>> &all_dst_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_src_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_sizes,
    const std::map<std::string, CachedQueryResultResponse>
        &cached_query_results,
    int32_t device_id, const UUID &client_id) {
    return get_into_ranges_shm_helper_impl(
        dummy_buffers, dummy_buffer_sizes, &dummy_buffer_sizes, all_keys,
        all_dst_offsets, all_src_offsets, all_sizes, cached_query_results,
        device_id, client_id);
}

std::vector<std::vector<std::vector<tl::expected<int64_t, ErrorCode>>>>
RealClient::get_into_ranges_shm_helper_impl(
    const std::vector<uint64_t> &dummy_buffers,
    const std::vector<size_t> &dummy_buffer_sizes,
    const std::vector<size_t> *buffer_capacities,
    const std::vector<std::vector<std::string>> &all_keys,
    const std::vector<std::vector<std::vector<size_t>>> &all_dst_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_src_offsets,
    const std::vector<std::vector<std::vector<size_t>>> &all_sizes,
    const std::map<std::string, CachedQueryResultResponse>
        &cached_query_results,
    int32_t device_id, const UUID &client_id) {
#ifdef USE_ASCEND_DIRECT
    if (!ContextManager::getInstance().setCurrentContextByPhysicalId(
            device_id)) {
        LOG(ERROR) << "Failed to set context for physical device " << device_id;
        return std::vector<
            std::vector<std::vector<tl::expected<int64_t, ErrorCode>>>>(
            dummy_buffers.size(),
            std::vector<std::vector<tl::expected<int64_t, ErrorCode>>>(
                1, std::vector<tl::expected<int64_t, ErrorCode>>(
                       1, tl::unexpected(ErrorCode::INVALID_PARAMS))));
    }
#endif

    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *pinned = pin_dummy_context(client_id, io_lock);
    if (!pinned) {
        LOG(ERROR) << "client_id=" << client_id << ", error=shm_not_mapped";
        return build_ranged_read_internal_error_results(
            dummy_buffers.size(), all_keys, all_dst_offsets,
            ErrorCode::INVALID_PARAMS);
    }

    bool used_cuda = false;
    std::vector<size_t> mapped_capacities;
    auto real_buffers_result = map_dummy_addrs_to_real_ptrs(
        *pinned, dummy_buffers, dummy_buffer_sizes, client_id,
        buffer_capacities == nullptr ? &mapped_capacities : nullptr,
        &used_cuda);
    if (!real_buffers_result) {
        return build_ranged_read_internal_error_results(
            dummy_buffers.size(), all_keys, all_dst_offsets,
            real_buffers_result.error());
    }

    auto query_result_cache =
        build_query_result_cache_from_cached_results(cached_query_results);
    const std::vector<size_t> *capacities = &mapped_capacities;
    if (buffer_capacities != nullptr) {
        capacities = buffer_capacities;
    }
    return confirm_dummy_cuda_io(
        used_cuda, *real_buffers_result, *capacities,
        get_into_ranges_internal(
            *real_buffers_result, all_keys, all_dst_offsets, all_src_offsets,
            all_sizes, capacities,
            query_result_cache.empty() ? nullptr : &query_result_cache));
}

std::vector<tl::expected<int64_t, ErrorCode>>
RealClient::batch_get_into_internal(const std::vector<std::string> &keys,
                                    const std::vector<void *> &buffers,
                                    const std::vector<size_t> &sizes,
                                    bool stage_nof_device_reads) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (keys.size() != buffers.size() || keys.size() != sizes.size()) {
        LOG(ERROR) << "Input vector sizes mismatch: keys=" << keys.size()
                   << ", buffers=" << buffers.size()
                   << ", sizes=" << sizes.size();
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    if (keys.empty()) {
        return {};
    }

    const auto query_results = client_->BatchQuery(keys);
    return batch_get_into_internal(keys, buffers, sizes, query_results,
                                   LocalDiskOffloadReader{},
                                   stage_nof_device_reads);
}

std::vector<tl::expected<int64_t, ErrorCode>>
RealClient::batch_get_into_internal(
    const std::vector<std::string> &keys, const std::vector<void *> &buffers,
    const std::vector<size_t> &sizes,
    const std::vector<tl::expected<QueryResult, ErrorCode>> &query_results,
    const LocalDiskOffloadReader &local_disk_reader,
    bool stage_nof_device_reads) {
    [[maybe_unused]] auto start_time = std::chrono::steady_clock::now();
    // Validate preconditions
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    if (keys.size() != buffers.size() || keys.size() != sizes.size() ||
        keys.size() != query_results.size()) {
        LOG(ERROR) << "Input vector sizes mismatch: keys=" << keys.size()
                   << ", buffers=" << buffers.size()
                   << ", sizes=" << sizes.size()
                   << ", query_results=" << query_results.size();
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    const size_t num_keys = keys.size();
    std::vector<tl::expected<int64_t, ErrorCode>> results(num_keys);

    if (num_keys == 0) {
        return results;
    }

    // Process each key individually and prepare for batch transfer
    struct ValidKeyInfo {
        std::string key;
        size_t original_index;
        QueryResult query_result;
        std::vector<Slice> slices;
        uint64_t total_size;
    };
    struct ValidLocalDiskKeyInfo {
        std::string key;
        size_t original_index;
        QueryResult query_result;
        Replica::Descriptor replica;
        std::vector<Slice> slices;
        uint64_t total_size;
    };
    struct DiskKeyInfo {
        std::string key;
        size_t original_index;
        QueryResult query_result;
        Replica::Descriptor replica;
        void *dst_buffer;
        uint64_t total_size;
    };

    std::vector<ValidKeyInfo> valid_operations;
    std::unordered_map<std::string, ValidLocalDiskKeyInfo>
        valid_local_disk_operations;
    // Fan-out jobs for duplicate LOCAL_DISK keys, built during the scan
    // below; the copies run after the SSD reads, from the first
    // occurrence's verified buffer.
    std::vector<DuplicateFanOutJob> local_disk_dup_jobs;
    std::vector<DiskKeyInfo> disk_operations;
    valid_operations.reserve(num_keys);

    auto local_endpoints = client_->GetLocalEndpoints();
    for (size_t i = 0; i < num_keys; ++i) {
        const auto &key = keys[i];

        // Handle query failures
        if (!query_results[i]) {
            const auto error = query_results[i].error();
            results[i] = tl::unexpected(error);
            if (error != ErrorCode::OBJECT_NOT_FOUND &&
                error != ErrorCode::REPLICA_IS_NOT_READY) {
                LOG(ERROR) << "Query failed for key '" << key
                           << "': " << toString(error);
            }
            continue;
        }

        // Validate replica list
        const auto &query_result_values = query_results[i].value();
        if (query_result_values.replicas.empty()) {
            LOG(ERROR) << "Empty replica list for key: " << key;
            results[i] = tl::unexpected(ErrorCode::INVALID_REPLICA);
            continue;
        }

        // Select best replica: prefer local MEMORY, any MEMORY, local NOF,
        // any NOF, LOCAL_DISK, DFS, then DISK.
        const auto *best_replica =
            SelectBestReplica(query_result_values.replicas, local_endpoints);
        if (!best_replica) {
            LOG(ERROR) << "No usable replica for key: " << key;
            results[i] = tl::unexpected(ErrorCode::INVALID_REPLICA);
            continue;
        }

        // Calculate required buffer size
        const auto replica = *best_replica;
        uint64_t total_size = calculate_total_size(replica);

        // Validate buffer capacity
        if (sizes[i] < total_size) {
            LOG(ERROR) << "Buffer too small for key '" << key
                       << "': required=" << total_size
                       << ", available=" << sizes[i];
            results[i] = tl::unexpected(ErrorCode::INVALID_PARAMS);
            continue;
        }

        if (stage_nof_device_reads && replica.is_nof_replica() &&
            device::GetAcceleratorRegistry()
                .RuntimeAccelerators()
                .FindDeviceForPointer(buffers[i])) {
            // The single-buffer reader stages NoF into DMA-capable host
            // memory and copies just the object bytes into this GPU slice.
            results[i] = execute_ranged_read(
                key, buffers[i], 0, 0, total_size,
                {query_result_values, replica, total_size}, true, true);
            continue;
        }
        if (replica.is_local_disk_replica()) {
            if (valid_local_disk_operations.count(key)) {
                // Duplicate key: the first occurrence stays the transfer
                // primary; its verified bytes are fanned out to this
                // duplicate's buffer after the SSD reads below.
                const auto &primary = valid_local_disk_operations.at(key);
                local_disk_dup_jobs.push_back(DuplicateFanOutJob{
                    .dup_result_index = i,
                    .primary_result_index = primary.original_index,
                    .key = key,
                    .dup_bytes = total_size,
                    .primary_bytes = primary.total_size,
                    .copy = [dst = buffers[i],
                             src = buffers[primary.original_index],
                             size = total_size, key]() {
                        return CopyMaybeDevice(
                            dst, src, size,
                            "duplicate SSD fan-out, key: " + key);
                    }});
                results[i] = static_cast<int64_t>(total_size);
                continue;
            }
            std::vector<Slice> key_slices;
            allocateSlices(key_slices, replica, buffers[i]);
            valid_local_disk_operations.emplace(
                key, ValidLocalDiskKeyInfo{
                         .key = key,
                         .original_index = i,
                         .query_result = std::move(query_result_values),
                         .replica = replica,
                         .slices = std::move(key_slices),
                         .total_size = total_size});
            results[i] = static_cast<int64_t>(total_size);
            continue;
        }
        if (replica.is_disk_replica() ||
            (replica.is_dfs_replica() &&
             !can_use_direct_dfs_read(replica, {buffers[i]}))) {
            // DISK replicas, and DFS replicas that cannot be read directly
            // into the destination, use a contiguous temp buffer, then scatter.
            disk_operations.emplace_back(
                DiskKeyInfo{.key = key,
                            .original_index = i,
                            .query_result = std::move(query_result_values),
                            .replica = replica,
                            .dst_buffer = buffers[i],
                            .total_size = total_size});
            results[i] = static_cast<int64_t>(total_size);
            continue;
        }
        // MEMORY / NOF: RDMA directly to user buffer. DFS into host memory:
        // the fs adapter reads directly to user buffer.
        std::vector<Slice> key_slices;
        allocateSlices(key_slices, replica, buffers[i]);
        valid_operations.push_back(
            {.key = key,
             .original_index = i,
             .query_result = FilterQueryResult(query_result_values, replica),
             .slices = std::move(key_slices),
             .total_size = total_size});

        // Set success result (actual bytes transferred)
        results[i] = static_cast<int64_t>(total_size);
    }

    // Early return if no valid operations
    if (valid_operations.empty() && valid_local_disk_operations.empty() &&
        disk_operations.empty()) {
        return results;
    }

    // Prepare batch transfer data structures
    std::vector<std::string> batch_keys;
    std::vector<QueryResult> batch_query_results;
    std::unordered_map<std::string, std::vector<Slice>> batch_slices;

    batch_keys.reserve(valid_operations.size());
    batch_query_results.reserve(valid_operations.size());

    // The slice map is keyed by string, so duplicate keys would collapse onto
    // one destination. Transfer each unique key once (first occurrence as
    // primary) and fan the verified bytes out to duplicate buffers locally.
    const auto dedup = PlanDuplicateKeys(valid_operations);
    for (const size_t op_idx : dedup.primaries) {
        const auto &op = valid_operations[op_idx];
        batch_keys.push_back(op.key);
        batch_query_results.push_back(op.query_result);
        batch_slices[op.key] = op.slices;
    }
    if (!valid_operations.empty()) {
        // Execute batch transfer
        const auto batch_get_results =
            client_->BatchGet(batch_keys, batch_query_results, batch_slices);

        // Process transfer results
        for (size_t j = 0; j < batch_get_results.size(); ++j) {
            const auto &op = valid_operations[dedup.primaries[j]];

            if (!batch_get_results[j]) {
                const auto error = batch_get_results[j].error();
                LOG(ERROR) << "BatchGet failed for key '" << op.key
                           << "': " << toString(error);
                results[op.original_index] = tl::unexpected(error);
            }
        }

        std::vector<DuplicateFanOutJob> dup_jobs;
        for (const auto &[dup_idx, primary_idx] : dedup.duplicates) {
            const auto &dup_op = valid_operations[dup_idx];
            const auto &primary_op = valid_operations[primary_idx];
            dup_jobs.push_back(DuplicateFanOutJob{
                .dup_result_index = dup_op.original_index,
                .primary_result_index = primary_op.original_index,
                .key = dup_op.key,
                .dup_bytes = dup_op.total_size,
                .primary_bytes = primary_op.total_size,
                .copy = [dst = dup_op.slices, src = primary_op.slices,
                         size = dup_op.total_size, key = dup_op.key]() {
                    return CopySlicesMaybeDevice(
                        dst, src, size, "duplicate fan-out, key: " + key);
                }});
        }
        FanOutDuplicates(dup_jobs, results);
    }

    // ---- File-backed replicas: BatchGet into temp buffers, then scatter ----
    if (!disk_operations.empty()) {
        std::vector<std::string> disk_batch_keys;
        std::vector<QueryResult> disk_batch_qrs;
        std::unordered_map<std::string, std::vector<Slice>> disk_batch_slices;
        std::vector<size_t> disk_batch_indices;
        std::unordered_map<std::string, std::unique_ptr<BufferHandle>>
            disk_temp_handles;
        // Duplicate keys share the first occurrence's temp buffer; the
        // verified bytes are scattered into every duplicate destination
        // after the batch read.
        const auto disk_dedup = PlanDuplicateKeys(disk_operations);

        for (const size_t di : disk_dedup.primaries) {
            auto &op = disk_operations[di];
            const auto &replica = op.replica;
            const char *replica_type =
                replica.is_dfs_replica() ? "DFS" : "DISK";
            auto alloc_result =
                client_buffer_allocator_->allocate(op.total_size);
            if (!alloc_result) {
                LOG(ERROR) << "Failed to allocate temp buffer for "
                           << replica_type << " read, key: " << op.key
                           << ", size: " << op.total_size;
                results[op.original_index] =
                    tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
                continue;
            }
            auto handle =
                std::make_unique<BufferHandle>(std::move(*alloc_result));
            std::vector<Slice> disk_slices;
            allocateSlices(disk_slices, replica, handle->ptr());
            disk_batch_keys.push_back(op.key);
            disk_batch_qrs.push_back(
                FilterQueryResult(op.query_result, replica));
            disk_batch_slices[op.key] = std::move(disk_slices);
            disk_batch_indices.push_back(di);
            disk_temp_handles.emplace(op.key, std::move(handle));
        }

        if (!disk_batch_keys.empty()) {
            auto disk_results = client_->BatchGet(
                disk_batch_keys, disk_batch_qrs, disk_batch_slices);

            for (size_t di = 0; di < disk_batch_indices.size(); ++di) {
                const auto &key = disk_batch_keys[di];
                auto &op = disk_operations[disk_batch_indices[di]];
                auto handle_it = disk_temp_handles.find(key);
                const char *replica_type =
                    op.replica.is_dfs_replica() ? "DFS" : "DISK";
                if (!disk_results[di]) {
                    LOG(ERROR)
                        << replica_type << " BatchGet failed for key '" << key
                        << "': " << toString(disk_results[di].error());
                    results[op.original_index] =
                        tl::unexpected(disk_results[di].error());
                    continue;
                }
                if (auto r = scatter_host_to_maybe_device(
                        op.dst_buffer,
                        static_cast<char *>(handle_it->second->ptr()),
                        op.total_size,
                        std::string(replica_type) + " read, key: " + key);
                    !r) {
                    results[op.original_index] = tl::make_unexpected(r.error());
                }
            }
        }

        std::vector<DuplicateFanOutJob> dup_jobs;
        for (const auto &[dup_di, primary_di] : disk_dedup.duplicates) {
            const auto &dup_op = disk_operations[dup_di];
            const auto &primary_op = disk_operations[primary_di];
            dup_jobs.push_back(DuplicateFanOutJob{
                .dup_result_index = dup_op.original_index,
                .primary_result_index = primary_op.original_index,
                .key = dup_op.key,
                .dup_bytes = dup_op.total_size,
                .primary_bytes = primary_op.total_size,
                .copy = [&disk_temp_handles, dst = dup_op.dst_buffer,
                         size = dup_op.total_size, key = dup_op.key,
                         is_dfs = dup_op.replica.is_dfs_replica()]()
                    -> tl::expected<void, ErrorCode> {
                    auto handle_it = disk_temp_handles.find(key);
                    if (handle_it == disk_temp_handles.end()) {
                        return tl::make_unexpected(
                            ErrorCode::NO_AVAILABLE_HANDLE);
                    }
                    return CopyMaybeDevice(
                        dst, handle_it->second->ptr(), size,
                        std::string(is_dfs ? "DFS" : "DISK") +
                            " duplicate read, key: " + key);
                }});
        }
        FanOutDuplicates(dup_jobs, results);
    }

    // Prepare batch transfer data structures
    std::unordered_map<std::string,
                       std::unordered_map<std::string, std::vector<Slice>>>
        offload_objects;

    for (const auto &op_it : valid_local_disk_operations) {
        const auto &replica = op_it.second.replica;
        auto [store_segment_it, _] = offload_objects.try_emplace(
            replica.get_local_disk_descriptor().transport_endpoint);
        store_segment_it->second.emplace(op_it.first, op_it.second.slices);
    }

    [[maybe_unused]] size_t offload_object_count = 0;
    [[maybe_unused]] auto start_read_store_time =
        std::chrono::steady_clock::now();
    const auto lease_expired =
        [&valid_local_disk_operations](const std::string &key) {
            return IsLocalDiskMasterLeaseExpired(
                valid_local_disk_operations.at(key).query_result, key);
        };
    for (auto &offload_objects_it : offload_objects) {
        offload_object_count += offload_objects_it.second.size();
        const auto read = read_local_disk_objects(
            offload_objects_it.first, offload_objects_it.second, lease_expired,
            local_disk_reader ? &local_disk_reader : nullptr);
        if (!read.failed_keys.empty()) {
            LOG(ERROR) << "Batch get store object from "
                       << offload_objects_it.first << " failed for "
                       << read.failed_keys.size() << " of "
                       << offload_objects_it.second.size() << " keys ("
                       << FormatOffloadReadErrorCounts(read.failed_keys) << ")";
        }
        for (const auto &offload_object_it : offload_objects_it.second) {
            const auto &op =
                valid_local_disk_operations.at(offload_object_it.first);
            if (auto failed = read.failed_keys.find(offload_object_it.first);
                failed != read.failed_keys.end()) {
                results[op.original_index] =
                    tl::make_unexpected(failed->second);
                continue;
            }
            auto checksum_result = client_->VerifyObjectChecksum(
                offload_object_it.first, offload_object_it.second,
                op.total_size, op.query_result.object_checksum);
            if (!checksum_result) {
                results[op.original_index] =
                    tl::make_unexpected(checksum_result.error());
                continue;
            }
            if (!read.lease_checked &&
                IsLocalDiskMasterLeaseExpired(op.query_result,
                                              offload_object_it.first)) {
                results[op.original_index] =
                    tl::make_unexpected(ErrorCode::LEASE_EXPIRED);
            }
        }
    }

    // Fan verified LOCAL_DISK primary bytes out to duplicate destinations.
    FanOutDuplicates(local_disk_dup_jobs, results);

    auto end_time = std::chrono::steady_clock::now();
    [[maybe_unused]] auto elapsed_time =
        std::chrono::duration_cast<std::chrono::microseconds>(end_time -
                                                              start_time)
            .count();
    [[maybe_unused]] auto read_store_time =
        std::chrono::duration_cast<std::chrono::microseconds>(
            end_time - start_read_store_time)
            .count();
    // LOG(INFO) << "Time taken for batch_get_into: " << elapsed_time
    //           << "us, read store: " << read_store_time
    //           << "us, with memory key count: " << valid_operations.size()
    //           << ", offload key count: " << offload_object_count;

    return results;
}

std::vector<tl::expected<bool, ErrorCode>> RealClient::batchIsExist_internal(
    const std::vector<std::string> &keys) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<bool, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    if (keys.empty()) {
        LOG(WARNING) << "Empty keys vector provided to batchIsExist_internal";
        return std::vector<tl::expected<bool, ErrorCode>>();
    }

    // Call client BatchIsExist and return the vector<expected> directly
    return client_->BatchIsExist(keys);
}

tl::expected<bool, ErrorCode> RealClient::probeKey_internal(
    const std::string &key) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return client_->ProbeKey(key);
}

std::vector<tl::expected<bool, ErrorCode>> RealClient::batchProbeKey_internal(
    const std::vector<std::string> &keys, const GrantLeasePolicy &policy) {
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<bool, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    if (keys.empty()) {
        LOG(WARNING) << "Empty keys vector provided to batchProbeKey_internal";
        return std::vector<tl::expected<bool, ErrorCode>>();
    }

    // Call client BatchProbeKey and return the vector<expected> directly
    return client_->BatchProbeKey(keys, policy);
}

int RealClient::put_from_with_metadata(const std::string &key, void *buffer,
                                       void *metadata_buffer, size_t size,
                                       size_t metadata_size,
                                       const ReplicateConfig &config) {
    const auto start_time = std::chrono::steady_clock::now();
    // NOTE: The buffer address must resolve to Store-managed registered
    // memory for zero-copy RDMA operations to work correctly
    if (config.prefer_alloc_in_same_node) {
        LOG(ERROR) << "prefer_alloc_in_same_node is not supported.";
        return -1;
    }
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return -1;
    }

    if (size == 0 && metadata_size == 0) {
        LOG(WARNING) << "Attempting to put empty data for key: " << key;
        return 0;
    }

    // Create slices directly from the user buffer
    std::vector<mooncake::Slice> slices =
        split_into_slices(metadata_buffer, metadata_size);
    auto data_slices = split_into_slices(buffer, size);
    slices.insert(slices.end(), data_slices.begin(), data_slices.end());
    auto put_result = client_->Put(key, slices, config);
    if (!put_result) {
        LOG(ERROR) << "Put operation failed with error: "
                   << toString(put_result.error());
        return -toInt(put_result.error());
    }

    client_->ObserveTransferOperation(
        TransferOperationKind::kWrite, "put_from_with_metadata",
        size + metadata_size, elapsed_us_since(start_time));
    return 0;
}

std::vector<int> RealClient::batch_put_from_multi_buffers(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &sizes,
    const ReplicateConfig &config) {
    return batch_put_from_multi_buffers(keys, all_buffers, sizes, config,
                                        false);
}

std::vector<int> RealClient::batch_put_from_multi_buffers(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &sizes,
    const ReplicateConfig &config, bool stage_nonlocal) {
    auto internal_results =
        execute_timed_operation<std::vector<tl::expected<void, ErrorCode>>>(
            [&]() {
                return batch_put_from_multi_buffers_internal(
                    keys, all_buffers, sizes, config, stage_nonlocal);
            },
            [this](const auto &) { return client_ != nullptr; },
            [&](uint64_t latency_us, const auto &ret) {
                std::vector<int> py_results;
                py_results.reserve(ret.size());
                for (const auto &item : ret) {
                    py_results.push_back(to_py_ret(item));
                }
                client_->ObserveTransferOperation(
                    TransferOperationKind::kWrite,
                    "batch_put_from_multi_buffers",
                    sum_successful_nested_sizes(py_results, sizes), latency_us);
            });
    return ToPyResults(internal_results);
}

std::vector<int> RealClient::batch_put(std::span<const Client::PutItem> items,
                                       const ReplicateConfig &config) {
    if (items.empty()) {
        return {};
    }
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<int>(
            items.size(), static_cast<int>(toInt(ErrorCode::INVALID_PARAMS)));
    }
    auto internal_results =
        execute_timed_operation<std::vector<tl::expected<void, ErrorCode>>>(
            [&]() { return client_->BatchPut(items, config); },
            [this](const auto &) { return client_ != nullptr; },
            [&](uint64_t latency_us, const auto &ret) {
                client_->ObserveTransferOperation(
                    TransferOperationKind::kWrite, "batch_put",
                    sum_successful_item_sizes(ret, items), latency_us);
            });
    return ToPyResults(internal_results);
}

namespace {

std::vector<int> InvalidDummySessions(size_t count) {
    return std::vector<int>(count, toInt(ErrorCode::INVALID_PARAMS));
}

}  // namespace

bool RealClient::claim_session_put_owner(SessionState &sessions,
                                         const std::string &key) {
    std::lock_guard<std::mutex> lock(session_put_owners_mutex_);
    return session_put_owners_.emplace(key, &sessions).second;
}

void RealClient::release_session_put_owner(SessionState &sessions,
                                           const std::string &key) {
    std::lock_guard<std::mutex> lock(session_put_owners_mutex_);
    auto it = session_put_owners_.find(key);
    if (it != session_put_owners_.end() && it->second == &sessions) {
        session_put_owners_.erase(it);
    }
}

RealClient::ShmContext *RealClient::pin_dummy_context(
    const UUID &client_id, std::shared_lock<std::shared_mutex> &io_lock) {
    auto it = shm_contexts_.find(client_id);
    if (it == shm_contexts_.end() || it->second.sessions_closing ||
        closed_.load())
        return nullptr;
    auto &context = it->second;
    io_lock = std::shared_lock(context.io_mutex);
    if (context.sessions_closing || closed_.load()) return nullptr;
    return &context;
}

RealClient::ShmContext *RealClient::start_dummy_context(
    const UUID &client_id, std::shared_lock<std::shared_mutex> &lock,
    std::shared_lock<std::shared_mutex> &io_lock) {
    if (!shm_contexts_.contains(client_id)) {
        lock.unlock();
        {
            std::unique_lock write_lock(dummy_client_mutex_);
            std::lock_guard heartbeat_lock(dummy_heartbeat_mutex_);
            auto it = dummy_heartbeats_.find(client_id);
            if (!closed_.load() && it != dummy_heartbeats_.end() &&
                std::exchange(it->second.allow_empty_context, false)) {
                shm_contexts_.try_emplace(client_id);
            }
        }
        lock.lock();
    }
    return pin_dummy_context(client_id, io_lock);
}

std::vector<int> RealClient::batch_get_session_start_dummy_helper(
    const std::vector<std::string> &keys, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *context = start_dummy_context(client_id, lock, io_lock);
    if (!context) return InvalidDummySessions(keys.size());
    return batch_get_session_start_impl(*context->sessions, keys);
}

int RealClient::batch_get_session_end_dummy_helper(
    const std::vector<std::string> &keys, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *context = pin_dummy_context(client_id, io_lock);
    if (!context) return toInt(ErrorCode::INVALID_PARAMS);
    return batch_get_session_end_impl(*context->sessions, keys);
}

std::vector<int> RealClient::batch_put_session_start_dummy_helper(
    const std::vector<std::string> &keys, const std::vector<size_t> &sizes,
    const ReplicateConfig &config, const UUID &client_id) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *context = start_dummy_context(client_id, lock, io_lock);
    if (!context) return InvalidDummySessions(keys.size());
    return batch_put_session_start_impl(*context->sessions, keys, sizes,
                                        config);
}

std::vector<int> RealClient::finish_dummy_put_sessions(
    const std::vector<std::string> &keys, const UUID &client_id, bool commit) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
    std::shared_lock<std::shared_mutex> io_lock;
    auto *context = pin_dummy_context(client_id, io_lock);
    if (!context) return InvalidDummySessions(keys.size());
    return commit ? batch_put_session_end_impl(*context->sessions, keys)
                  : batch_put_session_revoke_impl(*context->sessions, keys);
}

std::vector<int> RealClient::execute_dummy_session_ranges(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<uint64_t>> &addresses,
    const std::vector<std::vector<size_t>> &sizes,
    const std::vector<std::vector<size_t>> &offsets, int32_t device_id,
    const UUID &client_id, bool is_write) {
    std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
#ifdef USE_ASCEND_DIRECT
    if (!set_context_if_needed(protocol, device_id, "Dummy session ranges"))
        return InvalidDummySessions(keys.size());
#else
    (void)device_id;
#endif
    std::shared_lock<std::shared_mutex> io_lock;
    auto *context = pin_dummy_context(client_id, io_lock);
    if (!context || addresses.size() != keys.size() ||
        sizes.size() != keys.size() || offsets.size() != keys.size()) {
        return InvalidDummySessions(keys.size());
    }
    std::vector<std::vector<void *>> buffers(keys.size());
    bool used_cuda = false;
    for (size_t i = 0; i < keys.size(); ++i) {
        auto mapped = map_dummy_addrs_to_real_ptrs(
            *context, addresses[i], sizes[i], client_id, nullptr, &used_cuda);
        if (mapped) {
            buffers[i] = std::move(*mapped);
        } else if (sizes[i].empty()) {
            // A failed row must fail the range API's buffer-count check,
            // including a malformed row claiming zero sizes.
            buffers[i].push_back(nullptr);
        }
    }
    auto result = is_write
                      ? batch_put_from_multi_buffer_ranges_impl(
                            *context->sessions, keys, buffers, sizes, offsets)
                      : batch_get_into_multi_buffer_ranges_impl(
                            *context->sessions, keys, buffers, sizes, offsets);
    return confirm_dummy_cuda_io(used_cuda, buffers, sizes, std::move(result));
}

ErrorCode RealClient::cleanup_detached_sessions(ClosingSessions closing) {
    auto result = cleanup_session_state(*closing.sessions);
    if (result == ErrorCode::OK) return result;
    // Bound automatic retries. After the last attempt keep only unresolved
    // keys fenced until explicit close. Releasing them on timeout would let
    // a delayed revoke cancel a new writer's reservation.
    constexpr unsigned kMaxAttempts = 6;
    if (++closing.attempts >= kMaxAttempts) {
        closing.next_attempt = std::chrono::steady_clock::time_point::max();
        LOG(ERROR) << "Session cleanup deferred to close after "
                   << closing.attempts << " attempts: " << toString(result);
    } else {
        closing.next_attempt = std::chrono::steady_clock::now() +
                               std::chrono::seconds(1u << closing.attempts);
        LOG(WARNING) << "Retrying session cleanup: " << toString(result);
    }
    std::lock_guard lock(closing_sessions_mutex_);
    closing_sessions_.push_back(std::move(closing));
    return result;
}

ErrorCode RealClient::retry_closing_sessions(bool shutdown) {
    std::vector<ClosingSessions> ready;
    {
        std::lock_guard lock(closing_sessions_mutex_);
        const auto now = std::chrono::steady_clock::now();
        std::erase_if(closing_sessions_, [&](ClosingSessions &item) {
            if (!shutdown && item.next_attempt > now) return false;
            ready.push_back(std::move(item));
            return true;
        });
    }
    ErrorCode result = ErrorCode::OK;
    for (auto &item : ready) {
        auto error = cleanup_detached_sessions(std::move(item));
        if (result == ErrorCode::OK) result = error;
    }
    return result;
}

ErrorCode RealClient::unregister_dummy_cuda_buffers(ShmContext &context) {
    // The client I/O lock excludes handlers. A released classic batch
    // may still reference any of this client's CUDA or staging buffers.
    if (dummy_cuda_io_pending(context)) return ErrorCode::CUDA_BUFFER_IN_USE;
    ErrorCode result = ErrorCode::OK;
    for (auto it = context.cuda_buffers.begin();
         it != context.cuda_buffers.end();) {
        const auto address = (it++)->first;
        auto unregistered = unregister_cuda_buffer_locked(context, address);
        if (!unregistered && result == ErrorCode::OK)
            result = unregistered.error();
    }
    return result;
}

ErrorCode RealClient::cleanup_session_state(SessionState &sessions) {
    std::vector<std::string> keys;
    {
        std::lock_guard<std::mutex> lock(sessions.mutex);
        sessions.get_sessions.clear();
        for (const auto &[key, entry] : sessions.put_sessions) {
            keys.push_back(key);
        }
    }
    if (keys.empty()) return ErrorCode::OK;
    for (int result : batch_put_session_revoke_impl(sessions, keys)) {
        if (result != 0 && result != toInt(ErrorCode::ILLEGAL_CLIENT)) {
            return static_cast<ErrorCode>(result);
        }
    }
    return ErrorCode::OK;
}
std::vector<int> RealClient::batch_get_session_start(
    const std::vector<std::string> &keys) {
    return batch_get_session_start_impl(real_sessions_, keys);
}

std::vector<int> RealClient::batch_get_into_multi_buffer_ranges(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const std::vector<std::vector<size_t>> &all_src_offsets) {
    return batch_get_into_multi_buffer_ranges_impl(
        real_sessions_, keys, all_buffers, all_sizes, all_src_offsets);
}

int RealClient::batch_get_session_end(const std::vector<std::string> &keys) {
    return batch_get_session_end_impl(real_sessions_, keys);
}

std::vector<int> RealClient::batch_put_session_start(
    const std::vector<std::string> &keys, const std::vector<size_t> &sizes,
    const ReplicateConfig &config) {
    return batch_put_session_start_impl(real_sessions_, keys, sizes, config);
}

std::vector<int> RealClient::batch_put_from_multi_buffer_ranges(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const std::vector<std::vector<size_t>> &all_dst_offsets) {
    return batch_put_from_multi_buffer_ranges_impl(
        real_sessions_, keys, all_buffers, all_sizes, all_dst_offsets);
}

std::vector<int> RealClient::batch_put_session_end(
    const std::vector<std::string> &keys) {
    return batch_put_session_end_impl(real_sessions_, keys);
}

std::vector<int> RealClient::batch_put_session_revoke(
    const std::vector<std::string> &keys) {
    return batch_put_session_revoke_impl(real_sessions_, keys);
}

std::vector<int> RealClient::batch_get_session_start_impl(
    SessionState &sessions, const std::vector<std::string> &keys) {
    std::vector<int> results(
        keys.size(), static_cast<int>(toInt(ErrorCode::INVALID_PARAMS)));
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return results;
    }
    if (keys.empty()) {
        return {};
    }

    const auto query_results = client_->BatchQuery(keys);
    if (query_results.size() != keys.size()) {
        LOG(ERROR) << "Session query result size mismatch: expected="
                   << keys.size() << ", got=" << query_results.size();
        return std::vector<int>(keys.size(),
                                static_cast<int>(toInt(ErrorCode::RPC_FAIL)));
    }
    auto local_endpoints = client_->GetLocalEndpoints();

    std::lock_guard<std::mutex> lock(sessions.mutex);
    for (size_t i = 0; i < keys.size(); ++i) {
        if (!query_results[i]) {
            results[i] = static_cast<int>(toInt(query_results[i].error()));
            sessions.get_sessions.erase(keys[i]);
            continue;
        }

        const auto &query_result = query_results[i].value();
        if (query_result.IsLeaseExpired()) {
            results[i] = static_cast<int>(toInt(ErrorCode::LEASE_EXPIRED));
            sessions.get_sessions.erase(keys[i]);
            continue;
        }

        const auto *replica =
            SelectSessionReplica(query_result.replicas, local_endpoints);
        if (!replica) {
            LOG(ERROR) << "No supported complete replica for key: " << keys[i];
            results[i] = static_cast<int>(toInt(ErrorCode::INVALID_REPLICA));
            sessions.get_sessions.erase(keys[i]);
            continue;
        }

        sessions.get_sessions.erase(keys[i]);
        sessions.get_sessions.emplace(
            keys[i], FilterQueryResult(query_result, *replica));
        results[i] = 0;
    }
    return results;
}

namespace {

bool SessionBackendResultCountMatches(const char *operation, size_t expected,
                                      size_t actual) {
    if (actual == expected) return true;
    LOG(ERROR) << operation << " result size mismatch: expected=" << expected
               << ", got=" << actual;
    return false;
}

struct ValueWindow {
    uint64_t offset = 0;
    uint64_t length = 0;
};

tl::expected<ValueWindow, ErrorCode> BoundingValueWindow(
    const std::vector<std::pair<size_t, size_t>> &ranges) {
    if (ranges.empty()) return ValueWindow{};
    uint64_t begin = std::numeric_limits<uint64_t>::max();
    uint64_t end = 0;
    for (const auto &[offset, length] : ranges) {
        if (length > std::numeric_limits<uint64_t>::max() - offset) {
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        begin = std::min(begin, static_cast<uint64_t>(offset));
        end = std::max(end, static_cast<uint64_t>(offset) + length);
    }
    return ValueWindow{begin, end - begin};
}

}  // namespace

bool RealClient::validate_session_range_batch_arguments(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const std::vector<std::vector<size_t>> &all_src_offsets) const {
    if (client_ && keys.size() == all_buffers.size() &&
        keys.size() == all_sizes.size() &&
        keys.size() == all_src_offsets.size()) {
        return true;
    }
    LOG(ERROR) << "Invalid get ranges args";
    return false;
}

std::vector<RealClient::SessionRangeReadRequest>
RealClient::prepare_session_range_read_requests(
    SessionState &sessions, const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const std::vector<std::vector<size_t>> &all_src_offsets,
    std::vector<int> &results) {
    std::vector<SessionRangeReadRequest> requests;
    requests.reserve(keys.size());

    std::lock_guard<std::mutex> lock(sessions.mutex);
    auto validation_time = std::chrono::steady_clock::now();
    for (size_t request_index = 0; request_index < keys.size();
         ++request_index) {
        const auto &buffers = all_buffers[request_index];
        const auto &sizes = all_sizes[request_index];
        const auto &offsets = all_src_offsets[request_index];
        if (buffers.size() != sizes.size() ||
            buffers.size() != offsets.size()) {
            continue;
        }

        auto session = sessions.get_sessions.find(keys[request_index]);
        if (session == sessions.get_sessions.end()) continue;
        if (session->second.IsLeaseExpired(validation_time)) {
            sessions.get_sessions.erase(session);
            results[request_index] =
                static_cast<int>(toInt(ErrorCode::LEASE_EXPIRED));
            continue;
        }
        if (session->second.replicas.empty() ||
            (!StoreHcaAffinityEnabled() &&
             session->second.replicas.size() != 1)) {
            results[request_index] =
                static_cast<int>(toInt(ErrorCode::INVALID_REPLICA));
            continue;
        }

        const auto &replica = session->second.replicas.front();
        const uint64_t replica_size = calculate_total_size(replica);
        if (replica_size > std::numeric_limits<size_t>::max()) {
            results[request_index] =
                static_cast<int>(toInt(ErrorCode::BUFFER_OVERFLOW));
            continue;
        }

        const size_t replica_limit = static_cast<size_t>(replica_size);
        size_t transferred_bytes = 0;
        bool valid_request = true;
        for (size_t range_index = 0; range_index < buffers.size();
             ++range_index) {
            if ((buffers[range_index] == nullptr && sizes[range_index] != 0) ||
                is_object_range_overflow(offsets[range_index],
                                         sizes[range_index], replica_limit) ||
                sizes[range_index] >
                    std::numeric_limits<size_t>::max() - transferred_bytes) {
                valid_request = false;
                break;
            }
            transferred_bytes += sizes[range_index];
            if (transferred_bytes >
                static_cast<size_t>(std::numeric_limits<int>::max())) {
                valid_request = false;
                break;
            }
        }
        if (!valid_request) {
            results[request_index] =
                static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));
            continue;
        }
        if (buffers.empty() || transferred_bytes == 0) {
            results[request_index] = 0;
            continue;
        }

        requests.push_back(SessionRangeReadRequest{
            keys[request_index], request_index, replica, session->second,
            std::vector<void *>(buffers.begin(), buffers.end()),
            std::vector<size_t>(sizes.begin(), sizes.end()),
            std::vector<size_t>(offsets.begin(), offsets.end()),
            transferred_bytes, session->second.lease_timeout, &sessions});
    }
    return requests;
}

RealClient::SessionRangeReadPlan
RealClient::classify_session_range_read_requests(
    std::vector<SessionRangeReadRequest> requests, std::vector<int> &results) {
    SessionRangeReadPlan read_plan;
    for (auto &request : requests) {
        if (request.selected_replica.is_memory_replica()) {
            read_plan.memory_requests.push_back(std::move(request));
        } else if (request.selected_replica.is_dfs_replica()) {
            read_plan.dfs_requests.push_back(std::move(request));
        } else if (request.selected_replica.is_local_disk_replica()) {
            read_plan.local_disk_requests.push_back(std::move(request));
        } else if (request.selected_replica.is_disk_replica()) {
            read_plan.disk_requests.push_back(std::move(request));
        } else {
            results[request.result_index] =
                static_cast<int>(toInt(ErrorCode::INVALID_REPLICA));
        }
    }
    return read_plan;
}

void RealClient::execute_session_memory_range_reads(
    const std::vector<SessionRangeReadRequest> &requests,
    std::vector<int> &results) {
    if (requests.empty()) return;

    const bool select_by_destination =
        StoreHcaAffinityEnabled() && client_->GetProtocol() == "rdma" &&
        std::any_of(requests.begin(), requests.end(), [](const auto &request) {
            return request.cached_query_result.replicas.size() > 1;
        });
    std::vector<Replica::Descriptor> replicas;
    std::vector<std::vector<Slice>> destination_slices;
    std::vector<std::vector<uint64_t>> source_offsets;
    std::vector<const QueryResult *> query_results;
    replicas.reserve(requests.size());
    destination_slices.reserve(requests.size());
    source_offsets.reserve(requests.size());
    if (select_by_destination) query_results.reserve(requests.size());
    for (const auto &request : requests) {
        std::vector<Slice> request_slices;
        std::vector<uint64_t> request_offsets;
        request_slices.reserve(request.destination_buffers.size());
        request_offsets.reserve(request.source_offsets.size());
        for (size_t range_index = 0;
             range_index < request.destination_buffers.size(); ++range_index) {
            request_slices.emplace_back(
                Slice{request.destination_buffers[range_index],
                      request.range_sizes[range_index]});
            request_offsets.push_back(
                static_cast<uint64_t>(request.source_offsets[range_index]));
        }
        replicas.push_back(request.selected_replica);
        if (select_by_destination)
            query_results.push_back(&request.cached_query_result);
        destination_slices.push_back(std::move(request_slices));
        source_offsets.push_back(std::move(request_offsets));
    }

    auto transfer_results = client_->BatchTransferReadRanges(
        replicas, destination_slices, source_offsets,
        TransferIntent::kUnspecified, query_results);
    if (!SessionBackendResultCountMatches(
            "Session memory range", requests.size(), transfer_results.size())) {
        for (const auto &request : requests) {
            results[request.result_index] =
                static_cast<int>(toInt(ErrorCode::INTERNAL_ERROR));
        }
        return;
    }

    auto &sessions = *requests.front().session_state;
    std::lock_guard<std::mutex> lock(sessions.mutex);
    const auto completion_time = std::chrono::steady_clock::now();
    for (size_t request_index = 0; request_index < requests.size();
         ++request_index) {
        const auto &request = requests[request_index];
        if (!transfer_results[request_index]) {
            results[request.result_index] = static_cast<int>(
                toInt(transfer_results[request_index].error()));
        } else if (completion_time >= request.lease_deadline) {
            mark_get_session_lease_expired_locked(request, results);
        } else {
            results[request.result_index] =
                static_cast<int>(transfer_results[request_index].value());
        }
    }
}

RealClient::DfsSessionStagingArena RealClient::build_dfs_session_staging_arena(
    const std::vector<SessionRangeReadRequest> &requests,
    std::vector<int> &results) {
    constexpr size_t kObjectAlignment = 64;
    DfsSessionStagingArena staging_arena;
    size_t arena_size = 0;
    std::unordered_map<std::string, std::vector<std::pair<size_t, size_t>>>
        ranges_by_key;
    std::unordered_map<std::string, const SessionRangeReadRequest *>
        first_request;
    for (const auto &request : requests) {
        auto &ranges = ranges_by_key[request.object_key];
        for (size_t range_index = 0;
             range_index < request.source_offsets.size(); ++range_index) {
            ranges.emplace_back(request.source_offsets[range_index],
                                request.range_sizes[range_index]);
        }
        first_request.emplace(request.object_key, &request);
    }
    for (const auto &[object_key, ranges] : ranges_by_key) {
        auto window = BoundingValueWindow(ranges);
        const auto *request = first_request.at(object_key);
        const uint64_t object_size =
            calculate_total_size(request->selected_replica);
        if (!window || window->offset > object_size ||
            window->length > object_size - window->offset ||
            window->length >
                static_cast<uint64_t>(std::numeric_limits<size_t>::max())) {
            fail_file_backed_requests_for_key(
                requests, object_key, ErrorCode::INVALID_PARAMS, results);
            continue;
        }
        const size_t window_length = static_cast<size_t>(window->length);
        const size_t padding =
            (kObjectAlignment - arena_size % kObjectAlignment) %
            kObjectAlignment;
        if (padding > std::numeric_limits<size_t>::max() - arena_size ||
            window_length >
                std::numeric_limits<size_t>::max() - arena_size - padding) {
            fail_file_backed_requests_for_key(
                requests, object_key, ErrorCode::BUFFER_OVERFLOW, results);
            continue;
        }

        arena_size += padding;
        staging_arena.object_offsets.emplace(object_key, arena_size);
        staging_arena.window_offsets.emplace(object_key, window->offset);
        staging_arena.window_lengths.emplace(object_key, window->length);
        arena_size += window_length;
        staging_arena.object_keys.push_back(object_key);
        staging_arena.cached_query_results.push_back(FilterQueryResult(
            request->cached_query_result, request->selected_replica));
    }

    staging_arena.staging_buffer = AcquireSessionStaging(
        file_storage_, client_buffer_allocator_, arena_size,
        session_range_requests_target_device(requests));
    if (!staging_arena.object_keys.empty() && !staging_arena.staging_buffer) {
        for (const auto &object_key : staging_arena.object_keys) {
            fail_file_backed_requests_for_key(
                requests, object_key, ErrorCode::NO_AVAILABLE_HANDLE, results);
        }
        return staging_arena;
    }
    if (!staging_arena.staging_buffer) return staging_arena;

    for (const auto &request : requests) {
        if (staging_arena.object_slices.count(request.object_key) != 0 ||
            staging_arena.object_offsets.count(request.object_key) == 0) {
            continue;
        }

        const uint64_t window_length =
            staging_arena.window_lengths.at(request.object_key);
        staging_arena.object_slices.emplace(
            request.object_key,
            std::vector<Slice>{
                Slice{static_cast<char *>(staging_arena.staging_buffer->ptr()) +
                          staging_arena.object_offsets.at(request.object_key),
                      static_cast<size_t>(window_length)}});
    }
    return staging_arena;
}

bool RealClient::session_range_requests_target_device(
    const std::vector<SessionRangeReadRequest> &requests) const {
    auto runtime_accelerator =
        device::GetAcceleratorRegistry().RuntimeAccelerators();
    for (const auto &request : requests) {
        for (const void *destination : request.destination_buffers) {
            if (runtime_accelerator.FindDeviceForPointer(destination)) {
                return true;
            }
        }
    }
    return false;
}

void RealClient::execute_session_dfs_range_reads(
    const std::vector<SessionRangeReadRequest> &requests,
    std::vector<int> &results) {
    if (requests.empty()) return;

    auto staging_arena = build_dfs_session_staging_arena(requests, results);
    if (!staging_arena.staging_buffer) return;

    std::vector<Replica::Descriptor> replicas;
    std::vector<Slice> windows;
    std::vector<uint64_t> offsets;
    replicas.reserve(staging_arena.object_keys.size());
    windows.reserve(staging_arena.object_keys.size());
    offsets.reserve(staging_arena.object_keys.size());
    for (const auto &object_key : staging_arena.object_keys) {
        const SessionRangeReadRequest *request = nullptr;
        for (const auto &candidate : requests) {
            if (candidate.object_key == object_key) {
                request = &candidate;
                break;
            }
        }
        if (request == nullptr) continue;
        replicas.push_back(request->selected_replica);
        windows.push_back(staging_arena.object_slices.at(object_key).front());
        offsets.push_back(staging_arena.window_offsets.at(object_key));
    }
    auto read_results = client_->BatchReadFileReplicaRanges(
        staging_arena.object_keys, replicas, windows, offsets);
    if (!SessionBackendResultCountMatches("Session DFS range read",
                                          staging_arena.object_keys.size(),
                                          read_results.size())) {
        for (const auto &object_key : staging_arena.object_keys) {
            fail_file_backed_requests_for_key(
                requests, object_key, ErrorCode::INTERNAL_ERROR, results);
        }
        return;
    }

    for (size_t object_index = 0;
         object_index < staging_arena.object_keys.size(); ++object_index) {
        const auto &object_key = staging_arena.object_keys[object_index];
        if (!read_results[object_index]) {
            fail_file_backed_requests_for_key(
                requests, object_key, read_results[object_index].error(),
                results);
            continue;
        }

        const void *staging_buffer =
            static_cast<const char *>(staging_arena.staging_buffer->ptr()) +
            staging_arena.object_offsets.at(object_key);
        const uint64_t window_offset =
            staging_arena.window_offsets.at(object_key);
        for (const auto &request : requests) {
            if (request.object_key == object_key) {
                complete_staged_session_range_read(request, staging_buffer,
                                                   window_offset, results);
            }
        }
    }
}

void RealClient::execute_session_local_disk_range_reads(
    const std::vector<SessionRangeReadRequest> &requests,
    std::vector<int> &results) {
    if (requests.empty()) return;

    // Group by owner endpoint. Restore the byte window this layer actually
    // transfers, then scatter those bytes. The owner must not read the rest
    // of the object.
    struct KeyPlan {
        int64_t object_size{0};
        int64_t window_offset{0};
        int64_t window_length{0};
        std::vector<const SessionRangeReadRequest *> key_requests;
    };
    std::unordered_map<std::string, std::unordered_map<std::string, KeyPlan>>
        endpoint_plans;
    for (const auto &request : requests) {
        const uint64_t total_size =
            calculate_total_size(request.selected_replica);
        if (total_size > uint64_t(std::numeric_limits<int64_t>::max())) {
            results[request.result_index] =
                static_cast<int>(toInt(ErrorCode::BUFFER_OVERFLOW));
            continue;
        }
        const auto &endpoint =
            request.selected_replica.get_local_disk_descriptor()
                .transport_endpoint;
        auto &plan = endpoint_plans[endpoint][request.object_key];
        if (plan.key_requests.empty()) {
            plan.object_size = static_cast<int64_t>(total_size);
        }
        plan.key_requests.push_back(&request);
    }

    for (const auto &[endpoint, keys] : endpoint_plans) {
        std::vector<std::string> restore_keys;
        std::vector<int64_t> restore_sizes;
        std::vector<int64_t> restore_offsets;
        std::vector<int64_t> object_sizes;
        restore_keys.reserve(keys.size());
        restore_sizes.reserve(keys.size());
        restore_offsets.reserve(keys.size());
        object_sizes.reserve(keys.size());
        for (const auto &[key, plan] : keys) {
            std::vector<std::pair<size_t, size_t>> ranges;
            for (const auto *request : plan.key_requests) {
                for (size_t range_index = 0;
                     range_index < request->source_offsets.size();
                     ++range_index) {
                    ranges.emplace_back(request->source_offsets[range_index],
                                        request->range_sizes[range_index]);
                }
            }
            auto window = BoundingValueWindow(ranges);
            auto &mutable_plan = endpoint_plans[endpoint][key];
            if (!window ||
                window->offset >
                    static_cast<uint64_t>(mutable_plan.object_size) ||
                window->length >
                    static_cast<uint64_t>(mutable_plan.object_size) -
                        window->offset ||
                window->offset > static_cast<uint64_t>(
                                     std::numeric_limits<int64_t>::max()) ||
                window->length > static_cast<uint64_t>(
                                     std::numeric_limits<int64_t>::max())) {
                for (const auto *request : plan.key_requests) {
                    results[request->result_index] =
                        static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));
                }
                continue;
            }
            mutable_plan.window_offset = static_cast<int64_t>(window->offset);
            mutable_plan.window_length = static_cast<int64_t>(window->length);
            restore_keys.push_back(key);
            restore_sizes.push_back(mutable_plan.window_length);
            restore_offsets.push_back(mutable_plan.window_offset);
            object_sizes.push_back(mutable_plan.object_size);
        }
        if (restore_keys.empty()) {
            continue;
        }

        auto restored = restore_offload_objects(
            endpoint, restore_keys, restore_sizes, {},
            /*allow_pinned=*/false, &restore_offsets, &object_sizes);
        if (!restored) {
            for (const auto &key : restore_keys) {
                for (const auto *request : keys.at(key).key_requests) {
                    results[request->result_index] =
                        static_cast<int>(toInt(restored.error()));
                }
            }
            continue;
        }
        auto &lease = **restored;

        std::vector<const SessionRangeReadRequest *> entry_requests;
        std::vector<uint64_t> remote_bases;
        std::vector<size_t> remote_sizes;
        std::vector<std::vector<Slice>> range_slices;
        std::vector<std::vector<uint64_t>> range_offsets;
        std::unordered_map<const SessionRangeReadRequest *, size_t>
            request_to_entry;
        for (size_t i = 0; i < restore_keys.size(); ++i) {
            const auto &plan = keys.at(restore_keys[i]);
            for (const auto *request : plan.key_requests) {
                auto [it, inserted] = request_to_entry.try_emplace(
                    request, entry_requests.size());
                if (inserted) {
                    entry_requests.push_back(request);
                    remote_bases.push_back(lease.response().pointers[i]);
                    remote_sizes.push_back(
                        static_cast<size_t>(plan.window_length));
                    range_slices.emplace_back();
                    range_offsets.emplace_back();
                }
                std::vector<Slice> &slices = range_slices[it->second];
                std::vector<uint64_t> &offsets = range_offsets[it->second];
                for (size_t range_index = 0;
                     range_index < request->destination_buffers.size();
                     ++range_index) {
                    slices.emplace_back(
                        Slice{request->destination_buffers[range_index],
                              request->range_sizes[range_index]});
                    offsets.push_back(static_cast<uint64_t>(
                        request->source_offsets[range_index] -
                        static_cast<size_t>(plan.window_offset)));
                }
            }
        }
        auto transfer = lease.client()->BatchTransferReadOffloadRanges(
            lease.response().transfer_engine_addr, remote_bases, remote_sizes,
            range_slices, range_offsets);
        if (!SessionBackendResultCountMatches(
                "Session LOCAL_DISK BatchTransferReadOffloadRanges",
                entry_requests.size(), transfer.size())) {
            for (const auto &[key, plan] : keys) {
                (void)key;
                for (const auto *request : plan.key_requests) {
                    results[request->result_index] =
                        static_cast<int>(toInt(ErrorCode::INTERNAL_ERROR));
                }
            }
            continue;
        }
        for (size_t k = 0; k < transfer.size(); ++k) {
            const auto *request = entry_requests[k];
            if (!transfer[k]) {
                results[request->result_index] =
                    static_cast<int>(toInt(transfer[k].error()));
                continue;
            }
            // The restored buffer's GC TTL is not the Get Session lease: a
            // successful transfer still has to be dropped if the session
            // lease lapsed while it was in flight, matching MEMORY / DFS /
            // DISK. Keep the GC TTL check as a separate offload-liveness
            // guard.
            if (invalidate_expired_get_session(*request, results)) continue;
            if (lease.LeaseExpired()) {
                results[request->result_index] =
                    static_cast<int>(toInt(ErrorCode::OBJECT_HAS_LEASE));
                continue;
            }
            results[request->result_index] =
                static_cast<int>(transfer[k].value());
        }
    }
}

void RealClient::execute_session_disk_range_reads(
    const std::vector<SessionRangeReadRequest> &requests,
    std::vector<int> &results) {
    if (requests.empty()) return;

    struct DiskPlan {
        uint64_t window_offset{0};
        std::unique_ptr<BufferHandle> handle;
    };
    std::unordered_map<std::string, std::vector<std::pair<size_t, size_t>>>
        ranges_by_key;
    std::unordered_map<std::string, const SessionRangeReadRequest *>
        first_request;
    for (const auto &request : requests) {
        auto &ranges = ranges_by_key[request.object_key];
        for (size_t range_index = 0;
             range_index < request.source_offsets.size(); ++range_index) {
            ranges.emplace_back(request.source_offsets[range_index],
                                request.range_sizes[range_index]);
        }
        first_request.emplace(request.object_key, &request);
    }

    std::vector<std::string> batch_keys;
    std::vector<Slice> windows;
    std::vector<uint64_t> offsets;
    std::vector<Replica::Descriptor> replicas;
    std::unordered_map<std::string, DiskPlan> plans;
    for (const auto &[object_key, ranges] : ranges_by_key) {
        const auto *request = first_request.at(object_key);
        auto window = BoundingValueWindow(ranges);
        const uint64_t object_size =
            calculate_total_size(request->selected_replica);
        if (!window || window->offset > object_size ||
            window->length > object_size - window->offset ||
            window->length > std::numeric_limits<size_t>::max()) {
            fail_file_backed_requests_for_key(
                requests, object_key, ErrorCode::INVALID_PARAMS, results);
            continue;
        }
        if (!client_buffer_allocator_) {
            fail_file_backed_requests_for_key(
                requests, object_key, ErrorCode::NO_AVAILABLE_HANDLE, results);
            continue;
        }
        auto allocated = client_buffer_allocator_->allocate(
            static_cast<size_t>(window->length));
        if (!allocated) {
            LOG(ERROR) << "Failed to allocate temp buffer for DISK read, key: "
                       << object_key << ", size: " << window->length;
            fail_file_backed_requests_for_key(
                requests, object_key, ErrorCode::NO_AVAILABLE_HANDLE, results);
            continue;
        }
        auto handle = std::make_unique<BufferHandle>(std::move(*allocated));
        batch_keys.push_back(object_key);
        windows.push_back(Slice{handle->ptr(), window->length});
        offsets.push_back(window->offset);
        replicas.push_back(request->selected_replica);
        plans.emplace(object_key, DiskPlan{window->offset, std::move(handle)});
    }

    if (batch_keys.empty()) return;
    auto disk_results = client_->BatchReadFileReplicaRanges(
        batch_keys, replicas, windows, offsets);
    if (!SessionBackendResultCountMatches("Session DISK range read",
                                          batch_keys.size(),
                                          disk_results.size())) {
        for (const auto &object_key : batch_keys) {
            fail_file_backed_requests_for_key(
                requests, object_key, ErrorCode::INTERNAL_ERROR, results);
        }
        return;
    }
    for (size_t object_index = 0; object_index < batch_keys.size();
         ++object_index) {
        const auto &object_key = batch_keys[object_index];
        if (!disk_results[object_index]) {
            fail_file_backed_requests_for_key(
                requests, object_key, disk_results[object_index].error(),
                results);
            continue;
        }
        const auto &plan = plans.at(object_key);
        for (const auto &request : requests) {
            if (request.object_key == object_key) {
                complete_staged_session_range_read(request, plan.handle->ptr(),
                                                   plan.window_offset, results);
            }
        }
    }
}

tl::expected<void, ErrorCode> RealClient::scatter_session_range_read(
    const SessionRangeReadRequest &request, const void *staging_buffer,
    uint64_t window_offset) const {
    for (size_t range_index = 0;
         range_index < request.destination_buffers.size(); ++range_index) {
        if (request.source_offsets[range_index] < window_offset) {
            return tl::unexpected(ErrorCode::INVALID_PARAMS);
        }
        const void *source = static_cast<const char *>(staging_buffer) +
                             (request.source_offsets[range_index] -
                              static_cast<size_t>(window_offset));
        if (auto copy = scatter_host_to_maybe_device(
                request.destination_buffers[range_index], source,
                request.range_sizes[range_index],
                "session file-backed range read, key: " + request.object_key);
            !copy) {
            return tl::unexpected(copy.error());
        }
    }
    return {};
}

void RealClient::complete_staged_session_range_read(
    const SessionRangeReadRequest &request, const void *staging_buffer,
    uint64_t window_offset, std::vector<int> &results) {
    if (invalidate_expired_get_session(request, results)) return;

    auto scatter_result =
        scatter_session_range_read(request, staging_buffer, window_offset);
    if (!scatter_result) {
        results[request.result_index] =
            static_cast<int>(toInt(scatter_result.error()));
        return;
    }

    if (invalidate_expired_get_session(request, results)) return;
    results[request.result_index] = static_cast<int>(request.transferred_bytes);
}

bool RealClient::invalidate_expired_get_session(
    const SessionRangeReadRequest &request, std::vector<int> &results) {
    if (std::chrono::steady_clock::now() < request.lease_deadline) {
        return false;
    }
    auto &sessions = *request.session_state;
    std::lock_guard<std::mutex> lock(sessions.mutex);
    mark_get_session_lease_expired_locked(request, results);
    return true;
}

void RealClient::mark_get_session_lease_expired_locked(
    const SessionRangeReadRequest &request, std::vector<int> &results) {
    results[request.result_index] =
        static_cast<int>(toInt(ErrorCode::LEASE_EXPIRED));
    auto &cache = request.session_state->get_sessions;
    auto it = cache.find(request.object_key);
    // An older transfer may finish after another thread renewed this key.
    if (it != cache.end() &&
        it->second.lease_timeout <= request.lease_deadline) {
        cache.erase(it);
    }
}

void RealClient::fail_file_backed_requests_for_key(
    const std::vector<SessionRangeReadRequest> &requests,
    const std::string &object_key, ErrorCode error, std::vector<int> &results) {
    for (const auto &request : requests) {
        if (request.object_key == object_key) {
            results[request.result_index] = static_cast<int>(toInt(error));
        }
    }
}

std::vector<int> RealClient::batch_get_into_multi_buffer_ranges_impl(
    SessionState &sessions, const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const std::vector<std::vector<size_t>> &all_src_offsets) {
    std::vector<int> results(
        keys.size(), static_cast<int>(toInt(ErrorCode::INVALID_PARAMS)));
    if (!validate_session_range_batch_arguments(keys, all_buffers, all_sizes,
                                                all_src_offsets)) {
        return results;
    }

    auto requests = prepare_session_range_read_requests(
        sessions, keys, all_buffers, all_sizes, all_src_offsets, results);
    auto read_plan =
        classify_session_range_read_requests(std::move(requests), results);

    execute_session_memory_range_reads(read_plan.memory_requests, results);
    execute_session_dfs_range_reads(read_plan.dfs_requests, results);
    execute_session_local_disk_range_reads(read_plan.local_disk_requests,
                                           results);
    execute_session_disk_range_reads(read_plan.disk_requests, results);
    return results;
}

int RealClient::batch_get_session_end_impl(
    SessionState &sessions, const std::vector<std::string> &keys) {
    std::lock_guard<std::mutex> lock(sessions.mutex);
    for (const auto &key : keys) {
        sessions.get_sessions.erase(key);
    }
    return 0;
}

RealClient::PutSessionOperation::PutSessionOperation(SessionState &sessions,
                                                     size_t key_count)
    : sessions_(sessions) {
    keys_.reserve(key_count);
}

RealClient::PutSessionOperation::~PutSessionOperation() {
    std::lock_guard<std::mutex> lock(sessions_.mutex);
    for (const auto *key : keys_) {
        sessions_.put_session_operations.erase(*key);
    }
}

bool RealClient::PutSessionOperation::TryClaim(const std::string &key) {
    auto [it, inserted] = sessions_.put_session_operations.insert(key);
    if (!inserted) {
        return false;
    }
    keys_.push_back(&*it);
    return true;
}

std::vector<int> RealClient::batch_put_session_start_impl(
    SessionState &sessions, const std::vector<std::string> &keys,
    const std::vector<size_t> &sizes, const ReplicateConfig &config) {
    std::vector<int> results(keys.size(), 0);
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<int>(
            keys.size(), static_cast<int>(toInt(ErrorCode::INVALID_PARAMS)));
    }
    if (keys.size() != sizes.size()) {
        LOG(ERROR) << "Invalid batch_put_session_start args";
        return std::vector<int>(
            keys.size(), static_cast<int>(toInt(ErrorCode::INVALID_PARAMS)));
    }
    if (!config.ValidSessionIds(keys.size())) {
        return std::vector<int>(keys.size(), toInt(ErrorCode::INVALID_PARAMS));
    }
    if (!config.HasValidKeyHints(keys.size())) {
        LOG(ERROR) << "batch_put_session_start: invalid group, affinity or HCA "
                      "per-key hint count";
        return std::vector<int>(
            keys.size(), static_cast<int>(toInt(ErrorCode::INVALID_PARAMS)));
    }

    // DFS has no ranged-session write/finalize path. A DFS reservation would
    // stay PROCESSING until put-start discard while the object looks complete.
    if (config.dfs_replica_num > 0) {
        LOG(ERROR) << "batch_put_session_start rejects DFS configs: "
                   << "session path never writes DFS "
                   << "(dfs_replica_num=" << config.dfs_replica_num
                   << ", replica_num=" << config.replica_num << ")";
        return std::vector<int>(
            keys.size(), static_cast<int>(toInt(ErrorCode::INVALID_PARAMS)));
    }

    // Session writes do not yet assemble and store shared KV values.
    if (config.shared_nvme_kv_replica_num > 0) {
        return std::vector<int>(
            keys.size(), static_cast<int>(toInt(ErrorCode::NOT_SUPPORTED)));
    }

    const auto write_mode = DetermineReplicaWriteMode(config);
    if (config.nof_replica_num > 0 &&
        write_mode != ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA) {
        LOG(ERROR) << "batch_put_session_start rejects reliable NoF configs: "
                   << "session path never writes NoF "
                   << "(nof_replica_num=" << config.nof_replica_num
                   << ", replica_num=" << config.replica_num << ")";
        return std::vector<int>(
            keys.size(), static_cast<int>(toInt(ErrorCode::INVALID_PARAMS)));
    }

    PutSessionOperation operation(sessions, keys.size());
    std::vector<std::string> start_keys;
    std::vector<uint64_t> start_sizes;
    std::vector<size_t> start_indices;
    {
        std::lock_guard<std::mutex> lock(sessions.mutex);
        for (size_t i = 0; i < keys.size(); ++i) {
            if (sessions.put_sessions.count(keys[i]) != 0 ||
                !operation.TryClaim(keys[i]) ||
                !claim_session_put_owner(sessions, keys[i])) {
                LOG(ERROR) << "Put session already exists or is busy for key: "
                           << keys[i];
                results[i] = static_cast<int>(toInt(ErrorCode::INVALID_PARAMS));
                continue;
            }
            start_keys.push_back(keys[i]);
            start_sizes.push_back(static_cast<uint64_t>(sizes[i]));
            start_indices.push_back(i);
        }
    }
    if (start_keys.empty()) {
        return results;
    }

    ReplicateConfig start_config = config.ForKeySubset(start_indices);

    auto start_responses =
        client_->StartBatchPutForSizes(start_keys, start_sizes, start_config);
    std::vector<std::string> keys_to_revoke;
    for (size_t j = 0; j < start_keys.size(); ++j) {
        const size_t i = start_indices[j];
        if (!start_responses[j]) {
            results[i] = static_cast<int>(toInt(start_responses[j].error()));
            if (start_responses[j].error() == ErrorCode::RPC_FAIL ||
                start_responses[j].error() == ErrorCode::RPC_TIMEOUT) {
                // Master may have reserved this key before its reply was
                // lost. Keep a sealed entry so revoke/cleanup can resolve
                // the outcome before another namespace reuses the key.
                std::lock_guard<std::mutex> lock(sessions.mutex);
                sessions.put_sessions[keys[i]] = PutSessionEntry{
                    .write_mode = write_mode,
                    .state = PutSessionEntry::State::kUncertainStart,
                };
            } else {
                release_session_put_owner(sessions, keys[i]);
            }
            continue;
        }
        auto replicas = std::move(start_responses[j].value());
        const bool has_memory_replica =
            std::any_of(replicas.begin(), replicas.end(),
                        [](const auto &r) { return r.is_memory_replica(); });
        std::optional<ColdWriteRequest> cold_request;
        if (!has_memory_replica) {
            if (replicas.size() == 1 &&
                replicas.front().is_local_disk_replica()) {
                const auto &replica = replicas.front();
                const auto &disk = replica.get_local_disk_descriptor();
                const auto now =
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::system_clock::now().time_since_epoch())
                        .count();
                cold_request = ColdWriteRequest{
                    client_->getClientId(), disk.client_id, replica.id,
                    client_->tenant_id(),   keys[i],        disk.object_size,
                    now + 300000,           std::nullopt,   true};
                auto begin = client_requester_->cold_write_begin(
                    disk.transport_endpoint, *cold_request);
                if (!begin) {
                    results[i] = toInt(begin.error());
                    keys_to_revoke.push_back(keys[i]);
                    std::lock_guard<std::mutex> lock(sessions.mutex);
                    sessions.put_sessions[keys[i]] = PutSessionEntry{
                        .replicas = std::move(replicas),
                        .object_size = static_cast<uint64_t>(sizes[i]),
                        .write_mode = write_mode,
                        .state = PutSessionEntry::State::kRevoking,
                        .cold_request =
                            (begin.error() == ErrorCode::RPC_FAIL ||
                             begin.error() == ErrorCode::RPC_TIMEOUT)
                                ? cold_request
                                : std::nullopt,
                    };
                    continue;
                }
            } else {
                keys_to_revoke.push_back(keys[i]);
                results[i] = toInt(ErrorCode::INVALID_REPLICA);
                std::lock_guard<std::mutex> lock(sessions.mutex);
                sessions.put_sessions[keys[i]] = PutSessionEntry{
                    .replicas = std::move(replicas),
                    .object_size = static_cast<uint64_t>(sizes[i]),
                    .write_mode = write_mode,
                    .state = PutSessionEntry::State::kRevoking,
                };
                continue;
            }
        }
        std::lock_guard<std::mutex> lock(sessions.mutex);
        sessions.put_sessions[keys[i]] = PutSessionEntry{
            .replicas = std::move(replicas),
            .object_size = static_cast<uint64_t>(sizes[i]),
            .write_mode = write_mode,
            .cold_request = std::move(cold_request),
        };
    }
    if (!keys_to_revoke.empty()) {
        if (auto hot_cache = client_->GetHotCache()) {
            hot_cache->RemoveHotKeys(keys_to_revoke);
        }
        std::vector<tl::expected<void, ErrorCode>> cleanup(
            keys_to_revoke.size());
        revoke_put_sessions(sessions, keys_to_revoke, cleanup);
        // A failed rollback is still owned by this namespace. Only a
        // confirmed revoke can release the key for a subsequent start.
        for (size_t i = 0; i < cleanup.size(); ++i) {
            if (!cleanup[i])
                LOG(WARNING)
                    << "Session rollback pending for key=" << keys_to_revoke[i]
                    << ", error=" << toString(cleanup[i].error());
        }
    }
    return results;
}

std::vector<int> RealClient::batch_put_from_multi_buffer_ranges_impl(
    SessionState &sessions, const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const std::vector<std::vector<size_t>> &all_dst_offsets) {
    std::vector<tl::expected<int64_t, ErrorCode>> results(
        keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    if (!client_ || keys.size() != all_buffers.size() ||
        keys.size() != all_sizes.size() ||
        keys.size() != all_dst_offsets.size()) {
        LOG(ERROR) << "Invalid put ranges args";
        return ToPyResults(results);
    }

    std::vector<std::vector<Replica::Descriptor>> replicas_per_entry;
    std::vector<std::optional<ColdWriteRequest>> cold_requests;
    std::vector<std::vector<Slice>> slices;
    std::vector<std::vector<uint64_t>> dst_offsets;
    std::vector<size_t> idx_map;
    std::vector<std::string> inflight_keys;

    {
        std::lock_guard<std::mutex> lock(sessions.mutex);
        for (size_t i = 0; i < keys.size(); ++i) {
            const auto &buffers = all_buffers[i];
            const auto &sizes = all_sizes[i];
            const auto &offsets = all_dst_offsets[i];
            if (buffers.size() != sizes.size() ||
                buffers.size() != offsets.size()) {
                continue;
            }
            auto it = sessions.put_sessions.find(keys[i]);
            if (it == sessions.put_sessions.end() ||
                it->second.state != PutSessionEntry::State::kWritable) {
                continue;
            }
            bool overflow = false;
            size_t row_bytes = 0;
            std::vector<Slice> entry_slices;
            std::vector<uint64_t> entry_offsets;
            entry_slices.reserve(buffers.size());
            entry_offsets.reserve(buffers.size());
            for (size_t j = 0; j < buffers.size(); ++j) {
                if (is_object_range_overflow(row_bytes, sizes[j],
                                             std::numeric_limits<int>::max()) ||
                    is_object_range_overflow(
                        offsets[j], sizes[j],
                        static_cast<size_t>(it->second.object_size))) {
                    overflow = true;
                    break;
                }
                row_bytes += sizes[j];
                entry_slices.emplace_back(Slice{buffers[j], sizes[j]});
                entry_offsets.push_back(static_cast<uint64_t>(offsets[j]));
            }
            if (overflow) {
                continue;
            }
            ++it->second.inflight_transfers;
            inflight_keys.push_back(keys[i]);
            replicas_per_entry.push_back(it->second.replicas);
            cold_requests.push_back(it->second.cold_request);
            slices.push_back(std::move(entry_slices));
            dst_offsets.push_back(std::move(entry_offsets));
            idx_map.push_back(i);
        }
    }

    if (replicas_per_entry.empty()) {
        return ToPyResults(results);
    }

    struct InflightGuard {
        SessionState *sessions;
        std::vector<std::string> keys;
        ~InflightGuard() {
            std::lock_guard<std::mutex> lock(sessions->mutex);
            for (const auto &key : keys) {
                auto it = sessions->put_sessions.find(key);
                if (it == sessions->put_sessions.end()) {
                    continue;
                }
                if (it->second.inflight_transfers > 0) {
                    --it->second.inflight_transfers;
                }
            }
            sessions->cv.notify_all();
        }
    } inflight_guard{&sessions, std::move(inflight_keys)};

    std::vector<std::vector<Replica::Descriptor>> hot_replicas;
    std::vector<std::vector<Slice>> hot_slices;
    std::vector<std::vector<uint64_t>> hot_offsets;
    std::vector<size_t> hot_indices;
    std::vector<size_t> cold_indices;
    for (size_t i = 0; i < cold_requests.size(); ++i) {
        if (cold_requests[i]) {
            cold_indices.push_back(i);
        } else {
            hot_replicas.push_back(std::move(replicas_per_entry[i]));
            hot_slices.push_back(std::move(slices[i]));
            hot_offsets.push_back(std::move(dst_offsets[i]));
            hot_indices.push_back(idx_map[i]);
        }
    }
    auto transfer_cold = [&] {
        for (const auto i : cold_indices) {
            const auto &disk =
                replicas_per_entry[i].front().get_local_disk_descriptor();
            auto result =
                TransferColdRanges(*cold_requests[i], disk.transport_endpoint,
                                   slices[i], dst_offsets[i]);
            if (!result)
                results[idx_map[i]] = tl::unexpected(result.error());
            else {
                int64_t bytes = 0;
                for (const auto &slice : slices[i]) bytes += slice.size;
                results[idx_map[i]] = bytes;
            }
        }
    };
    // Only MIXED batches need another task. Its future drains before the
    // session inflight guard can release either arm's buffers or reservation.
    std::future<void> cold_transfer;
    if (!cold_indices.empty() && !hot_indices.empty())
        cold_transfer = std::async(std::launch::async, transfer_cold);
    else
        transfer_cold();
    if (!hot_indices.empty()) {
        auto transfer = client_->BatchTransferWriteRanges(
            hot_replicas, hot_slices, hot_offsets);
        for (size_t i = 0; i < transfer.size(); ++i)
            results[hot_indices[i]] = std::move(transfer[i]);
    }
    if (cold_transfer.valid()) cold_transfer.get();
    return ToPyResults(results);
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::prepare_put_session_finalize(SessionState &sessions,
                                         const std::vector<std::string> &keys,
                                         PutSessionOperation &operation) {
    std::vector<tl::expected<void, ErrorCode>> results(
        keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    std::unique_lock<std::mutex> lock(sessions.mutex);
    for (size_t i = 0; i < keys.size(); ++i) {
        auto it = sessions.put_sessions.find(keys[i]);
        if (it == sessions.put_sessions.end() || !operation.TryClaim(keys[i])) {
            continue;
        }
        if (it->second.state == PutSessionEntry::State::kWritable)
            it->second.state = PutSessionEntry::State::kFinalizing;
        results[i] = {};
    }
    sessions.cv.wait(lock, [&] {
        for (size_t i = 0; i < keys.size(); ++i) {
            if (results[i] &&
                sessions.put_sessions.at(keys[i]).inflight_transfers > 0) {
                return false;
            }
        }
        return true;
    });
    return results;
}

void RealClient::erase_put_session_locked(SessionState &sessions,
                                          const std::string &key) {
    sessions.put_sessions.erase(key);
    release_session_put_owner(sessions, key);
}

void RealClient::revoke_put_session_disks(
    SessionState &sessions, const std::vector<std::string> &keys,
    std::vector<tl::expected<void, ErrorCode>> &results) {
    std::vector<std::string> disk_keys;
    std::vector<size_t> disk_indices;
    {
        std::lock_guard<std::mutex> lock(sessions.mutex);
        for (size_t i = 0; i < keys.size(); ++i) {
            if (!results[i]) {
                continue;
            }
            const auto &entry = sessions.put_sessions.at(keys[i]);
            const auto &replicas = entry.replicas;
            if (entry.state == PutSessionEntry::State::kUncertainStart ||
                std::any_of(replicas.begin(), replicas.end(),
                            [](const Replica::Descriptor &replica) {
                                return replica.is_disk_replica();
                            })) {
                disk_keys.push_back(keys[i]);
                disk_indices.push_back(i);
            }
        }
    }
    if (disk_keys.empty()) {
        return;
    }

    // PutStart may allocate DISK when root_fs_dir is configured, but ranged
    // session writes only populate MEMORY. Revoke the unwritten reservation
    // explicitly: PutRevoke(ALL) deliberately excludes asynchronous DISK puts.
    // Do this before finalizing MEMORY so a failed cleanup remains retryable.
    auto responses = client_->BatchPutRevoke(disk_keys, ReplicaType::DISK);
    for (size_t j = 0; j < disk_keys.size(); ++j) {
        const size_t i = disk_indices[j];
        if (responses.size() != disk_keys.size()) {
            results[i] = tl::unexpected(ErrorCode::RPC_FAIL);
            continue;
        }
        const auto error = responses[j] ? ErrorCode::OK : responses[j].error();
        std::lock_guard<std::mutex> lock(sessions.mutex);
        if (error == ErrorCode::ILLEGAL_CLIENT) {
            // The key has a different owner now. No further revoke is safe.
            erase_put_session_locked(sessions, keys[i]);
            results[i] = tl::unexpected(error);
            continue;
        }
        if (error != ErrorCode::OK && error != ErrorCode::OBJECT_NOT_FOUND &&
            error != ErrorCode::INVALID_WRITE) {
            results[i] = tl::unexpected(error);
            continue;
        }
        // A later End/Revoke failure must not re-revoke a disk reservation
        // already released by this attempt.
        std::erase_if(sessions.put_sessions.at(keys[i]).replicas,
                      [](const Replica::Descriptor &replica) {
                          return replica.is_disk_replica();
                      });
    }
}

std::vector<int> RealClient::batch_put_session_end_impl(
    SessionState &sessions, const std::vector<std::string> &keys) {
    std::vector<tl::expected<void, ErrorCode>> results(
        keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return ToPyResults(results);
    }

    PutSessionOperation operation(sessions, keys.size());
    results = prepare_put_session_finalize(sessions, keys, operation);
    revoke_put_session_disks(sessions, keys, results);
    std::vector<std::string> end_keys;
    std::vector<size_t> end_indices;
    std::vector<char> has_nof;
    std::vector<std::string> nof_revoke_keys;
    std::vector<size_t> nof_indices;
    struct ColdEnd {
        std::string key;
        std::string endpoint;
        ColdWriteRequest request;
        size_t index;
    };
    std::vector<ColdEnd> cold_ends;
    {
        std::lock_guard<std::mutex> lock(sessions.mutex);
        for (size_t i = 0; i < keys.size(); ++i) {
            if (!results[i]) {
                continue;
            }
            const auto &session = sessions.put_sessions.at(keys[i]);
            if (session.state == PutSessionEntry::State::kRevoking ||
                session.state == PutSessionEntry::State::kUncertainStart) {
                results[i] = tl::unexpected(ErrorCode::INVALID_PARAMS);
                continue;
            }
            if (session.cold_request) {
                cold_ends.push_back({keys[i],
                                     session.replicas.front()
                                         .get_local_disk_descriptor()
                                         .transport_endpoint,
                                     *session.cold_request, i});
                continue;
            }
            if (session.replicas.empty()) {
                // An uncertain start has no descriptor proving which ranges
                // were allocated or written. Only revoke may resolve it.
                results[i] = tl::unexpected(ErrorCode::INVALID_PARAMS);
                continue;
            }
            if (session.state == PutSessionEntry::State::kMemoryFinalized) {
                nof_revoke_keys.push_back(keys[i]);
                nof_indices.push_back(i);
                continue;
            }
            bool nof = false;
            for (const auto &replica : session.replicas) {
                if (replica.is_nof_replica()) {
                    nof = true;
                    break;
                }
            }
            if (nof &&
                session.write_mode != ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA) {
                LOG(ERROR)
                    << "batch_put_session_end: key=" << keys[i]
                    << " has NoF replicas under non-flexible write mode; "
                    << "use batch_put_session_revoke";
                results[i] = tl::unexpected(ErrorCode::INVALID_PARAMS);
                continue;
            }
            end_keys.push_back(keys[i]);
            end_indices.push_back(i);
            has_nof.push_back(static_cast<char>(nof));
        }
    }
    for (const auto &cold : cold_ends) {
        auto result =
            client_requester_->cold_write_finish(cold.endpoint, cold.request);
        std::lock_guard<std::mutex> lock(sessions.mutex);
        if (result) {
            erase_put_session_locked(sessions, cold.key);
            results[cold.index] = {};
        } else {
            results[cold.index] = tl::unexpected(result.error());
            if (result.error() == ErrorCode::INVALID_WRITE) {
                auto found = sessions.put_sessions.find(cold.key);
                if (found != sessions.put_sessions.end()) {
                    found->second.state = PutSessionEntry::State::kWritable;
                }
            }
        }
    }
    if (end_keys.empty() && nof_revoke_keys.empty()) {
        return ToPyResults(results);
    }

    std::vector<ObjectMeta> end_metas;
    end_metas.reserve(end_keys.size());
    for (const auto &key : end_keys) {
        end_metas.emplace_back(ObjectMeta{key, std::nullopt});
    }
    std::vector<tl::expected<void, ErrorCode>> end_responses;
    if (!end_metas.empty()) {
        end_responses = client_->BatchPutEnd(end_metas, ReplicaType::MEMORY);
    }
    if (end_responses.size() != end_keys.size()) {
        end_responses.assign(end_keys.size(),
                             tl::unexpected(ErrorCode::RPC_FAIL));
    }

    for (size_t j = 0; j < end_keys.size(); ++j) {
        const size_t i = end_indices[j];
        if (!end_responses[j]) {
            results[i] = tl::unexpected(end_responses[j].error());
            continue;
        }
        if (has_nof[j]) {
            std::lock_guard<std::mutex> lock(sessions.mutex);
            sessions.put_sessions.at(end_keys[j]).state =
                PutSessionEntry::State::kMemoryFinalized;
            nof_revoke_keys.push_back(end_keys[j]);
            nof_indices.push_back(i);
            continue;
        }
        {
            std::lock_guard<std::mutex> lock(sessions.mutex);
            erase_put_session_locked(sessions, end_keys[j]);
        }
        results[i] = {};
    }

    if (nof_revoke_keys.empty()) {
        return ToPyResults(results);
    }

    auto nof_revoke_responses =
        client_->BatchPutRevoke(nof_revoke_keys, ReplicaType::NOF_SSD);
    if (nof_revoke_responses.size() != nof_revoke_keys.size()) {
        for (size_t k = 0; k < nof_revoke_keys.size(); ++k) {
            results[nof_indices[k]] = tl::unexpected(ErrorCode::RPC_FAIL);
        }
        return ToPyResults(results);
    }
    for (size_t k = 0; k < nof_revoke_keys.size(); ++k) {
        const size_t i = nof_indices[k];
        if (!nof_revoke_responses[k] &&
            nof_revoke_responses[k].error() != ErrorCode::OBJECT_NOT_FOUND &&
            nof_revoke_responses[k].error() != ErrorCode::INVALID_WRITE) {
            results[i] = tl::unexpected(nof_revoke_responses[k].error());
            continue;
        }
        {
            std::lock_guard<std::mutex> lock(sessions.mutex);
            erase_put_session_locked(sessions, nof_revoke_keys[k]);
        }
        results[i] = {};
    }
    return ToPyResults(results);
}

std::vector<int> RealClient::batch_put_session_revoke_impl(
    SessionState &sessions, const std::vector<std::string> &keys) {
    std::vector<tl::expected<void, ErrorCode>> results(
        keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return ToPyResults(results);
    }

    PutSessionOperation operation(sessions, keys.size());
    results = prepare_put_session_finalize(sessions, keys, operation);
    revoke_put_sessions(sessions, keys, results);
    return ToPyResults(results);
}

void RealClient::revoke_put_sessions(
    SessionState &sessions, const std::vector<std::string> &keys,
    std::vector<tl::expected<void, ErrorCode>> &results) {
    using State = PutSessionEntry::State;
    {
        std::lock_guard lock(sessions.mutex);
        for (size_t i = 0; i < keys.size(); ++i) {
            if (!results[i]) continue;
            auto &entry = sessions.put_sessions.at(keys[i]);
            if (entry.state == State::kWritable ||
                entry.state == State::kFinalizing)
                entry.state = State::kRevoking;
        }
    }
    revoke_put_session_disks(sessions, keys, results);
    std::vector<size_t> active_indices;
    active_indices.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        if (!results[i]) {
            continue;
        }
        std::optional<ColdWriteRequest> request;
        std::string endpoint;
        {
            std::lock_guard<std::mutex> lock(sessions.mutex);
            auto found = sessions.put_sessions.find(keys[i]);
            if (found == sessions.put_sessions.end()) {
                continue;
            }
            if (found->second.cold_request) {
                request = found->second.cold_request;
                endpoint = found->second.replicas.front()
                               .get_local_disk_descriptor()
                               .transport_endpoint;
            }
        }
        if (request) {
            auto cancelled =
                client_requester_->cold_write_cancel(endpoint, *request);
            if (!cancelled) {
                if (cancelled.error() == ErrorCode::ILLEGAL_CLIENT) {
                    std::lock_guard lock(sessions.mutex);
                    erase_put_session_locked(sessions, keys[i]);
                }
                results[i] = tl::unexpected(cancelled.error());
                continue;
            }
        }
        active_indices.push_back(i);
    }
    if (active_indices.empty()) {
        return;
    }

    // ALL does not cover DISK or LOCAL_DISK. A lost Start reply has
    // no replica descriptors, so probe both before revoking foreground data.
    for (const auto type :
         {ReplicaType::LOCAL_DISK, ReplicaType::ALL, ReplicaType::NOF_SSD}) {
        std::vector<std::string> typed_keys;
        std::vector<size_t> typed_indices;
        {
            std::lock_guard<std::mutex> lock(sessions.mutex);
            for (const size_t i : active_indices) {
                if (!results[i]) continue;
                auto it = sessions.put_sessions.find(keys[i]);
                if (it == sessions.put_sessions.end()) continue;
                const auto &entry = it->second;
                if (type == ReplicaType::LOCAL_DISK) {
                    if (entry.state != State::kUncertainStart &&
                        !std::any_of(entry.replicas.begin(),
                                     entry.replicas.end(), [](const auto &r) {
                                         return r.is_local_disk_replica();
                                     }))
                        continue;
                } else if ((type == ReplicaType::NOF_SSD) !=
                           (entry.state == State::kMemoryFinalized)) {
                    continue;
                }
                typed_keys.push_back(keys[i]);
                typed_indices.push_back(i);
            }
        }
        if (typed_keys.empty()) {
            continue;
        }
        if ((type == ReplicaType::ALL || type == ReplicaType::LOCAL_DISK) &&
            client_->GetHotCache()) {
            client_->GetHotCache()->RemoveHotKeys(typed_keys);
        }
        auto responses = client_->BatchPutRevoke(typed_keys, type);
        std::lock_guard<std::mutex> lock(sessions.mutex);
        for (size_t j = 0; j < typed_keys.size(); ++j) {
            const size_t i = typed_indices[j];
            if (responses.size() != typed_keys.size()) {
                results[i] = tl::unexpected(ErrorCode::RPC_FAIL);
                continue;
            }
            auto it = sessions.put_sessions.find(typed_keys[j]);
            if (it == sessions.put_sessions.end()) {
                results[i] = {};
                continue;
            }
            const auto error =
                responses[j] ? ErrorCode::OK : responses[j].error();
            if (type == ReplicaType::ALL && error == ErrorCode::INVALID_WRITE &&
                it->second.write_mode ==
                    ReplicaWriteMode::FLEXIBLE_DUAL_REPLICA) {
                // A lost MEMORY End reply can leave a completed MEMORY and
                // a PROCESSING NoF. ALL rejects that pair; retry NoF only.
                it->second.state = PutSessionEntry::State::kMemoryFinalized;
                continue;
            }
            if (error != ErrorCode::OK &&
                error != ErrorCode::OBJECT_NOT_FOUND &&
                error != ErrorCode::INVALID_WRITE) {
                results[i] = tl::unexpected(error);
                if (error != ErrorCode::ILLEGAL_CLIENT) continue;
            } else {
                results[i] = {};
            }
            if (type == ReplicaType::LOCAL_DISK &&
                it->second.state == State::kUncertainStart &&
                error != ErrorCode::ILLEGAL_CLIENT &&
                error != ErrorCode::OBJECT_NOT_FOUND)
                continue;
            erase_put_session_locked(sessions, typed_keys[j]);
        }
    }
}

std::vector<int> RealClient::batch_upsert_from_multi_buffers(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &sizes,
    const ReplicateConfig &config) {
    return batch_upsert_from_multi_buffers(keys, all_buffers, sizes, config,
                                           false);
}

std::vector<int> RealClient::batch_upsert_from_multi_buffers(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &sizes,
    const ReplicateConfig &config, bool stage_nonlocal) {
    auto internal_results =
        execute_timed_operation<std::vector<tl::expected<void, ErrorCode>>>(
            [&]() {
                return batch_upsert_from_multi_buffers_internal(
                    keys, all_buffers, sizes, config, stage_nonlocal);
            },
            [this](const auto &) { return client_ != nullptr; },
            [&](uint64_t latency_us, const auto &ret) {
                auto py_results = ToPyResults(ret);
                client_->ObserveTransferOperation(
                    TransferOperationKind::kWrite,
                    "batch_upsert_from_multi_buffers",
                    sum_successful_nested_sizes(py_results, sizes), latency_us);
            });
    return ToPyResults(internal_results);
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_upsert_from_multi_buffers_internal(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const ReplicateConfig &config, bool stage_nonlocal) {
    return BatchWriteFromMultiBuffers(client_, keys, all_buffers, all_sizes,
                                      config, client_buffer_allocator_,
                                      stage_nonlocal, &Client::BatchUpsert);
}

std::vector<tl::expected<void, ErrorCode>>
RealClient::batch_put_from_multi_buffers_internal(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    const ReplicateConfig &config, bool stage_nonlocal) {
    return BatchWriteFromMultiBuffers(client_, keys, all_buffers, all_sizes,
                                      config, client_buffer_allocator_,
                                      stage_nonlocal, &Client::BatchPut);
}

std::vector<int> RealClient::batch_get_into_multi_buffers(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    bool prefer_alloc_in_same_node) {
    auto internal_results =
        execute_timed_operation<std::vector<tl::expected<int64_t, ErrorCode>>>(
            [&]() {
                return batch_get_into_multi_buffers_internal(
                    keys, all_buffers, all_sizes, prefer_alloc_in_same_node);
            },
            [this](const auto &) { return client_ != nullptr; },
            [&](uint64_t latency_us, const auto &ret) {
                std::vector<int> py_results;
                py_results.reserve(ret.size());
                for (const auto &item : ret) {
                    py_results.push_back(to_py_ret(item));
                }
                client_->ObserveTransferOperation(
                    TransferOperationKind::kRead,
                    "batch_get_into_multi_buffers",
                    sum_positive_results(py_results), latency_us);
            });
    std::vector<int> results;
    results.reserve(internal_results.size());

    for (const auto &result : internal_results) {
        results.push_back(to_py_ret(result));
    }
    return results;
}

void RealClient::KickPrefetchForDiskHeadedKeys(
    const std::vector<std::string> &keys,
    const std::vector<tl::expected<QueryResult, ErrorCode>> &query_results,
    const std::unordered_set<std::string> &local_endpoints) {
    if (!enable_ssd_prefetch_ || !prefetcher_) {
        return;
    }
    std::vector<std::string> disk_keys;
    disk_keys.reserve(keys.size());
    for (size_t i = 0; i < keys.size(); ++i) {
        if (!query_results[i] || query_results[i].value().replicas.empty()) {
            continue;
        }
        const auto *best = SelectBestReplica(query_results[i].value().replicas,
                                             local_endpoints);
        if (best != nullptr && best->is_local_disk_replica()) {
            disk_keys.push_back(keys[i]);
        }
    }
    if (disk_keys.empty()) {
        return;
    }
    // Without this kick, a request whose exist-triggered promotion was
    // dropped by a saturated backoff window pays the SSD read with no retry.
    VLOG(1) << "SSD prefetch: get-side kick, disk_keys=" << disk_keys.size()
            << ", in_cooldown=" << prefetcher_->throttle()->inCooldown();
    prefetcher_->TriggerPrefetch(disk_keys, /*ignore_cooldown=*/true);
}

std::vector<tl::expected<int64_t, ErrorCode>>
RealClient::batch_get_into_multi_buffers_internal(
    const std::vector<std::string> &keys,
    const std::vector<std::vector<void *>> &all_buffers,
    const std::vector<std::vector<size_t>> &all_sizes,
    bool prefer_alloc_in_same_node, bool stage_nof_device_reads) {
    // Validate preconditions
    if (!client_) {
        LOG(ERROR) << "Client is not initialized";
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }
    const bool group_by_target = GroupMultiBufferTransfers(
        client_->GetProtocol(), prefer_alloc_in_same_node);

    if (keys.size() != all_buffers.size() || keys.size() != all_sizes.size()) {
        LOG(ERROR) << "Input vector sizes mismatch: keys=" << keys.size()
                   << ", buffers=" << all_buffers.size()
                   << ", sizes=" << all_sizes.size();
        return std::vector<tl::expected<int64_t, ErrorCode>>(
            keys.size(), tl::unexpected(ErrorCode::INVALID_PARAMS));
    }

    const size_t num_keys = keys.size();
    std::vector<tl::expected<int64_t, ErrorCode>> results;
    results.reserve(num_keys);
    if (num_keys == 0) {
        return results;
    }
    // Query metadata for all keys
    const auto query_results = client_->BatchQuery(keys);
    // Process each key individually and prepare for batch transfer
    struct ValidKeyInfo {
        std::string key;
        size_t original_index;
        QueryResult query_result;
        std::vector<Slice> slices;
        uint64_t total_size;
    };

    struct DiskKeyInfo {
        std::string key;
        size_t original_index;
        QueryResult query_result;
        std::vector<void *> buffers;
        std::vector<size_t> sizes;
        uint64_t total_size;
        Replica::Descriptor replica;
        bool is_local_disk;  // true=LOCAL_DISK (offload RPC), false=DISK/DFS
                             // (BatchGet)
    };

    // A duplicate of a disk/offload key: not transferred itself, receives the
    // first occurrence's verified bytes in the fan-out passes below.
    struct DuplicateDiskOp {
        size_t original_index;
        std::string key;
        std::vector<void *> buffers;
        std::vector<size_t> sizes;
        uint64_t total_size;
    };

    std::vector<ValidKeyInfo> valid_operations;
    std::unordered_map<std::string, DiskKeyInfo> valid_local_disk_ops;
    std::vector<DuplicateDiskOp> duplicate_disk_ops;
    valid_operations.reserve(num_keys);
    auto local_endpoints = client_->GetLocalEndpoints();
    KickPrefetchForDiskHeadedKeys(keys, query_results, local_endpoints);
    for (size_t i = 0; i < num_keys; ++i) {
        const auto &key = keys[i];
        // Handle query failures
        if (!query_results[i]) {
            const auto error = query_results[i].error();
            results.emplace_back(tl::unexpected(error));
            if (error != ErrorCode::OBJECT_NOT_FOUND) {
                LOG(ERROR) << "Query failed for key '" << key
                           << "': " << toString(error);
            }
            continue;
        }
        // Validate replica list
        const auto &query_result_values = query_results[i].value();
        if (query_result_values.replicas.empty()) {
            LOG(ERROR) << "Empty replica list for key: " << key;
            results.emplace_back(tl::unexpected(ErrorCode::INVALID_REPLICA));
            continue;
        }
        // Select best replica: prefer local MEMORY, any MEMORY, local NOF,
        // any NOF, LOCAL_DISK, DFS, then DISK. Master may return multiple
        // replicas in any order, so always scan.
        const auto *best_replica =
            SelectBestReplica(query_result_values.replicas, local_endpoints);
        if (!best_replica) {
            LOG(ERROR) << "No usable replica for key: " << key;
            results.emplace_back(tl::unexpected(ErrorCode::INVALID_REPLICA));
            continue;
        }
        const auto replica = *best_replica;
        uint64_t total_size = calculate_total_size(replica);
        const auto &sizes = all_sizes[i];
        uint64_t dst_total_size = 0;
        for (auto &size : sizes) {
            dst_total_size += size;
        }
        if (dst_total_size < total_size) {
            LOG(ERROR) << "Buffer too small for key '" << key
                       << "': required=" << total_size
                       << ", available=" << dst_total_size;
            results.emplace_back(tl::unexpected(ErrorCode::INVALID_PARAMS));
            continue;
        }
        // Create slices for this key's buffer
        const auto &buffers = all_buffers[i];
        std::vector<Slice> key_slices;
        key_slices.reserve(buffers.size());
        // The file-backed path already reads into a registered, contiguous
        // host allocation and scatters to the exact destination slices.
        const bool stage_nof =
            stage_nof_device_reads && replica.is_nof_replica();
        if (stage_nof && !client_buffer_allocator_) {
            results.emplace_back(
                tl::unexpected(ErrorCode::NO_AVAILABLE_HANDLE));
            continue;
        }
        if (replica.is_memory_replica() ||
            (replica.is_nof_replica() && !stage_nof) ||
            replica.is_shared_kv_replica() ||
            (replica.is_dfs_replica() &&
             can_use_direct_dfs_read(replica, buffers))) {
            // Pass caller buffers directly to Client::BatchGet.
            for (size_t j = 0; j < buffers.size(); ++j) {
                key_slices.emplace_back(Slice{buffers[j], sizes[j]});
            }
        } else if (stage_nof || replica.is_local_disk_replica() ||
                   replica.is_disk_replica() || replica.is_dfs_replica()) {
            // LOCAL_DISK: GPU buffers passed directly as scatter-gather slices
            // (zero-copy). DISK/DFS use a contiguous temp buffer at read time.
            if (valid_local_disk_ops.count(key)) {
                // Duplicate key: the first occurrence stays the transfer
                // primary; its verified bytes fan out to this duplicate's
                // buffers in the read paths below.
                duplicate_disk_ops.push_back(
                    DuplicateDiskOp{.original_index = i,
                                    .key = key,
                                    .buffers = all_buffers[i],
                                    .sizes = all_sizes[i],
                                    .total_size = total_size});
                results.emplace_back(static_cast<int64_t>(total_size));
                continue;
            }
            valid_local_disk_ops.emplace(
                key,
                DiskKeyInfo{.key = key,
                            .original_index = i,
                            .query_result = std::move(query_result_values),
                            .buffers = all_buffers[i],
                            .sizes = all_sizes[i],
                            .total_size = total_size,
                            .replica = replica,
                            .is_local_disk = replica.is_local_disk_replica()});
            results.emplace_back(static_cast<int64_t>(total_size));
            continue;
        } else {
            LOG(ERROR) << "Unsupported replica type for key: " << key;
            results.emplace_back(tl::unexpected(ErrorCode::INVALID_PARAMS));
            continue;
        }

        valid_operations.push_back(
            {.key = key,
             .original_index = i,
             .query_result = FilterQueryResult(query_result_values, replica),
             .slices = std::move(key_slices),
             .total_size = total_size});
        // Set success result (actual bytes transferred)
        results.emplace_back(static_cast<int64_t>(total_size));
    }
    // Early return if no valid operations
    if (valid_operations.empty() && valid_local_disk_ops.empty()) {
        return results;
    }

    // ---- Memory/NOF replica: existing BatchGet path ----
    if (!valid_operations.empty()) {
        std::vector<std::string> batch_keys;
        std::vector<QueryResult> batch_query_results;
        std::unordered_map<std::string, std::vector<Slice>> batch_slices;
        batch_keys.reserve(valid_operations.size());
        batch_query_results.reserve(valid_operations.size());
        // The slice map is keyed by string, so duplicate keys would collapse
        // onto one destination. Transfer each unique key once (first
        // occurrence as primary) and fan the verified bytes out locally.
        const auto dedup = PlanDuplicateKeys(valid_operations);
        for (const size_t op_idx : dedup.primaries) {
            const auto &op = valid_operations[op_idx];
            batch_keys.push_back(op.key);
            batch_query_results.push_back(op.query_result);
            batch_slices[op.key] = op.slices;
        }

        auto batch_get_results = client_->BatchGet(
            batch_keys, batch_query_results, batch_slices, group_by_target);

        for (size_t j = 0; j < batch_get_results.size(); ++j) {
            const auto &op = valid_operations[dedup.primaries[j]];
            if (!batch_get_results[j]) {
                const auto error = batch_get_results[j].error();
                LOG(ERROR) << "BatchGet failed for key '" << op.key
                           << "': " << toString(error);
                results[op.original_index] = tl::unexpected(error);
            }
        }

        std::vector<DuplicateFanOutJob> dup_jobs;
        for (const auto &[dup_idx, primary_idx] : dedup.duplicates) {
            const auto &dup_op = valid_operations[dup_idx];
            const auto &primary_op = valid_operations[primary_idx];
            dup_jobs.push_back(DuplicateFanOutJob{
                .dup_result_index = dup_op.original_index,
                .primary_result_index = primary_op.original_index,
                .key = dup_op.key,
                .dup_bytes = dup_op.total_size,
                .primary_bytes = primary_op.total_size,
                .copy = [dst = dup_op.slices, src = primary_op.slices,
                         size = dup_op.total_size, key = dup_op.key]() {
                    return CopySlicesMaybeDevice(
                        dst, src, size, "duplicate fan-out, key: " + key);
                }});
        }
        FanOutDuplicates(dup_jobs, results);
    }

    // ---- LOCAL_DISK / file-backed replica read paths ----
    if (!valid_local_disk_ops.empty()) {
        // LOCAL_DISK: pass user GPU buffers directly as scatter-gather slices.
        // vLLM pre-registers all GPU KV-cache memory with TransferEngine via
        // register_buffer(), so the offload RDMA can scatter the on-disk blob
        // into non-contiguous per-layer GPU destinations natively — no temp
        // CPU buffer or H2D copy needed.
        {
            std::unordered_map<
                std::string,
                std::unordered_map<std::string, std::vector<Slice>>>
                offload_objects;

            for (auto &[key, op] : valid_local_disk_ops) {
                if (!op.is_local_disk) continue;
                const auto &replica = op.replica;
                if (!replica.is_local_disk_replica()) {
                    LOG(ERROR)
                        << "No LOCAL_DISK replica found for key: " << key;
                    results[op.original_index] =
                        tl::make_unexpected(ErrorCode::INVALID_REPLICA);
                    continue;
                }
                std::vector<Slice> user_slices;
                user_slices.reserve(op.buffers.size());
                size_t slice_total = 0;
                for (size_t j = 0; j < op.buffers.size(); ++j) {
                    user_slices.push_back(Slice{op.buffers[j], op.sizes[j]});
                    slice_total += op.sizes[j];
                }
                if (slice_total < op.total_size) {
                    LOG(ERROR) << "Slice size too small for key " << key
                               << ": slices=" << slice_total
                               << ", total=" << op.total_size;
                    results[op.original_index] =
                        tl::make_unexpected(ErrorCode::INVALID_PARAMS);
                    continue;
                }
                offload_objects[replica.get_local_disk_descriptor()
                                    .transport_endpoint]
                    .emplace(key, std::move(user_slices));
            }

            const auto lease_expired =
                [&valid_local_disk_ops](const std::string &key) {
                    return IsLocalDiskMasterLeaseExpired(
                        valid_local_disk_ops.at(key).query_result, key);
                };
            for (auto &[endpoint, objects] : offload_objects) {
                if (objects.empty()) continue;
                const auto read =
                    read_local_disk_objects(endpoint, objects, lease_expired);
                // On success: results[original_index] was already pre-filled
                // with total_size when valid_local_disk_ops was built; nothing
                // to update. Only overwrite on failure.
                for (auto &[key, slices] : objects) {
                    auto disk_it = valid_local_disk_ops.find(key);
                    if (disk_it == valid_local_disk_ops.end()) continue;
                    auto &op = disk_it->second;
                    if (auto failed = read.failed_keys.find(key);
                        failed != read.failed_keys.end()) {
                        LOG(ERROR) << "SSD read failed for key '" << key
                                   << "': " << toString(failed->second);
                        results[op.original_index] =
                            tl::make_unexpected(failed->second);
                        continue;
                    }
                    auto checksum_result = client_->VerifyObjectChecksum(
                        key, slices, op.total_size,
                        op.query_result.object_checksum);
                    if (!checksum_result) {
                        results[op.original_index] =
                            tl::make_unexpected(checksum_result.error());
                        continue;
                    }
                    if (!read.lease_checked &&
                        IsLocalDiskMasterLeaseExpired(op.query_result, key)) {
                        results[op.original_index] =
                            tl::make_unexpected(ErrorCode::LEASE_EXPIRED);
                    }
                }
            }

            // Fan verified LOCAL_DISK primary bytes out to duplicate
            // destination buffer lists.
            std::vector<DuplicateFanOutJob> dup_jobs;
            for (const auto &dup : duplicate_disk_ops) {
                const auto &primary_op = valid_local_disk_ops.at(dup.key);
                if (!primary_op.is_local_disk) continue;
                dup_jobs.push_back(DuplicateFanOutJob{
                    .dup_result_index = dup.original_index,
                    .primary_result_index = primary_op.original_index,
                    .key = dup.key,
                    .dup_bytes = dup.total_size,
                    .primary_bytes = primary_op.total_size,
                    .copy = [dst = SlicesFromBuffers(dup.buffers, dup.sizes),
                             src = SlicesFromBuffers(primary_op.buffers,
                                                     primary_op.sizes),
                             size = dup.total_size, key = dup.key]() {
                        return CopySlicesMaybeDevice(
                            dst, src, size,
                            "duplicate SSD fan-out, key: " + key);
                    }});
            }
            FanOutDuplicates(dup_jobs, results);
        }

        // DISK/DFS: one batched BatchGet into temp buffers, then scatter.
        {
            // Scatter temp buffer -> user multi_buffers (GPU or host).
            // Returns false and sets results[original_index] on error.
            auto scatter_to_buffers = [&](const std::string &key, char *src,
                                          const DiskKeyInfo &op) -> bool {
                size_t offset = 0;
                for (size_t j = 0; j < op.buffers.size(); ++j) {
                    if (offset >= op.total_size) break;
                    size_t sz =
                        std::min(op.sizes[j],
                                 static_cast<size_t>(op.total_size - offset));
                    void *dst = op.buffers[j];
                    const char *replica_type =
                        op.replica.is_dfs_replica()   ? "DFS"
                        : op.replica.is_nof_replica() ? "NoF"
                                                      : "DISK";
                    if (auto r = scatter_host_to_maybe_device(
                            dst, src + offset, sz,
                            std::string(replica_type) +
                                " scatter, key: " + key);
                        !r) {
                        results[op.original_index] =
                            tl::make_unexpected(r.error());
                        return false;
                    }
                    offset += sz;
                }
                return true;
            };

            std::vector<std::string> disk_batch_keys;
            std::vector<QueryResult> disk_batch_qrs;
            std::unordered_map<std::string, std::vector<Slice>>
                disk_batch_slices;
            std::vector<std::string> disk_key_order;
            std::unordered_map<std::string, std::unique_ptr<BufferHandle>>
                temp_handles;

            for (auto &[key, op] : valid_local_disk_ops) {
                if (op.is_local_disk) continue;
                const auto &replica = op.replica;
                const char *replica_type = replica.is_dfs_replica()   ? "DFS"
                                           : replica.is_nof_replica() ? "NoF"
                                                                      : "DISK";
                auto alloc_result =
                    client_buffer_allocator_->allocate(op.total_size);
                if (!alloc_result) {
                    LOG(ERROR)
                        << "Failed to allocate temp buffer for " << replica_type
                        << " read, key: " << key << ", size: " << op.total_size;
                    results[op.original_index] =
                        tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
                    continue;
                }
                auto handle =
                    std::make_unique<BufferHandle>(std::move(*alloc_result));
                std::vector<Slice> disk_slices;
                allocateSlices(disk_slices, replica, handle->ptr());
                disk_batch_keys.push_back(key);
                disk_batch_qrs.push_back(
                    FilterQueryResult(op.query_result, replica));
                disk_batch_slices[key] = std::move(disk_slices);
                disk_key_order.push_back(key);
                temp_handles.emplace(key, std::move(handle));
            }

            if (!disk_batch_keys.empty()) {
                auto disk_results =
                    client_->BatchGet(disk_batch_keys, disk_batch_qrs,
                                      disk_batch_slices, group_by_target);

                for (size_t di = 0; di < disk_key_order.size(); ++di) {
                    const auto &key = disk_key_order[di];
                    auto &op = valid_local_disk_ops.at(key);
                    auto handle_it = temp_handles.find(key);
                    const char *replica_type =
                        op.replica.is_dfs_replica()   ? "DFS"
                        : op.replica.is_nof_replica() ? "NoF"
                                                      : "DISK";
                    if (!disk_results[di]) {
                        LOG(ERROR)
                            << replica_type << " BatchGet failed for key '"
                            << key
                            << "': " << toString(disk_results[di].error());
                        results[op.original_index] =
                            tl::make_unexpected(disk_results[di].error());
                        continue;
                    }
                    if (!scatter_to_buffers(
                            key, static_cast<char *>(handle_it->second->ptr()),
                            op))
                        continue;
                }
            }

            // Fan the primary's verified temp bytes out to duplicate
            // destination buffer lists (device-aware, same as primaries).
            std::vector<DuplicateFanOutJob> dup_jobs;
            for (const auto &dup : duplicate_disk_ops) {
                const auto &primary_op = valid_local_disk_ops.at(dup.key);
                if (primary_op.is_local_disk) continue;
                dup_jobs.push_back(DuplicateFanOutJob{
                    .dup_result_index = dup.original_index,
                    .primary_result_index = primary_op.original_index,
                    .key = dup.key,
                    .dup_bytes = dup.total_size,
                    .primary_bytes = primary_op.total_size,
                    .copy = [&temp_handles,
                             dst = SlicesFromBuffers(dup.buffers, dup.sizes),
                             size = dup.total_size, key = dup.key,
                             is_dfs = primary_op.replica.is_dfs_replica()]()
                        -> tl::expected<void, ErrorCode> {
                        auto handle_it = temp_handles.find(key);
                        if (handle_it == temp_handles.end()) {
                            return tl::make_unexpected(
                                ErrorCode::NO_AVAILABLE_HANDLE);
                        }
                        return CopySlicesMaybeDevice(
                            dst,
                            {Slice{handle_it->second->ptr(),
                                   static_cast<size_t>(size)}},
                            size,
                            std::string(is_dfs ? "DFS" : "DISK") +
                                " duplicate read, key: " + key);
                    }});
            }
            FanOutDuplicates(dup_jobs, results);
            // temp_handles: BufferHandle RAII releases allocator memory
        }
    }

    return results;
}

RealClient::DummyRegistrationGuard::DummyRegistrationGuard(
    RealClient &owner, const UUID &client_id)
    : owner_(owner), client_id_(client_id) {
    std::lock_guard<std::mutex> lock(owner_.dummy_heartbeat_mutex_);
    ++owner_.pending_dummy_registrations_[client_id_];
}

RealClient::DummyRegistrationGuard::~DummyRegistrationGuard() {
    std::lock_guard<std::mutex> lock(owner_.dummy_heartbeat_mutex_);
    auto it = owner_.pending_dummy_registrations_.find(client_id_);
    if (--it->second == 0) owner_.pending_dummy_registrations_.erase(it);
}

void RealClient::DummyRegistrationGuard::mark_registered(bool is_local_buffer) {
    std::lock_guard<std::mutex> lock(owner_.dummy_heartbeat_mutex_);
    if (owner_.dummy_ping_client_.expired()) return;
    // setup_dummy registers its local/control buffer synchronously before
    // starting heartbeats. Recognize that first registration without forcing
    // a reconnect during normal startup. A late data-buffer registration after
    // expiry must still request the complete set. Reconnect registrations keep
    // the notification already consumed by the preceding NEED_REMOUNT ping.
    const auto now = std::chrono::steady_clock::now();
    auto it = owner_.dummy_heartbeats_
                  .try_emplace(client_id_,
                               DummyClientHeartbeat{now, !is_local_buffer})
                  .first;
    it->second.last_seen = now;
    it->second.allow_empty_context = false;
}

tl::expected<PingResponse, ErrorCode> RealClient::ping(const UUID &client_id) {
    bool healthy;
    bool needs_remount;
    {
        std::lock_guard<std::mutex> lock(dummy_heartbeat_mutex_);
        // Finish this atomic health read under the lifetime gate: teardown
        // must not release segment memory while a ping keeps Client alive.
        auto client = dummy_ping_client_.lock();
        if (!client) return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        healthy = client->is_ping_healthy();
        auto [it, inserted] = dummy_heartbeats_.try_emplace(client_id);
        it->second.last_seen = std::chrono::steady_clock::now();
        if (inserted) it->second.allow_empty_context = true;
        needs_remount = inserted || it->second.needs_remount;
        // Existing dummy clients synchronously re-register all buffers after
        // a non-OK ping, then ping again to acknowledge recovery (also with
        // zero buffers). A lost response causes the same reconnect path.
        it->second.needs_remount = false;
    }
    ClientStatus client_status =
        healthy ? ClientStatus::OK : ClientStatus::UNDEFINED;
    if (needs_remount) {
        client_status = ClientStatus::NEED_REMOUNT;
        LOG(INFO) << "client_id=" << client_id << ", action=need_remount";
    }
    return PingResponse(view_version_, client_status);
}

tl::expected<std::pair<UUID, PingResponse>, ErrorCode>
RealClient::ping_persistent_dummy(const UUID &client_id,
                                  bool establish_context) {
    const auto remount = std::make_pair(
        daemon_id_, PingResponse(view_version_, ClientStatus::NEED_REMOUNT));
    if (establish_context) {
        DummyRegistrationGuard registration(*this, client_id);
        std::unique_lock lock(dummy_client_mutex_);
        if (closed_.load() || !client_)
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        auto &context = shm_contexts_[client_id];
        if (context.sessions_closing) return remount;
        registration.mark_registered(true);
        std::lock_guard heartbeat_lock(dummy_heartbeat_mutex_);
        auto it = dummy_heartbeats_.find(client_id);
        if (it == dummy_heartbeats_.end()) return remount;
        it->second.persistent = true;
    } else {
        // Regular pings must progress while a registration or drain blocks.
        std::lock_guard heartbeat_lock(dummy_heartbeat_mutex_);
        auto it = dummy_heartbeats_.find(client_id);
        if (it == dummy_heartbeats_.end() || !it->second.persistent)
            return remount;
    }
    auto response = ping(client_id);
    if (!response) return tl::unexpected(response.error());
    return std::make_pair(daemon_id_, *response);
}

void RealClient::run_dummy_client_monitor_tick() {
    const auto ttl = std::chrono::seconds(dummy_client_live_ttl_sec_);
    // CUDA imports with unfinished DMA must outlive their sessions. Retry
    // only entries still sealed under the same table pin. A reconnect can
    // reuse the UUID but must never inherit an old cleanup request.
    std::vector<UUID> sealed;
    {
        std::shared_lock lock(dummy_client_mutex_);
        for (const auto &[id, context] : shm_contexts_) {
            if (context.sessions_closing) sealed.push_back(id);
        }
    }
    for (const auto &id : sealed) {
        std::shared_lock lock(dummy_client_mutex_);
        auto it = shm_contexts_.find(id);
        if (it == shm_contexts_.end() || !it->second.sessions_closing) continue;
        {
            std::shared_lock io_lock(it->second.io_mutex, std::try_to_lock);
            if (!io_lock.owns_lock() || it->second.sessions) continue;
        }
        std::unique_ptr<SessionState> detached;
        (void)unmap_shm_locked(id, lock, detached);
    }
    std::vector<UUID> expired_clients;
    {
        std::lock_guard<std::mutex> lock(dummy_heartbeat_mutex_);
        const auto now = std::chrono::steady_clock::now();
        for (const auto &[id, heartbeat] : dummy_heartbeats_) {
            if (now - heartbeat.last_seen > ttl &&
                !pending_dummy_registrations_.contains(id)) {
                expired_clients.push_back(id);
            }
        }
    }
    for (const auto &client_id : expired_clients) {
        try_expire_dummy_client(client_id);
    }
    (void)retry_closing_sessions(false);
}

bool RealClient::try_expire_dummy_client(const UUID &client_id) {
    bool expired = false;
    (void)unmap_dummy_client(client_id, globalConfig().ascend_agent_mode, true,
                             expired);
    return expired;
}

tl::expected<void, ErrorCode> RealClient::unmap_dummy_client(
    const UUID &client_id, bool ascend, bool expire, bool &expired) {
    RpcDrainGuard::ScopedCall active(session_cleanup_drain_);
    if (!active.ok()) return tl::unexpected(ErrorCode::RPC_FAIL);
    std::unique_ptr<SessionState> retiring;
    tl::expected<void, ErrorCode> unmapped;
    {
        std::unique_lock exclusive(dummy_client_mutex_, std::defer_lock);
        std::shared_lock shared(dummy_client_mutex_, std::defer_lock);
        if (ascend)
            exclusive.lock();
        else
            shared.lock();
        if (expire) {
            const auto ttl = std::chrono::seconds(dummy_client_live_ttl_sec_);
            std::lock_guard<std::mutex> lock(dummy_heartbeat_mutex_);
            const auto now = std::chrono::steady_clock::now();
            auto it = dummy_heartbeats_.find(client_id);
            // A ping or registration may have arrived while we waited for
            // the SHM lock. Commit expiry only after checking again.
            if (it == dummy_heartbeats_.end() ||
                pending_dummy_registrations_.contains(client_id) ||
                now - it->second.last_seen <= ttl) {
                return {};
            }
            LOG(INFO) << "client_id=" << client_id
                      << ", action=client_expired, last_activity_ms="
                      << std::chrono::duration_cast<std::chrono::milliseconds>(
                             now - it->second.last_seen)
                             .count();
            // Unknown clients get NEED_REMOUNT on their next ping. No
            // tombstones are needed for clients that never return.
            dummy_heartbeats_.erase(it);
        }

        expired = expire;
        unmapped = ascend ? ascend_unmap_shm_locked(client_id, retiring)
                          : unmap_shm_locked(client_id, shared, retiring);
    }
    // No table, registration, or I/O locks may span a remote revoke.
    if (retiring) {
        auto result = cleanup_detached_sessions({std::move(retiring)});
        if (unmapped && result != ErrorCode::OK) return tl::unexpected(result);
    }
    return unmapped;
}

int RealClient::start_dummy_client_monitor() {
    // Start client monitor timer in all modes so TTL/heartbeat works
    dummy_client_monitor_scheduler_.Stop();
    dummy_client_monitor_timer_ = dummy_client_monitor_scheduler_.CreateTimer(
        [this](TimerScheduler::Timer &self) {
            run_dummy_client_monitor_tick();
            self.Enable(std::chrono::milliseconds(kDummyClientMonitorSleepMs));
        });
    dummy_client_monitor_timer_->Enable();
    dummy_client_monitor_scheduler_.Start();
    LOG(INFO) << "start dummy_client_monitor_thread";
    return 0;
}

void RealClient::stop_dummy_client_monitor() {
    if (dummy_client_monitor_scheduler_.IsRunning()) {
        dummy_client_monitor_scheduler_.Stop();
        dummy_client_monitor_timer_.reset();
        LOG(INFO) << "dummy_client_monitor_thread stopped";
    }
}
int RealClient::start_ipc_server() {
    uds_acceptor_ = std::make_unique<UdsAcceptor>(ipc_socket_path_);
    uds_acceptor_->registerHandler([this](UdsConnection &connection) {
        auto timeout_result = connection.setRecvTimeout(kIpcRequestRecvTimeout);
        if (!timeout_result) {
            LOG(ERROR) << timeout_result.error();
            return;
        }

        IpcRequestType req_type;
        if (connection.recvRaw(&req_type, sizeof(req_type)) != 0) {
            LOG(ERROR) << "Failed to read IPC request type";
            return;
        }

        if (req_type == IPC_SHM_REGISTER) {
            handle_ipc_shm_register(connection);
        } else if (req_type == IPC_SHM_FD_REQUEST) {
            handle_ipc_shm_fd_request(connection);
        } else if (req_type == IPC_CUDA_REGISTER ||
                   req_type == IPC_CUDA_UNREGISTER ||
                   req_type == IPC_CUDA_UNMAP_CLIENT) {
            handle_ipc_cuda_request(connection, req_type);
        } else {
            LOG(ERROR) << "Unknown IPC request type: " << req_type;
        }
    });
    int backlog = UdsAcceptor::kDefaultListenBacklog;
    if (auto value = Environ::Process().Get("MOONCAKE_UDS_LISTEN_BACKLOG")) {
        auto parsed = TryParseEnvironmentValue<int>(*value);
        if (parsed && *parsed > 0) {
            backlog = *parsed;
        } else {
            LOG(WARNING) << "Invalid MOONCAKE_UDS_LISTEN_BACKLOG; using "
                         << backlog;
        }
    }
    auto start_result = uds_acceptor_->start(backlog);
    if (!start_result) {
        LOG(ERROR) << start_result.error();
        uds_acceptor_.reset();
        return -1;
    }
    return 0;
}

int RealClient::stop_ipc_server() {
    if (uds_acceptor_) {
        uds_acceptor_->stop();
        uds_acceptor_.reset();
        cuda_ipc_workers_.reset();
    }
    return 0;
}

void RealClient::handle_ipc_cuda_request(UdsConnection &connection,
                                         IpcRequestType type) {
    CudaRegisterRequest request{};
    int fd = -1;
    if (type == IPC_CUDA_REGISTER) {
        fd = connection.recvFd(&request, sizeof(request));
        if (fd < 0) return;
    } else if (connection.recvRaw(&request, sizeof(request)) != 0) {
        return;
    }
    const UUID client_id{request.client_id_first, request.client_id_second};
    if (daemon_id_ != UUID{request.daemon_id_first, request.daemon_id_second}) {
        if (fd >= 0) ::close(fd);
        int status = toInt(ErrorCode::CUDA_BUFFER_IN_USE);
        (void)connection.sendRaw(&status, sizeof(status));
        return;
    }
    if (!cuda_ipc_workers_)
        cuda_ipc_workers_ = std::make_unique<CudaIpcWorkers>();
    auto work = [this, client_id, type, request, fd,
                 reply = std::move(connection)]() mutable {
        tl::expected<void, ErrorCode> result;
        if (type == IPC_CUDA_REGISTER) {
            result = register_cuda_buffer_with_fd(
                request.dummy_addr, request.handle, client_id, fd);
            ::close(fd);
        } else if (type == IPC_CUDA_UNREGISTER) {
            result = unregister_cuda_buffer_internal(request.dummy_addr,
                                                     request.handle, client_id);
        } else {
            result = unmap_shm_internal(client_id);
        }
        int status = to_py_ret(result);
        if (reply.sendRaw(&status, sizeof(status)) != 0)
            LOG(WARNING) << "CUDA control reply lost for " << client_id;
    };
    if (!cuda_ipc_workers_->Submit(client_id, std::move(work))) {
        if (fd >= 0) ::close(fd);
        LOG(ERROR) << "CUDA IPC queue full for " << client_id;
    }
}

void RealClient::handle_ipc_shm_register(UdsConnection &connection) {
    ShmRegisterRequest req;
    int fd = connection.recvFd(&req, sizeof(req));
    if (fd < 0) {
        LOG(ERROR) << "Failed to receive fd for SHM_REGISTER";
        return;
    }

    UUID client_id{req.client_id_first, req.client_id_second};
    auto result = map_shm_internal_with_device(
        fd, req.dummy_base_addr, req.shm_size, req.is_local_buffer,
        req.device_id, client_id);

    int status = result.has_value() ? 0 : -1;
    connection.sendRaw(&status, sizeof(status));
}

void RealClient::handle_ipc_shm_fd_request(UdsConnection &connection) {
    ShmFdRequest req;
    if (connection.recvRaw(&req, sizeof(req)) != 0) {
        LOG(ERROR) << "Failed to read ShmFdRequest payload";
        return;
    }

    ShmFdResponse resp{};
    resp.status = -1;
    resp.shm_size = 0;

    // Validate client_id against registered dummy clients
    UUID client_id{req.client_id_first, req.client_id_second};
    {
        std::shared_lock<std::shared_mutex> lock(dummy_client_mutex_);
        if (shm_contexts_.find(client_id) == shm_contexts_.end()) {
            LOG(ERROR) << "Unregistered client_id in fd request: "
                       << client_id.first << ":" << client_id.second;
            connection.sendRaw(&resp, sizeof(resp));
            return;
        }
    }

    // Currently only SHM_SEG_HOT_CACHE is supported
    if (req.segment_type != SHM_SEG_HOT_CACHE) {
        LOG(ERROR) << "Unknown segment_type: " << req.segment_type;
        connection.sendRaw(&resp, sizeof(resp));
        return;
    }

    if (!client_ || !client_->IsHotCacheEnabled()) {
        LOG(ERROR) << "Hot cache not available for fd request";
        connection.sendRaw(&resp, sizeof(resp));
        return;
    }

    auto hot_cache = client_->GetHotCache();
    auto seg = hot_cache->GetShmSegment();
    if (!seg || seg->fd < 0) {
        LOG(ERROR) << "Hot cache shm segment not available";
        connection.sendRaw(&resp, sizeof(resp));
        return;
    }

    resp.status = 0;
    resp.shm_size = seg->size;

    if (connection.sendFd(seg->fd, &resp, sizeof(resp)) < 0) {
        LOG(ERROR) << "Failed to send hot cache fd to dummy client";
    }
}

std::vector<Replica::Descriptor> RealClient::get_replica_desc(
    const std::string &key) {
    auto query_result = client_->Query(key);
    if (!query_result) {
        std::vector<Replica::Descriptor> replica_list = {};
        if (query_result.error() == ErrorCode::OBJECT_NOT_FOUND ||
            query_result.error() == ErrorCode::REPLICA_IS_NOT_READY) {
            LOG(ERROR) << "Object not found for key: " << key;
        } else {
            LOG(ERROR) << "Query failed for key: " << key
                       << " with error: " << toString(query_result.error());
        }
        return replica_list;
    }
    const std::vector<Replica::Descriptor> &replica_list =
        query_result.value().replicas;
    if (replica_list.empty()) {
        LOG(ERROR) << "Empty replica list for key: " << key;
    }
    return replica_list;
}

std::map<std::string, std::vector<Replica::Descriptor>>
RealClient::batch_get_replica_desc(const std::vector<std::string> &keys) {
    auto query_results = client_->BatchQuery(keys);
    std::map<std::string, std::vector<Replica::Descriptor>> replica_map;
    if (query_results.size() != keys.size()) {
        LOG(ERROR) << "Batch query response size mismatch in "
                      "batch_get_allocated_buffer_desc: expected "
                   << keys.size() << ", got " << query_results.size() << ".";
        return replica_map;
    }

    for (size_t i = 0; i < query_results.size(); ++i) {
        if (query_results[i]) {
            replica_map[keys[i]] = query_results[i].value().replicas;
        } else {
            LOG(ERROR) << "batch_get_replica failed for key: " << keys[i]
                       << " with error: " << toString(query_results[i].error());
        }
    }
    return replica_map;
}

std::vector<CachedQueryResultResponse> RealClient::batch_get_query_results(
    const std::vector<std::string> &keys) {
    if (!client_) {
        LOG(ERROR) << "batch_get_query_results: client not initialized";
        return std::vector<CachedQueryResultResponse>(
            keys.size(), CachedQueryResultResponse(ErrorCode::INVALID_PARAMS));
    }
    auto query_results = client_->BatchQuery(keys);
    std::vector<CachedQueryResultResponse> cached_results;
    cached_results.reserve(keys.size());
    if (query_results.size() != keys.size()) {
        LOG(ERROR) << "Batch query response size mismatch in "
                      "batch_get_query_results: expected "
                   << keys.size() << ", got " << query_results.size() << ".";
        return std::vector<CachedQueryResultResponse>(
            keys.size(), CachedQueryResultResponse(ErrorCode::RPC_FAIL));
    }

    const auto now = std::chrono::steady_clock::now();
    for (const auto &query_result : query_results) {
        cached_results.push_back(
            to_cached_query_result_response(query_result, now));
    }
    return cached_results;
}

std::vector<std::string> RealClient::batch_replica_clear(
    const std::vector<std::string> &keys, const std::string &segment_name) {
    if (!client_) {
        LOG(ERROR) << "batch_replica_clear: client not initialized";
        return {};
    }
    auto result =
        client_->BatchReplicaClear(keys, client_->getClientId(), segment_name);
    if (result) {
        return result.value();
    }
    LOG(ERROR) << "batch_replica_clear failed: " << toString(result.error());
    return {};
}

tl::expected<UUID, ErrorCode> RealClient::create_copy_task(
    const std::string &key, const std::vector<std::string> &targets) {
    if (!client_) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return client_->CreateCopyTask(key, targets);
}

tl::expected<UUID, ErrorCode> RealClient::create_move_task(
    const std::string &key, const std::string &source,
    const std::string &target) {
    if (!client_) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return client_->CreateMoveTask(key, source, target);
}

tl::expected<UUID, ErrorCode> RealClient::create_drain_job(
    const CreateDrainJobRequest &request) {
    if (!client_) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return client_->CreateDrainJob(request);
}

tl::expected<UUID, ErrorCode> RealClient::create_timed_drain_job(
    const CreateDrainJobRequest &request, uint64_t timeout_ms) {
    if (!client_) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return client_->CreateTimedDrainJob(request, timeout_ms);
}

tl::expected<QueryJobResponse, ErrorCode> RealClient::query_drain_job(
    const UUID &job_id) {
    if (!client_) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return client_->QueryDrainJob(job_id);
}

tl::expected<void, ErrorCode> RealClient::cancel_drain_job(const UUID &job_id) {
    if (!client_) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return client_->CancelDrainJob(job_id);
}

tl::expected<ListDrainJobsResponse, ErrorCode> RealClient::list_drain_jobs(
    const DrainJobListRequest &request) {
    if (!client_) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return client_->ListDrainJobs(request);
}

tl::expected<ListTasksResponse, ErrorCode> RealClient::list_tasks(
    const TaskListRequest &request) {
    if (!client_) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return client_->ListTasks(request);
}

tl::expected<void, ErrorCode> RealClient::cancel_task(const UUID &task_id) {
    if (!client_) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return client_->CancelTask(task_id);
}

tl::expected<QueryTaskResponse, ErrorCode> RealClient::query_task(
    const UUID &task_id) {
    if (!client_) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return client_->QueryTask(task_id);
}
namespace {
struct ColdArenaSlot {
    std::shared_ptr<void> buffer;
    std::function<tl::expected<void, ErrorCode>()> release_registration;
    UUID client_id{};
    bool busy{false};
    bool quarantined{false};
};
struct ColdArenaPool {
    std::mutex mutex;
    std::array<ColdArenaSlot, kColdWriteSlots> slots;
};
ColdArenaPool &ColdPool(bool source) {
    // Quarantined registrations remain counted in these process-wide budgets.
    static auto *source_pool = new ColdArenaPool;
    static auto *destination_pool = new ColdArenaPool;
    return source ? *source_pool : *destination_pool;
}
bool ReleaseColdSlotBuffer(ColdArenaSlot &slot) {
    if (!slot.buffer) return true;
    auto result = slot.release_registration();
    if (!result) {
        // Cleanup failure does not authorize freeing a registered allocation.
        slot.quarantined = true;
        LOG(ERROR) << "Cold staging unregister failed; retaining bounded slot: "
                   << result.error();
        return false;
    }
    slot.buffer.reset();
    slot.release_registration = {};
    return true;
}
void ReleaseIdleColdSlots(const UUID &client_id) {
    for (bool source : {false, true}) {
        auto &pool = ColdPool(source);
        std::lock_guard lock(pool.mutex);
        for (auto &slot : pool.slots) {
            if (!slot.busy && !slot.quarantined && slot.client_id == client_id)
                (void)ReleaseColdSlotBuffer(slot);
        }
    }
}

int64_t ColdWriteNowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}
tl::expected<void, ErrorCode> ColdPwrite(int fd, const void *data, size_t size,
                                         uint64_t offset) {
    auto *bytes = static_cast<const char *>(data);
    while (size != 0) {
        auto written = pwrite(fd, bytes, size, offset);
        if (written < 0 && errno == EINTR) continue;
        if (written <= 0)
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        bytes += written;
        size -= written;
        offset += written;
    }
    return {};
}
}  // namespace

tl::expected<void, ErrorCode> WriteColdLocalSlices(
    const std::shared_ptr<Client> &client, int fd, uint64_t base_offset,
    const std::vector<Slice> &slices, int64_t deadline_ms) {
    auto &pool = ColdPool(true);
    size_t index = kColdWriteSlots;
    {
        std::lock_guard lock(pool.mutex);
        for (size_t i = 0; i < pool.slots.size(); ++i) {
            auto &slot = pool.slots[i];
            if (slot.busy || slot.quarantined) continue;
            if (slot.client_id != client->getClientId() &&
                !ReleaseColdSlotBuffer(slot))
                continue;
            if (!slot.buffer) {
                void *buffer = nullptr;
                if (posix_memalign(&buffer, 4096, kColdWriteChunkBytes) != 0)
                    return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
                auto registered = client->RegisterLocalMemory(
                    buffer, kColdWriteChunkBytes, "cpu:0");
                if (!registered) {
                    free(buffer);
                    return registered;
                }
                slot.buffer =
                    std::shared_ptr<void>(buffer, [](void *ptr) { free(ptr); });
                slot.release_registration = client->WeightMemoryRelease(buffer);
                slot.client_id = client->getClientId();
            }
            slot.busy = true;
            index = i;
            break;
        }
    }
    if (index == kColdWriteSlots)
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    auto write = [&]() -> tl::expected<void, ErrorCode> {
        uint64_t offset = 0;
        auto accelerator =
            device::GetAcceleratorRegistry().RuntimeAccelerators();
        for (const auto &slice : slices) {
            uint64_t consumed = 0;
            while (consumed < slice.size) {
                if (ColdWriteNowMs() >= deadline_ms)
                    return tl::make_unexpected(ErrorCode::INVALID_WRITE);
                auto size = std::min<uint64_t>(kColdWriteChunkBytes,
                                               slice.size - consumed);
                const void *source =
                    static_cast<const char *>(slice.ptr) + consumed;
                device::PointerInfo info{};
                auto *dev = accelerator.FindDeviceForPointer(source, &info);
                if (dev) {
                    dev->SetContext(info.device_id);
                    if (!dev->Copy(pool.slots[index].buffer.get(), source, size,
                                   device::CopyDirection::kDeviceToHost))
                        return tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
                    source = pool.slots[index].buffer.get();
                }
                auto result =
                    ColdPwrite(fd, source, size, base_offset + offset);
                if (!result) return result;
                consumed += size;
                offset += size;
            }
        }
        return {};
    };
    auto result = write();
    {
        std::lock_guard lock(pool.mutex);
        pool.slots[index].busy = false;
    }
    return result;
}

struct RealClient::ColdWriteSession {
    ColdWriteRequest request;
    std::mutex mutex;
    std::condition_variable cv;
    int fd{-1};
    uint64_t file_offset{0};
    uint64_t written{0};
    std::shared_ptr<ColdWriteBuffer> spool;
    std::map<uint64_t, uint64_t> ranges;
    void RecordRange(uint64_t begin, uint64_t size) {
        uint64_t end = begin + size;
        auto next = ranges.lower_bound(begin);
        if (next != ranges.begin()) {
            auto previous = std::prev(next);
            if (previous->second >= begin) next = previous;
        }
        while (next != ranges.end() && next->first <= end) {
            begin = std::min(begin, next->first);
            end = std::max(end, next->second);
            written -= next->second - next->first;
            next = ranges.erase(next);
        }
        ranges.emplace(begin, end);
        written += end - begin;
    }
    bool ready{false};
    bool finish{false};
    bool completed{false};
    ErrorCode error{ErrorCode::OK};
    std::shared_ptr<void> staging;
    bool transfer_unknown{false};
    size_t staging_slot{kColdWriteSlots};
    std::thread worker;
    void ReleaseStaging() {
        if (staging_slot == kColdWriteSlots || transfer_unknown) return;
        auto &pool = ColdPool(false);
        std::lock_guard lock(pool.mutex);
        pool.slots[staging_slot].busy = false;
        staging.reset();
        staging_slot = kColdWriteSlots;
    }
    ~ColdWriteSession() {
        if (request.ranged) ReleaseStaging();
        if (worker.joinable()) {
            if (worker.get_id() == std::this_thread::get_id())
                worker.detach();
            else
                worker.join();
        }
    }
};

struct RealClient::ColdWriteRuntime {
    std::mutex mutex;
    bool closing{false};
    std::unordered_map<ReplicaID, std::shared_ptr<ColdWriteSession>> sessions;
};

void RealClient::InitColdWrites() {
    cold_write_runtime_ = std::make_shared<ColdWriteRuntime>();
}

void RealClient::StopColdWrites() {
    auto state = cold_write_runtime_;
    if (!state) return;
    std::vector<std::shared_ptr<ColdWriteSession>> sessions;
    {
        std::lock_guard lock(state->mutex);
        state->closing = true;
        for (const auto &entry : state->sessions)
            sessions.push_back(entry.second);
    }
    for (const auto &session : sessions) {
        std::lock_guard lock(session->mutex);
        session->error = ErrorCode::INVALID_WRITE;
        session->finish = true;
        session->cv.notify_all();
    }
    for (const auto &session : sessions) {
        if (session->worker.joinable()) session->worker.join();
    }
    std::lock_guard lock(state->mutex);
    state->sessions.clear();
    if (client_) ReleaseIdleColdSlots(client_->getClientId());
}

async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
RealClient::cold_write_begin(const ColdWriteRequest &request) {
    RpcDrainGuard::ScopedCall inflight(offload_rpc_drain_);
    if (!inflight.ok()) {
        co_return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    auto job = [state = cold_write_runtime_, storage = file_storage_,
                client = client_,
                request = ColdWriteRequest(
                    request)]() mutable -> tl::expected<void, ErrorCode> {
        if (!state || !client || !storage ||
            request.owner != client->getClientId() || request.size == 0 ||
            request.deadline_ms <= ColdWriteNowMs())
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
        auto valid = client->ValidateColdWrite(request);
        if (!valid) return tl::make_unexpected(valid.error());
        request.group_id = *valid;
        auto journaled = storage->PrepareColdWrite(request);
        if (!journaled) return journaled;
        auto session = std::make_shared<ColdWriteSession>();
        session->request = request;
        {
            std::unique_lock registry_lock(state->mutex);
            if (state->closing)
                return tl::make_unexpected(
                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            std::erase_if(state->sessions, [](const auto &entry) {
                bool completed = false;
                {
                    std::lock_guard lock(entry.second->mutex);
                    auto &session = *entry.second;
                    if (session.request.ranged && !session.transfer_unknown &&
                        session.request.deadline_ms <= ColdWriteNowMs()) {
                        session.error = ErrorCode::INVALID_WRITE;
                        session.finish = true;
                        session.completed = true;
                        session.fd = -1;
                        session.spool.reset();
                    }
                    completed = session.completed && !session.transfer_unknown;
                }
                if (completed && entry.second->worker.joinable())
                    entry.second->worker.join();
                return completed;
            });
            const bool active_stream =
                std::any_of(state->sessions.begin(), state->sessions.end(),
                            [](const auto &entry) {
                                std::lock_guard lock(entry.second->mutex);
                                return !entry.second->request.ranged &&
                                       !entry.second->completed;
                            });
            if ((!request.ranged && active_stream) ||
                state->sessions.size() >= kColdWriteSlots ||
                state->sessions.contains(request.reservation))
                return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
            if (request.ranged) {
                auto spool = storage->CreateColdWriteBuffer(request.size);
                if (!spool) return tl::make_unexpected(spool.error());
                session->spool = std::move(*spool);
                session->fd = session->spool->fd;
                session->ready = true;
            }
            state->sessions.emplace(request.reservation, session);
            if (request.ranged) return {};
            session->worker = std::thread([session, storage, client, request] {
                auto result = storage->OffloadStream(
                    TenantId(request.tenant).MakeScopedKey(request.key),
                    request.size,
                    [session](int fd, uint64_t offset,
                              uint64_t) -> tl::expected<void, ErrorCode> {
                        std::unique_lock lock(session->mutex);
                        session->fd = fd;
                        session->file_offset = offset;
                        session->ready = true;
                        session->cv.notify_all();
                        auto deadline = std::chrono::system_clock::time_point(
                            std::chrono::milliseconds(
                                session->request.deadline_ms));
                        if (!session->cv.wait_until(lock, deadline, [&] {
                                return session->finish;
                            }))
                            session->error = ErrorCode::INVALID_WRITE;
                        session->fd = -1;
                        if (session->error != ErrorCode::OK)
                            return tl::make_unexpected(session->error);
                        if (session->written != session->request.size)
                            return tl::make_unexpected(
                                ErrorCode::INVALID_WRITE);
                        return {};
                    },
                    [client, request](const auto &, auto &) {
                        auto result = client->FinishColdWrite(request);
                        return result ? ErrorCode::OK : result.error();
                    });
                std::lock_guard lock(session->mutex);
                if (!result) session->error = result.error();
                session->completed = true;
                session->ReleaseStaging();
                session->cv.notify_all();
            });
        }
        std::unique_lock lock(session->mutex);
        auto deadline = std::chrono::system_clock::time_point(
            std::chrono::milliseconds(request.deadline_ms));
        session->cv.wait_until(lock, deadline, [&] {
            return session->ready || session->completed;
        });
        if (!session->ready || session->completed)
            return tl::make_unexpected(session->error == ErrorCode::OK
                                           ? ErrorCode::INVALID_WRITE
                                           : session->error);
        return {};
    };
    auto result = co_await coro_io::post(std::move(job));
    co_return result.value();
}

async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
RealClient::cold_write_chunk(const ColdWriteChunk &chunk) {
    RpcDrainGuard::ScopedCall inflight(offload_rpc_drain_);
    if (!inflight.ok()) {
        co_return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }
    auto job = [state = cold_write_runtime_, client = client_,
                chunk]() -> tl::expected<void, ErrorCode> {
        if (!state || !client)
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
        std::shared_ptr<ColdWriteSession> session;
        {
            std::lock_guard lock(state->mutex);
            if (state->closing)
                return tl::make_unexpected(ErrorCode::INVALID_WRITE);
            auto found = state->sessions.find(chunk.request.reservation);
            if (found == state->sessions.end())
                return tl::make_unexpected(ErrorCode::INVALID_WRITE);
            session = found->second;
        }
        std::unique_lock lock(session->mutex);
        if (session->finish || session->completed || !session->ready ||
            session->fd < 0 ||
            chunk.request.writer != session->request.writer ||
            chunk.request.owner != session->request.owner ||
            chunk.request.key != session->request.key ||
            chunk.request.tenant != session->request.tenant ||
            chunk.request.ranged != session->request.ranged ||
            (!session->request.ranged && chunk.offset != session->written) ||
            chunk.offset > session->request.size || chunk.size == 0 ||
            chunk.size > kColdWriteChunkBytes ||
            chunk.size > session->request.size - chunk.offset ||
            ColdWriteNowMs() >= session->request.deadline_ms)
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
        auto valid = client->ValidateColdWrite(session->request);
        if (!valid) return tl::make_unexpected(valid.error());
        if (!session->staging) {
            auto &pool = ColdPool(false);
            std::lock_guard pool_lock(pool.mutex);
            for (size_t i = 0; i < pool.slots.size(); ++i) {
                auto &slot = pool.slots[i];
                if (slot.busy || slot.quarantined) continue;
                if (slot.client_id != client->getClientId() &&
                    !ReleaseColdSlotBuffer(slot))
                    continue;
                if (!slot.buffer) {
                    void *buffer = nullptr;
                    if (posix_memalign(&buffer, 4096, kColdWriteChunkBytes) !=
                        0)
                        return tl::make_unexpected(
                            ErrorCode::NO_AVAILABLE_HANDLE);
                    auto registered = client->RegisterLocalMemory(
                        buffer, kColdWriteChunkBytes, "cpu:0");
                    if (!registered) {
                        free(buffer);
                        return registered;
                    }
                    slot.buffer = std::shared_ptr<void>(
                        buffer, [](void *ptr) { free(ptr); });
                    slot.release_registration =
                        client->WeightMemoryRelease(buffer);
                    slot.client_id = client->getClientId();
                }
                slot.busy = true;
                session->staging_slot = i;
                session->staging = slot.buffer;
                break;
            }
            if (!session->staging)
                return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        auto read = client->ReadColdStagingChunk(
            chunk.source_endpoint, chunk.source_address, session->staging.get(),
            chunk.size);
        if (read != ErrorCode::OK) {
            // TE timeout does not prove DMA completion. Preserve both
            // destination registration and its engine until process exit;
            // Cancel cannot ACK it.
            auto &pool = ColdPool(false);
            {
                std::lock_guard lock(pool.mutex);
                pool.slots[session->staging_slot].quarantined = true;
            }
            session->transfer_unknown = true;
            session->error = read;
            session->finish = true;
            session->cv.notify_all();
            return tl::make_unexpected(read);
        }
        auto written =
            ColdPwrite(session->fd, session->staging.get(), chunk.size,
                       session->file_offset + chunk.offset);
        if (!written) {
            session->error = written.error();
            session->finish = true;
            if (session->request.ranged) {
                session->fd = -1;
                session->spool.reset();
                session->completed = true;
                session->ReleaseStaging();
            }
            session->cv.notify_all();
            return written;
        }
        if (session->request.ranged)
            session->RecordRange(chunk.offset, chunk.size);
        else
            session->written += chunk.size;
        return {};
    };
    auto result = co_await coro_io::post(std::move(job));
    co_return result.value();
}

async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
RealClient::cold_write_cancel(const ColdWriteRequest &request) {
    RpcDrainGuard::ScopedCall inflight(offload_rpc_drain_);
    if (!inflight.ok()) {
        co_return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }
    auto job = [state = cold_write_runtime_, storage = file_storage_,
                client = client_, request]() -> tl::expected<void, ErrorCode> {
        if (!state || !client)
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
        std::shared_ptr<ColdWriteSession> session;
        {
            std::lock_guard lock(state->mutex);
            if (state->closing)
                return tl::make_unexpected(ErrorCode::INVALID_WRITE);
            auto found = state->sessions.find(request.reservation);
            // Admission collects only completed sessions with drained I/O.
            if (found == state->sessions.end()) return {};
            session = found->second;
        }
        // The TE read and pwrite hold this lock. Acquiring it fences every
        // prior chunk; queued chunks observe finish before touching the source.
        std::lock_guard lock(session->mutex);
        if (request.writer != session->request.writer ||
            request.key != session->request.key ||
            request.tenant != session->request.tenant ||
            request.owner != session->request.owner ||
            request.ranged != session->request.ranged)
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
        if (session->completed && session->error == ErrorCode::OK) return {};
        session->error = ErrorCode::INVALID_WRITE;
        session->finish = true;
        session->cv.notify_all();
        if (session->transfer_unknown)
            return tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
        if (session->request.ranged) {
            session->fd = -1;
            session->spool.reset();
            session->ReleaseStaging();
            auto cleaned =
                storage->CancelUnpublishedColdWrite(session->request);
            if (!cleaned) return cleaned;
            session->completed = true;
        }
        return {};
    };
    auto result = co_await coro_io::post(std::move(job));
    co_return result.value();
}

async_simple::coro::Lazy<tl::expected<void, ErrorCode>>
RealClient::cold_write_finish(const ColdWriteRequest &request) {
    RpcDrainGuard::ScopedCall inflight(offload_rpc_drain_);
    if (!inflight.ok()) {
        co_return tl::make_unexpected(ErrorCode::INVALID_WRITE);
    }
    auto job = [state = cold_write_runtime_, storage = file_storage_,
                client = client_, request]() -> tl::expected<void, ErrorCode> {
        if (!state || !client)
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
        std::shared_ptr<ColdWriteSession> session;
        {
            std::lock_guard lock(state->mutex);
            if (state->closing)
                return tl::make_unexpected(ErrorCode::INVALID_WRITE);
            auto found = state->sessions.find(request.reservation);
            if (found == state->sessions.end())
                return tl::make_unexpected(ErrorCode::INVALID_WRITE);
            session = found->second;
        }
        std::unique_lock lock(session->mutex);
        if (request.writer != session->request.writer ||
            request.key != session->request.key ||
            request.tenant != session->request.tenant ||
            request.owner != session->request.owner ||
            request.ranged != session->request.ranged ||
            session->written != session->request.size)
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
        if (session->error != ErrorCode::OK || session->transfer_unknown)
            return tl::make_unexpected(session->error == ErrorCode::OK
                                           ? ErrorCode::TRANSFER_FAIL
                                           : session->error);
        if (session->request.ranged && !session->completed) {
            // Arbitrary ranges are committed only once the entire object is
            // present. The anonymous spool remains unpublished until
            // native-format durability.
            auto result = storage->OffloadStream(
                TenantId(request.tenant).MakeScopedKey(request.key),
                request.size,
                [session](int fd, uint64_t offset,
                          uint64_t size) -> tl::expected<void, ErrorCode> {
                    uint64_t done = 0;
                    while (done < size) {
                        if (ColdWriteNowMs() >= session->request.deadline_ms)
                            return tl::make_unexpected(
                                ErrorCode::INVALID_WRITE);
                        const auto count = std::min<uint64_t>(
                            kColdWriteChunkBytes, size - done);
                        size_t read = 0;
                        while (read < count) {
                            const auto n = pread(
                                session->fd,
                                static_cast<char *>(session->staging.get()) +
                                    read,
                                count - read, done + read);
                            if (n < 0 && errno == EINTR) continue;
                            if (n <= 0)
                                return tl::make_unexpected(
                                    ErrorCode::FILE_READ_FAIL);
                            read += n;
                        }
                        auto write = ColdPwrite(fd, session->staging.get(),
                                                count, offset + done);
                        if (!write) return write;
                        done += count;
                    }
                    return {};
                },
                [client, request](const auto &, auto &) {
                    auto result = client->FinishColdWrite(request);
                    return result ? ErrorCode::OK : result.error();
                });
            if (!result) return tl::make_unexpected(result.error());
            session->completed = true;
            session->fd = -1;
            session->spool.reset();
            session->ReleaseStaging();
        }
        session->finish = true;
        session->cv.notify_all();
        auto deadline = std::chrono::system_clock::time_point(
            std::chrono::milliseconds(session->request.deadline_ms));
        if (!session->cv.wait_until(lock, deadline,
                                    [&] { return session->completed; }))
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
        if (session->error != ErrorCode::OK)
            return tl::make_unexpected(session->error);
        return {};
    };
    auto result = co_await coro_io::post(std::move(job));
    co_return result.value();
}

tl::expected<void, ErrorCode> RealClient::WriteColdObject(
    const std::string &key, const Replica::Descriptor &replica,
    const std::vector<Slice> &slices, std::optional<uint64_t> checksum) {
    if (closed_.load(std::memory_order_acquire))
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    RpcDrainGuard::ScopedCall inflight(offload_rpc_drain_);
    if (!inflight.ok())
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    const auto &disk = replica.get_local_disk_descriptor();
    ColdWriteRequest request{client_->getClientId(),
                             disk.client_id,
                             replica.id,
                             client_->tenant_id(),
                             key,
                             disk.object_size,
                             ColdWriteNowMs() + 300000,
                             checksum};
    if (disk.client_id == client_->getClientId() && file_storage_) {
        auto valid = client_->ValidateColdWrite(request);
        if (!valid) return tl::make_unexpected(valid.error());
        request.group_id = *valid;
        auto journaled = file_storage_->PrepareColdWrite(request);
        if (!journaled) return journaled;
        auto result = file_storage_->OffloadStream(
            TenantId(request.tenant).MakeScopedKey(key), request.size,
            [&](int fd, uint64_t offset, uint64_t) {
                return WriteColdLocalSlices(client_, fd, offset, slices,
                                            request.deadline_ms);
            },
            [this, request](const auto &, auto &) {
                auto finish = client_->FinishColdWrite(request);
                return finish ? ErrorCode::OK : finish.error();
            });
        if (!result) return tl::make_unexpected(result.error());
        return {};
    }
    auto begin =
        client_requester_->cold_write_begin(disk.transport_endpoint, request);
    if (!begin) return begin;
    std::vector<uint64_t> offsets;
    uint64_t offset = 0;
    for (const auto &slice : slices) {
        offsets.push_back(offset);
        offset += slice.size;
    }
    auto result =
        TransferColdRanges(request, disk.transport_endpoint, slices, offsets);
    if (!result) {
        (void)client_requester_->cold_write_cancel(disk.transport_endpoint,
                                                   request);
        return result;
    }
    return client_requester_->cold_write_finish(disk.transport_endpoint,
                                                request);
}

tl::expected<void, ErrorCode> RealClient::TransferColdRanges(
    const ColdWriteRequest &request, const std::string &endpoint,
    const std::vector<Slice> &slices, const std::vector<uint64_t> &offsets) {
    auto &source_pool = ColdPool(true);
    auto &cold_source_mutex_ = source_pool.mutex;
    auto &cold_source_slots_ = source_pool.slots;
    size_t slot_index = kColdWriteSlots;
    {
        std::lock_guard lock(cold_source_mutex_);
        for (size_t i = 0; i < cold_source_slots_.size(); ++i) {
            if (!cold_source_slots_[i].busy &&
                !cold_source_slots_[i].quarantined) {
                slot_index = i;
                cold_source_slots_[i].busy = true;
                break;
            }
        }
    }
    if (slot_index == kColdWriteSlots)
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    auto &slot = cold_source_slots_[slot_index];
    if (slot.client_id != client_->getClientId() &&
        !ReleaseColdSlotBuffer(slot)) {
        std::lock_guard lock(cold_source_mutex_);
        slot.busy = false;
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    if (!slot.buffer) {
        void *buffer = nullptr;
        if (posix_memalign(&buffer, 4096, kColdWriteChunkBytes) != 0) {
            std::lock_guard lock(cold_source_mutex_);
            slot.busy = false;
            return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
        }
        auto registered =
            client_->RegisterLocalMemory(buffer, kColdWriteChunkBytes, "cpu:0");
        if (!registered) {
            free(buffer);
            std::lock_guard lock(cold_source_mutex_);
            slot.busy = false;
            return registered;
        }
        slot.buffer =
            std::shared_ptr<void>(buffer, [](void *ptr) { free(ptr); });
        slot.release_registration = client_->WeightMemoryRelease(buffer);
        slot.client_id = client_->getClientId();
    }
    for (size_t i = 0; i < slices.size(); ++i) {
        const auto &slice = slices[i];
        uint64_t offset = offsets[i];
        uint64_t consumed = 0;
        while (consumed < slice.size) {
            auto size =
                std::min<uint64_t>(kColdWriteChunkBytes, slice.size - consumed);
            auto *source = static_cast<const char *>(slice.ptr) + consumed;
            device::PointerInfo info{};
            auto accelerator =
                device::GetAcceleratorRegistry().RuntimeAccelerators();
            auto *dev = accelerator.FindDeviceForPointer(source, &info);
            if (dev) {
                dev->SetContext(info.device_id);
                if (!dev->Copy(slot.buffer.get(), source, size,
                               device::CopyDirection::kDeviceToHost)) {
                    (void)client_requester_->cold_write_cancel(endpoint,
                                                               request);
                    std::lock_guard lock(cold_source_mutex_);
                    slot.busy = false;
                    return tl::make_unexpected(ErrorCode::TRANSFER_FAIL);
                }
            } else {
                memcpy(slot.buffer.get(), source, size);
            }
            ColdWriteChunk chunk{request, client_->GetSegmentEndpoint(),
                                 reinterpret_cast<uint64_t>(slot.buffer.get()),
                                 offset, size};
            auto result = client_requester_->cold_write_chunk(endpoint, chunk);
            if (!result) {
                auto cancelled =
                    client_requester_->cold_write_cancel(endpoint, request);
                if (cancelled) {
                    std::lock_guard lock(cold_source_mutex_);
                    slot.busy = false;
                    return result;
                }
                // A failed RPC may still own a remote TE read. Retain this
                // registered allocation for the process lifetime instead of
                // reusing its bytes.
                std::lock_guard lock(cold_source_mutex_);
                slot.quarantined = true;
                slot.busy = false;
                return result;
            }
            consumed += size;
            offset += size;
        }
    }
    {
        std::lock_guard lock(cold_source_mutex_);
        slot.busy = false;
    }
    return {};
}

async_simple::coro::Lazy<tl::expected<BatchGetOffloadObjectResponse, ErrorCode>>
RealClient::batch_get_offload_object(const std::vector<std::string> &keys,
                                     const std::vector<int64_t> &sizes) {
    RpcDrainGuard::ScopedCall inflight(offload_rpc_drain_);
    if (!inflight.ok() || !file_storage_ || !client_) {
        co_return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }

    auto *read_pool = GetOrCreateOffloadReadPool();
    if (!read_pool) {
        co_return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }

    // Run blocking SSD I/O on this client's joinable OffloadReadThreadPool
    // instead of ylt's detached process-wide global block pool, then hop back
    // to rpc_exec unconditionally so cancellation/unwinding always finishes on
    // the RPC I/O executor and StopOffloadReadPool() joins cleanly before
    // FileStorage::Shutdown(). Same heap-owned state pattern as
    // batch_get_into_dummy_helper: the lambda captures only a raw pointer.
    struct CallState {
        std::vector<std::string> keys;
        std::vector<int64_t> sizes;
        std::shared_ptr<FileStorage> file_storage;
        std::shared_ptr<Client> client;
    };
    auto state = std::make_unique<CallState>();
    state->keys = keys;
    state->sizes = sizes;
    state->file_storage = file_storage_;
    state->client = client_;
    auto *s = state.get();
    auto *rpc_exec = co_await async_simple::CurrentExecutor{};
    auto try_result = co_await coro_io::post(
        [s]() { return s->file_storage->BatchGet(s->keys, s->sizes); },
        read_pool->executor());
    co_await RescheduleOnExecutor{rpc_exec};
    auto result = try_result.value();
    if (!result) {
        LOG(ERROR) << "Batch get offload object failed,err_code = "
                   << result.error();
        co_return tl::make_unexpected(result.error());
    }
    co_return BatchGetOffloadObjectResponse(
        result.value().batch_id, std::move(result.value().pointers),
        state->client->GetSegmentEndpoint(),
        state->file_storage->config_.client_buffer_gc_ttl_ms);
}

async_simple::coro::Lazy<tl::expected<BatchGetOffloadObjectResponse, ErrorCode>>
RealClient::batch_get_offload_object_ranges(
    const std::vector<std::string> &keys, const std::vector<int64_t> &offsets,
    const std::vector<int64_t> &sizes,
    const std::vector<int64_t> &object_sizes) {
    RpcDrainGuard::ScopedCall inflight(offload_rpc_drain_);
    if (!inflight.ok() || !file_storage_ || !client_) {
        co_return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }

    auto *read_pool = GetOrCreateOffloadReadPool();
    if (!read_pool) {
        co_return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }

    struct CallState {
        std::vector<std::string> keys;
        std::vector<int64_t> offsets;
        std::vector<int64_t> sizes;
        std::vector<int64_t> object_sizes;
        std::shared_ptr<FileStorage> file_storage;
        std::shared_ptr<Client> client;
    };
    auto state = std::make_unique<CallState>();
    state->keys = keys;
    state->offsets = offsets;
    state->sizes = sizes;
    state->object_sizes = object_sizes;
    state->file_storage = file_storage_;
    state->client = client_;
    auto *s = state.get();
    auto *rpc_exec = co_await async_simple::CurrentExecutor{};
    auto try_result = co_await coro_io::post(
        [s]() {
            return s->file_storage->BatchGetRanges(s->keys, s->offsets,
                                                   s->sizes, s->object_sizes);
        },
        read_pool->executor());
    co_await RescheduleOnExecutor{rpc_exec};
    auto result = try_result.value();
    if (!result) {
        LOG(ERROR) << "Batch get offload object range failed, err_code = "
                   << result.error();
        co_return tl::make_unexpected(result.error());
    }
    co_return BatchGetOffloadObjectResponse(
        result.value().batch_id, std::move(result.value().pointers),
        state->client->GetSegmentEndpoint(),
        state->file_storage->config_.client_buffer_gc_ttl_ms);
}

bool RealClient::release_offload_buffer(uint64_t batch_id) {
    RpcDrainGuard::ScopedCall inflight(offload_release_drain_);
    if (!inflight.ok()) {
        return false;
    }

    if (!file_storage_) {
        LOG(WARNING)
            << "release_offload_buffer called but file_storage_ is null";
        return false;
    }
    return file_storage_->ReleaseBuffer(batch_id);
}

bool RealClient::prefetch_offload_object(const std::vector<std::string> &keys,
                                         const std::vector<int64_t> &sizes,
                                         const std::string &tenant_id) {
    RpcDrainGuard::ScopedCall inflight(offload_rpc_drain_);
    if (!inflight.ok()) {
        return false;
    }

    if (!enable_ssd_prefetch_ || !prefetcher_ || !file_storage_) {
        VLOG(1) << "prefetch_offload_object called but SSD prefetch is "
                   "disabled or SSD offload is not set up";
        return false;
    }
    if (keys.empty()) {
        return true;
    }
    if (keys.size() != sizes.size()) {
        LOG(WARNING) << "prefetch_offload_object keys/sizes size mismatch: "
                     << keys.size() << " vs " << sizes.size();
        return false;
    }
    // Best-effort and asynchronous: dedup + pool enqueue, never blocks the
    // RPC thread on SSD reads. The requester's tenant travels with the keys:
    // a shared SSD holder stores objects from other tenants and must look
    // up / register / promote under the object's own tenant.
    prefetcher_->RunLocalPrefetch(keys, sizes, tenant_id);
    return true;
}

async_simple::coro::Lazy<tl::expected<VerifyDiskReplicaResponse, ErrorCode>>
RealClient::verify_disk_replica(const VerifyDiskReplicaRequest &request) {
    RpcDrainGuard::ScopedCall inflight(offload_rpc_drain_);
    if (!inflight.ok()) {
        co_return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }

    if (!file_storage_ || !client_) {
        LOG(ERROR) << "verify_disk_replica called but file_storage_ or client_ "
                      "is null";
        co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    // Use a separate small pool so blocking Master EvictDiskReplicaIfCurrent
    // RPCs inside verify_disk_replica cannot starve SSD data read RPCs.
    auto *verify_pool = GetOrCreateOffloadVerifyPool();
    if (!verify_pool) {
        co_return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
    }
    // The write path scopes offload files by the object's recorded tenant,
    // which is the tenant the master resolved for it. When the request carries
    // that resolved tenant, it IS the write scope: probe it alone, and a miss
    // there proves the backing file gone no matter what other scopes hold.
    // Older readers only ship their own configured tenant, which matches the
    // write scope when tenant isolation is on. With isolation off the master
    // resolves every request to "default", and the write scope is always
    // "default" regardless of the reader's configured tenant: a scoped probe
    // would report a healthy default-scoped file missing, and the master would
    // then normalize the follow-up eviction to "default" and delete that
    // healthy replica. So without a resolved tenant we probe the default scope
    // on a scoped miss and refuse to evict on the ambiguity.
    struct CallState {
        std::string tenant_id;  // scope probed and evicted under
        bool exact_scope;       // resolved tenant known: skip the default probe
        std::vector<std::string> raw_keys;
        std::vector<std::string> scoped_keys;
        std::vector<std::string> default_scoped_keys;
        // Parallel to raw_keys; empty when the reader predates the field.
        std::vector<uint64_t> replica_ids;
        std::shared_ptr<FileStorage> file_storage;
        std::shared_ptr<Client> client;
    };
    auto state = std::make_unique<CallState>();
    if (request.resolved_tenant_id && !request.resolved_tenant_id->empty()) {
        state->tenant_id = *request.resolved_tenant_id;
        state->exact_scope = true;
    } else {
        state->tenant_id = request.tenant_id;
        state->exact_scope = false;
    }
    const TenantId scoped_tenant(state->tenant_id);
    state->raw_keys = request.keys;
    state->scoped_keys.reserve(request.keys.size());
    state->default_scoped_keys.reserve(request.keys.size());
    for (const auto &key : request.keys) {
        state->scoped_keys.emplace_back(scoped_tenant.MakeScopedKey(key));
        state->default_scoped_keys.emplace_back(
            TenantId::Default().MakeScopedKey(key));
    }
    state->file_storage = file_storage_;
    state->client = client_;
    if (request.replica_ids) {
        state->replica_ids = *request.replica_ids;
    }
    auto *s = state.get();
    auto *rpc_exec = co_await async_simple::CurrentExecutor{};
    auto try_result = co_await coro_io::post(
        [s]() {
            // 1 = present, 0 = the replica the reader failed on is no longer in
            // the master's metadata (evicted here, or superseded by a
            // replacement), 2 = the storage layer could not answer, the reader
            // shipped no replica id to enforce, or the eviction did not go
            // through.
            std::vector<uint8_t> states;
            states.reserve(s->raw_keys.size());
            for (size_t i = 0; i < s->raw_keys.size(); ++i) {
                auto exists = s->file_storage->Exists(s->scoped_keys[i]);
                if (!exists) {
                    states.push_back(2);
                    continue;
                }
                if (*exists) {
                    states.push_back(1);
                    continue;
                }
                // A scoped miss is not proof of absence unless the probed scope
                // is known to be the write scope (exact_scope). Otherwise, when
                // the probe tenant is not "default", the file may sit under the
                // default scope instead: with tenant isolation off every write
                // lands there no matter what tenant the reader configured, and
                // under isolation a different tenant's object can share the raw
                // key. Either way the object the reader meant is
                // indistinguishable from the one we would find, so report
                // undetermined rather than evict a possibly healthy replica.
                if (!s->exact_scope &&
                    s->tenant_id != TenantId::Default().value()) {
                    auto default_exists =
                        s->file_storage->Exists(s->default_scoped_keys[i]);
                    if (!default_exists || *default_exists) {
                        states.push_back(2);
                        continue;
                    }
                }
                // The backing file is gone for good. The master scopes
                // LOCAL_DISK eviction to the owning client, so the eviction has
                // to happen on this side of the RPC, and it goes out under the
                // probed tenant scope to hit the same master record the reader
                // saw. The reader's replica id rides along as the precondition:
                // the master evicts only if its current record is still that
                // replica, so a replacement registered between the reader's
                // query and this verify is left untouched (the reader
                // re-queries and finds it). A reader that predates the id field
                // gives us nothing to enforce, and a master that predates the
                // conditional RPC answers with an unknown-handler error: both
                // report undetermined rather than evict unconditionally.
                // OBJECT_NOT_FOUND is the goal state too: the metadata is
                // already gone.
                if (s->replica_ids.size() <= i) {
                    states.push_back(2);
                    continue;
                }
                auto evicted = s->client->EvictDiskReplicaIfCurrent(
                    s->raw_keys[i], s->tenant_id, ReplicaType::LOCAL_DISK,
                    s->replica_ids[i]);
                if (!evicted) {
                    if (evicted.error() == ErrorCode::OBJECT_NOT_FOUND) {
                        states.push_back(0);
                        continue;
                    }
                    LOG(WARNING)
                        << "Owner-side conditional eviction of dangling "
                           "LOCAL_DISK replica failed for key="
                        << s->raw_keys[i] << ": " << toString(evicted.error());
                    states.push_back(2);
                    continue;
                }
                if (*evicted) {
                    LOG(WARNING)
                        << "Owner evicted its dangling LOCAL_DISK replica "
                           "for key="
                        << s->raw_keys[i]
                        << " after a reader's verify request found the "
                           "backing file gone";
                } else {
                    LOG(INFO) << "Owner skipped the eviction of its LOCAL_DISK "
                                 "replica for key="
                              << s->raw_keys[i]
                              << ": the master's current record is a different "
                                 "replica, left untouched";
                }
                states.push_back(0);
            }
            return states;
        },
        verify_pool->executor());
    co_await RescheduleOnExecutor{rpc_exec};
    co_return VerifyDiskReplicaResponse(std::move(try_result.value()));
}

bool RealClient::can_use_pinned_restore_arena(
    const FileStorage *storage, const std::string &target_rpc_service_addr,
    const std::unordered_map<std::string, std::vector<Slice>> &objects) const {
    if (local_rpc_addr.empty() || target_rpc_service_addr != local_rpc_addr ||
        !storage || !storage->HasPinnedRestoreArena()) {
        return false;
    }
    auto accelerators = device::GetAcceleratorRegistry().RuntimeAccelerators();
    bool has_data = false;
    for (const auto &object : objects) {
        for (const auto &slice : object.second) {
            if (slice.size && !accelerators.FindDeviceForPointer(slice.ptr)) {
                return false;
            }
            has_data |= slice.size != 0;
        }
    }
    return has_data;
}

tl::expected<std::unique_ptr<RealClient::OffloadRestoreLease>, ErrorCode>
RealClient::restore_offload_objects(
    const std::string &target_rpc_service_addr,
    const std::vector<std::string> &keys,
    const std::vector<int64_t> &restore_sizes,
    const std::unordered_map<std::string, std::vector<Slice>> &objects,
    bool allow_pinned, const std::vector<int64_t> *value_offsets,
    const std::vector<int64_t> *object_sizes) {
    if (keys.size() != restore_sizes.size() ||
        (value_offsets != nullptr && value_offsets->size() != keys.size()) ||
        (object_sizes != nullptr && object_sizes->size() != keys.size()) ||
        ((value_offsets == nullptr) != (object_sizes == nullptr))) {
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    offload_rpc_read_count_.fetch_add(1, std::memory_order_relaxed);
    const auto start_time = std::chrono::steady_clock::now();
    auto local_inflight =
        std::make_unique<RpcDrainGuard::ScopedCall>(offload_rpc_drain_);
    if (!local_inflight->ok() || closed_.load(std::memory_order_acquire)) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    auto client = client_;
    auto requester = client_requester_;
    auto local_storage = file_storage_;
    if (!client) {
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    }
    const bool prefer_pinned =
        allow_pinned &&
        can_use_pinned_restore_arena(local_storage.get(),
                                     target_rpc_service_addr, objects);
    const bool local_batch = local_storage && !local_rpc_addr.empty() &&
                             target_rpc_service_addr == local_rpc_addr;
    if (!local_batch) {
        local_storage.reset();
        if (!requester) {
            return tl::unexpected(ErrorCode::INTERNAL_ERROR);
        }
    }

    const TenantId tenant_id(client->tenant_id());
    std::vector<std::string> storage_keys;
    storage_keys.reserve(keys.size());
    for (const auto &key : keys) {
        storage_keys.emplace_back(tenant_id.MakeScopedKey(key));
    }

    std::optional<FileStorage::LocalBatchResult> local_owner;
    auto response =
        [&]() -> tl::expected<BatchGetOffloadObjectResponse, ErrorCode> {
        if (!local_batch) {
            if (value_offsets != nullptr) {
                return requester->batch_get_offload_object_ranges(
                    target_rpc_service_addr, storage_keys, *value_offsets,
                    restore_sizes, *object_sizes);
            }
            return requester->batch_get_offload_object(
                target_rpc_service_addr, storage_keys, restore_sizes);
        }
        auto result = value_offsets != nullptr
                          ? local_storage->BatchGetLocalRanges(
                                storage_keys, *value_offsets, restore_sizes,
                                *object_sizes, prefer_pinned)
                          : local_storage->BatchGetLocal(
                                storage_keys, restore_sizes, prefer_pinned);
        if (!result) {
            return tl::unexpected(result.error());
        }
        local_owner.emplace(std::move(result.value()));
        return BatchGetOffloadObjectResponse(0,
                                             std::move(local_owner->pointers),
                                             client->GetSegmentEndpoint(), 0);
    }();
    if (!response) {
        LOG(ERROR) << "Batch get offload object failed with error: "
                   << response.error();
        return tl::unexpected(response.error());
    }

    const bool use_local_address =
        local_owner.has_value() && local_owner->from_pinned_arena;
    auto lease = std::make_unique<OffloadRestoreLease>(
        std::move(local_inflight), std::move(client), std::move(requester),
        std::move(local_storage), target_rpc_service_addr, local_batch,
        use_local_address, std::move(local_owner), std::move(*response),
        start_time);
    if (lease->response().pointers.size() != keys.size()) {
        LOG(ERROR) << "Pointer count mismatch from owner: expected="
                   << keys.size()
                   << ", got=" << lease->response().pointers.size();
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    }
    return lease;
}

RealClient::LocalDiskReadResult RealClient::read_local_disk_objects(
    const std::string &endpoint, LocalDiskOffloadObjects &objects,
    const LocalDiskLeaseCheck &lease_expired,
    const LocalDiskOffloadReader *read_chunk) {
    const auto &config = offload_read_chunk_config_;
    const bool split = OffloadReadIsSplit(objects, config.chunk_bytes);
    const LocalDiskOffloadReader owner_reader =
        [this, split](const std::string &target,
                      LocalDiskOffloadObjects &chunk) {
            return batch_get_into_offload_object_internal(
                target, chunk, /*read_range=*/nullptr,
                /*chunk_of_split_read=*/split);
        };
    OffloadKeyCheck check_lease;
    if (lease_expired) {
        check_lease = [&lease_expired](const std::string &key) {
            return lease_expired(key) ? ErrorCode::LEASE_EXPIRED
                                      : ErrorCode::OK;
        };
    }
    auto read = ReadOffloadObjectsInChunks(
        endpoint, objects, config.chunk_bytes, config.chunk_concurrency,
        read_chunk ? *read_chunk : owner_reader, check_lease);
    return LocalDiskReadResult{std::move(read.failed_keys), read.keys_checked};
}

tl::expected<void, ErrorCode>
RealClient::batch_get_into_offload_object_internal(
    const std::string &target_rpc_service_addr,
    std::unordered_map<std::string, std::vector<Slice>> &objects,
    const OffloadReadRange *read_range, bool chunk_of_split_read) {
    std::vector<std::string> keys;
    std::vector<int64_t> sizes;
    if (read_range && objects.size() != 1) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    for (const auto &object_it : objects) {
        keys.emplace_back(object_it.first);
        uint64_t total = 0;
        for (const auto &slice : object_it.second) {
            if (slice.size > std::numeric_limits<uint64_t>::max() - total) {
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            total += slice.size;
        }
        if (total > uint64_t(std::numeric_limits<int64_t>::max())) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        int64_t storage_size = static_cast<int64_t>(total);
        if (read_range) {
            if (read_range->object_size < 0 ||
                read_range->source_offset >
                    static_cast<uint64_t>(read_range->object_size) ||
                total > static_cast<uint64_t>(read_range->object_size) -
                            read_range->source_offset ||
                read_range->source_offset >
                    static_cast<uint64_t>(
                        std::numeric_limits<int64_t>::max())) {
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
        }
        sizes.emplace_back(storage_size);
    }

    std::vector<int64_t> value_offsets;
    std::vector<int64_t> object_sizes;
    const std::vector<int64_t> *offsets_arg = nullptr;
    const std::vector<int64_t> *object_sizes_arg = nullptr;
    if (read_range) {
        value_offsets.push_back(
            static_cast<int64_t>(read_range->source_offset));
        object_sizes.push_back(read_range->object_size);
        offsets_arg = &value_offsets;
        object_sizes_arg = &object_sizes;
    }
    auto restored =
        restore_offload_objects(target_rpc_service_addr, keys, sizes, objects,
                                true, offsets_arg, object_sizes_arg);
    if (!restored) {
        return tl::unexpected(restored.error());
    }
    auto &lease = **restored;
    auto result = lease.client()->BatchGetOffloadObject(
        lease.response().transfer_engine_addr, keys, lease.response().pointers,
        objects,
        lease.use_local_address() ? OffloadBufferAccess::kLocalAddress
                                  : OffloadBufferAccess::kTransferEngine);
    const auto elapsed_time = lease.ElapsedMs();
    if (!chunk_of_split_read || VLOG_IS_ON(1)) {
        LOG(INFO) << "Time taken for batch_get_into_offload_object_internal: "
                  << elapsed_time << "ms, with target_rpc_service_addr: "
                  << target_rpc_service_addr << ", key size: " << objects.size()
                  << ", batch_id: " << lease.response().batch_id
                  << ", gc ttl: " << lease.response().gc_ttl_ms << "ms.";
    }

    if (!result) {
        LOG(ERROR) << "Batch get into offload object failed with error: "
                   << result.error();
        return result;
    }
    if (lease.LeaseExpired()) {
        return tl::make_unexpected(ErrorCode::OBJECT_HAS_LEASE);
    }
    return {};
}

ClientRequester::ClientRequester() {
    coro_io::client_pool<coro_rpc::coro_rpc_client>::pool_config pool_conf{};
#ifdef YLT_ENABLE_IBV
    if (RpcProtocolConfig::FromEnvironment().use_rdma) {
        pool_conf.client_config.socket_config =
            coro_io::ib_socket_t::config_t{};
    }
#endif
    // Configure reasonable retry limits for SSD offload RPC connections.
    // - connect_retry_count: Maximum connection retry attempts (default: 3)
    // - reconnect_wait_time: Wait time between retries (default: 1000ms)
    // - host_alive_detect_duration: Duration for background alive detection.
    //   Set to 0 to disable infinite background reconnection attempts when
    //   a Store node goes down. This prevents continuous "Connection refused"
    //   logs. When Master cleans up stale local_disk replicas (via
    //   CleanupStaleHandles), new requests won't route to dead nodes anyway.
    pool_conf.connect_retry_count = 3;
    pool_conf.reconnect_wait_time = std::chrono::milliseconds{1000};
    pool_conf.host_alive_detect_duration = std::chrono::milliseconds{0};

    // Honour the same timeout overrides as the master pool. Without this the
    // connect timeout stays at coro_rpc's built-in 30s, so a read that picks a
    // peer which is gone blocks for connect_retry_count * 30s plus the waits
    // between retries -- 91s with the defaults above -- and no configuration
    // can shorten it. Defaults are unchanged when the variables are unset.
    detail::ApplyRpcTimeoutOverrides(pool_conf.client_config,
                                     RpcTimeoutConfig::FromEnvironment());

    client_pools_ =
        std::make_shared<coro_io::client_pools<coro_rpc::coro_rpc_client>>(
            pool_conf, GetStoreRpcClientIoContextPool());
}

ClientRequester::~ClientRequester() {
    if (!rpc_drain_.drain_for(std::chrono::seconds(30))) {
        LOG(ERROR) << "ClientRequester teardown: offload RPCs still in "
                      "flight after 30s drain; those calls lose their "
                      "responses, but the pools stay alive so no late resume "
                      "touches freed state";
    }
    // The pools host ylt reconnect coroutines that reference pool storage
    // whether or not a user call is in flight (#3909), so the collection is
    // never freed (#3943 review).
    detail::KeepClientPoolsAlive(std::move(client_pools_));
}

tl::expected<void, ErrorCode> ClientRequester::cold_write_begin(
    const std::string &endpoint, const ColdWriteRequest &request) {
    return invoke_rpc<&RealClient::cold_write_begin, void>(endpoint, request);
}
tl::expected<void, ErrorCode> ClientRequester::cold_write_chunk(
    const std::string &endpoint, const ColdWriteChunk &chunk) {
    return invoke_rpc<&RealClient::cold_write_chunk, void>(endpoint, chunk);
}
tl::expected<void, ErrorCode> ClientRequester::cold_write_cancel(
    const std::string &endpoint, const ColdWriteRequest &request) {
    return invoke_rpc<&RealClient::cold_write_cancel, void>(endpoint, request);
}
tl::expected<void, ErrorCode> ClientRequester::cold_write_finish(
    const std::string &endpoint, const ColdWriteRequest &request) {
    return invoke_rpc<&RealClient::cold_write_finish, void>(endpoint, request);
}

tl::expected<BatchGetOffloadObjectResponse, ErrorCode>
ClientRequester::batch_get_offload_object(const std::string &client_addr,
                                          const std::vector<std::string> &keys,
                                          const std::vector<int64_t> &sizes) {
    auto result =
        invoke_rpc<&RealClient::batch_get_offload_object,
                   BatchGetOffloadObjectResponse>(client_addr, keys, sizes);
    if (!result) {
        LOG(ERROR)
            << "Failed to invoke batch_get_offload_object, client_addr = "
            << client_addr << ", error is: " << result.error();
    }
    return result;
}

tl::expected<BatchGetOffloadObjectResponse, ErrorCode>
ClientRequester::batch_get_offload_object_ranges(
    const std::string &client_addr, const std::vector<std::string> &keys,
    const std::vector<int64_t> &offsets, const std::vector<int64_t> &sizes,
    const std::vector<int64_t> &object_sizes) {
    auto result = invoke_rpc<&RealClient::batch_get_offload_object_ranges,
                             BatchGetOffloadObjectResponse>(
        client_addr, keys, offsets, sizes, object_sizes);
    if (!result) {
        LOG(ERROR) << "Failed to invoke batch_get_offload_object_ranges, "
                      "client_addr = "
                   << client_addr << ", error is: " << result.error();
    }
    return result;
}

tl::expected<VerifyDiskReplicaResponse, ErrorCode>
ClientRequester::verify_disk_replica(const std::string &client_addr,
                                     const VerifyDiskReplicaRequest &request) {
    auto result =
        invoke_rpc<&RealClient::verify_disk_replica, VerifyDiskReplicaResponse>(
            client_addr, request);
    if (!result) {
        LOG(ERROR) << "Failed to invoke verify_disk_replica, client_addr = "
                   << client_addr << ", error is: " << result.error();
    }
    return result;
}

void ClientRequester::release_offload_buffer(const std::string &client_addr,
                                             uint64_t batch_id) {
    // Fire-and-forget: attempt to release buffer, log errors but don't block
    auto result = invoke_rpc<&RealClient::release_offload_buffer, bool>(
        client_addr, batch_id);
    if (!result) {
        // This is expected in some cases (e.g., network issues, buffer already
        // GC'd) Log at INFO level since GC will eventually clean up anyway
        VLOG(1) << "Failed to release_offload_buffer for batch_id=" << batch_id
                << " at " << client_addr
                << " (will be GC'd): " << result.error();
    } else {
        VLOG(1) << "Successfully released buffer for batch_id=" << batch_id
                << " at " << client_addr;
    }
}

void ClientRequester::prefetch_offload_object(
    const std::string &client_addr, const std::vector<std::string> &keys,
    const std::vector<int64_t> &sizes, const std::string &tenant_id) {
    // Best-effort: old peers reject the unknown handler and network errors
    // are logged, never propagated. The keys simply stay SSD-only.
    auto result = invoke_rpc<&RealClient::prefetch_offload_object, bool>(
        client_addr, keys, sizes, tenant_id);
    if (!result) {
        VLOG(1) << "Failed to invoke prefetch_offload_object, client_addr = "
                << client_addr << ", error is: " << result.error();
    }
}

template <auto ServiceMethod, typename ReturnType, typename... Args>
tl::expected<ReturnType, ErrorCode> ClientRequester::invoke_rpc(
    const std::string &client_addr, Args &&...args) {
    RpcDrainGuard::ScopedCall inflight(rpc_drain_);
    if (!inflight.ok()) {
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    }
    auto client_pool = client_pools_->at(client_addr);
    return async_simple::coro::syncAwait(
        [&]() -> async_simple::coro::Lazy<tl::expected<ReturnType, ErrorCode>> {
            auto ret = co_await client_pool->send_request(
                [&](coro_io::client_reuse_hint,
                    coro_rpc::coro_rpc_client &client) {
                    return client.send_request<ServiceMethod>(
                        std::forward<Args>(args)...);
                });
            if (!ret.has_value()) {
                LOG(ERROR) << "Dummy Client not available";
                co_return tl::make_unexpected(ErrorCode::RPC_FAIL);
            }
            auto result = co_await std::move(ret.value());
            if (!result) {
                const ErrorCode err_code =
                    map_coro_rpc_error(result.error().code);
                LOG(ERROR) << "RPC call failed: error=" << toString(err_code)
                           << ", detail=" << result.error().msg;
                co_return tl::make_unexpected(err_code);
            }
            co_return std::move(result->result());
        }());
}
}  // namespace mooncake
