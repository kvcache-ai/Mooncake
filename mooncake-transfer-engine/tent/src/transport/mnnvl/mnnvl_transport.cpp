// Copyright 2024 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "tent/transport/mnnvl/mnnvl_transport.h"

#include <glog/logging.h>

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <iomanip>
#include <memory>
#include <stdexcept>
#include <unordered_map>

#include <sys/syscall.h>
#include <unistd.h>
// Older glibc (e.g. RHEL8 in manylinux2_28) does not define the pidfd
// syscall numbers in its kernel headers. The numbers below come from the
// arch-independent asm-generic/unistd.h table.
#ifndef SYS_pidfd_open
#define SYS_pidfd_open 434 /* since Linux 5.3 */
#endif
#ifndef SYS_pidfd_getfd
#define SYS_pidfd_getfd 438 /* since Linux 5.6 */
#endif

#include "cuda_driver.h"
#include <cuda_runtime.h>

#include "cuda_memcpy_batch_compat.h"
#include "tent/common/status.h"
#include "tent/runtime/slab.h"
#include "tent/runtime/control_plane.h"
#include "tent/common/utils/string_builder.h"
#include "tent/metrics/tent_metrics.h"

namespace mooncake {
namespace tent {

static Status buildCUmemAllocationProp(CUmemAllocationHandleType handle_type,
                                       CUmemAllocationProp &prop,
                                       int device_id) {
    prop.type = CU_MEM_ALLOCATION_TYPE_PINNED;
    prop.location.type = CU_MEM_LOCATION_TYPE_DEVICE;
    prop.requestedHandleTypes = handle_type;
    CUdevice device;
    CHECK_CU(MOONCAKE_CUDA_SYMBOL(cuDeviceGet)(&device, device_id));
    prop.location.id = device;
    int flag = 0;
    CHECK_CU(MOONCAKE_CUDA_SYMBOL(cuDeviceGetAttribute)(
        &flag, CU_DEVICE_ATTRIBUTE_GPU_DIRECT_RDMA_WITH_CUDA_VMM_SUPPORTED,
        device));
    if (flag) prop.allocFlags.gpuDirectRDMACapable = 1;
    return Status::OK();
}

static Status roundGranularity(CUmemAllocationProp &prop, size_t &granularity,
                               size_t &size) {
    CHECK_CU(MOONCAKE_CUDA_SYMBOL(cuMemGetAllocationGranularity)(
        &granularity, &prop, CU_MEM_ALLOC_GRANULARITY_MINIMUM));
    if (granularity == 0 || size > SIZE_MAX - (granularity - 1))
        return Status::InvalidArgument(
            "Invalid MNNVL allocation granularity or size" LOC_MARK);
    size = (size + granularity - 1) & ~(granularity - 1);
    if (size == 0) size = granularity;
    return Status::OK();
}

// Extended GPU Memory (EGM): host DRAM allocated through the CUDA VMM API
// with a HOST_NUMA location. Such allocations can be exported as fabric
// handles and read/written by GPUs on other nodes of a multi-node NVLink
// domain, so host-resident data (e.g. a CPU-side weight or KV cache) moves
// over NVLink instead of the NIC.
static Status buildEgmAllocationProp(CUmemAllocationHandleType handle_type,
                                     CUmemAllocationProp &prop, int numa_node) {
    prop.type = CU_MEM_ALLOCATION_TYPE_PINNED;
    prop.location.type = CU_MEM_LOCATION_TYPE_HOST_NUMA;
    prop.location.id = numa_node;
    prop.requestedHandleTypes = handle_type;
    return Status::OK();
}

// True when `handle` is a host-NUMA (EGM) allocation exportable with
// `handle_type`; used to tell EGM buffers apart from plain host memory that
// only supports cudaHostRegister.
static bool isEgmAllocation(CUmemGenericAllocationHandle handle,
                            CUmemAllocationHandleType handle_type) {
    CUmemAllocationProp prop = {};
    if (MOONCAKE_CUDA_SYMBOL(cuMemGetAllocationPropertiesFromHandle)(
            &prop, handle) != CUDA_SUCCESS)
        return false;
    return prop.location.type == CU_MEM_LOCATION_TYPE_HOST_NUMA &&
           (prop.requestedHandleTypes & handle_type);
}

// First CUDA device attached to `numa_node` (-1 when unknown). Copies to or
// from EGM memory should run on a GPU of the owning socket: the path is
// bounded by that socket's C2C link, and a GPU on the other socket adds a
// CPU-to-CPU hop.
static int findDeviceOnNuma(int numa_node) {
    if (numa_node < 0) return -1;
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess) return -1;
    for (int device_id = 0; device_id < device_count; ++device_id) {
        int host_numa = -1;
        if (cudaDeviceGetAttribute(&host_numa, cudaDevAttrHostNumaId,
                                   device_id) == cudaSuccess &&
            host_numa == numa_node)
            return device_id;
    }
    return -1;
}

// Host NUMA node for an EGM allocation. An explicit "cpu:N" wins. Otherwise
// use the node attached to the current CUDA device, the GPU that will
// usually move the data, and fall back to node 0 when it is unknown.
static int resolveEgmNumaNode(const LocationParser &location) {
    int device_id = -1;
    int device_numa = -1;
    if (cudaGetDevice(&device_id) != cudaSuccess ||
        cudaDeviceGetAttribute(&device_numa, cudaDevAttrHostNumaId,
                               device_id) != cudaSuccess) {
        device_numa = -1;
    }
    if (location.type() == "cpu" && location.index() >= 0) {
        if (device_numa >= 0 && device_numa != location.index()) {
            LOG(WARNING) << "MnnvlTransport: EGM allocation on NUMA node "
                         << location.index() << " while current CUDA device "
                         << device_id << " is attached to NUMA node "
                         << device_numa
                         << "; copies from this device cross sockets";
        }
        return location.index();
    }
    if (device_numa >= 0) {
        LOG(INFO) << "MnnvlTransport: EGM allocation without a NUMA node "
                  << "uses node " << device_numa << " of CUDA device "
                  << device_id;
        return device_numa;
    }
    LOG(WARNING) << "MnnvlTransport: unable to resolve the host NUMA node of "
                 << "the current CUDA device; EGM allocation uses node 0";
    return 0;
}

static bool supportFabricMem() {
    int num_devices = 0;
    cudaError_t err = cudaGetDeviceCount(&num_devices);
    if (err != cudaSuccess || num_devices == 0) {
        LOG(ERROR) << "Unable to find CUDA devices: "
                   << cudaGetErrorString(err);
        return false;
    }

    for (int device_id = 0; device_id < num_devices; ++device_id) {
        int device_support_fabric_mem = 0;
        auto result = MOONCAKE_CUDA_SYMBOL(cuDeviceGetAttribute)(
            &device_support_fabric_mem,
            CU_DEVICE_ATTRIBUTE_HANDLE_TYPE_FABRIC_SUPPORTED, device_id);
        if (result != CUDA_SUCCESS || !device_support_fabric_mem) {
            LOG(ERROR) << "Some CUDA devices does not support FABRIC mode";
            return false;
        }
    }
    return true;
}

namespace {

struct RetainedAllocation {
    CUmemGenericAllocationHandle handle;
    ~RetainedAllocation() { (void)MOONCAKE_CUDA_SYMBOL(cuMemRelease)(handle); }
};

// CUDA calls below must restore the submitting/polling thread's device on
// errors. The caller's exact CUDA context is restored: cudaSetDevice() alone
// would replace an application-created context with the primary context.
class MnnvlDeviceGuard {
   public:
    explicit MnnvlDeviceGuard(int device) {
        error_ = cudaGetDevice(&saved_);
        if (error_ != cudaSuccess || device < 0 || saved_ == device) return;
        if (MOONCAKE_CUDA_SYMBOL(cuCtxGetCurrent)(&saved_context_) !=
            CUDA_SUCCESS)
            saved_context_ = nullptr;
        error_ = cudaSetDevice(device);
        restore_ = error_ == cudaSuccess;
    }
    ~MnnvlDeviceGuard() {
        if (!restore_) return;
        if (saved_context_) {
            auto result = MOONCAKE_CUDA_SYMBOL(cuCtxSetCurrent)(saved_context_);
            if (result == CUDA_SUCCESS) return;
            LOG(WARNING) << "MnnvlTransport: unable to restore caller CUDA "
                            "context, cuResult "
                         << result;
        }
        (void)cudaSetDevice(saved_);
    }
    cudaError_t error() const { return error_; }

   private:
    int saved_{-1};
    CUcontext saved_context_{nullptr};
    bool restore_{false};
    cudaError_t error_{cudaSuccess};
};

// Completion events retain their creation context independently of the
// releasing thread's current context. Never replace it with a primary context.
class MnnvlCompletionContextGuard {
   public:
    explicit MnnvlCompletionContextGuard(const MnnvlCompletionEvent &event) {
        if (!event.context) {
            error_ = CUDA_ERROR_INVALID_CONTEXT;
            return;
        }
        error_ = MOONCAKE_CUDA_SYMBOL(cuCtxGetCurrent)(&saved_);
        if (error_ != CUDA_SUCCESS) return;
#if CUDA_VERSION >= 12000
        unsigned long long id = 0;
        error_ = MOONCAKE_CUDA_SYMBOL(cuCtxGetId)(event.context, &id);
        if (error_ != CUDA_SUCCESS) return;
        if (id != event.context_id) {
            error_ = CUDA_ERROR_INVALID_CONTEXT;
            return;
        }
#endif
        if (saved_ == event.context) return;
        error_ = MOONCAKE_CUDA_SYMBOL(cuCtxSetCurrent)(event.context);
        restore_ = error_ == CUDA_SUCCESS;
    }
    ~MnnvlCompletionContextGuard() {
        if (restore_ &&
            MOONCAKE_CUDA_SYMBOL(cuCtxSetCurrent)(saved_) != CUDA_SUCCESS)
            LOG(WARNING) << "MnnvlTransport: unable to restore caller CUDA "
                            "context after completion event cleanup";
    }
    CUresult error() const { return error_; }

   private:
    CUcontext saved_{nullptr};
    bool restore_{false};
    CUresult error_{CUDA_SUCCESS};
};

/// Thread-local cache of one caller-sync event per device. Events are
/// created lazily and released at thread exit; the destructor restores the
/// device around each destroy because event teardown must run on the
/// event's device on some CUDA-compatible runtimes.
class CallerSyncEventPool {
   public:
    cudaEvent_t getOrCreate(int device_id) {
        auto it = events_.find(device_id);
        if (it != events_.end()) return it->second;
        cudaEvent_t event = nullptr;
        if (cudaEventCreateWithFlags(&event, cudaEventDisableTiming) !=
            cudaSuccess) {
            return nullptr;
        }
        events_[device_id] = event;
        return event;
    }
    ~CallerSyncEventPool() {
        int saved_device = 0;
        cudaGetDevice(&saved_device);
        for (auto &entry : events_) {
            cudaSetDevice(entry.first);
            if (entry.second) cudaEventDestroy(entry.second);
        }
        cudaSetDevice(saved_device);
    }

   private:
    std::unordered_map<int, cudaEvent_t> events_;
};

thread_local CallerSyncEventPool tl_caller_sync_events;

Status drainMnnvlBatch(MnnvlSubBatch *batch) {
    std::lock_guard<std::mutex> lock(batch->mutex);
    if (!batch->async_stream.get()) return Status::OK();
    MnnvlDeviceGuard guard(batch->stream_device_id);
    CHECK_CUDA(guard.error());
    CHECK_CUDA(cudaStreamSynchronize(batch->async_stream.get()));
    return Status::OK();
}

/// Waits for producer work already queued on the caller's per-thread stream
/// so the copy submitted on the transport's internal stream cannot read the
/// source buffer before that work has executed. The default CPU wait mirrors
/// IntraNodeNvlinkTransport; gpu_wait enqueues the dependency on the internal
/// stream. Neither mode replaces external fencing for application streams.
Status syncWithCallerStream(cudaStream_t stream, int stream_device,
                            bool gpu_wait) {
    int device_id = 0;
    CHECK_CUDA(cudaGetDevice(&device_id));
    cudaEvent_t event = tl_caller_sync_events.getOrCreate(device_id);
    if (!event) {
        return Status::InternalError(
            "unable to create caller-sync event" LOC_MARK);
    }
    CHECK_CUDA(cudaEventRecord(event, cudaStreamPerThread));
    if (gpu_wait) {
        MnnvlDeviceGuard device(stream_device);
        CHECK_CUDA(device.error());
        // The wait captures this record; a later record on the thread-local
        // event does not change work already waiting on this stream.
        CHECK_CUDA(cudaStreamWaitEvent(stream, event, 0));
    } else {
        CHECK_CUDA(cudaEventSynchronize(event));
    }
    return Status::OK();
}

// Process-unique, so a cache tagged by one transport installation never
// matches another.
uint64_t nextRelocateEpoch() {
    static std::atomic<uint64_t> epoch{0};
    return epoch.fetch_add(1, std::memory_order_relaxed) + 1;
}

}  // namespace

MnnvlCompletionEventPool::~MnnvlCompletionEventPool() {
    for (auto &[device, events] : idle_) {
        for (const auto &event : events) {
            MnnvlCompletionContextGuard guard(event);
            if (guard.error() == CUDA_SUCCESS)
                (void)cudaEventDestroy(event.event);
        }
    }
}

Status MnnvlCompletionEventPool::acquire(int device,
                                         MnnvlCompletionEvent &completion) {
    MnnvlDeviceGuard guard(device);
    CHECK_CUDA(guard.error());
    MnnvlCompletionEvent owner;
    CHECK_CU(MOONCAKE_CUDA_SYMBOL(cuCtxGetCurrent)(&owner.context));
    if (!owner.context) {
        CHECK_CUDA(cudaFree(nullptr));
        CHECK_CU(MOONCAKE_CUDA_SYMBOL(cuCtxGetCurrent)(&owner.context));
    }
    if (!owner.context)
        return Status::InternalError("No current MNNVL completion context");
#if CUDA_VERSION >= 12000
    CHECK_CU(
        MOONCAKE_CUDA_SYMBOL(cuCtxGetId)(owner.context, &owner.context_id));
#endif
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto &events = idle_[device];
        for (size_t i = events.size(); i > 0; --i) {
            if (events[i - 1].context != owner.context ||
                events[i - 1].context_id != owner.context_id)
                continue;
            completion = events[i - 1];
            events[i - 1] = events.back();
            events.pop_back();
            TentMetrics::instance().recordMnnvlEvent(
                TentMetrics::MnnvlEvent::PoolHit);
            VLOG(1) << "MnnvlTransport: completion event pool hit device="
                    << device;
            return Status::OK();
        }
    }
    CHECK_CUDA(cudaEventCreateWithFlags(&owner.event, cudaEventDisableTiming));
    completion = owner;
    TentMetrics::instance().recordMnnvlEvent(TentMetrics::MnnvlEvent::PoolMiss);
    VLOG(1) << "MnnvlTransport: completion event pool miss device=" << device;
    return Status::OK();
}

void MnnvlCompletionEventPool::release(int device,
                                       const MnnvlCompletionEvent &completion,
                                       bool completed) {
    if (!completion.event) return;
    MnnvlCompletionContextGuard guard(completion);
    // A destroyed context already invalidated its events. Do not operate on
    // an event through a new context that happens to reuse the old handle.
    if (guard.error() != CUDA_SUCCESS) return;
    if (completed && capacity_ != 0) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto &events = idle_[device];
#if CUDA_VERSION >= 12000
        // Contexts can die after returning events (or while another context
        // has events in flight). Reclaim stale slots only under capacity
        // pressure, without switching contexts or touching invalid events.
        if (events.size() >= capacity_) {
            events.erase(
                std::remove_if(
                    events.begin(), events.end(),
                    [](const MnnvlCompletionEvent &event) {
                        unsigned long long id = 0;
                        const auto error = MOONCAKE_CUDA_SYMBOL(cuCtxGetId)(
                            event.context, &id);
                        // Other errors do not establish that the owner died.
                        return error == CUDA_ERROR_INVALID_CONTEXT ||
                               error == CUDA_ERROR_CONTEXT_IS_DESTROYED ||
                               (error == CUDA_SUCCESS &&
                                id != event.context_id);
                    }),
                events.end());
        }
#endif
        if (events.size() < capacity_) {
            events.push_back(completion);
            return;
        }
    }
    (void)cudaEventDestroy(completion.event);
}

MnnvlCompletion::~MnnvlCompletion() {
    // Default construction leaves both event and pool empty. Construction
    // paths assign pool before acquiring or adopting an event, so a non-null
    // event implies a non-null pool kept alive by shared ownership below.
    if (!event) return;
    MnnvlCompletionContextGuard guard(*this);
    // Only completed, error-free records can enter the idle pool. Pending
    // events and events that failed recording are never recycled.
    const bool completed =
        guard.error() == CUDA_SUCCESS && recorded &&
        (result == cudaSuccess || result == cudaErrorNotReady) &&
        cudaEventQuery(event) == cudaSuccess;
    pool->release(device, *this, completed);
}

MnnvlSubBatch::~MnnvlSubBatch() {
    if (!async_stream.get()) return;
    MnnvlDeviceGuard guard(stream_device_id);
    if (guard.error() == cudaSuccess &&
        cudaStreamQuery(async_stream.get()) != cudaSuccess) {
        auto error = cudaStreamSynchronize(async_stream.get());
        if (error != cudaSuccess)
            LOG(ERROR) << "MNNVL drain failed: " << cudaGetErrorString(error);
    }
    // Completion groups destruct before the stream handles return to their
    // pool.
    completion_groups.clear();
}

MnnvlTransport::MnnvlTransport()
    : installed_(false), relocate_epoch_(nextRelocateEpoch()) {}

MnnvlTransport::~MnnvlTransport() {
    // Drain copies before ending the GVA allocations' owner lifetime.
    auto status = quiesce();
    if (!status.ok()) LOG(WARNING) << status.ToString();
    gva_allocations_.clear();
    uninstall();
}

Status MnnvlTransport::install(std::string &local_segment_name,
                               std::shared_ptr<ControlService> metadata,
                               std::shared_ptr<Topology> local_topology,
                               std::shared_ptr<Config> conf) {
    if (installed_) {
        return Status::InvalidArgument(
            "MNNVL transport has been installed " LOC_MARK);
    }

    if (!conf) conf = std::make_shared<Config>();
    CHECK_STATUS(parseMnnvlConfig(*conf, options_));
    completion_pool_ = std::make_shared<MnnvlCompletionEventPool>(
        options_.completion_event_pool ? options_.completion_event_pool_capacity
                                       : 0);
    auto handle_type_str = conf->get("transports/nvlink/handle_type", "fabric");
    handle_type_ = handle_type_str == "fabric"
                       ? CU_MEM_HANDLE_TYPE_FABRIC
                       : CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR;
    // Same-host POSIX-FD VMM sharing does not require a FABRIC-capable GPU.
    // parseMnnvlConfig already rejects POSIX-FD handles in strict mode.
    if (handle_type_ == CU_MEM_HANDLE_TYPE_FABRIC && !supportFabricMem()) {
        return Status::InvalidArgument(
            "CUDA Fabric handle type not supported " LOC_MARK);
    }

    platform_ = dynamic_cast<CudaPlatform *>(&Platform::getLoader());
    if (!platform_)
        return Status::InvalidArgument("MNNVL requires the CUDA platform");
    metadata_ = metadata;
    local_segment_name_ = local_segment_name;
    local_topology_ = local_topology;
    conf_ = conf;
    machine_id_ = metadata->segmentManager().getLocal()->machine_id;

    // It seems that cudaMemcpy is much faster than cudaMemcpyAsync
    async_memcpy_threshold_ =
        conf_->get("transports/nvlink/async_memcpy_threshold", 1024) * 1024 *
        128;

    caps = Capabilities{};
    caps.dram_to_gpu = true;
    if (Platform::getLoader().type() != "cpu") caps.gpu_to_gpu = true;

    supported_ = true;
    host_register_ = conf_->get("transports/nvlink/host_register", true);
    egm_enabled_ = options_.egm_enabled;
    egm_strict_ = conf_->get("transports/mnnvl/egm_strict", false);
    if (egm_enabled_) {
        // Host buffers allocated through allocateLocalMemory() (or any
        // HOST_NUMA VMM allocation registered by the caller) are exported
        // like device memory, so peers can address them directly.
        caps.dram_to_dram = true;
        caps.gpu_to_dram = true;
        LOG(INFO) << "MnnvlTransport: EGM host memory over NVLink enabled"
                  << (egm_strict_ ? " (strict)" : "");
    } else if (egm_strict_) {
        LOG(WARNING) << "MnnvlTransport: transports/mnnvl/egm_strict is set "
                     << "without transports/mnnvl/egm; host allocations "
                     << "through MNNVL will fail";
    }
    CHECK_STATUS(setPeerAccess());
    installed_ = true;
#if CUDART_VERSION >= 13000
    const char *copy_api = "cudaMemcpyBatchAsync";
#elif CUDART_VERSION >= 12080
    const char *copy_api =
        loadCudaMemcpyBatchAsync() ? "cudaMemcpyBatchAsync" : "cudaMemcpyAsync";
#else
    const char *copy_api = "cudaMemcpyAsync";
#endif
    LOG(INFO) << "MnnvlTransport: installed segment=" << local_segment_name_
              << " handle_type="
              << (handle_type_ == CU_MEM_HANDLE_TYPE_FABRIC ? "fabric"
                                                            : "posix_fd")
              << " require_fabric=" << options_.require_fabric
              << " completion_event_pool=" << options_.completion_event_pool
              << " pool_capacity="
              << (options_.completion_event_pool
                      ? options_.completion_event_pool_capacity
                      : 0)
              << " sync_mode=" << (options_.gpu_wait ? "gpu_wait" : "cpu_block")
              << " egm=" << egm_enabled_ << " copy_api=" << copy_api
              << " cuda_runtime=" << CUDART_VERSION;
    return Status::OK();
}

Status MnnvlTransport::uninstall() {
    if (installed_) {
        {
            std::lock_guard<std::mutex> lock(allocate_mutex_);
            if (!gva_allocations_.empty())
                return Status::InvalidArgument(
                    "Free GVA allocations before uninstall" LOC_MARK);
        }
        CHECK_STATUS(quiesce());
        {
            std::lock_guard<std::mutex> lock(registration_mutex_);
            for (auto &entry : pinned_host_buffers_)
                cudaHostUnregister((void *)entry.first);
            pinned_host_buffers_.clear();
            for (auto &entry : exported_fds_) close(entry.second);
            exported_fds_.clear();
        }
        metadata_.reset();
        // quiesce() drained the transport streams, so no copy can still
        // target these mappings.
        RWSpinlock::WriteGuard guard(relocate_lock_);
        for (auto &segment : relocate_map_) {
            for (auto &entry : segment.second)
                CHECK_STATUS(releaseImportedEntry(entry.second));
        }
        for (auto &entry : retired_entries_)
            CHECK_STATUS(releaseImportedEntry(entry));
        relocate_map_.clear();
        retired_entries_.clear();
        // Invalidate every thread's cached copy of the cleared mappings.
        relocate_epoch_.store(nextRelocateEpoch(), std::memory_order_release);
        installed_ = false;
    }
    return Status::OK();
}

Status MnnvlTransport::quiesce() {
    std::lock_guard<std::mutex> lock(batch_mutex_);
    Status first_error = Status::OK();
    for (auto *batch : active_batches_) {
        auto status = drainMnnvlBatch(batch);
        if (first_error.ok() && !status.ok()) first_error = status;
    }
    std::lock_guard<std::mutex> allocation_lock(allocate_mutex_);
    for (auto it = failed_allocations_.begin();
         it != failed_allocations_.end();) {
        auto status = releaseLocalAllocation(*it);
        if (status.ok()) {
            it = failed_allocations_.erase(it);
        } else {
            if (first_error.ok()) first_error = status;
            ++it;
        }
    }
    return first_error;
}

Status MnnvlTransport::allocateSubBatch(SubBatchRef &batch, size_t max_size) {
    auto mnnvl_batch = Slab<MnnvlSubBatch>::Get().allocate();
    if (!mnnvl_batch)
        return Status::InternalError("Unable to allocate MNNVL sub-batch");
    batch = mnnvl_batch;
    mnnvl_batch->task_list.reserve(max_size);
    mnnvl_batch->max_size = max_size;
    mnnvl_batch->shared_polling = options_.completion_event_pool;
    {
        std::lock_guard<std::mutex> lock(batch_mutex_);
        active_batches_.insert(mnnvl_batch);
    }
    // Streams are created lazily in submitTransferTasks where the correct
    // GPU device can be inferred from request source pointers.
    return Status::OK();
}

Status MnnvlTransport::freeSubBatch(SubBatchRef &batch) {
    auto mnnvl_batch = dynamic_cast<MnnvlSubBatch *>(batch);
    if (!mnnvl_batch)
        return Status::InvalidArgument("Invalid MNNVL sub-batch" LOC_MARK);
    std::lock_guard<std::mutex> lock(batch_mutex_);
    CHECK_STATUS(drainMnnvlBatch(mnnvl_batch));
    active_batches_.erase(mnnvl_batch);
    // Completion leases are released by ~MnnvlSubBatch(), which Slab's
    // deallocate() invokes before returning the storage. Completed events
    // may return to their pool; streams are also pool-managed.
    Slab<MnnvlSubBatch>::Get().deallocate(mnnvl_batch);
    batch = nullptr;
    return Status::OK();
}

Status MnnvlTransport::submitTransferTasks(
    SubBatchRef batch, const std::vector<Request> &request_list) {
    auto mnnvl_batch = dynamic_cast<MnnvlSubBatch *>(batch);
    if (!mnnvl_batch)
        return Status::InvalidArgument("Invalid MNNVL sub-batch" LOC_MARK);

    std::lock_guard<std::mutex> lock(mnnvl_batch->mutex);
    if (request_list.size() >
        mnnvl_batch->max_size - mnnvl_batch->task_list.size())
        return Status::TooManyRequests("Exceed batch capacity" LOC_MARK);
    if (request_list.empty()) return Status::OK();
    if (!metadata_ || !platform_ || !completion_pool_)
        return Status::InvalidArgument("MNNVL is not installed" LOC_MARK);

    // Get local segment for buffer lookup
    auto &segment_manager = metadata_->segmentManager();
    // Owning reference: keeps the snapshot alive while we read through it.
    SegmentDescRef local_segment = segment_manager.getLocal();
    if (!local_segment)
        return Status::InternalError("Local segment not found" LOC_MARK);

    // Determine device for this batch and validate all requests
    int batch_device_id = -1;
    std::vector<MnnvlTask> validated;
    validated.reserve(request_list.size());

    for (const auto &request : request_list) {
        if (request.opcode != Request::READ && request.opcode != Request::WRITE)
            return Status::InvalidArgument("Invalid MNNVL operation" LOC_MARK);
        // Find the buffer this source pointer belongs to
        BufferDesc *buf = local_segment->findBuffer(
            reinterpret_cast<uint64_t>(request.source), request.length);
        if (!buf) {
            return Status::InvalidArgument(
                "Unregistered buffer: source pointer not in any registered "
                "buffer" LOC_MARK);
        }

        // Device for the copy stream: the buffer's GPU for "cuda:N"; for host
        // buffers ("cpu:N") a GPU attached to NUMA node N, so EGM traffic
        // stays on the owning socket's C2C link (-1 if unknown).
        LocationParser buf_location(buf->location);
        int device_id = buf_location.type() == "cuda"
                            ? buf_location.index()
                            : findDeviceOnNuma(buf_location.index());

        // Capture the first GPU device encountered for stream creation.
        // Mixed-GPU batches use the first GPU's stream and rely on CUDA P2P
        // for cross-device access (same behavior as pre-#2569 code).
        // A future refactor could group requests by device and dispatch to
        // per-device streams, but that requires SubBatch structure changes.
        if (batch_device_id < 0 && device_id >= 0) {
            batch_device_id = device_id;
        }

        // Validate the whole submission before changing existing SubBatch work.
        MnnvlTask task;
        uint64_t target_addr = request.target_offset;
        if (request.target_id == LOCAL_SEGMENT_ID) {
            if (!local_segment->findBuffer(target_addr, request.length))
                return Status::InvalidArgument(
                    "Unregistered MNNVL local target" LOC_MARK);
        } else {
            auto status = relocateSharedMemoryAddress(
                target_addr, request.length, request.target_id);
            if (!status.ok()) return status;
        }

        task.target_addr = target_addr;
        task.request = request;
        task.status_word = TransferStatusEnum::PENDING;
        validated.push_back(std::move(task));
    }

    int caller_device = -1;
    CHECK_CUDA(cudaGetDevice(&caller_device));
    int stream_device =
        mnnvl_batch->async_stream.get()
            ? mnnvl_batch->stream_device_id
            : (batch_device_id >= 0 ? batch_device_id : caller_device);
    CUDAStreamHandle new_stream;
    if (!mnnvl_batch->async_stream.get()) {
        MnnvlDeviceGuard guard(stream_device);
        CHECK_CUDA(guard.error());
        CHECK_STATUS(platform_->getStreamFromPool(new_stream, stream_device));
    }
    cudaStream_t stream = mnnvl_batch->async_stream.get()
                              ? mnnvl_batch->async_stream.get()
                              : new_stream.get();
    auto completion = std::make_unique<MnnvlCompletion>();
    completion->pool = completion_pool_;
    completion->device = stream_device;
    CHECK_STATUS(completion_pool_->acquire(stream_device, *completion));

    // Reserve all bookkeeping before enqueueing any copy. Record on the
    // original caller device; syncWithCallerStream restores it after a
    // cross-device wait.
    std::vector<MnnvlTask *> new_tasks;
    new_tasks.reserve(validated.size());
    std::vector<void *> srcs, dsts;
    std::vector<size_t> sizes;
    srcs.reserve(validated.size());
    dsts.reserve(validated.size());
    sizes.reserve(validated.size());
    for (const auto &task : validated) {
        void *target = reinterpret_cast<void *>(task.target_addr);
        const bool read = task.request.opcode == Request::READ;
        srcs.push_back(read ? target : task.request.source);
        dsts.push_back(read ? task.request.source : target);
        sizes.push_back(task.request.length);
    }
    mnnvl_batch->completion_groups.reserve(
        mnnvl_batch->completion_groups.size() + 1);
    // Requests carrying a producer_event are ordered on the device by
    // startTransfer, so the caller-stream sync is skipped when every request
    // has one.
    const bool need_caller_sync = std::any_of(
        request_list.begin(), request_list.end(), [](const Request &request) {
            return request.producer_event == nullptr;
        });
    if (need_caller_sync)
        CHECK_STATUS(
            syncWithCallerStream(stream, stream_device, options_.gpu_wait));
    MnnvlDeviceGuard guard(stream_device);
    CHECK_CUDA(guard.error());

    if (new_stream.get()) {
        mnnvl_batch->async_stream = std::move(new_stream);
        mnnvl_batch->stream_device_id = stream_device;
        VLOG(1) << "MnnvlTransport: copy stream ready batch=" << mnnvl_batch
                << " device=" << stream_device;
    }
    const size_t group = mnnvl_batch->completion_groups.size();
    for (auto &task : validated) {
        task.completion_group = group;
        mnnvl_batch->task_list.push_back(std::move(task));
        new_tasks.push_back(&mnnvl_batch->task_list.back());
    }
    mnnvl_batch->completion_groups.push_back(std::move(completion));
    // Only aggregate diagnostic fields when verbose logging is enabled.
    if (VLOG_IS_ON(1)) {
        uint64_t bytes = 0;
        size_t reads = 0, local = 0;
        for (const auto &request : request_list) {
            bytes += request.length;
            reads += request.opcode == Request::READ;
            local += request.target_id == LOCAL_SEGMENT_ID;
        }
        VLOG(1) << "MnnvlTransport: submit batch=" << mnnvl_batch
                << " group=" << group << " device=" << stream_device
                << " tasks=" << request_list.size() << " bytes=" << bytes
                << " reads=" << reads
                << " writes=" << request_list.size() - reads
                << " local=" << local
                << " remote=" << request_list.size() - local << " handle_type="
                << (handle_type_ == CU_MEM_HANDLE_TYPE_FABRIC ? "fabric"
                                                              : "posix_fd")
                << " sync_mode="
                << (options_.gpu_wait ? "gpu_wait" : "cpu_block");
    }
    startTransfer(new_tasks, srcs, dsts, sizes, mnnvl_batch,
                  *mnnvl_batch->completion_groups.back());
    return Status::OK();
}

void MnnvlTransport::startTransfer(std::vector<MnnvlTask *> &tasks,
                                   std::vector<void *> &srcs,
                                   std::vector<void *> &dsts,
                                   std::vector<size_t> &sizes,
                                   MnnvlSubBatch *batch,
                                   MnnvlCompletion &completion) {
    if (tasks.empty()) return;
    cudaStream_t stream = batch->async_stream.get();

    // Order the copies after each distinct producer event on the device, so
    // a producer on any application stream is covered without blocking the
    // CPU. No copy is queued yet, so a failure here needs no drain.
    std::vector<cudaEvent_t> waited_events;
    for (auto *task : tasks) {
        auto producer =
            reinterpret_cast<cudaEvent_t>(task->request.producer_event);
        if (!producer || std::find(waited_events.begin(), waited_events.end(),
                                   producer) != waited_events.end())
            continue;
        auto wait_err = cudaStreamWaitEvent(stream, producer, 0);
        if (wait_err != cudaSuccess) {
            LOG(ERROR) << "MNNVL producer event wait failed: "
                       << cudaGetErrorString(wait_err) << "; batch=" << batch
                       << " group=" << tasks.front()->completion_group
                       << " device=" << completion.device;
            completion.result = wait_err;
            for (auto *t : tasks) t->status_word = TransferStatusEnum::FAILED;
            return;
        }
        waited_events.push_back(producer);
    }

    cudaError_t err;

#if CUDART_VERSION >= 13000
    cudaMemcpyAttributes attr{};
    attr.srcAccessOrder = cudaMemcpySrcAccessOrderStream;
    size_t attrs_idx = 0;
    err = cudaMemcpyBatchAsync(const_cast<const void **>(dsts.data()),
                               const_cast<const void **>(srcs.data()),
                               sizes.data(), srcs.size(), &attr, &attrs_idx, 1,
                               stream);
#elif CUDART_VERSION >= 12080
    cudaMemcpyAttributes attr{};
    attr.srcAccessOrder = cudaMemcpySrcAccessOrderStream;
    size_t attrs_idx = 0;
    size_t fail_idx = tasks.size();
    err = cudaMemcpyBatchAsyncCompat(dsts.data(), srcs.data(), sizes.data(),
                                     srcs.size(), &attr, &attrs_idx, 1,
                                     &fail_idx, stream);
    if (err != cudaSuccess && err != cudaErrorCallRequiresNewerDriver &&
        fail_idx < tasks.size()) {
        LOG(ERROR) << "MnnvlTransport::startTransfer internal error: "
                   << "cudaMemcpyBatchAsync failed at task index " << fail_idx
                   << " (src=" << srcs[fail_idx] << ", dst=" << dsts[fail_idx]
                   << ", size=" << sizes[fail_idx]
                   << "): " << cudaGetErrorString(err);
    }
#else
    err = cudaErrorCallRequiresNewerDriver;
#endif

    // A runtime can expose batch memcpy while the installed driver cannot
    // execute it. Mirror NVLink's fallback on the same ordered stream. Other
    // errors may follow a partially accepted batch and must not replay copies.
    if (err == cudaErrorCallRequiresNewerDriver) {
        (void)cudaGetLastError();
        err = cudaSuccess;
        for (size_t i = 0; i < tasks.size(); ++i) {
            err = cudaMemcpyAsync(dsts[i], srcs[i], sizes[i], cudaMemcpyDefault,
                                  stream);
            if (err != cudaSuccess) break;
        }
    }

    if (err == cudaSuccess) {
        err = cudaEventRecord(completion.event, stream);
        completion.recorded = err == cudaSuccess;
    }
    if (err != cudaSuccess) {
        // Batch memcpy may have accepted a prefix. Drain before terminal
        // failure allows runtime teardown or recovery to reuse these buffers.
        // Submission remains successful: returning an error here would invite
        // redispatch.
        const auto drain = cudaStreamSynchronize(stream);
        LOG(ERROR) << "MNNVL copy/completion failed: "
                   << cudaGetErrorString(err)
                   << "; drain: " << cudaGetErrorString(drain)
                   << "; batch=" << batch
                   << " group=" << tasks.front()->completion_group
                   << " device=" << completion.device;
        completion.result = err;
        for (auto *task : tasks) task->status_word = TransferStatusEnum::FAILED;
    }
}

Status MnnvlTransport::getTransferStatus(SubBatchRef batch, int task_id,
                                         TransferStatus &status) {
    auto mnnvl_batch = dynamic_cast<MnnvlSubBatch *>(batch);
    if (!mnnvl_batch)
        return Status::InvalidArgument("Invalid MNNVL sub-batch" LOC_MARK);
    std::lock_guard<std::mutex> lock(mnnvl_batch->mutex);
    if (task_id < 0 || task_id >= (int)mnnvl_batch->task_list.size()) {
        return Status::InvalidArgument("Invalid task id" LOC_MARK);
    }
    auto &task = mnnvl_batch->task_list[task_id];
    if (task.status_word == TransferStatusEnum::PENDING) {
        auto &completion =
            *mnnvl_batch->completion_groups[task.completion_group];
        if (completion.result == cudaErrorNotReady &&
            (!mnnvl_batch->shared_polling || completion.last_polled_task < 0 ||
             task_id <= completion.last_polled_task)) {
            MnnvlDeviceGuard guard(completion.device);
            TentMetrics::instance().recordMnnvlEvent(
                TentMetrics::MnnvlEvent::CompletionQuery);
            // Once copies are accepted, return terminal task status even if the
            // CUDA context fails; a poll error would invite redispatch.
            completion.result = guard.error() == cudaSuccess
                                    ? cudaEventQuery(completion.event)
                                    : guard.error();
            if (completion.result != cudaSuccess &&
                completion.result != cudaErrorNotReady) {
                const auto drain =
                    cudaStreamSynchronize(mnnvl_batch->async_stream.get());
                LOG(ERROR) << "MNNVL completion query failed: "
                           << cudaGetErrorString(completion.result)
                           << "; drain: " << cudaGetErrorString(drain);
            }
            // The cached terminal result makes this one log per submission,
            // not one per task or repeated status poll.
            if (completion.result != cudaErrorNotReady) {
                VLOG(1) << "MnnvlTransport: complete batch=" << mnnvl_batch
                        << " group=" << task.completion_group
                        << " device=" << completion.device << " status="
                        << (completion.result == cudaSuccess ? "COMPLETED"
                                                             : "FAILED")
                        << " result=" << cudaGetErrorString(completion.result);
            }
        }
        completion.last_polled_task = task_id;
        if (completion.result == cudaSuccess) {
            task.transferred_bytes = task.request.length;
            task.status_word = task.cancel_requested
                                   ? TransferStatusEnum::CANCELED
                                   : TransferStatusEnum::COMPLETED;
        } else if (completion.result != cudaErrorNotReady) {
            task.status_word = TransferStatusEnum::FAILED;
        }
    }
    // Read status AFTER the poll so a just-observed completion/failure is
    // reported on this call rather than one poll cycle late.
    status = TransferStatus{task.status_word, task.transferred_bytes};
    return Status::OK();
}

Status MnnvlTransport::cancelTransferTask(SubBatchRef batch, int task_id) {
    auto *mnnvl_batch = dynamic_cast<MnnvlSubBatch *>(batch);
    if (!mnnvl_batch)
        return Status::InvalidArgument("Invalid MNNVL sub-batch" LOC_MARK);
    // submitTransferTasks holds this mutex through CUDA submission. The
    // runtime handles cancellation before dispatch; here already-queued
    // copies must finish before their buffers can be released.
    std::lock_guard<std::mutex> lock(mnnvl_batch->mutex);
    if (task_id < 0 || task_id >= (int)mnnvl_batch->task_list.size())
        return Status::InvalidArgument("Invalid task id" LOC_MARK);
    auto &task = mnnvl_batch->task_list[task_id];
    if (task.status_word == TransferStatusEnum::PENDING)
        task.cancel_requested = true;
    return Status::OK();
}

Status MnnvlTransport::ensureCudaContext() {
    CUcontext context = nullptr;
    auto result = MOONCAKE_CUDA_SYMBOL(cuCtxGetCurrent)(&context);
    if (result == CUDA_ERROR_NOT_INITIALIZED) {
        CHECK_CU(MOONCAKE_CUDA_SYMBOL(cuInit)(0));
        result = MOONCAKE_CUDA_SYMBOL(cuCtxGetCurrent)(&context);
    }
    CHECK_CU(result);
    // Keep an application-supplied context rather than replacing it with
    // device 0's primary context.
    if (context) return Status::OK();

    int device = 0;
    CHECK_CUDA(cudaGetDevice(&device));
    CHECK_CUDA(cudaSetDevice(device));
    CHECK_CUDA(cudaFree(nullptr));
    CHECK_CU(MOONCAKE_CUDA_SYMBOL(cuCtxGetCurrent)(&context));
    if (!context)
        return Status::InternalError("No current MNNVL CUDA context" LOC_MARK);
    return Status::OK();
}

Status MnnvlTransport::getLocalAllocationRange(uint64_t address, size_t length,
                                               uint64_t &base, size_t &size) {
    base = 0;
    size = 0;
    if (!address || !length || length > UINT64_MAX - address)
        return Status::InvalidArgument("Invalid MNNVL buffer range" LOC_MARK);
    std::lock_guard<std::mutex> lock(allocate_mutex_);
    for (const auto &entry : gva_allocations_) {
        const auto &memory = *entry.second;
        const auto allocation_base = memory.address();
        if (!memory.mapped() || address < allocation_base ||
            address - allocation_base >= memory.mappedSize())
            continue;
        const auto offset = address - allocation_base;
        if (offset > memory.size() || length > memory.size() - offset)
            return Status::InvalidArgument(
                "MNNVL buffer exceeds its GVA allocation" LOC_MARK);
        base = allocation_base;
        size = memory.mappedSize();
        return Status::OK();
    }
    for (const auto &entry : allocate_set_) {
        const auto &allocation = entry.second;
        const auto allocation_base =
            reinterpret_cast<uint64_t>(allocation.addr);
        if (!allocation.mapped || !allocation_base || !allocation.size ||
            allocation.size > UINT64_MAX - allocation_base ||
            address < allocation_base ||
            address - allocation_base >= allocation.size)
            continue;
        if (length > allocation.size - (address - allocation_base))
            return Status::InvalidArgument(
                "MNNVL buffer exceeds its owned VMM allocation" LOC_MARK);
        base = allocation_base;
        size = allocation.size;
        return Status::OK();
    }
    // External allocations must still be checked through the CUDA query.
    return Status::OK();
}

namespace {

Status collectMnnvlWaitEvents(Transport::SubBatchRef batch,
                              std::vector<cudaEvent_t> *out_events) {
    auto *mnnvl_batch = dynamic_cast<MnnvlSubBatch *>(batch);
    if (!mnnvl_batch) {
        return Status::InvalidArgument("Invalid MNNVL sub-batch" LOC_MARK);
    }
    std::lock_guard<std::mutex> lock(mnnvl_batch->mutex);
    if (mnnvl_batch->task_list.empty()) {
        return Status::InvalidArgument(
            "Cannot wait on empty MNNVL sub-batch" LOC_MARK);
    }
    if (mnnvl_batch->completion_groups.empty()) {
        return Status::InternalError(
            "MNNVL sub-batch has no completion groups" LOC_MARK);
    }
    if (out_events) {
        out_events->reserve(mnnvl_batch->completion_groups.size());
    }
    for (const auto &completion : mnnvl_batch->completion_groups) {
        if (!completion || !completion->recorded || !completion->event) {
            return Status::InternalError(
                "MNNVL completion event is not recorded" LOC_MARK);
        }
        if (completion->result != cudaSuccess &&
            completion->result != cudaErrorNotReady) {
            return Status::InternalError(
                std::string("MNNVL transfer failed: ") +
                cudaGetErrorString(completion->result) + LOC_MARK);
        }
        if (out_events) {
            out_events->push_back(completion->event);
        }
    }
    return Status::OK();
}

}  // namespace

Status MnnvlTransport::validateSubBatchStreamWait(SubBatchRef batch,
                                                  void *stream) const {
    CHECK_STATUS(collectMnnvlWaitEvents(batch, nullptr));
    return validateCudaStreamForWait(static_cast<cudaStream_t>(stream));
}

Status MnnvlTransport::waitSubBatchOnStream(SubBatchRef batch, void *stream) {
    std::vector<cudaEvent_t> events;
    CHECK_STATUS(collectMnnvlWaitEvents(batch, &events));
    return enqueueStreamWaitOnEvents(static_cast<cudaStream_t>(stream),
                                     events.data(), events.size());
}

Status MnnvlTransport::addMemoryBuffer(BufferDesc &desc,
                                       const MemoryOptions &options) {
    if (desc.addr == 0 || desc.length == 0 ||
        desc.length > UINT64_MAX - desc.addr)
        return Status::InvalidArgument("Invalid MNNVL buffer range" LOC_MARK);
    LocationParser location(desc.location);
    bool is_host =
        location.type() == "cpu" || location.type() == kWildcardLocation;
    if (!is_host && location.type() != "cuda")
        return Status::InvalidArgument(
            "Unrecognized location - neither cpu or cuda: " + location.type());

    uint64_t owned_base = 0;
    size_t owned_size = 0;
    CHECK_STATUS(getLocalAllocationRange(desc.addr, desc.length, owned_base,
                                         owned_size));
    if (!owned_base && options.allocation_base) {
        // The caller owns this mapping and recorded its extent, which is the
        // only reliable source for HOST_NUMA VMM memory: cuMemGetAddressRange
        // is documented for cuMemAlloc/cuMemAllocPitch and may report a zero
        // base for a cuMemCreate/cuMemMap mapping. Validate the recorded
        // extent instead of trusting the driver query.
        if (options.allocation_length == 0 ||
            options.allocation_base > desc.addr ||
            desc.addr - options.allocation_base > options.allocation_length ||
            desc.length > options.allocation_length -
                              (desc.addr - options.allocation_base))
            return Status::InvalidArgument(
                "MNNVL recorded allocation extent does not cover the "
                "buffer" LOC_MARK);
        owned_base = options.allocation_base;
        owned_size = options.allocation_length;
    }
    CHECK_STATUS(ensureCudaContext());

    auto pin_host = [&]() -> Status {
        if (!host_register_) return Status::OK();
        std::lock_guard<std::mutex> lock(registration_mutex_);
        if (pinned_host_buffers_.count(desc.addr))
            return Status::InvalidArgument("MNNVL host buffer already pinned");
        // Allocate bookkeeping before pinning; a failed attempt gets no token.
        auto owner = std::make_shared<const uint8_t>(0);
        auto entry =
            pinned_host_buffers_.emplace(desc.addr, HostPin{desc.length, owner})
                .first;
        auto error = cudaHostRegister((void *)desc.addr, desc.length,
                                      cudaHostRegisterDefault);
        if (error != cudaSuccess) {
            pinned_host_buffers_.erase(entry);
            return Status::InternalError(std::string("cudaHostRegister: ") +
                                         cudaGetErrorString(error));
        }
        desc.mnnvl_host_pin = std::move(owner);
        return Status::OK();
    };
    if (options.perm == kLocalReadWrite) {
        if (!is_host) return Status::OK();
        CUmemGenericAllocationHandle local_handle;
        if (MOONCAKE_CUDA_SYMBOL(cuMemRetainAllocationHandle)(
                &local_handle, (void *)desc.addr) == CUDA_SUCCESS) {
            RetainedAllocation retained{local_handle};
            if (isEgmAllocation(local_handle, handle_type_))
                return Status::OK();
        }
        return pin_host();
    }
    // A range that must stay remotely addressable may not silently degrade to
    // a local-only registration. transports/mnnvl/egm_strict keeps the
    // engine-wide policy that predates the per-buffer flag.
    const bool required_export =
        options.require_remote_export || (egm_strict_ && options.type == MNNVL);
    // A POSIX-fd handle is only shareable within the host, so it cannot
    // satisfy a request for a remote export.
    if (options.require_remote_export &&
        handle_type_ != CU_MEM_HANDLE_TYPE_FABRIC)
        return Status::InvalidArgument(
            "MnnvlTransport: require_remote_export needs fabric "
            "handles" LOC_MARK);
    CUmemGenericAllocationHandle handle;
    auto result = MOONCAKE_CUDA_SYMBOL(cuMemRetainAllocationHandle)(
        &handle, (void *)desc.addr);
    if (is_host) {
        bool egm = egm_enabled_ && result == CUDA_SUCCESS &&
                   isEgmAllocation(handle, handle_type_);
        if (result == CUDA_SUCCESS && !egm)
            MOONCAKE_CUDA_SYMBOL(cuMemRelease)(handle);
        if (!egm) {
            if (required_export) {
                return Status::InvalidArgument(
                    "MnnvlTransport: strict EGM registration of a host "
                    "buffer that is not an exportable EGM allocation" LOC_MARK);
            }
            if (options_.require_fabric && egm_enabled_) {
                TentMetrics::instance().recordMnnvlEvent(
                    TentMetrics::MnnvlEvent::StrictFailure);
                return Status::InvalidArgument(
                    "Strict MNNVL requires an exportable EGM allocation");
            }
            // Plain host memory: usable as the local side of a transfer
            // (dram_to_gpu) but not addressable by peers.
            return pin_host();
        }
    } else if (result != CUDA_SUCCESS) {
        if (required_export)
            return Status::InvalidArgument(
                "MNNVL remote registration requires exportable VMM "
                "memory" LOC_MARK);
        if (options_.require_fabric) {
            TentMetrics::instance().recordMnnvlEvent(
                TentMetrics::MnnvlEvent::StrictFailure);
            return Status::InvalidArgument(
                "Strict MNNVL requires fabric-exportable GPU memory; use "
                "local-only registration for local endpoints");
        }
        LOG(INFO) << "Memory region " << (void *)desc.addr
                  << "  will not be registered for MNNVL transport.";
        return Status::OK();
    }

    RetainedAllocation retained{handle};
    if (options_.require_fabric) {
        CUmemAllocationProp prop = {};
        CHECK_CU(MOONCAKE_CUDA_SYMBOL(cuMemGetAllocationPropertiesFromHandle)(
            &prop, handle));
        if (!(prop.requestedHandleTypes & CU_MEM_HANDLE_TYPE_FABRIC)) {
            TentMetrics::instance().recordMnnvlEvent(
                TentMetrics::MnnvlEvent::StrictFailure);
            return Status::InvalidArgument(
                "Strict MNNVL allocation has no FABRIC handle type");
        }
    }
    // cuMemGetAddressRange need not support VMM mappings (a HOST_NUMA mapping
    // can report base 0). Allocations created here have an authoritative
    // mapped extent, including granularity rounding, even for subranges.
    CUdeviceptr real_base = static_cast<CUdeviceptr>(owned_base);
    size_t real_size = owned_size;
    result = CUDA_SUCCESS;
    if (!owned_base)
        result = MOONCAKE_CUDA_SYMBOL(cuMemGetAddressRange)(
            &real_base, &real_size, (CUdeviceptr)desc.addr);
    if (result != CUDA_SUCCESS || real_base == 0 || real_size == 0) {
        if (options_.require_fabric) {
            TentMetrics::instance().recordMnnvlEvent(
                TentMetrics::MnnvlEvent::StrictFailure);
            return Status::InternalError(
                "Strict MNNVL cannot determine export allocation extent");
        }
        if (required_export)
            return Status::InvalidArgument(
                std::string(
                    "MNNVL export has no covering VMM range: cuResult ") +
                std::to_string(result) + ", base " + std::to_string(real_base) +
                ", size " + std::to_string(real_size) + LOC_MARK);
        LOG(WARNING) << "MnnvlTransport: cuMemGetAddressRange for "
                     << (void *)desc.addr << " returned cuResult " << result
                     << ", base " << (void *)real_base << ", size " << real_size
                     << "; mapping from the requested address";
        const uint64_t granularity = 2 * 1024 * 1024;
        if (desc.length > UINT64_MAX - (granularity - 1))
            return Status::InvalidArgument("MNNVL export extent overflow");
        real_base = desc.addr;
        real_size = (desc.length + granularity - 1) & ~(granularity - 1);
    }
    const uint64_t allocation_base = real_base;
    if (desc.addr < allocation_base ||
        desc.addr - allocation_base > real_size ||
        desc.length > real_size - (desc.addr - allocation_base))
        return Status::InvalidArgument("MNNVL registration exceeds allocation");
    const uint64_t allocation_offset = desc.addr - allocation_base;

    int exported_fd = -1;
    if (handle_type_ == CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR) {
        result = MOONCAKE_CUDA_SYMBOL(cuMemExportToShareableHandle)(
            &exported_fd, handle, handle_type_, 0);
        if (result == CUDA_SUCCESS)
            desc.mnnvl_handle =
                std::to_string(getpid()) + "-" + std::to_string(exported_fd);
    } else {
        CUmemFabricHandle export_handle;
        result = MOONCAKE_CUDA_SYMBOL(cuMemExportToShareableHandle)(
            &export_handle, handle, handle_type_, 0);
        if (result == CUDA_SUCCESS)
            desc.mnnvl_handle =
                serializeBinaryData(&export_handle, sizeof(CUmemFabricHandle));
    }
    // retained releases the allocation reference on every return path.
    if (result != CUDA_SUCCESS) {
        if (options_.require_fabric)
            TentMetrics::instance().recordMnnvlEvent(
                TentMetrics::MnnvlEvent::StrictFailure);
        return Status::InternalError(
            std::string("cuMemExportToShareableHandle: cuResult ") +
            std::to_string(result) + LOC_MARK);
    }
    // Preserve the logical range for routing, duplicate registration and
    // deregistration. Importers map the allocation separately from that range.
    // A versioned envelope prevents older importers from silently using offset
    // zero for an interior range; whole-allocation handles stay unchanged.
    if (allocation_offset != 0 || desc.length != real_size) {
        desc.mnnvl_handle = json{
            {"version", 1},
            {"handle", desc.mnnvl_handle},
            {"mapped_length", real_size},
            {"offset",
             allocation_offset}}.dump();
    }

    if (exported_fd >= 0) {
        std::lock_guard<std::mutex> lock(registration_mutex_);
        exported_fds_.emplace(desc.mnnvl_handle, exported_fd);
    }
    desc.transports.push_back(TransportType::MNNVL);
    VLOG(1) << "MnnvlTransport: exported buffer location=" << desc.location
            << " bytes=" << desc.length << " mapped_bytes=" << real_size
            << " offset=" << allocation_offset << " handle_type="
            << (handle_type_ == CU_MEM_HANDLE_TYPE_FABRIC ? "fabric"
                                                          : "posix_fd");
    return Status::OK();
}

bool MnnvlTransport::tracksLocalBuffer(const BufferDesc &desc) const {
    std::lock_guard<std::mutex> lock(registration_mutex_);
    auto pinned = pinned_host_buffers_.find(desc.addr);
    return pinned != pinned_host_buffers_.end() && desc.mnnvl_host_pin &&
           pinned->second.length == desc.length &&
           pinned->second.owner == desc.mnnvl_host_pin;
}

Status MnnvlTransport::removeMemoryBuffer(BufferDesc &desc) {
    std::lock_guard<std::mutex> lock(registration_mutex_);
    auto fd_it = exported_fds_.find(desc.mnnvl_handle);
    if (fd_it != exported_fds_.end()) {
        close(fd_it->second);
        exported_fds_.erase(fd_it);
    }
    desc.mnnvl_handle.clear();
    auto pinned = pinned_host_buffers_.find(desc.addr);
    if (pinned != pinned_host_buffers_.end() && desc.mnnvl_host_pin &&
        pinned->second.length == desc.length &&
        pinned->second.owner == desc.mnnvl_host_pin) {
        CHECK_CUDA(cudaHostUnregister((void *)desc.addr));
        pinned_host_buffers_.erase(pinned);
    }
    desc.mnnvl_host_pin.reset();
    return Status::OK();
}

Status MnnvlTransport::allocateLocalMemory(void **addr, size_t size,
                                           MemoryOptions &options) {
    if (!addr)
        return Status::InvalidArgument("Null allocation output" LOC_MARK);
    // A failed fixed-address allocation must preserve the caller's output.
    if (!options.global_address) *addr = nullptr;
    if (!size) return Status::InvalidArgument("Empty allocation" LOC_MARK);
    LocationParser location(options.location);
    if (location.type() != "cuda" && location.type() != "cpu" &&
        options.location != kWildcardLocation)
        return Status::InvalidArgument(
            "Unsupported MNNVL allocation location" LOC_MARK);
    // Reject a requirement this transport cannot satisfy before spending a
    // VMM allocation on it.
    if (options.require_remote_export &&
        handle_type_ != CU_MEM_HANDLE_TYPE_FABRIC)
        return Status::InvalidArgument(
            "MnnvlTransport: require_remote_export needs fabric "
            "handles" LOC_MARK);
    if (options.global_address) {
        const bool host = location.type() != "cuda";
        if (!installed_ || (host && !egm_enabled_))
            return Status::InvalidArgument(
                "GVA requires CUDA or EGM memory" LOC_MARK);
        CHECK_STATUS(ensureCudaContext());
        CUmemAllocationProp properties{};
        std::vector<CUmemAccessDesc> access;
        CHECK_STATUS(CudaSharedMemory::allDeviceAccess(&access));
        if (host) {
            int numa = resolveEgmNumaNode(location);
            CHECK_STATUS(
                buildEgmAllocationProp(handle_type_, properties, numa));
            CUmemAccessDesc cpu{};
            cpu.location.type = CU_MEM_LOCATION_TYPE_HOST_NUMA;
            cpu.location.id = numa;
            cpu.flags = CU_MEM_ACCESS_FLAGS_PROT_READWRITE;
            access.push_back(cpu);
        } else {
            int device = location.index();
            if (device < 0) CHECK_CUDA(cudaGetDevice(&device));
            CHECK_STATUS(
                buildCUmemAllocationProp(handle_type_, properties, device));
        }
        std::unique_ptr<CudaSharedMemory> memory;
        CHECK_STATUS(CudaSharedMemory::create(properties, size, &memory));
        CHECK_STATUS(memory->map(access, options.global_address));
        void *result = (void *)memory->address();
        std::lock_guard<std::mutex> lock(allocate_mutex_);
        gva_allocations_[result] = std::move(memory);
        *addr = result;
        return Status::OK();
    }
    bool is_host = location.type() != "cuda";
    if (is_host && !egm_enabled_) {
        // A requiring allocation must not hand out a plain host buffer that
        // cannot be exported; fail here instead of at registration.
        if (egm_strict_ || options.require_remote_export)
            return Status::InvalidArgument(
                "MnnvlTransport: strict EGM host allocation requires "
                "transports/mnnvl/egm" LOC_MARK);
        return Platform::getLoader().allocate(addr, size, options);
    }

    CUmemAllocationProp prop = {};
    size_t granularity = 0;
    int numa_node = -1;
    if (is_host) {
        numa_node = resolveEgmNumaNode(location);
        CHECK_STATUS(buildEgmAllocationProp(handle_type_, prop, numa_node));
    } else {
        CHECK_STATUS(
            buildCUmemAllocationProp(handle_type_, prop, location.index()));
    }
    CHECK_STATUS(roundGranularity(prop, granularity, size));

    CUmemGenericAllocationHandle handle;
    void *ptr = nullptr;
    auto result = MOONCAKE_CUDA_SYMBOL(cuMemCreate)(&handle, size, &prop, 0);
    if (result != CUDA_SUCCESS) {
        if (is_host && (egm_strict_ || options.require_remote_export))
            return Status::InternalError(
                std::string("MnnvlTransport: strict EGM cuMemCreate on NUMA "
                            "node ") +
                std::to_string(numa_node) + ": cuResult " +
                std::to_string(result) + LOC_MARK);
        if (options_.require_fabric) {
            TentMetrics::instance().recordMnnvlEvent(
                TentMetrics::MnnvlEvent::StrictFailure);
            return Status::InternalError("Strict MNNVL cuMemCreate failed: " +
                                         std::to_string(result));
        }
        TentMetrics::instance().recordMnnvlEvent(
            TentMetrics::MnnvlEvent::FabricFallback);
        LOG(WARNING) << "Fallback to "
                     << (is_host ? "numa_alloc" : "cudaMalloc")
                     << " because the platform does not support fabric"
                     << (is_host ? " EGM" : "") << " memory: cuResult "
                     << result;
        return Platform::getLoader().allocate(addr, size, options);
    }

    LocalAllocation allocation{nullptr, size, handle, false};
    auto rollback = [&]() {
        auto status = releaseLocalAllocation(allocation);
        if (!status.ok()) {
            LOG(ERROR) << "Retaining failed MNNVL allocation cleanup: "
                       << status.ToString();
            std::lock_guard<std::mutex> lock(allocate_mutex_);
            failed_allocations_.push_back(allocation);
        }
    };
    // Store exports whole 16 MiB CacheLib slabs. Their virtual base must
    // also be slab-aligned, even when the CUDA allocation unit is smaller.
    constexpr size_t kSlabSize = 16ULL << 20;
    const size_t alignment =
        is_host && options.require_remote_export && size % kSlabSize == 0
            ? std::max(granularity, kSlabSize)
            : granularity;
    result = MOONCAKE_CUDA_SYMBOL(cuMemAddressReserve)((CUdeviceptr *)&ptr,
                                                       size, alignment, 0, 0);
    if (result != CUDA_SUCCESS) {
        rollback();
        return Status::InternalError(
            std::string("cuMemAddressReserve: cuResult ") +
            std::to_string(result) + LOC_MARK);
    }

    allocation.addr = ptr;
    result =
        MOONCAKE_CUDA_SYMBOL(cuMemMap)((CUdeviceptr)ptr, size, 0, handle, 0);
    if (result != CUDA_SUCCESS) {
        rollback();
        return Status::InternalError(std::string("cuMemMap: cuResult ") +
                                     std::to_string(result) + LOC_MARK);
    }

    allocation.mapped = true;
    int device_count = 0;
    auto cuda_err = cudaGetDeviceCount(&device_count);
    if (cuda_err != cudaSuccess) {
        rollback();
        return Status::InternalError(std::string("cudaGetDeviceCount: ") +
                                     cudaGetErrorString(cuda_err) + LOC_MARK);
    }
    std::vector<CUmemAccessDesc> accessDesc(device_count);
    for (int device_id = 0; device_id < device_count; ++device_id) {
        accessDesc[device_id].location.type = CU_MEM_LOCATION_TYPE_DEVICE;
        accessDesc[device_id].location.id = device_id;
        accessDesc[device_id].flags = CU_MEM_ACCESS_FLAGS_PROT_READWRITE;
    }
    if (is_host) {
        // Host memory is filled and consumed by the CPU as well.
        CUmemAccessDesc host_access = {};
        host_access.location.type = CU_MEM_LOCATION_TYPE_HOST_NUMA;
        host_access.location.id = numa_node;
        host_access.flags = CU_MEM_ACCESS_FLAGS_PROT_READWRITE;
        accessDesc.push_back(host_access);
    }

    result = MOONCAKE_CUDA_SYMBOL(cuMemSetAccess)(
        (CUdeviceptr)ptr, size, accessDesc.data(), accessDesc.size());
    if (result != CUDA_SUCCESS) {
        rollback();
        return Status::InternalError(std::string("cuMemSetAccess: cuResult ") +
                                     std::to_string(result) + LOC_MARK);
    }

    // The mapping holds its own reference to the physical allocation; drop
    // the creator reference so freeLocalMemory's unmap actually returns the
    // memory instead of leaking one reference per allocation.
    result = MOONCAKE_CUDA_SYMBOL(cuMemRelease)(handle);
    if (result != CUDA_SUCCESS) {
        LOG(WARNING) << "MnnvlTransport: cuMemRelease after mapping failed: "
                     << result
                     << "; retaining creator reference for free retry";
    } else {
        allocation.handle = 0;
    }

    *addr = ptr;
    std::lock_guard<std::mutex> lock(allocate_mutex_);
    allocate_set_[*addr] = allocation;
    return Status::OK();
}

Status MnnvlTransport::releaseLocalAllocation(LocalAllocation &allocation) {
    if (allocation.mapped) {
        CHECK_CU(MOONCAKE_CUDA_SYMBOL(cuMemUnmap)((CUdeviceptr)allocation.addr,
                                                  allocation.size));
        allocation.mapped = false;
    }
    if (allocation.handle) {
        CHECK_CU(MOONCAKE_CUDA_SYMBOL(cuMemRelease)(allocation.handle));
        allocation.handle = 0;
    }
    if (allocation.addr) {
        CHECK_CU(MOONCAKE_CUDA_SYMBOL(cuMemAddressFree)(
            (CUdeviceptr)allocation.addr, allocation.size));
        allocation.addr = nullptr;
    }
    return Status::OK();
}

Status MnnvlTransport::freeLocalMemory(void *addr, size_t size) {
    std::lock_guard<std::mutex> lock(allocate_mutex_);
    auto gva = gva_allocations_.find(addr);
    if (gva != gva_allocations_.end()) {
        CHECK_STATUS(gva->second->release());
        gva_allocations_.erase(gva);
        return Status::OK();
    }
    auto it = allocate_set_.find(addr);
    if (it == allocate_set_.end())
        return Platform::getLoader().free(addr, size);
    // Retry only unfinished stages using the recorded rounded extent.
    CHECK_STATUS(releaseLocalAllocation(it->second));
    allocate_set_.erase(it);
    return Status::OK();
}

// Legacy handles describe a whole allocation. Only subranges need an envelope.
static Status decodeMnnvlExport(const BufferDesc &buffer,
                                std::string &raw_handle,
                                uint64_t &mapped_length, uint64_t &offset) {
    raw_handle = buffer.mnnvl_handle;
    mapped_length = buffer.length;
    offset = 0;
    if (!raw_handle.empty() && raw_handle.front() == '{') {
        try {
            const auto envelope = json::parse(raw_handle);
            if (!envelope.is_object() || envelope.at("version") != 1 ||
                !envelope.at("handle").is_string() ||
                !envelope.at("mapped_length").is_number_unsigned() ||
                !envelope.at("offset").is_number_unsigned())
                return Status::InvalidArgument("Invalid MNNVL export envelope");
            raw_handle = envelope.at("handle").get<std::string>();
            mapped_length = envelope.at("mapped_length").get<uint64_t>();
            offset = envelope.at("offset").get<uint64_t>();
        } catch (const json::exception &) {
            return Status::InvalidArgument("Invalid MNNVL export envelope");
        }
    }
    if (raw_handle.empty() || !buffer.length || !mapped_length ||
        offset > mapped_length || buffer.length > mapped_length - offset)
        return Status::InvalidArgument("Invalid MNNVL export range");
    return Status::OK();
}

Status MnnvlTransport::importRemoteBuffer(const BufferDesc &buffer,
                                          OpenedMnnvlEntry &entry,
                                          bool fixed_address) {
    std::string raw_handle;
    uint64_t mapped_length, allocation_offset;
    CHECK_STATUS(decodeMnnvlExport(buffer, raw_handle, mapped_length,
                                   allocation_offset));
    if (fixed_address && buffer.addr <= allocation_offset)
        return Status::InvalidArgument(
            "Invalid global allocation base" LOC_MARK);
    const uint64_t requested_address =
        fixed_address ? buffer.addr - allocation_offset : 0;
    std::unique_ptr<CudaSharedMemory> memory;
    CHECK_STATUS(CudaSharedMemory::importHandle(raw_handle, handle_type_,
                                                mapped_length, &memory));
    // Peer device ordinals are not local device ordinals. Grant access to all
    // local devices without changing the caller's CUDA context.
    std::vector<CUmemAccessDesc> access;
    CHECK_STATUS(CudaSharedMemory::allDeviceAccess(&access));
    CHECK_STATUS(memory->map(access, requested_address));
    entry.mnnvl_addr = (void *)memory->address();
    entry.length = buffer.length;
    entry.mapped_length = memory->mappedSize();
    entry.mapping_offset = allocation_offset;
    entry.mnnvl_handle = buffer.mnnvl_handle;
    entry.memory = std::move(memory);
    VLOG(1) << "MnnvlTransport: imported peer buffer location="
            << buffer.location << " bytes=" << buffer.length
            << " mapped_bytes=" << mapped_length
            << " offset=" << allocation_offset << " handle_type="
            << (handle_type_ == CU_MEM_HANDLE_TYPE_FABRIC ? "fabric"
                                                          : "posix_fd");
    return Status::OK();
}

Status MnnvlTransport::releaseImportedEntry(const OpenedMnnvlEntry &entry) {
    return entry.memory ? entry.memory->release() : Status::OK();
}

Status MnnvlTransport::relocateSharedMemoryAddress(uint64_t &dest_addr,
                                                   uint64_t length,
                                                   uint64_t target_id) {
    return mapVmmMemory(dest_addr, length, target_id, false);
}

Status MnnvlTransport::mapVmmMemory(uint64_t &dest_addr, size_t length,
                                    SegmentID target_id, bool fixed_address) {
    if (fixed_address && !installed_)
        return Status::InvalidArgument("MNNVL is not installed" LOC_MARK);
    if (dest_addr == 0 || length == 0 || length > UINT64_MAX - dest_addr)
        return Status::InvalidArgument("Invalid MNNVL target range" LOC_MARK);

    // Consult the segment cache before the relocation cache. SegmentUpdate
    // pushes, explicit invalidation and TTL refreshes must all be visible
    // even when an old mapping covers the same address.
    BufferDesc *buffer = nullptr;
    SegmentDescRef pin;
    auto &segment_manager = metadata_->segmentManager();
    CHECK_STATUS(segment_manager.withCachedSegment(
        target_id, pin, [&](SegmentDesc *segment) {
            buffer = segment->findBuffer(dest_addr, length);
            if (fixed_address && buffer && dest_addr != buffer->addr)
                return Status::InvalidArgument(
                    "Map the published region base" LOC_MARK);
            if (!buffer || buffer->mnnvl_handle.empty())
                return Status::NeedsRefreshCache(
                    "Requested address is not in registered buffer" LOC_MARK);
            if (options_.require_fabric &&
                (buffer->permission == kLocalReadWrite ||
                 std::find(buffer->transports.begin(), buffer->transports.end(),
                           MNNVL) == buffer->transports.end()))
                return Status::InvalidArgument(
                    "Peer buffer has no accessible MNNVL fabric export");
            return Status::OK();
        }));

    auto relocate = [&](const OpenedMnnvlEntry &entry) -> Status {
        const auto mapped_base =
            (uint64_t)entry.mnnvl_addr + entry.mapping_offset;
        if (fixed_address && mapped_base != buffer->addr)
            return Status::InvalidArgument(
                "Unmap the relocated region before mapping its global "
                "address" LOC_MARK);
        dest_addr = dest_addr - buffer->addr + mapped_base;
        return Status::OK();
    };

    // Lock-free fast path over a per-thread copy of relocate_map_. The cache
    // is shared by every transport on this thread; the process-unique epoch
    // is renewed after an import, a retirement or uninstall(), so the copy
    // is rebuilt then and never used by another transport.
    struct RelocateCache {
        uint64_t epoch{0};
        HashMap map;
    };
    thread_local RelocateCache tl_cache;

    auto refresh_cache = [&]() {
        tl_cache.map = relocate_map_;
        tl_cache.epoch = relocate_epoch_.load(std::memory_order_acquire);
    };

    if (tl_cache.epoch != relocate_epoch_.load(std::memory_order_acquire)) {
        RWSpinlock::ReadGuard guard(relocate_lock_);
        refresh_cache();
    }

    // SegmentID is a local open handle. A reopened peer can reuse the
    // imported mapping if its published segment name and exact export match.
    const auto &segment_name = pin->name;
    auto segment_it = tl_cache.map.find(segment_name);
    if (segment_it != tl_cache.map.end()) {
        auto it = segment_it->second.find(buffer->addr);
        if (it != segment_it->second.end() &&
            it->second.length == buffer->length &&
            it->second.mnnvl_handle == buffer->mnnvl_handle) {
            return relocate(it->second);
        }
    }

    RWSpinlock::WriteGuard guard(relocate_lock_);

    auto &segment_map = relocate_map_[segment_name];
    auto entry_it = segment_map.find(buffer->addr);
    const bool reusable =
        entry_it != segment_map.end() &&
        entry_it->second.mnnvl_handle == buffer->mnnvl_handle &&
        entry_it->second.length == buffer->length;
    if (!reusable) {
        // Import first so a failure leaves the published mappings intact.
        OpenedMnnvlEntry mnnvl_entry;
        CHECK_STATUS(importRemoteBuffer(*buffer, mnnvl_entry, fixed_address));
        mnnvl_entry.imported_from = target_id;
        // Mappings overlapping this buffer were imported from a registration
        // the peer has since replaced. Retire rather than unmap them: copies
        // already queued may still target them.
        const uint64_t buffer_end = buffer->addr + buffer->length;
        for (auto it = segment_map.begin(); it != segment_map.end();) {
            if (it->first < buffer_end &&
                buffer->addr < it->first + it->second.length) {
                retired_entries_.push_back(std::move(it->second));
                it = segment_map.erase(it);
            } else {
                ++it;
            }
        }
        entry_it =
            segment_map.emplace(buffer->addr, std::move(mnnvl_entry)).first;
        relocate_epoch_.store(nextRelocateEpoch(), std::memory_order_release);
    }

    refresh_cache();
    return relocate(entry_it->second);
}

Status MnnvlTransport::mapRemoteMemory(SegmentID peer, void *address,
                                       size_t size) {
    if (peer == LOCAL_SEGMENT_ID)
        return Status::InvalidArgument("Expected a remote segment" LOC_MARK);
    uint64_t value = (uint64_t)address;
    return mapVmmMemory(value, size, peer, true);
}

Status MnnvlTransport::unmapRemoteMemory(SegmentID peer, void *address) {
    CHECK_STATUS(quiesce());
    const auto base = reinterpret_cast<uint64_t>(address);
    auto erase = [&](HashMap::iterator remote) -> Status {
        auto region = remote->second.find(base);
        CHECK_STATUS(releaseImportedEntry(region->second));
        remote->second.erase(region);
        if (remote->second.empty()) relocate_map_.erase(remote);
        relocate_epoch_.store(nextRelocateEpoch(), std::memory_order_release);
        return Status::OK();
    };
    {
        // Keep teardown possible with the original handle even if the peer
        // descriptor was invalidated or the handle has since been closed.
        RWSpinlock::WriteGuard guard(relocate_lock_);
        for (auto remote = relocate_map_.begin(); remote != relocate_map_.end();
             ++remote) {
            auto region = remote->second.find(base);
            if (region != remote->second.end() &&
                region->second.imported_from == peer)
                return erase(remote);
        }
    }
    // A different, currently open handle can unmap the reused region.
    if (!metadata_)
        return Status::InvalidArgument("MNNVL is not installed" LOC_MARK);
    SegmentDescRef pin;
    auto status = metadata_->segmentManager().getRemoteCached(pin, peer);
    if (!status.ok() || !pin)
        return Status::InvalidArgument("VMM mapping does not exist" LOC_MARK);
    RWSpinlock::WriteGuard guard(relocate_lock_);
    auto remote = relocate_map_.find(pin->name);
    if (remote == relocate_map_.end() || !remote->second.count(base))
        return Status::InvalidArgument("VMM mapping does not exist" LOC_MARK);
    return erase(remote);
}

Status MnnvlTransport::setPeerAccess() {
    int device_count = 0;
    int cuda_dev = 0;
    CHECK_CUDA(cudaGetDevice(&cuda_dev));
    CHECK_CUDA(cudaGetDeviceCount(&device_count));
    // A single visible GPU still needs a context for local driver queries.
    CHECK_STATUS(ensureCudaContext());
    if (device_count < 2) return Status::OK();
    for (int i = 0; i < device_count; ++i) {
        cudaSetDevice(i);
        for (int j = 0; j < device_count; ++j) {
            if (i == j) continue;
            int can_access = 0;
            cudaDeviceCanAccessPeer(&can_access, i, j);
            if (!can_access) {
                continue;
            }
            cudaError_t err = cudaDeviceEnablePeerAccess(j, 0);
            if (err != cudaSuccess) {
                if (err == cudaErrorPeerAccessAlreadyEnabled) {
                    cudaGetLastError();
                } else {
                    cudaSetDevice(cuda_dev);
                    return Status::InternalError(
                        "cudaDeviceEnablePeerAccess failed");
                }
            }
        }
    }
    cudaSetDevice(cuda_dev);
    return Status::OK();
}

}  // namespace tent
}  // namespace mooncake
