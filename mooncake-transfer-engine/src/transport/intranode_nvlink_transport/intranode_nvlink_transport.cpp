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

#include "transport/intranode_nvlink_transport/intranode_nvlink_transport.h"

#include <bits/stdint-uintn.h>
#include "cuda_alike.h"
#include <glog/logging.h>

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iomanip>
#include <memory>
#include <vector>

#include "common.h"
#include "cuda_memcpy_batch_compat.h"
#include "common/serialization.h"
#include "config.h"
#include "transport/nvlink_remap.h"
#include "transfer_engine.h"
#include "transfer_metadata.h"
#include "transport/transport.h"

static bool checkCudaErrorReturn(cudaError_t result, const char *message) {
    if (result != cudaSuccess) {
        LOG(ERROR) << message << " (Error code: " << result << " - "
                   << cudaGetErrorString(result) << ")" << std::endl;
        return false;
    }
    return true;
}

namespace mooncake {

namespace {

/// Per-device CUDA stream pool (thread-local).
struct CudaStreamEntry {
    cudaStream_t stream;
    int device_id;
};

class PerDeviceStreamPool {
   public:
    CudaStreamEntry getOrCreate(int device_id) {
        auto it = pool_.find(device_id);
        if (it != pool_.end()) return it->second;
        int saved_device = 0;
        cudaGetDevice(&saved_device);
        if (cudaSetDevice(device_id) != cudaSuccess) {
            LOG(ERROR) << "IntraNodeNvlinkTransport: cudaSetDevice("
                       << device_id << ") failed";
            return {nullptr, -1};
        }
        CudaStreamEntry entry;
        entry.device_id = device_id;
        cudaError_t err =
            cudaStreamCreateWithFlags(&entry.stream, cudaStreamNonBlocking);
        if (err != cudaSuccess)
            LOG(FATAL) << "Failed to create NVLink CUDA stream on device "
                       << device_id << ": " << cudaGetErrorString(err);
        cudaSetDevice(saved_device);
        cudaDeviceProp prop;
        std::string pci = "unknown";
        if (cudaGetDeviceProperties(&prop, device_id) == cudaSuccess) {
            pci = std::string(prop.name) + " PCI " +
                  std::to_string(prop.pciBusID) + ":" +
                  std::to_string(prop.pciDeviceID);
        }
        const char *visible = getenv("CUDA_VISIBLE_DEVICES");
        LOG(INFO) << "IntraNodeNvlinkTransport: NVLink CUDA stream created on "
                  << "device " << device_id << " [physical: " << pci
                  << "] CUDA_VISIBLE_DEVICES="
                  << (visible ? visible : "(not set)") << " pid=" << getpid();
        pool_[device_id] = entry;
        return entry;
    }
    ~PerDeviceStreamPool() {
        int saved_device = 0;
        cudaGetDevice(&saved_device);
        for (auto &kv : pool_) {
            cudaSetDevice(kv.first);
            if (kv.second.stream) cudaStreamDestroy(kv.second.stream);
        }
        cudaSetDevice(saved_device);
    }

   private:
    std::unordered_map<int, CudaStreamEntry> pool_;
};

static thread_local PerDeviceStreamPool tl_device_stream_pool;

/// Per-device event pool (thread-local). Caches one event per device to
/// avoid repeated create/destroy on device switches, and ensures proper
/// cleanup when the thread exits.
class PerDeviceEventPool {
   public:
    cudaEvent_t getOrCreate(int device_id) {
        auto it = pool_.find(device_id);
        if (it != pool_.end()) return it->second;
        int saved_device = 0;
        cudaGetDevice(&saved_device);
        if (cudaSetDevice(device_id) != cudaSuccess) {
            LOG(ERROR) << "IntraNodeNvlinkTransport: cudaSetDevice("
                       << device_id << ") failed when creating event";
            return nullptr;
        }
        cudaEvent_t event = nullptr;
        cudaError_t err =
            cudaEventCreateWithFlags(&event, cudaEventDisableTiming);
        if (err != cudaSuccess)
            LOG(FATAL) << "Failed to create NVLink sync event on device "
                       << device_id << ": " << cudaGetErrorString(err);
        cudaSetDevice(saved_device);
        pool_[device_id] = event;
        return event;
    }
    ~PerDeviceEventPool() {
        int saved_device = 0;
        cudaGetDevice(&saved_device);
        for (auto &kv : pool_) {
            cudaSetDevice(kv.first);
            if (kv.second) cudaEventDestroy(kv.second);
        }
        cudaSetDevice(saved_device);
    }

   private:
    std::unordered_map<int, cudaEvent_t> pool_;
};

static thread_local PerDeviceEventPool tl_device_event_pool;

static cudaEvent_t getCallerSyncEvent() {
    int current_device = 0;
    cudaGetDevice(&current_device);
    return tl_device_event_pool.getOrCreate(current_device);
}

static int getDeviceForPointer(const void *ptr) {
    cudaPointerAttributes attr;
    if (cudaPointerGetAttributes(&attr, ptr) != cudaSuccess) {
        cudaGetLastError();
        return -1;
    }
    return (attr.type == cudaMemoryTypeDevice) ? attr.device : -1;
}

class ScopedIntraNodeDevice {
   public:
    explicit ScopedIntraNodeDevice(int device) {
        status_ = cudaGetDevice(&saved_device_);
        if (status_ == cudaSuccess && saved_device_ != device) {
            status_ = cudaSetDevice(device);
            changed_ = status_ == cudaSuccess;
        }
    }
    ~ScopedIntraNodeDevice() {
        if (changed_) cudaSetDevice(saved_device_);
    }
    bool ok() const { return status_ == cudaSuccess; }

   private:
    int saved_device_{-1};
    cudaError_t status_{cudaSuccess};
    bool changed_{false};
};

static CudaStreamEntry getStreamForRequest(const void *source) {
    int device_id = getDeviceForPointer(source);
    if (device_id < 0) {
        cudaGetDevice(&device_id);
        if (device_id < 0) device_id = 0;
    }
    return tl_device_stream_pool.getOrCreate(device_id);
}

// Matches the descriptors published by this transport so removing a base
// address never deletes another transport's entry under multi-protocol builds.
static bool isOwnDesc(const TransferMetadata::BufferDesc &desc) {
#ifdef ENABLE_MULTI_PROTOCOL
    return desc.protocol == "nvlink_intra";
#else
    return !desc.shm_name.empty();
#endif
}

}  // anonymous namespace

using Slice = Transport::Slice;

/// Submit batched memcpy operations using cudaMemcpyBatchAsync when available
/// (CUDA 12.8+), falling back to per-slice cudaMemcpyAsync otherwise.
/// Uses cudaMemcpySrcAccessOrderStream to ensure source data visibility for
/// P2P copies. This attribute is REQUIRED — without it, the GPU does not
/// insert the necessary memory barriers for P2P access, causing segfaults.
/// The caller must also establish GPU-level stream synchronization
/// (via cudaEventRecord + cudaStreamWaitEvent) before calling this function.
/// Individual slice errors are tracked so that slices whose memcpy failed
/// are marked as FAILED while successfully submitted ones are POSTED.
static void submitBatchMemcpy(const std::vector<Slice *> &slices,
                              const std::vector<void *> &srcs,
                              const std::vector<void *> &dsts,
                              const std::vector<size_t> &sizes,
                              cudaStream_t stream) {
    if (slices.empty()) return;

    const size_t count = slices.size();
    cudaError_t err = cudaSuccess;

    // Log the active memcpy path once per process lifetime
    static const bool logged_once = [] {
#if CUDART_VERSION >= 13000
        LOG(INFO) << "IntraNodeNvlinkTransport: using cudaMemcpyBatchAsync "
                  << "(CUDA >= 13.0 path)";
#elif CUDART_VERSION >= 12080
        if (loadCudaMemcpyBatchAsync()) {
            LOG(INFO) << "IntraNodeNvlinkTransport: using cudaMemcpyBatchAsync "
                      << "(CUDA >= 12.8 path)";
        } else {
            LOG(INFO)
                << "IntraNodeNvlinkTransport: using per-slice cudaMemcpyAsync "
                << "(libcudart.so.12 older than 12.8)";
        }
#else
        LOG(INFO)
            << "IntraNodeNvlinkTransport: using per-slice cudaMemcpyAsync "
            << "(CUDA < 12.8 fallback path)";
#endif
        return true;
    }();
    (void)logged_once;

#if CUDART_VERSION >= 12080
    // srcAccessOrderStream is REQUIRED for P2P copies — without it, the GPU
    // does not insert necessary memory barriers for cross-device access,
    // resulting in segmentation faults. The caller also establishes a
    // GPU-level dependency via cudaEventRecord(cudaStreamPerThread) +
    // cudaStreamWaitEvent(nvlink_stream) to ensure source data is coherent
    // before the memcpy starts; these two mechanisms are complementary.
    cudaMemcpyAttributes attr{};
    attr.srcAccessOrder = cudaMemcpySrcAccessOrderStream;
    size_t attrs_idx = 0;
    // cudaMemcpyBatchAsync in CUDA 12.8 takes non-const size_t* for sizes
    std::vector<size_t> mutable_sizes(sizes);
    size_t fail_idx = count;
#endif

#if CUDART_VERSION >= 13000
    err = cudaMemcpyBatchAsync(const_cast<const void **>(dsts.data()),
                               const_cast<const void **>(srcs.data()),
                               mutable_sizes.data(), static_cast<size_t>(count),
                               &attr, &attrs_idx, 1, stream);
    if (err != cudaSuccess) {
        LOG(ERROR) << "IntraNodeNvlinkTransport: cudaMemcpyBatchAsync "
                   << "failed: " << cudaGetErrorString(err);
        // CUDA >= 13.0 does not return fail_idx; conservatively mark all
        // as FAILED since we cannot determine which copies succeeded.
        for (size_t i = 0; i < count; ++i) {
            if (slices[i]->status == Slice::PENDING) {
                slices[i]->markFailed();
            }
        }
    } else {
        for (size_t i = 0; i < count; ++i) {
            slices[i]->status = Slice::POSTED;
            slices[i]->local.cuda_stream = (void *)stream;
        }
    }
#elif CUDART_VERSION >= 12080
    err = cudaMemcpyBatchAsyncCompat(
        const_cast<void **>(dsts.data()), const_cast<void **>(srcs.data()),
        mutable_sizes.data(), static_cast<size_t>(count), &attr, &attrs_idx, 1,
        &fail_idx, stream);
    if (err != cudaSuccess) {
        if (fail_idx < count) {
            LOG(ERROR) << "IntraNodeNvlinkTransport: cudaMemcpyBatchAsync "
                       << "failed at index " << fail_idx
                       << " (src=" << srcs[fail_idx]
                       << ", dst=" << dsts[fail_idx]
                       << ", size=" << sizes[fail_idx]
                       << "): " << cudaGetErrorString(err);
        } else {
            LOG(ERROR) << "IntraNodeNvlinkTransport: cudaMemcpyBatchAsync "
                       << "failed: " << cudaGetErrorString(err);
        }
        // Copies [0, fail_idx) were submitted successfully → POSTED.
        // Copy [fail_idx] failed → FAILED.
        // Copies (fail_idx, count) were never submitted → FAILED.
        for (size_t i = 0; i < fail_idx; ++i) {
            slices[i]->status = Slice::POSTED;
            slices[i]->local.cuda_stream = (void *)stream;
        }
        for (size_t i = fail_idx; i < count; ++i) {
            if (slices[i]->status == Slice::PENDING) {
                slices[i]->markFailed();
            }
        }
    } else {
        for (size_t i = 0; i < count; ++i) {
            slices[i]->status = Slice::POSTED;
            slices[i]->local.cuda_stream = (void *)stream;
        }
    }
#else
    // Fallback for CUDA < 12.8: submit each memcpy individually
    for (size_t i = 0; i < count; ++i) {
        auto single_err = cudaMemcpyAsync(dsts[i], srcs[i], sizes[i],
                                          cudaMemcpyDefault, stream);
        if (single_err != cudaSuccess) {
            LOG(ERROR) << "IntraNodeNvlinkTransport: cudaMemcpyAsync failed at "
                       << "index " << i << ": "
                       << cudaGetErrorString(single_err);
            slices[i]->markFailed();
            continue;
        }
        slices[i]->status = Slice::POSTED;
        slices[i]->local.cuda_stream = (void *)stream;
    }
    return;  // Slice states already set above
#endif
}

static int getNumDevices() {
    static int cached_num_devices = -1;
    if (cached_num_devices == -1) {
        if (!checkCudaErrorReturn(
                cudaGetDeviceCount(&cached_num_devices),
                "IntraNodeNvlinkTransport: cudaGetDeviceCount failed")) {
            return 0;
        }
    }
    return cached_num_devices;
}

static bool enableP2PAccess(int src_device_id, int dst_device_id) {
    int canAccessPeer = 0;
    if (!checkCudaErrorReturn(
            cudaDeviceCanAccessPeer(&canAccessPeer, src_device_id,
                                    dst_device_id),
            "IntraNodeNvlinkTransport: failed to query peer access")) {
        return false;
    }

    if (!canAccessPeer) {
        LOG(ERROR) << "IntraNodeNvlinkTransport: device " << src_device_id
                   << " cannot p2p access device " << dst_device_id;
        return false;
    }

    // enable src->dst p2p access
    if (!checkCudaErrorReturn(
            cudaSetDevice(src_device_id),
            "IntraNodeNvlinkTransport: failed to set device")) {
        return false;
    }
    cudaError_t result = cudaDeviceEnablePeerAccess(dst_device_id, 0);

    if (result != cudaSuccess && result != cudaErrorPeerAccessAlreadyEnabled) {
        LOG(ERROR) << "IntraNodeNvlinkTransport: failed to enable p2p access "
                      "(Error code: "
                   << result << " - " << cudaGetErrorString(result) << ")"
                   << std::endl;

        return false;
    }

    // enable dst->src p2p access
    if (!checkCudaErrorReturn(
            cudaSetDevice(dst_device_id),
            "IntraNodeNvlinkTransport: failed to set device")) {
        return false;
    }
    result = cudaDeviceEnablePeerAccess(src_device_id, 0);

    if (result != cudaSuccess && result != cudaErrorPeerAccessAlreadyEnabled) {
        LOG(ERROR) << "IntraNodeNvlinkTransport: failed to enable p2p access "
                      "(Error code: "
                   << result << " - " << cudaGetErrorString(result) << ")"
                   << std::endl;

        return false;
    }

    return true;
}

static uint64_t intraNowNs() {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(
               std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

IntraNodeNvlinkTransport::IntraNodeNvlinkTransport() {
    const auto idle_ns = nvlinkRemapIdleSeconds() * 1000000000ull;
    if (!idle_ns) return;
    reclaim_thread_ = std::thread([this, idle_ns] {
        const auto interval = std::chrono::nanoseconds(idle_ns / 4);
        std::unique_lock lock(reclaim_mutex_);
        while (!reclaim_cv_.wait_for(lock, interval,
                                     [this] { return stopping_; })) {
            lock.unlock();
            reclaimMappings(idle_ns, std::nullopt);
            lock.lock();
        }
    });
}

IntraNodeNvlinkTransport::~IntraNodeNvlinkTransport() {
    if (reclaim_thread_.joinable()) {
        {
            std::lock_guard lock(reclaim_mutex_);
            stopping_ = true;
        }
        reclaim_cv_.notify_one();
        reclaim_thread_.join();
    }
    reclaimMappings(0, std::nullopt);
}

void IntraNodeNvlinkTransport::releaseMapping(Slice *slice) {
    auto *entry = static_cast<OpenedShmEntry *>(slice->local.mapping);
    slice->local.mapping = nullptr;
    // A submit or query error does not prove an accepted copy completed.
    // If even draining fails, keep the mapping pinned rather than unmapping
    // an address that the GPU may still use.
    if (slice->status != Slice::SUCCESS && slice->local.cuda_stream &&
        cudaStreamSynchronize(static_cast<cudaStream_t>(
            slice->local.cuda_stream)) != cudaSuccess) {
        LOG(ERROR) << "IntraNodeNvlinkTransport: cannot drain stream for peer "
                   << slice->target_id << ", retaining IPC mapping";
        return;
    }
    entry->last_used_ns.store(intraNowNs(), std::memory_order_relaxed);
    entry->pins.fetch_sub(1, std::memory_order_release);
}

int IntraNodeNvlinkTransport::resetPeerMappingsQuiescent(uint64_t peer_id) {
    return reclaimMappings(0, peer_id) ? 0 : -1;
}

bool IntraNodeNvlinkTransport::reclaimMappings(
    uint64_t idle_ns, std::optional<uint64_t> peer_id) {
    std::lock_guard lock(import_mutex_);
    bool ok = true;
    auto close = [&](const OpenedShmEntry &entry) {
        auto unmap = [&] {
            auto err = cudaIpcCloseMemHandle(entry.shm_addr);
            if (err != cudaSuccess) {
                LOG_EVERY_N(ERROR, 10)
                    << "IntraNodeNvlinkTransport: close on device "
                    << entry.device_id
                    << " failed: " << cudaGetErrorString(err);
            }
            return err == cudaSuccess;
        };
        if (idle_ns) {
            // Worker thread owns its device. Avoid creating a context on GPU 0.
            return cudaSetDevice(entry.device_id) == cudaSuccess && unmap();
        }
        ScopedIntraNodeDevice guard(entry.device_id);
        return guard.ok() && unmap();
    };
    auto pinned = [&](const OpenedShmEntry &entry) {
        if (!entry.pins.load(std::memory_order_acquire)) return false;
        if (peer_id) ok = false;
        return true;
    };
    struct Candidate {
        RemapKey key;
        std::unique_ptr<OpenedShmEntry> entry;
    };
    std::vector<Candidate> idle;
    {
        RWSpinlock::WriteGuard guard(remap_lock_);
        const auto now = intraNowNs();
        for (auto &[key, peer] : remap_entries_) {
            if (peer_id && key.first != *peer_id) continue;
            for (auto &[device, mapping] : peer.by_device) {
                auto &entry = *mapping;
                if (pinned(entry)) continue;
                const auto last =
                    entry.last_used_ns.load(std::memory_order_relaxed);
                if (idle_ns && (now < last || now - last < idle_ns)) continue;
                idle.push_back({key, std::move(mapping)});
            }
        }
    }
    // The peer identity cannot change while import_mutex_ is held. Restore
    // failed closes so a retry cannot open a second reference to the handle.
    for (auto &candidate : idle) {
        const auto device = candidate.entry->device_id;
        const bool closed = close(*candidate.entry);
        RWSpinlock::WriteGuard guard(remap_lock_);
        auto &peer = remap_entries_.at(candidate.key);
        if (!closed) {
            ok = false;
            peer.by_device.at(device) = std::move(candidate.entry);
        } else {
            peer.by_device.erase(device);
            if (peer.by_device.empty()) remap_entries_.erase(candidate.key);
        }
    }
    std::erase_if(retired_remap_entries_, [&](const RetiredShmEntry &item) {
        if ((peer_id && item.target_id != *peer_id) || pinned(*item.mapping))
            return false;
        if (close(*item.mapping)) return true;
        ok = false;
        return false;
    });
    return ok;
}

int IntraNodeNvlinkTransport::install(
    std::string &local_server_name, std::shared_ptr<TransferMetadata> metadata,
    std::shared_ptr<Topology> topology) {
    metadata_ = metadata;
    local_server_name_ = local_server_name;

    auto desc = std::make_shared<SegmentDesc>();
    if (!desc) return ERR_MEMORY;
    desc->name = local_server_name_;
    desc->protocol = "nvlink_intra";
    metadata_->addLocalSegment(LOCAL_SEGMENT_ID, local_server_name_,
                               std::move(desc));
    return 0;
}

Status IntraNodeNvlinkTransport::submitTransfer(
    BatchID batch_id, const std::vector<TransferRequest> &entries) {
    auto &batch_desc = *((BatchDesc *)(batch_id));
    if (batch_desc.task_list.size() + entries.size() > batch_desc.batch_size) {
        LOG(ERROR) << "IntraNodeNvlinkTransport: Exceed the limitation of "
                      "current batch's "
                      "capacity";
        return Status::InvalidArgument(
            "IntraNodeNvlinkTransport: Exceed the limitation of capacity, "
            "batch id: " +
            std::to_string(batch_id));
    }

    const auto first = batch_desc.task_list.size();
    batch_desc.task_list.resize(first + entries.size());
    std::vector<TransferTask *> tasks;
    tasks.reserve(entries.size());
    for (size_t i = 0; i < entries.size(); ++i)
        tasks.push_back(&batch_desc.task_list[first + i]);
    auto status = submitCopies(tasks, entries.data());
    if (!status.ok()) batch_desc.task_list.resize(first);
    return status;
}

Status IntraNodeNvlinkTransport::getTransferStatus(BatchID batch_id,
                                                   size_t task_id,
                                                   TransferStatus &status) {
    auto &batch_desc = *((BatchDesc *)(batch_id));
    const size_t task_count = batch_desc.task_list.size();
    if (task_id >= task_count) {
        return Status::InvalidArgument(
            "IntraNodeNvlinkTransport::getTransportStatus invalid argument, "
            "batch id: " +
            std::to_string(batch_id));
    }
    auto &task = batch_desc.task_list[task_id];
    // Poll POSTED slices for async completion via cudaStreamQuery.
    std::unordered_map<cudaStream_t, cudaError_t> stream_status_cache;
    for (auto *slice : task.slice_list) {
        if (slice && slice->status == Slice::POSTED) {
            cudaStream_t stream = (cudaStream_t)slice->local.cuda_stream;
            auto it = stream_status_cache.find(stream);
            cudaError_t cuda_err;
            if (it == stream_status_cache.end()) {
                cuda_err = cudaStreamQuery(stream);
                stream_status_cache[stream] = cuda_err;
            } else {
                cuda_err = it->second;
            }
            if (cuda_err == cudaSuccess) {
                slice->markSuccess();
            } else if (cuda_err != cudaErrorNotReady) {
                slice->markFailed();
            }
        }
    }
    uint64_t success_slice_count =
        __atomic_load_n(&task.success_slice_count, __ATOMIC_ACQUIRE);
    uint64_t failed_slice_count =
        __atomic_load_n(&task.failed_slice_count, __ATOMIC_ACQUIRE);
    // Completion counters publish the preceding byte updates.
    status.transferred_bytes =
        __atomic_load_n(&task.transferred_bytes, __ATOMIC_RELAXED);
    if (success_slice_count + failed_slice_count == task.slice_count) {
        if (failed_slice_count) {
            status.s = TransferStatusEnum::FAILED;
        } else {
            status.s = TransferStatusEnum::COMPLETED;
        }
        task.is_finished = true;
    } else {
        status.s = TransferStatusEnum::WAITING;
    }
    return Status::OK();
}

Status IntraNodeNvlinkTransport::submitTransferTask(
    const std::vector<TransferTask *> &task_list) {
    return submitCopies(task_list, nullptr);
}

Status IntraNodeNvlinkTransport::submitCopies(
    const std::vector<TransferTask *> &task_list,
    const TransferRequest *entries) {
    auto requestAt = [&](size_t i) -> const TransferRequest & {
        return entries ? entries[i] : *task_list[i]->request;
    };
    CudaStreamEntry stream_entry =
        getStreamForRequest(task_list.empty() ? nullptr : requestAt(0).source);
    cudaStream_t stream = stream_entry.stream;
    if (!stream) return Status::Context("Failed to create NVLink CUDA stream");
    cudaEvent_t sync_event = getCallerSyncEvent();
    cudaError_t sync_err = cudaEventRecord(sync_event, cudaStreamPerThread);
    if (sync_err != cudaSuccess) {
        LOG(ERROR) << "IntraNodeNvlinkTransport: cudaEventRecord failed: "
                   << cudaGetErrorString(sync_err);
        return Status::Context("cudaEventRecord failed: " +
                               std::string(cudaGetErrorString(sync_err)));
    }
    sync_err = cudaEventSynchronize(sync_event);
    if (sync_err != cudaSuccess) {
        LOG(ERROR) << "IntraNodeNvlinkTransport: cudaEventSynchronize failed: "
                   << cudaGetErrorString(sync_err);
        return Status::Context("cudaEventSynchronize failed: " +
                               std::string(cudaGetErrorString(sync_err)));
    }

    // Phase 1: Prepare slices and collect memcpy parameters
    std::vector<void *> dsts, srcs;
    std::vector<size_t> sizes;
    std::vector<Slice *> slices;

    for (size_t index = 0; index < task_list.size(); ++index) {
        const auto &request = requestAt(index);
        uint64_t dest_addr = request.target_offset;
        Slice *slice = getSliceCache().allocate();
        slice->local.mapping = nullptr;
        slice->local.cuda_stream = nullptr;
        slice->status = Slice::PENDING;
        if (request.target_id != LOCAL_SEGMENT_ID) {
            const int device = getDeviceForPointer(request.source);
            if (relocateSharedMemoryAddress(dest_addr, request.length,
                                            request.target_id, device, slice)) {
                // No work is posted until the entire group has resolved.
                getSliceCache().deallocate(slice);
                for (auto *pending : slices)
                    getSliceCache().deallocate(pending);
                return Status::Memory("device memory not registered");
            }
        }
        slice->source_addr = (char *)request.source;
        slice->local.dest_addr = (char *)dest_addr;
        slice->length = request.length;
        slice->opcode = request.opcode;
        slice->task = task_list[index];
        slice->target_id = request.target_id;
        slice->ts = getCurrentTimeInNano();

        void *src = (request.opcode == TransferRequest::READ)
                        ? (void *)slice->local.dest_addr
                        : (void *)slice->source_addr;
        void *dst = (request.opcode == TransferRequest::READ)
                        ? slice->source_addr
                        : (void *)slice->local.dest_addr;
        srcs.push_back(src);
        dsts.push_back(dst);
        sizes.push_back(slice->length);
        slices.push_back(slice);
    }

    for (size_t i = 0; i < slices.size(); ++i) {
        auto &task = *task_list[i];
        task.total_bytes = slices[i]->length;
        task.slice_list.push_back(slices[i]);
        __sync_fetch_and_add(&task.slice_count, 1);
        slices[i]->local.cuda_stream = stream;
    }
    // Phase 2: Submit all memcpy operations
    submitBatchMemcpy(slices, srcs, dsts, sizes, stream);

    return Status::OK();
}

int IntraNodeNvlinkTransport::registerLocalMemory(void *addr, size_t length,
                                                  const std::string &location,
                                                  bool remote_accessible,
                                                  bool update_metadata) {
    std::lock_guard<std::mutex> lock(register_mutex_);
    if (globalConfig().trace) {
        LOG(INFO) << "register memory: addr " << addr << ", length " << length;
    }
    cudaPointerAttributes attr;
    cudaError_t err = cudaPointerGetAttributes(&attr, addr);
    if (err != cudaSuccess) {
        LOG(ERROR)
            << "IntraNodeNvlinkTransport: cudaPointerGetAttributes failed";
        return -1;
    }

    if (attr.type != cudaMemoryTypeDevice) {
        LOG(ERROR) << "Unsupported memory type, " << addr << " " << attr.type;
        return -1;
    }

    const uint64_t alias = reinterpret_cast<uint64_t>(addr);
    if (!remote_accessible) {
        // TransferEngine owns local ranges; only exported IPC buffers belong
        // in segment metadata, whose addresses cover entire CUDA allocations.
        local_only_addrs_.insert(alias);
        pending_republish_.erase(alias);
        return 0;
    }

    // Resolve the true cudaMalloc base address. Framework caching allocators
    // (PyTorch, etc.) sub-allocate tensors within larger cudaMalloc segments.
    // cudaIpcGetMemHandle always returns a handle for the entire segment, so
    // we must register at segment granularity for correct IPC relocation.
    CUdeviceptr base_ptr = 0;
    size_t alloc_size = 0;
    CUresult cu_err = MOONCAKE_CUDA_SYMBOL(cuMemGetAddressRange)(
        &base_ptr, &alloc_size, (CUdeviceptr)addr);
    if (cu_err != CUDA_SUCCESS) {
        LOG(ERROR) << "IntraNodeNvlinkTransport: cuMemGetAddressRange failed "
                   << "for addr " << addr << " (error " << cu_err << ")";
        return -1;
    }

    // Re-registering the same address is idempotent; a new sub-range of an
    // already exported allocation takes another reference on the shared base.
    const uint64_t base = static_cast<uint64_t>(base_ptr);
    const auto action = alias_tracker_.beginRegister(alias, base);
    if (action != SubAllocationAliasTracker::RegisterAction::kExportBase) {
        // A successful registration supersedes any pending cleanup for this
        // alias; otherwise a later unregister could skip the new registration.
        pending_republish_.erase(alias);
        return 0;
    }

    cudaIpcMemHandle_t handle;
    err = cudaIpcGetMemHandle(&handle, (void *)base_ptr);
    if (err != cudaSuccess) {
        alias_tracker_.rollbackExport(alias);
        LOG(ERROR) << "IntraNodeNvlinkTransport: cudaIpcGetMemHandle failed: "
                   << cudaGetErrorString(err);
        // Virtual-memory allocations (cuMemCreate) have no legacy IPC handle.
        // cuMemRetainAllocationHandle only succeeds for those, so use it to
        // tell the user why registration failed.
        CUmemGenericAllocationHandle vmm_handle;
        if (MOONCAKE_CUDA_SYMBOL(cuMemRetainAllocationHandle)(
                &vmm_handle, (void *)base_ptr) == CUDA_SUCCESS) {
            MOONCAKE_CUDA_SYMBOL(cuMemRelease)(vmm_handle);
            LOG(ERROR)
                << "IntraNodeNvlinkTransport: buffer " << addr
                << " is a virtual-memory (cuMemCreate) allocation, which has "
                   "no cudaIpc handle. This is the case for PyTorch with "
                   "PYTORCH_CUDA_ALLOC_CONF=expandable_segments:True. Register "
                   "a buffer allocated with cudaMalloc/cuMemAlloc instead, or "
                   "disable expandable_segments for it.";
        }
        return -1;
    }

    BufferDesc desc;
    desc.addr = base;
    desc.length = alloc_size;
    desc.name = location;
    desc.shm_name = serializeBinaryData(&handle, sizeof(cudaIpcMemHandle_t));
#ifdef ENABLE_MULTI_PROTOCOL
    desc.protocol = "nvlink_intra";
#endif
    int rc = metadata_->addLocalMemoryBuffer(desc, true);
    if (rc == 0) {
        alias_tracker_.commitExport(base);
        pending_republish_.erase(alias);
    } else {
        // addLocalMemoryBuffer appends the desc before publishing it; drop the
        // leftover so a failed registration leaves no stale metadata entry.
        metadata_->removeLocalMemoryBuffer((void *)base, isOwnDesc, false);
        alias_tracker_.rollbackExport(alias);
    }
    return rc;
}

int IntraNodeNvlinkTransport::unregisterLocalMemory(void *addr,
                                                    bool update_metadata) {
    return unregisterLocalMemoryInternal(addr, update_metadata, false);
}

int IntraNodeNvlinkTransport::unregisterLocalMemoryInternal(
    void *addr, bool update_metadata, bool defer_publish_to_caller) {
    // Hold register_mutex_ through metadata removal, mirroring
    // registerLocalMemory, so a concurrent register of another sub-range
    // cannot republish the shared base in between.
    std::lock_guard<std::mutex> lock(register_mutex_);
    const uint64_t alias = reinterpret_cast<uint64_t>(addr);
    if (local_only_addrs_.erase(alias)) {
        // Retain a retry record if a batch fails on another member or on its
        // final publication, since the engine keeps the batch's regions.
        if (defer_publish_to_caller) pending_republish_.insert(alias);
        return 0;
    }
    if (pending_republish_.contains(alias)) {
        // The local descriptor and alias state are already gone. A retry must
        // only publish the committed removal; removing the base again would
        // return ERR_ADDRESS_NOT_REGISTERED and permanently wedge the engine.
        if (update_metadata) {
            int rc = metadata_->updateLocalSegmentDesc();
            if (rc) return rc;
            pending_republish_.erase(alias);
            return 0;
        }
        // A batch publishes once after all members finish. A direct caller that
        // explicitly disables metadata updates owes no further publication.
        if (!defer_publish_to_caller) pending_republish_.erase(alias);
        return 0;
    }
    uint64_t base = 0;
    const auto action = alias_tracker_.unregister(alias, base);
    if (action == SubAllocationAliasTracker::UnregisterAction::kNotRegistered) {
        return ERR_ADDRESS_NOT_REGISTERED;
    }
    if (action == SubAllocationAliasTracker::UnregisterAction::kKeepBase) {
        // The engine still needs a retry record if this batch's final publish
        // fails, although this alias itself did not remove the shared base.
        if (defer_publish_to_caller) pending_republish_.insert(alias);
        return 0;
    }

    int rc = metadata_->removeLocalMemoryBuffer((void *)base, isOwnDesc,
                                                update_metadata);
    if (rc && update_metadata) {
        // removeLocalMemoryBuffer commits the local removal before publishing.
        // Keep only the original alias so the next attempt republishes instead
        // of looking for an alias/descriptor that no longer exists.
        pending_republish_.insert(alias);
    }
    if (defer_publish_to_caller) pending_republish_.insert(alias);
    return rc;
}

int IntraNodeNvlinkTransport::relocateSharedMemoryAddress(uint64_t &dest_addr,
                                                          uint64_t length,
                                                          uint64_t target_id,
                                                          int src_device,
                                                          Slice *slice) {
    auto desc = metadata_->getSegmentDescByID(target_id);
    if (!desc) {
        LOG(ERROR) << "IntraNodeNvlinkTransport: unknown target segment "
                   << target_id;
        return ERR_INVALID_ARGUMENT;
    }
    if (src_device < 0 && cudaGetDevice(&src_device) != cudaSuccess)
        return ERR_DEVICE_NOT_FOUND;
    for (auto &entry : desc->buffers) {
        if (!entry.shm_name.empty() && entry.addr <= dest_addr &&
            dest_addr + length <= entry.addr + entry.length) {
            const auto key = std::make_pair(target_id, entry.addr);
            auto use = [&](OpenedShmEntry &opened) {
                if (slice) {
                    opened.pins.fetch_add(1, std::memory_order_relaxed);
                    slice->local.mapping = &opened;
                    slice->cleanup_callback = releaseMapping;
                    slice->cleanup_on_terminal = true;
                } else {
                    opened.last_used_ns.store(intraNowNs(),
                                              std::memory_order_relaxed);
                }
                dest_addr = dest_addr - entry.addr + (uint64_t)opened.shm_addr;
            };
            auto cached = [&] {
                RWSpinlock::ReadGuard guard(remap_lock_);
                auto it = remap_entries_.find(key);
                if (it == remap_entries_.end() ||
                    it->second.shm_name != entry.shm_name ||
                    it->second.length != entry.length)
                    return false;
                auto opened = it->second.by_device.find(src_device);
                if (opened == it->second.by_device.end() || !opened->second)
                    return false;
                use(*opened->second);
                return true;
            };
            if (cached()) return 0;
            std::lock_guard lock(import_mutex_);
            if (cached()) return 0;
            std::vector<unsigned char> output_buffer;
            deserializeBinaryData(entry.shm_name, output_buffer);
            if (output_buffer.size() != sizeof(cudaIpcMemHandle_t)) {
                LOG(ERROR) << "Mismatched NVLink data transfer method";
                return -1;
            }
            cudaIpcMemHandle_t handle;
            memcpy(&handle, output_buffer.data(), sizeof(handle));
            void *shm_addr = nullptr;
            ScopedIntraNodeDevice device_guard(src_device);
            if (!device_guard.ok()) return ERR_DEVICE_NOT_FOUND;
            cudaError_t err = cudaIpcOpenMemHandle(
                &shm_addr, handle, cudaIpcMemLazyEnablePeerAccess);
            if (err != cudaSuccess) {
                LOG(ERROR) << "IntraNodeNvlinkTransport: "
                              "cudaIpcOpenMemHandle failed: "
                           << cudaGetErrorString(err);
                // cudaErrorDeviceUninitialized ("invalid device
                // context") is what CUDA returns when the handle
                // looks like it was exported by this very process:
                // the exporter's PID equals ours. Peers in separate
                // PID namespaces (e.g. two containers) can get the
                // same PID.
                if (err == cudaErrorDeviceUninitialized) {
                    LOG(ERROR) << "IntraNodeNvlinkTransport: the peer segment "
                               << target_id
                               << " may run in a different PID namespace "
                                  "with the same PID as this process (CUDA "
                                  "IPC handles carry the exporter's PID). "
                                  "Run the peers in a shared PID namespace, "
                                  "e.g. docker run --pid=host, or hostPID / "
                                  "shareProcessNamespace in Kubernetes.";
                }
                return -1;
            }
            auto opened = std::make_unique<OpenedShmEntry>();
            opened->shm_addr = shm_addr;
            opened->device_id = src_device;
            RWSpinlock::WriteGuard guard(remap_lock_);
            auto &mapping = remap_entries_[key];
            if (mapping.shm_name != entry.shm_name ||
                mapping.length != entry.length) {
                for (auto &[device, old] : mapping.by_device)
                    retired_remap_entries_.push_back(
                        {target_id, std::move(old)});
                mapping.by_device.clear();
                mapping.shm_name = entry.shm_name;
                mapping.length = entry.length;
            }
            use(*opened);
            mapping.by_device.emplace(src_device, std::move(opened));
            return 0;
        }
    }
    LOG(ERROR) << "Requested address " << (void *)dest_addr << " to "
               << (void *)(dest_addr + length) << " not found!";
    return ERR_INVALID_ARGUMENT;
}

int IntraNodeNvlinkTransport::registerLocalMemoryBatch(
    const std::vector<Transport::BufferEntry> &buffer_list,
    const std::string &location) {
    for (auto &buffer : buffer_list) {
        int ret = registerLocalMemory(buffer.addr, buffer.length, location,
                                      true, false);
        if (ret) return ret;
    }
    return metadata_->updateLocalSegmentDesc();
}

int IntraNodeNvlinkTransport::unregisterLocalMemoryBatch(
    const std::vector<void *> &addr_list) {
    int first_error = 0;
    for (auto &addr : addr_list) {
        int ret = unregisterLocalMemoryInternal(addr, false, true);
        if (ret && !first_error) first_error = ret;
    }
    int metadata_ret = metadata_->updateLocalSegmentDesc();
    if (!first_error && !metadata_ret) {
        std::lock_guard<std::mutex> lock(register_mutex_);
        for (auto &addr : addr_list) {
            pending_republish_.erase(reinterpret_cast<uint64_t>(addr));
        }
    }
    // On a partial error, keep successful aliases pending: the engine retains
    // the batch's regions, so a later retry can still finish their cleanup.
    return first_error ? first_error : metadata_ret;
}

void *IntraNodeNvlinkTransport::allocatePinnedLocalMemory(size_t size) {
    void *ptr = nullptr;
    cudaError_t res = cudaMalloc(&ptr, size);
    if (res == cudaSuccess) {
        LOG(INFO) << "IntraNodeNvlinkTransport: Falling back to cudaMalloc for "
                  << size << " bytes (memory will NOT be exportable)";
        return ptr;
    } else {
        LOG(ERROR)
            << "IntraNodeNvlinkTransport: cudaMalloc failed during fallback: "
            << cudaGetErrorString(res);
        return nullptr;
    }
}

void IntraNodeNvlinkTransport::freePinnedLocalMemory(void *ptr) {
    cudaFree(ptr);
    return;
}

}  // namespace mooncake
