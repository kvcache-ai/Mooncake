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

#include "cuda_driver.h"

#include "tent/transport/nvlink/nvlink_transport.h"

#include <bits/stdint-uintn.h>
#include <glog/logging.h>
#include <sys/mman.h>

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iomanip>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "cuda_memcpy_batch_compat.h"
#include "tent/common/status.h"
#include "tent/runtime/slab.h"
#include "tent/runtime/control_plane.h"
#include "tent/common/utils/random.h"
#include "tent/common/utils/string_builder.h"

namespace mooncake {
namespace tent {
namespace {

constexpr uint64_t kNvlinkIpcAttrVersion = 1;

struct NvlinkIpcAttr {
    uint64_t base_ptr = 0;
    uint64_t alloc_size = 0;
    cudaIpcMemHandle_t handle{};
};

enum class NvlinkAttrKind {
    kNone,
    kIpc,
    kVmm,
};

bool isEncodedNvlinkIpcAttr(std::string_view text) {
    return !text.empty() && text.front() == '{';
}

bool rangeWithin(uint64_t addr, uint64_t len, uint64_t base, uint64_t size) {
    return addr >= base && (addr - base) <= size && len <= size - (addr - base);
}

bool sameIpcHandle(const cudaIpcMemHandle_t& a, const cudaIpcMemHandle_t& b) {
    return std::memcmp(&a, &b, sizeof(cudaIpcMemHandle_t)) == 0;
}

bool sameSnapshot(const std::weak_ptr<const SegmentDesc>& cached,
                  const SegmentDescRef& cur) {
    return cur && !cached.owner_before(cur) && !cur.owner_before(cached);
}

// Legacy publishers have no NVLink version. Two threads can fetch distinct
// copies of the same descriptor. Compare logical ranges too: unregistering a
// sub-buffer can invalidate a TLS hit without retiring the parent allocation.
bool sameLegacyRanges(const SegmentDesc& a, const SegmentDesc& b) {
    if (a.machine_id != b.machine_id) return false;
    const auto& lhs = a.getMemory().buffers;
    const auto& rhs = b.getMemory().buffers;
    return std::equal(
        lhs.begin(), lhs.end(), rhs.begin(), rhs.end(),
        [](const BufferDesc& x, const BufferDesc& y) {
            if (x.addr != y.addr || x.length != y.length ||
                x.location != y.location || x.shm_path != y.shm_path)
                return false;
            auto l = x.transport_attrs.find(NVLINK);
            auto r = y.transport_attrs.find(NVLINK);
            if (l == x.transport_attrs.end())
                return r == y.transport_attrs.end();
            return r != y.transport_attrs.end() && l->second == r->second;
        });
}

bool matchesCachedSnapshot(const std::weak_ptr<const SegmentDesc>& cached,
                           SegmentManager& segment_manager,
                           SegmentID target_id) {
    SegmentDescRef cur;
    if (target_id == LOCAL_SEGMENT_ID) {
        cur = segment_manager.getLocal();
    } else {
        if (!segment_manager.getRemoteCached(cur, target_id).ok()) {
            return false;
        }
    }
    return sameSnapshot(cached, cur);
}

void addNvlinkTransportTag(BufferDesc& desc) {
    if (std::find(desc.transports.begin(), desc.transports.end(),
                  TransportType::NVLINK) == desc.transports.end()) {
        desc.transports.push_back(TransportType::NVLINK);
    }
}

void removeNvlinkTransportTag(BufferDesc& desc) {
    desc.transports.erase(
        std::remove(desc.transports.begin(), desc.transports.end(),
                    TransportType::NVLINK),
        desc.transports.end());
}

Status decodeCudaIpcHandle(const std::string& hex, cudaIpcMemHandle_t& out) {
    if (hex.size() != 2 * sizeof(cudaIpcMemHandle_t)) {
        return Status::InvalidArgument(
            "Invalid CUDA IPC handle length" LOC_MARK);
    }
    std::vector<unsigned char> decoded;
    try {
        deserializeBinaryData(hex, decoded);
    } catch (const std::invalid_argument&) {
        return Status::InvalidArgument(
            "Invalid CUDA IPC handle hex encoding" LOC_MARK);
    }
    if (decoded.size() != sizeof(cudaIpcMemHandle_t)) {
        return Status::InvalidArgument(
            "Unexpected decoded CUDA IPC handle size" LOC_MARK);
    }
    std::memcpy(&out, decoded.data(), sizeof(cudaIpcMemHandle_t));
    return Status::OK();
}

std::string encodeNvlinkIpcAttr(const NvlinkIpcAttr& attr) {
    json payload;
    payload["version"] = kNvlinkIpcAttrVersion;
    payload["kind"] = "ipc";
    payload["base_ptr"] = attr.base_ptr;
    payload["alloc_size"] = attr.alloc_size;
    payload["handle"] =
        serializeBinaryData(&attr.handle, sizeof(cudaIpcMemHandle_t));
    return payload.dump();
}

Status decodeNvlinkIpcAttr(const std::string& encoded, NvlinkIpcAttr& out) {
    json parsed = json::parse(encoded, nullptr, false);
    if (parsed.is_discarded() || !parsed.is_object()) {
        return Status::InvalidArgument(
            "Malformed NVLink CUDA IPC attribute JSON" LOC_MARK);
    }
    auto ver_it = parsed.find("version");
    if (ver_it == parsed.end() || !ver_it->is_number_unsigned() ||
        ver_it->get<uint64_t>() != kNvlinkIpcAttrVersion) {
        return Status::InvalidArgument(
            "Unsupported NVLink CUDA IPC attribute version" LOC_MARK);
    }
    auto kind_it = parsed.find("kind");
    if (kind_it == parsed.end() || !kind_it->is_string() ||
        kind_it->get_ref<const std::string&>() != "ipc") {
        return Status::InvalidArgument(
            "Unexpected NVLink CUDA IPC attribute kind" LOC_MARK);
    }
    auto base_it = parsed.find("base_ptr");
    auto size_it = parsed.find("alloc_size");
    if (base_it == parsed.end() || !base_it->is_number_unsigned() ||
        size_it == parsed.end() || !size_it->is_number_unsigned()) {
        return Status::InvalidArgument(
            "Missing or invalid NVLink CUDA IPC segment bounds" LOC_MARK);
    }
    const uint64_t base_ptr = base_it->get<uint64_t>();
    const uint64_t alloc_size = size_it->get<uint64_t>();
    if (base_ptr == 0 || alloc_size == 0 ||
        alloc_size > UINT64_MAX - base_ptr) {
        return Status::InvalidArgument(
            "Out-of-range NVLink CUDA IPC segment bounds" LOC_MARK);
    }
    auto handle_it = parsed.find("handle");
    if (handle_it == parsed.end() || !handle_it->is_string()) {
        return Status::InvalidArgument(
            "Missing NVLink CUDA IPC handle field" LOC_MARK);
    }
    NvlinkIpcAttr decoded{};
    decoded.base_ptr = base_ptr;
    decoded.alloc_size = alloc_size;
    CHECK_STATUS(decodeCudaIpcHandle(handle_it->get_ref<const std::string&>(),
                                     decoded.handle));
    out = decoded;
    return Status::OK();
}

Status resolveNvlinkBufferAttr(const BufferDesc& buffer, NvlinkAttrKind& kind,
                               NvlinkIpcAttr& ipc_attr) {
    kind = NvlinkAttrKind::kNone;
    auto attr_it = buffer.transport_attrs.find(NVLINK);
    if (attr_it != buffer.transport_attrs.end() && !attr_it->second.empty()) {
        if (isEncodedNvlinkIpcAttr(attr_it->second)) {
            if (LocationParser(buffer.location).type() != "cuda") {
                return Status::InvalidArgument(
                    "NVLink CUDA IPC buffer must have cuda location" LOC_MARK);
            }
            NvlinkIpcAttr decoded{};
            CHECK_STATUS(decodeNvlinkIpcAttr(attr_it->second, decoded));
            if (buffer.addr == 0 || buffer.length == 0 ||
                buffer.length > UINT64_MAX - buffer.addr ||
                !rangeWithin(buffer.addr, buffer.length, decoded.base_ptr,
                             decoded.alloc_size)) {
                return Status::InvalidArgument(
                    "Buffer range falls outside CUDA IPC segment" LOC_MARK);
            }
            ipc_attr = decoded;
            kind = NvlinkAttrKind::kIpc;
            return Status::OK();
        }
        kind = NvlinkAttrKind::kVmm;
        return Status::OK();
    }
    if (!buffer.shm_path.empty()) {
        if (LocationParser(buffer.location).type() != "cuda") {
            return Status::InvalidArgument(
                "Requested address is not in registered CUDA buffer" LOC_MARK);
        }
        if (buffer.addr == 0 || buffer.length == 0 ||
            buffer.length > UINT64_MAX - buffer.addr) {
            return Status::InvalidArgument(
                "Invalid legacy CUDA IPC buffer range" LOC_MARK);
        }
        NvlinkIpcAttr decoded{};
        decoded.base_ptr = buffer.addr;
        decoded.alloc_size = buffer.length;
        CHECK_STATUS(decodeCudaIpcHandle(buffer.shm_path, decoded.handle));
        ipc_attr = decoded;
        kind = NvlinkAttrKind::kIpc;
        return Status::OK();
    }
    kind = NvlinkAttrKind::kNone;
    return Status::OK();
}

Status setCudaDeviceForLocation(const LocationParser& location,
                                int& saved_dev) {
    saved_dev = -1;
    CHECK_CUDA(cudaGetDevice(&saved_dev));
    if (location.index() >= 0 && saved_dev != location.index()) {
        CHECK_CUDA(cudaSetDevice(location.index()));
    }
    return Status::OK();
}

Status restoreCudaDeviceForLocation(const LocationParser& location,
                                    int saved_dev) {
    if (saved_dev >= 0 && location.index() >= 0 &&
        saved_dev != location.index()) {
        CHECK_CUDA(cudaSetDevice(saved_dev));
    }
    return Status::OK();
}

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
        for (auto& entry : events_) {
            cudaSetDevice(entry.first);
            if (entry.second) cudaEventDestroy(entry.second);
        }
        cudaSetDevice(saved_device);
    }

   private:
    std::unordered_map<int, cudaEvent_t> events_;
};

thread_local CallerSyncEventPool tl_caller_sync_events;

/// Waits for producer work already queued on the caller's per-thread stream
/// so the copy submitted on the transport's internal stream cannot read the
/// source buffer before that work has executed. CPU-blocking
/// cudaEventSynchronize mirrors IntraNodeNvlinkTransport and avoids the
/// expensive cross-device cudaStreamWaitEvent on non-NVIDIA GPUs; it is
/// complementary to (not a replacement for) the
/// cudaMemcpySrcAccessOrderStream attribute applied at copy submission.
Status syncWithCallerStream() {
    int device_id = 0;
    CHECK_CUDA(cudaGetDevice(&device_id));
    cudaEvent_t event = tl_caller_sync_events.getOrCreate(device_id);
    if (!event) {
        return Status::InternalError(
            "unable to create caller-sync event" LOC_MARK);
    }
    CHECK_CUDA(cudaEventRecord(event, cudaStreamPerThread));
    CHECK_CUDA(cudaEventSynchronize(event));
    return Status::OK();
}

}  // namespace

NVLinkTransport::NVLinkTransport() : installed_(false) {}

NVLinkTransport::~NVLinkTransport() {
    // Final destruction ends the new GVA allocations' owner lifetime.
    // Explicit uninstall, in contrast, rejects outstanding allocations.
    gva_allocations_.clear();
    uninstall();
}

Status NVLinkTransport::install(std::string& local_segment_name,
                                std::shared_ptr<ControlService> metadata,
                                std::shared_ptr<Topology> local_topology,
                                std::shared_ptr<Config> conf) {
    if (installed_) {
        return Status::InvalidArgument(
            "NVLink transport has been installed" LOC_MARK);
    }

    platform_ = dynamic_cast<CudaPlatform*>(&Platform::getLoader());
    metadata_ = metadata;
    local_segment_name_ = local_segment_name;
    local_topology_ = local_topology;
    conf_ = conf;
    machine_id_ = metadata->segmentManager().getLocal()->machine_id;
    // Version the segment, leaving the per-buffer pid-fd format compatible
    // with older importers. updateLocal also advances it on unregister.
    CHECK_STATUS(
        metadata_->segmentManager().updateLocal([](SegmentDesc& segment) {
            if (segment.type == SegmentType::Memory)
                std::get<MemorySegmentDesc>(segment.detail)
                    .transport_attrs.try_emplace(NVLINK);
            return Status::OK();
        }));
    installed_ = true;
    // Single-copy threshold in KiB. Zero disables the synchronous fast path.
    async_memcpy_threshold_ =
        conf_->get("transports/nvlink/async_memcpy_threshold", 2048) * 1024;
    host_register_ = conf_->get("transports/nvlink/host_register", false);
    caps.dram_to_gpu = true;
    caps.gpu_to_dram = true;
    caps.gpu_to_gpu = true;
    return setPeerAccess();
}

Status NVLinkTransport::OpenedShmEntry::close() {
    if (!shm_addr) return Status::OK();
    int saved = -1;
    CHECK_CUDA(cudaGetDevice(&saved));
    if (saved != cuda_id) CHECK_CUDA(cudaSetDevice(cuda_id));
    auto result = cudaIpcCloseMemHandle(shm_addr);
    if (result == cudaSuccess) shm_addr = nullptr;
    if (saved != cuda_id) CHECK_CUDA(cudaSetDevice(saved));
    CHECK_CUDA(result);
    return Status::OK();
}

NVLinkTransport::OpenedShmEntry::~OpenedShmEntry() {
    auto status = close();
    if (!status.ok()) LOG(WARNING) << status.ToString();
}

Status NVLinkTransport::uninstall() {
    if (installed_) {
        std::lock_guard<std::mutex> allocations(allocate_mutex_);
        if (!gva_allocations_.empty())
            return Status::InvalidArgument(
                "Free GVA allocations before uninstall" LOC_MARK);
        std::lock_guard<std::mutex> guard(relocate_lock_);
        relocate_generation_.fetch_add(1, std::memory_order_release);
        // Drop cache ownership. A task may still hold a mapping until its
        // batch drains. Erase closed entries even if a later close fails.
        for (auto& [peer, regions] : vmm_mappings_) {
            while (!regions.empty()) {
                auto it = regions.begin();
                auto& memory = it->second.memory;
                if (memory.use_count() == 1) CHECK_STATUS(memory->release());
                regions.erase(it);
            }
        }
        vmm_mappings_.clear();
        for (auto& [peer, bases] : relocate_map_) {
            for (auto& [base, devices] : bases) {
                while (!devices.empty()) {
                    auto it = devices.begin();
                    if (it->second.use_count() == 1) {
                        auto status = it->second->close();
                        if (!it->second->shm_addr) devices.erase(it);
                        if (!status.ok()) return status;
                    } else {
                        devices.erase(it);
                    }
                }
            }
        }
        relocate_map_.clear();
        peer_states_.clear();
        metadata_.reset();
        {
            std::lock_guard<std::mutex> lock(register_mutex_);
            registered_base_addrs_.clear();
        }
        installed_ = false;
    }
    return Status::OK();
}

Status NVLinkTransport::allocateSubBatch(SubBatchRef& batch, size_t max_size) {
    auto shm_batch = Slab<NVLinkSubBatch>::Get().allocate();
    if (!shm_batch)
        return Status::InternalError("Unable to allocate NVLink sub-batch");
    batch = shm_batch;
    shm_batch->task_list.reserve(max_size);
    shm_batch->max_size = max_size;
    // Streams are created lazily in submitTransferTasks where the correct
    // GPU device can be inferred from request source pointers.
    return Status::OK();
}

Status NVLinkTransport::freeSubBatch(SubBatchRef& batch) {
    auto shm_batch = dynamic_cast<NVLinkSubBatch*>(batch);
    if (!shm_batch)
        return Status::InvalidArgument("Invalid NVLink sub-batch" LOC_MARK);
    // A transfer can report failure after earlier asynchronous copies were
    // accepted by CUDA. Keep the batch and completion events alive until the
    // stream is known to be drained; otherwise callers may reuse its buffers
    // while the GPU is still accessing them.
    if (shm_batch->async_stream.get() != nullptr) {
        int saved_device = -1;
        auto select_err = cudaGetDevice(&saved_device);
        if (select_err != cudaSuccess) {
            return Status::InternalError(
                "unable to read CUDA device before NVLink cleanup" LOC_MARK);
        }
        if (shm_batch->stream_device_id >= 0 &&
            saved_device != shm_batch->stream_device_id) {
            select_err = cudaSetDevice(shm_batch->stream_device_id);
            if (select_err != cudaSuccess) {
                return Status::InternalError(
                    "unable to select NVLink stream device for "
                    "cleanup" LOC_MARK);
            }
        }
        auto sync_err = cudaStreamSynchronize(shm_batch->async_stream.get());
        if (sync_err == cudaSuccess && shm_batch->retry_sync_drain)
            sync_err = cudaStreamSynchronize(shm_batch->sync_stream.get());
        if (saved_device != shm_batch->stream_device_id &&
            shm_batch->stream_device_id >= 0) {
            const auto restore_err = cudaSetDevice(saved_device);
            if (restore_err != cudaSuccess) {
                return Status::InternalError(
                    "unable to restore CUDA device after NVLink "
                    "cleanup" LOC_MARK);
            }
        }
        if (sync_err != cudaSuccess) {
            return Status::InternalError(
                "NVLink stream drain failed; retaining sub-batch" LOC_MARK);
        }
    }
    // Completion events are destroyed by ~NVLinkSubBatch(), which Slab's
    // deallocate() invokes before returning the storage. Streams are
    // pool-managed and not destroyed here.
    Slab<NVLinkSubBatch>::Get().deallocate(shm_batch);
    batch = nullptr;
    return Status::OK();
}

Status NVLinkTransport::submitTransferTasks(
    SubBatchRef batch, const std::vector<Request>& request_list) {
    auto shm_batch = dynamic_cast<NVLinkSubBatch*>(batch);
    if (!shm_batch)
        return Status::InvalidArgument("Invalid NVLink sub-batch" LOC_MARK);

    if (request_list.size() + shm_batch->task_list.size() > shm_batch->max_size)
        return Status::TooManyRequests("Exceed batch capacity" LOC_MARK);

    // Producer work already queued on the caller's per-thread stream must be
    // visible before the batched copy runs on the transport's internal
    // stream; without this the copy races with (and can read the source
    // before) that work. Same contract as IntraNodeNvlinkTransport.
    CHECK_STATUS(syncWithCallerStream());

    // Get local segment for buffer lookup
    auto& segment_manager = metadata_->segmentManager();
    // Owning reference: keeps the snapshot alive while we read through it.
    SegmentDescRef local_segment = segment_manager.getLocal();
    if (!local_segment)
        return Status::InternalError("Local segment not found" LOC_MARK);

    // Determine device for this batch and validate all requests
    int batch_device_id = -1;
    std::vector<NVLinkTask*> new_tasks;
    // No I/O is started until startTransfer() below, so a synchronous
    // failure must also roll back the half-appended task entries: the engine
    // fails such tasks over to another transport, and stale never-started
    // entries must not linger in the sub-batch (failover.md, hazard 2).
    const size_t original_task_count = shm_batch->task_list.size();
    auto rollback_tasks = [&shm_batch, original_task_count]() {
        shm_batch->task_list.resize(original_task_count);
    };

    for (auto& request : request_list) {
        // Find the buffer this source pointer belongs to
        BufferDesc* buf = local_segment->findBuffer(
            reinterpret_cast<uint64_t>(request.source), request.length);
        if (!buf) {
            rollback_tasks();
            return Status::InvalidArgument(
                "Unregistered buffer: source pointer not in any registered "
                "buffer" LOC_MARK);
        }

        // Parse device ID from buffer location (e.g., "cuda:0" -> 0, "cpu" ->
        // -1)
        int device_id = LocationParser(buf->location).index();

        // Capture the first GPU device encountered for stream creation.
        // Mixed-GPU batches use the first GPU's stream and rely on CUDA P2P
        // for cross-device access (same behavior as pre-#2569 code).
        // A future refactor could group requests by device and dispatch to
        // per-device streams, but that requires SubBatch structure changes.
        if (batch_device_id < 0 && device_id >= 0) {
            batch_device_id = device_id;
        }

        // Create and populate task
        shm_batch->task_list.push_back(NVLinkTask{});
        auto& task = shm_batch->task_list[shm_batch->task_list.size() - 1];

        uint64_t target_addr = request.target_offset;
        if (request.target_id != LOCAL_SEGMENT_ID) {
            // Open the peer IPC mapping on the source buffer's device so the
            // copy stays a direct source->target NVLink transfer instead of
            // being routed through whatever device the calling thread happens
            // to be on (issue #4986).
            auto status = relocateSharedMemoryAddress(
                target_addr, request.length, request.target_id, device_id,
                &task.mapping);
            if (!status.ok()) {
                rollback_tasks();
                return status;
            }
        }

        task.target_addr = target_addr;
        task.request = request;
        task.status_word = TransferStatusEnum::PENDING;
        new_tasks.push_back(&task);
    }

    // Get or create streams for this batch's device
    if (!shm_batch->async_stream.get()) {
        int stream_device = batch_device_id;
        if (stream_device < 0) {
            // CPU-only batch: use current CUDA device
            cudaGetDevice(&stream_device);
        }
        auto status =
            platform_->getStreamFromPool(shm_batch->sync_stream, stream_device);
        if (status.ok()) {
            status = platform_->getStreamFromPool(shm_batch->async_stream,
                                                  stream_device);
        }
        if (!status.ok()) {
            rollback_tasks();
            return status;
        }
        shm_batch->stream_device_id = stream_device;
    }

    startTransfer(new_tasks, shm_batch);
    return Status::OK();
}

void NVLinkTransport::startTransfer(std::vector<NVLinkTask*>& tasks,
                                    NVLinkSubBatch* batch) {
    if (tasks.empty()) return;

    // Use the batch's nonblocking stream for a single small copy. The legacy
    // default stream would also wait for unrelated work on blocking streams.
    if (async_memcpy_threshold_ > 0 && tasks.size() == 1 &&
        tasks[0]->request.length < async_memcpy_threshold_) {
        NVLinkTask* task = tasks[0];
        void* src = nullptr;
        void* dst = nullptr;
        if (task->request.opcode == Request::READ) {
            dst = task->request.source;
            src = (void*)task->target_addr;
        } else {
            src = task->request.source;
            dst = (void*)task->target_addr;
        }
        // Match the async path's device discipline (fix for #2722): run the
        // copy on the stream's device, then restore the caller's device.
        int saved_device = -1;
        if (batch->stream_device_id >= 0) {
            auto dev_err = cudaGetDevice(&saved_device);
            if (dev_err == cudaSuccess &&
                saved_device != batch->stream_device_id) {
                dev_err = cudaSetDevice(batch->stream_device_id);
            }
            if (dev_err != cudaSuccess) {
                LOG(ERROR) << "NVLinkTransport: cudaGetDevice/cudaSetDevice "
                              "failed for sync copy: "
                           << cudaGetErrorString(dev_err);
                task->status_word = TransferStatusEnum::FAILED;
                return;
            }
        }
        const auto stream = batch->sync_stream.get();
        auto err = cudaMemcpyAsync(dst, src, task->request.length,
                                   cudaMemcpyDefault, stream);
        if (err == cudaSuccess) {
            err = cudaStreamSynchronize(stream);
            batch->retry_sync_drain = err != cudaSuccess;
        }
        if (saved_device >= 0 && saved_device != batch->stream_device_id) {
            cudaSetDevice(saved_device);
        }
        if (err == cudaSuccess) {
            task->transferred_bytes = task->request.length;
            task->status_word = TransferStatusEnum::COMPLETED;
        } else {
            LOG(ERROR) << "NVLinkTransport: small copy or stream wait failed: "
                       << cudaGetErrorString(err);
            task->status_word = TransferStatusEnum::FAILED;
        }
        return;
    }

    std::vector<void*> srcs;
    std::vector<void*> dsts;
    std::vector<size_t> sizes;
    for (auto* task : tasks) {
        void *src = nullptr, *dst = nullptr;
        if (task->request.opcode == Request::READ) {
            dst = task->request.source;      // read into source buffer
            src = (void*)task->target_addr;  // from remote
        } else {
            src = task->request.source;      // write from source buffer
            dst = (void*)task->target_addr;  // to remote
        }
        srcs.push_back(src);
        dsts.push_back(dst);
        sizes.push_back(task->request.length);
    }

    cudaError_t err;

#if CUDART_VERSION >= 13000
    cudaMemcpyAttributes attr{};
    attr.srcAccessOrder = cudaMemcpySrcAccessOrderStream;
    size_t attrs_idx = 0;
    err = cudaMemcpyBatchAsync(const_cast<const void**>(dsts.data()),
                               const_cast<const void**>(srcs.data()),
                               sizes.data(), srcs.size(), &attr, &attrs_idx, 1,
                               batch->async_stream.get());
#elif CUDART_VERSION >= 12080
    cudaMemcpyAttributes attr{};
    attr.srcAccessOrder = cudaMemcpySrcAccessOrderStream;
    size_t attrs_idx = 0;
    size_t fail_idx = tasks.size();
    err = cudaMemcpyBatchAsyncCompat(dsts.data(), srcs.data(), sizes.data(),
                                     srcs.size(), &attr, &attrs_idx, 1,
                                     &fail_idx, batch->async_stream.get());
    if (err != cudaSuccess && err != cudaErrorCallRequiresNewerDriver &&
        fail_idx < tasks.size()) {
        LOG(ERROR) << "NVLinkTransport::startTransfer internal error: "
                   << "cudaMemcpyBatchAsync failed at task index " << fail_idx
                   << " (src=" << srcs[fail_idx] << ", dst=" << dsts[fail_idx]
                   << ", size=" << sizes[fail_idx]
                   << "): " << cudaGetErrorString(err);
        tasks[fail_idx]->status_word = TransferStatusEnum::FAILED;
    }
#else
    err = cudaErrorCallRequiresNewerDriver;
#endif

    if (err == cudaErrorCallRequiresNewerDriver) {
        cudaGetLastError();
        err = cudaSuccess;
        for (size_t i = 0; i < tasks.size(); ++i) {
            auto single_err =
                cudaMemcpyAsync(dsts[i], srcs[i], sizes[i], cudaMemcpyDefault,
                                batch->async_stream.get());
            if (single_err != cudaSuccess) {
                tasks[i]->status_word = TransferStatusEnum::FAILED;
                err = single_err;
            }
        }
    }

    if (err != cudaSuccess) {
        for (auto* task : tasks) {
            if (task->status_word == TransferStatusEnum::PENDING)
                task->status_word = TransferStatusEnum::FAILED;
        }
    }

    // Save and set device to match the stream's device to ensure event
    // creation and recording happen on the correct device (fix for #2722).
    int saved_device = -1;
    if (batch->stream_device_id >= 0) {
        auto err = cudaGetDevice(&saved_device);
        if (err != cudaSuccess) {
            LOG(ERROR) << "NVLinkTransport: cudaGetDevice failed: "
                       << cudaGetErrorString(err);
            for (auto* task : tasks)
                task->status_word = TransferStatusEnum::FAILED;
            return;
        }
        if (saved_device != batch->stream_device_id) {
            err = cudaSetDevice(batch->stream_device_id);
            if (err != cudaSuccess) {
                LOG(ERROR) << "NVLinkTransport: cudaSetDevice failed: "
                           << cudaGetErrorString(err);
                for (auto* task : tasks)
                    task->status_word = TransferStatusEnum::FAILED;
                return;
            }
        }
    }

    cudaEvent_t event;
    auto event_err = cudaEventCreateWithFlags(&event, cudaEventDisableTiming);
    if (event_err != cudaSuccess) {
        LOG(ERROR) << "NVLinkTransport: cudaEventCreateWithFlags failed: "
                   << cudaGetErrorString(event_err);
        // Restore device before returning
        if (saved_device >= 0 && saved_device != batch->stream_device_id) {
            cudaSetDevice(saved_device);
        }
        for (auto* task : tasks) task->status_word = TransferStatusEnum::FAILED;
        return;
    }
    auto record_err = cudaEventRecord(event, batch->async_stream.get());
    if (record_err != cudaSuccess) {
        LOG(ERROR) << "NVLinkTransport: cudaEventRecord failed: "
                   << cudaGetErrorString(record_err);
        cudaEventDestroy(event);
        // Restore device before returning
        if (saved_device >= 0 && saved_device != batch->stream_device_id) {
            cudaSetDevice(saved_device);
        }
        for (auto* task : tasks) task->status_word = TransferStatusEnum::FAILED;
        return;
    }

    // Restore original device
    if (saved_device >= 0 && saved_device != batch->stream_device_id) {
        cudaSetDevice(saved_device);
    }

    batch->completion_events.push_back(event);
    for (auto* task : tasks) task->completion_event = event;
}

Status NVLinkTransport::getTransferStatus(SubBatchRef batch, int task_id,
                                          TransferStatus& status) {
    auto shm_batch = dynamic_cast<NVLinkSubBatch*>(batch);
    if (task_id < 0 || task_id >= (int)shm_batch->task_list.size()) {
        return Status::InvalidArgument("Invalid task id" LOC_MARK);
    }
    auto& task = shm_batch->task_list[task_id];
    if (task.status_word == TransferStatusEnum::PENDING) {
        auto err = cudaEventQuery(task.completion_event);
        if (err == cudaSuccess) {
            task.transferred_bytes = task.request.length;
            task.status_word = TransferStatusEnum::COMPLETED;
        } else if (err != cudaErrorNotReady) {
            task.status_word = TransferStatusEnum::FAILED;
        }
    }
    // Read status AFTER the poll so a just-observed completion/failure is
    // reported on this call rather than one poll cycle late.
    status = TransferStatus{task.status_word, task.transferred_bytes};
    return Status::OK();
}

namespace {

Status validateNVLinkSubBatchForWait(Transport::SubBatchRef batch,
                                     const NVLinkSubBatch** out_batch) {
    auto* nvlink_batch = dynamic_cast<const NVLinkSubBatch*>(batch);
    if (!nvlink_batch) {
        return Status::InvalidArgument("Invalid NVLink sub-batch" LOC_MARK);
    }
    if (nvlink_batch->task_list.empty()) {
        return Status::InvalidArgument(
            "Cannot wait on empty NVLink sub-batch" LOC_MARK);
    }
    for (const auto& task : nvlink_batch->task_list) {
        if (task.status_word == TransferStatusEnum::COMPLETED) continue;
        if (task.status_word != TransferStatusEnum::PENDING) {
            return Status::InternalError(
                "NVLink task is not in a waitable state" LOC_MARK);
        }
        if (!task.completion_event) {
            return Status::InternalError(
                "NVLink pending task has no completion event" LOC_MARK);
        }
    }
    if (out_batch) *out_batch = nvlink_batch;
    return Status::OK();
}

}  // namespace

Status NVLinkTransport::validateSubBatchStreamWait(SubBatchRef batch,
                                                   void* stream) const {
    CHECK_STATUS(validateNVLinkSubBatchForWait(batch, nullptr));
    return validateCudaStreamForWait(static_cast<cudaStream_t>(stream));
}

Status NVLinkTransport::waitSubBatchOnStream(SubBatchRef batch, void* stream) {
    const NVLinkSubBatch* nvlink_batch = nullptr;
    CHECK_STATUS(validateNVLinkSubBatchForWait(batch, &nvlink_batch));
    return enqueueStreamWaitOnEvents(static_cast<cudaStream_t>(stream),
                                     nvlink_batch->completion_events.data(),
                                     nvlink_batch->completion_events.size());
}

Status NVLinkTransport::addMemoryBuffer(BufferDesc& desc,
                                        const MemoryOptions& options) {
    {
        std::lock_guard<std::mutex> lock(allocate_mutex_);
        auto owned = gva_allocations_.find((void*)desc.addr);
        if (owned != gva_allocations_.end()) {
            if (desc.length > owned->second->size())
                return Status::InvalidArgument(
                    "Registration exceeds GVA allocation" LOC_MARK);
            CHECK_STATUS(owned->second->exportHandle(
                CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR,
                &desc.transport_attrs[NVLINK]));
            addNvlinkTransportTag(desc);
            return Status::OK();
        }
    }
    LocationParser location(desc.location);
    if (location.type() == "cuda") {
        // MNNVL allocations are exported by MnnvlTransport instead of CUDA IPC.
        if (options.type == MNNVL) return Status::OK();

        if (desc.addr == 0 || desc.length == 0 ||
            desc.length > UINT64_MAX - desc.addr) {
            return Status::InvalidArgument(
                "Invalid CUDA memory buffer range" LOC_MARK);
        }

        int saved_dev = -1;
        CHECK_STATUS(setCudaDeviceForLocation(location, saved_dev));

        // VMM allocations have driver allocation handles, but
        // cudaIpcGetMemHandle only supports cudaMalloc-backed pointers.
        CUmemGenericAllocationHandle generic_handle;
        CUresult retain_result = MOONCAKE_CUDA_SYMBOL(
            cuMemRetainAllocationHandle)(&generic_handle, (void*)desc.addr);
        if (retain_result == CUDA_SUCCESS) {
            MOONCAKE_CUDA_SYMBOL(cuMemRelease)(generic_handle);
            CHECK_STATUS(restoreCudaDeviceForLocation(location, saved_dev));
            LOG(INFO) << "NVLinkTransport: memory region " << (void*)desc.addr
                      << " is not cudaMalloc-backed; skip CUDA IPC export.";
            return Status::OK();
        }

        // Resolve the true cudaMalloc base address. Caching allocators
        // (e.g. PyTorch) sub-allocate tensors within larger cudaMalloc
        // segments. cudaIpcGetMemHandle exports the full segment, so encode
        // (base_ptr, alloc_size, handle) into transport_attrs[NVLINK] while
        // preserving BufferDesc's logical addr and length.
        CUdeviceptr base_ptr = 0;
        size_t alloc_size = 0;
        CUresult cu_err = MOONCAKE_CUDA_SYMBOL(cuMemGetAddressRange)(
            &base_ptr, &alloc_size, (CUdeviceptr)desc.addr);
        if (cu_err != CUDA_SUCCESS) {
            LOG(ERROR) << "NVLinkTransport: cuMemGetAddressRange failed for "
                       << "addr 0x" << std::hex << desc.addr << std::dec
                       << " (error " << cu_err << ")";
            CHECK_STATUS(restoreCudaDeviceForLocation(location, saved_dev));
            return Status::InternalError(
                "cuMemGetAddressRange failed" LOC_MARK);
        }

        const uint64_t segment_base = static_cast<uint64_t>(base_ptr);
        const uint64_t segment_size = static_cast<uint64_t>(alloc_size);
        if (segment_base == 0 || segment_size == 0 ||
            segment_size > UINT64_MAX - segment_base ||
            !rangeWithin(desc.addr, desc.length, segment_base, segment_size)) {
            CHECK_STATUS(restoreCudaDeviceForLocation(location, saved_dev));
            return Status::InvalidArgument(
                "CUDA buffer range falls outside cudaMalloc segment" LOC_MARK);
        }

        const auto existing_attr =
            desc.transport_attrs.find(TransportType::NVLINK);
        const bool already_has_attr =
            existing_attr != desc.transport_attrs.end() &&
            !existing_attr->second.empty();

        bool cache_hit = false;
        {
            std::lock_guard<std::mutex> lock(register_mutex_);
            auto iter = registered_base_addrs_.find(segment_base);
            if (iter != registered_base_addrs_.end() &&
                iter->second.alloc_size == segment_size) {
                if (!already_has_attr) {
                    ++iter->second.ref_count;
                }
                desc.transport_attrs[TransportType::NVLINK] =
                    iter->second.encoded_attr;
                cache_hit = true;
            }
        }
        if (cache_hit) {
            addNvlinkTransportTag(desc);
            CHECK_STATUS(restoreCudaDeviceForLocation(location, saved_dev));
            return Status::OK();
        }

        cudaIpcMemHandle_t handle{};
        auto cuda_err = cudaIpcGetMemHandle(&handle, (void*)base_ptr);
        CHECK_STATUS(restoreCudaDeviceForLocation(location, saved_dev));
        if (cuda_err != cudaSuccess) {
            LOG(ERROR) << "NVLinkTransport: cudaIpcGetMemHandle failed for "
                       << "addr 0x" << std::hex << desc.addr << ", base 0x"
                       << segment_base << std::dec << ", device "
                       << location.index() << ": "
                       << cudaGetErrorString(cuda_err);
            return Status::InternalError(
                std::string("cudaIpcGetMemHandle(&handle, (void*)base_ptr): ") +
                cudaGetErrorString(cuda_err) + LOC_MARK);
        }

        std::string encoded = encodeNvlinkIpcAttr(
            NvlinkIpcAttr{segment_base, segment_size, handle});
        {
            std::lock_guard<std::mutex> lock(register_mutex_);
            auto iter = registered_base_addrs_.find(segment_base);
            if (iter != registered_base_addrs_.end() &&
                iter->second.alloc_size == segment_size) {
                if (!already_has_attr) {
                    ++iter->second.ref_count;
                }
                encoded = iter->second.encoded_attr;
            } else {
                registered_base_addrs_[segment_base] =
                    RegisteredSegment{segment_size, encoded, 1};
            }
        }
        desc.transport_attrs[TransportType::NVLINK] = std::move(encoded);
    } else if (location.type() == "cpu" ||
               location.type() == kWildcardLocation) {
        if (host_register_)
            CHECK_CUDA(cudaHostRegister(((void*)desc.addr), desc.length,
                                        cudaHostRegisterDefault));
    } else
        return Status::InvalidArgument(
            "Unrecognized location - neither cpu or cuda: " + location.type());
    addNvlinkTransportTag(desc);
    return Status::OK();
}

Status NVLinkTransport::removeMemoryBuffer(BufferDesc& desc) {
    auto attr_it = desc.transport_attrs.find(TransportType::NVLINK);
    if (attr_it != desc.transport_attrs.end()) {
        if (isEncodedNvlinkIpcAttr(attr_it->second)) {
            NvlinkIpcAttr ipc_attr{};
            if (decodeNvlinkIpcAttr(attr_it->second, ipc_attr).ok()) {
                std::lock_guard<std::mutex> lock(register_mutex_);
                auto iter = registered_base_addrs_.find(ipc_attr.base_ptr);
                if (iter != registered_base_addrs_.end() &&
                    iter->second.alloc_size == ipc_attr.alloc_size) {
                    if (iter->second.ref_count > 1) {
                        --iter->second.ref_count;
                    } else {
                        registered_base_addrs_.erase(iter);
                    }
                }
            }
        }
        desc.transport_attrs.erase(attr_it);
        removeNvlinkTransportTag(desc);
        return Status::OK();
    }
    LocationParser location(desc.location);
    if (location.type() == "cpu" || location.type() == kWildcardLocation) {
        if (host_register_) {
            CHECK_CUDA(cudaHostUnregister((void*)desc.addr));
        }
    }
    removeNvlinkTransportTag(desc);
    return Status::OK();
}

Status NVLinkTransport::relocateSharedMemoryAddress(
    uint64_t& dest_addr, uint64_t length, uint64_t target_id, int src_device,
    std::shared_ptr<void>* mapping, bool fixed_address) {
    if (length > UINT64_MAX - dest_addr) {
        return Status::InvalidArgument(
            "Requested range overflows address space" LOC_MARK);
    }
    // The opening device must be the local source buffer's device, not the
    // peer's buffer->location ordinal (that is relative to the peer's
    // CUDA_VISIBLE_DEVICES and may be invalid or denote a different physical
    // GPU here), and not the calling thread's current device either. Opening
    // on src_device makes cudaIpcMemLazyEnablePeerAccess establish P2P
    // directly between src_device and the allocation's device, so the copy
    // submitted on src_device's stream is a single NVLink hop instead of being
    // routed through whatever device the thread defaulted to (issue #4986).
    if (src_device < 0) {
        CHECK_CUDA(cudaGetDevice(&src_device));
    }

    struct CachedRange {
        uint64_t addr, length, mapped;
        int device;
        std::weak_ptr<void> mapping;
    };
    struct PeerCache {
        std::shared_ptr<PeerState> state;
        uint64_t generation = 0;
        std::weak_ptr<const SegmentDesc> snapshot;
        std::vector<CachedRange> ranges;
    };
    struct Cache {
        uint64_t instance = 0;
        uint64_t generation = 0;
        std::unordered_map<SegmentID, PeerCache> peers;
    };
    thread_local Cache cache;
    auto& manager = metadata_->segmentManager();
    const auto lifetime = relocate_generation_.load(std::memory_order_acquire);
    if (cache.instance != instance_id_ || cache.generation != lifetime)
        cache = Cache{instance_id_, lifetime, {}};

    auto& peer = cache.peers[target_id];
    if (!peer.state) {
        std::lock_guard<std::mutex> guard(relocate_lock_);
        auto& state = peer_states_[target_id];
        if (!state) state = std::make_shared<PeerState>();
        peer.state = state;
    }
    auto& state = *peer.state;
    for (;;) {
        const auto generation =
            state.generation.load(std::memory_order_acquire);
        const bool known = generation && peer.generation == generation;
        if (known && !fixed_address &&
            matchesCachedSnapshot(peer.snapshot, manager, target_id)) {
            for (const auto& range : peer.ranges) {
                if (range.device != src_device ||
                    !rangeWithin(dest_addr, length, range.addr, range.length))
                    continue;
                auto owner = range.mapping.lock();
                // Acquire ownership before validating the epoch. A concurrent
                // retirement after this check cannot invalidate our pointer.
                if (!owner || state.generation.load(
                                  std::memory_order_acquire) != generation)
                    break;
                if (mapping) *mapping = std::move(owner);
                dest_addr = range.mapped + (dest_addr - range.addr);
                return Status::OK();
            }
        }
        // SegmentManager's invalidateRemote only affects the caller. Never
        // seed a new relocation epoch from an older thread-local descriptor.
        if (!known && target_id != LOCAL_SEGMENT_ID)
            CHECK_STATUS(manager.invalidateRemote(target_id));

        SegmentDescRef pin;
        BufferDesc* buffer = nullptr;
        NvlinkAttrKind kind{};
        NvlinkIpcAttr ipc{};
        auto lookup = manager.withCachedSegment(
            target_id, pin, [&](SegmentDesc* segment) -> Status {
                buffer = segment->findBuffer(dest_addr, length);
                if (!buffer)
                    return Status::NeedsRefreshCache(
                        "NVLink range is not registered" LOC_MARK);
                CHECK_STATUS(resolveNvlinkBufferAttr(*buffer, kind, ipc));
                if (fixed_address && kind != NvlinkAttrKind::kVmm)
                    return Status::NotImplemented(
                        "Buffer has no VMM handle" LOC_MARK);
                if (kind == NvlinkAttrKind::kNone)
                    return Status::NeedsRefreshCache(
                        "Buffer has no NVLink handle" LOC_MARK);
                return Status::OK();
            });
        if (!pin || pin->type != SegmentType::Memory ||
            (!lookup.ok() && !lookup.IsNeedsRefreshCache() &&
             !lookup.IsInvalidEntry()))
            return lookup;

        std::lock_guard<std::mutex> guard(relocate_lock_);
        // An RPC or local lookup started before another thread published a
        // replacement must not install its old result over that replacement.
        if (generation != state.generation.load(std::memory_order_relaxed) ||
            (target_id == LOCAL_SEGMENT_ID && pin != manager.getLocal()))
            continue;
        const auto* version = pin->getMemory().getTransportAttrs(NVLINK);
        const std::string publication = version ? *version : "";
        bool changed = !generation || state.publication != publication;
        if (publication.empty() &&
            (!known || !sameSnapshot(peer.snapshot, pin))) {
            auto prior = state.legacy_snapshot.lock();
            changed |= !prior || !sameLegacyRanges(*prior, *pin);
            state.legacy_snapshot = pin;
        }
        if (changed) {
            retireMissingLocked(target_id, pin->getMemory(), publication);
            state.publication = publication;
            state.generation.fetch_add(1, std::memory_order_release);
        }
        peer.generation = state.generation.load(std::memory_order_relaxed);
        if (!known || changed || !sameSnapshot(peer.snapshot, pin)) {
            peer.snapshot = pin;
            peer.ranges.clear();
        }
        CHECK_STATUS(lookup);
        std::shared_ptr<void> owner;
        uint64_t mapped = 0;
        if (kind == NvlinkAttrKind::kVmm) {
            if (fixed_address && dest_addr != buffer->addr)
                return Status::InvalidArgument(
                    "Map the published region base" LOC_MARK);
            if (pin->machine_id != machine_id_ && !pin->machine_id.empty())
                return Status::InvalidArgument(
                    "NVLink requires a same-host peer" LOC_MARK);
            std::shared_ptr<CudaSharedMemory> memory;
            CHECK_STATUS(mapVmmLocked(*buffer, target_id, fixed_address,
                                      src_device, publication, memory));
            mapped = memory->address();
            owner = std::move(memory);
        } else {
            auto& bases = relocate_map_[target_id];
            auto base = bases.find(ipc.base_ptr);
            std::shared_ptr<OpenedShmEntry> entry;
            if (base != bases.end()) {
                auto dev = base->second.find(src_device);
                if (dev != base->second.end()) entry = dev->second;
            }
            if (!entry) {
                entry = std::make_shared<OpenedShmEntry>();
                entry->cuda_id = src_device;
                entry->length = ipc.alloc_size;
                entry->handle = ipc.handle;
                int saved = -1;
                CHECK_CUDA(cudaGetDevice(&saved));
                if (saved != src_device) CHECK_CUDA(cudaSetDevice(src_device));
                void* addr = nullptr;
                auto result = cudaIpcOpenMemHandle(
                    &addr, ipc.handle, cudaIpcMemLazyEnablePeerAccess);
                if (result == cudaSuccess) entry->shm_addr = addr;
                if (saved != src_device) CHECK_CUDA(cudaSetDevice(saved));
                CHECK_CUDA(result);
                bases[ipc.base_ptr][src_device] = entry;
            }
            mapped = reinterpret_cast<uint64_t>(entry->shm_addr) +
                     (buffer->addr - ipc.base_ptr);
            owner = std::move(entry);
        }

        if (!fixed_address)
            peer.ranges.push_back(
                {buffer->addr, buffer->length, mapped, src_device, owner});
        if (mapping) *mapping = std::move(owner);
        dest_addr = mapped + (dest_addr - buffer->addr);
        return Status::OK();
    }
}

Status NVLinkTransport::allocateLocalMemory(void** addr, size_t size,
                                            MemoryOptions& options) {
    if (!addr || !size)
        return Status::InvalidArgument("Invalid memory allocation" LOC_MARK);
    if (!options.global_address)
        return Platform::getLoader().allocate(addr, size, options);
    if (!installed_ || LocationParser(options.location).type() != "cuda")
        return Status::InvalidArgument(
            "GVA requires installed CUDA transport" LOC_MARK);
    int device = LocationParser(options.location).index();
    if (device < 0) CHECK_CUDA(cudaGetDevice(&device));
    CHECK_CUDA(cudaFree(nullptr));
    CUmemAllocationProp properties{};
    properties.type = CU_MEM_ALLOCATION_TYPE_PINNED;
    properties.location.type = CU_MEM_LOCATION_TYPE_DEVICE;
    properties.location.id = device;
    properties.requestedHandleTypes = CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR;
    std::vector<CUmemAccessDesc> access{CudaSharedMemory::deviceAccess(device)};
    std::unique_ptr<CudaSharedMemory> memory;
    auto status = CudaSharedMemory::create(properties, size, &memory);
    if (!status.ok()) return status;
    CHECK_STATUS(memory->map(access, options.global_address));
    void* result = (void*)memory->address();
    std::lock_guard<std::mutex> lock(allocate_mutex_);
    gva_allocations_[result] = std::move(memory);
    *addr = result;
    return Status::OK();
}

Status NVLinkTransport::freeLocalMemory(void* addr, size_t size) {
    std::lock_guard<std::mutex> lock(allocate_mutex_);
    auto owned = gva_allocations_.find(addr);
    if (owned == gva_allocations_.end())
        return Platform::getLoader().free(addr, size);
    CHECK_STATUS(owned->second->release());
    gva_allocations_.erase(owned);
    return Status::OK();
}

void NVLinkTransport::retireMissingLocked(SegmentID peer,
                                          const MemorySegmentDesc& segment,
                                          const std::string& publication) {
    auto ipc = relocate_map_.find(peer);
    auto vmm = vmm_mappings_.find(peer);
    if (ipc == relocate_map_.end() && vmm == vmm_mappings_.end()) return;

    // A single IPC allocation can back many registered subranges. Keep all
    // sibling device mappings while at least one published range still uses it.
    std::unordered_set<uint64_t> live_ipc, live_vmm;
    for (const auto& buffer : segment.buffers) {
        NvlinkAttrKind kind{};
        NvlinkIpcAttr attr{};
        if (!resolveNvlinkBufferAttr(buffer, kind, attr).ok()) continue;
        if (kind == NvlinkAttrKind::kIpc && ipc != relocate_map_.end()) {
            auto base = ipc->second.find(attr.base_ptr);
            if (base == ipc->second.end() || base->second.empty()) continue;
            const auto& entry = base->second.begin()->second;
            if (entry->length == attr.alloc_size &&
                sameIpcHandle(entry->handle, attr.handle))
                live_ipc.insert(attr.base_ptr);
        } else if (kind == NvlinkAttrKind::kVmm && vmm != vmm_mappings_.end()) {
            auto region = vmm->second.find(buffer.addr);
            if (region == vmm->second.end()) continue;
            const auto& entry = region->second;
            if (entry.publication == publication &&
                entry.exported_handle == buffer.transport_attrs.at(NVLINK) &&
                entry.memory->size() == buffer.length)
                live_vmm.insert(buffer.addr);
        }
    }
    if (ipc != relocate_map_.end())
        std::erase_if(ipc->second, [&](const auto& pair) {
            return !live_ipc.count(pair.first);
        });
    if (vmm != vmm_mappings_.end())
        std::erase_if(vmm->second, [&](const auto& pair) {
            // Explicit GVA mappings belong to the caller until unmap.
            return !pair.second.fixed_address && !live_vmm.count(pair.first);
        });
}

Status NVLinkTransport::mapVmmLocked(
    const BufferDesc& buffer, SegmentID peer, bool fixed_address, int device,
    const std::string& publication, std::shared_ptr<CudaSharedMemory>& memory) {
    const auto& exported = buffer.transport_attrs.at(NVLINK);
    std::vector<CUmemAccessDesc> access{CudaSharedMemory::deviceAccess(device)};
    auto& regions = vmm_mappings_[peer];
    auto existing = regions.find(buffer.addr);
    if (existing != regions.end()) {
        auto& entry = existing->second;
        if (entry.exported_handle != exported ||
            entry.memory->size() != buffer.length ||
            (fixed_address && entry.memory->address() != buffer.addr))
            return Status::InvalidArgument(
                "Unmap the existing region before remapping" LOC_MARK);
        CHECK_STATUS(entry.memory->setAccess(access));
        entry.fixed_address |= fixed_address;
        memory = entry.memory;
        return Status::OK();
    }
    std::unique_ptr<CudaSharedMemory> imported;
    CHECK_STATUS(CudaSharedMemory::importHandle(
        exported, CU_MEM_HANDLE_TYPE_POSIX_FILE_DESCRIPTOR, buffer.length,
        &imported));
    CHECK_STATUS(imported->map(access, fixed_address ? buffer.addr : 0));
    memory = std::move(imported);
    regions.emplace(buffer.addr, OpenedVmmEntry{memory, exported, publication,
                                                fixed_address});
    return Status::OK();
}

Status NVLinkTransport::mapRemoteMemory(SegmentID peer, void* address,
                                        size_t size) {
    if (peer == LOCAL_SEGMENT_ID)
        return Status::InvalidArgument("Expected a remote segment" LOC_MARK);
    uint64_t value = (uint64_t)address;
    if (!installed_ || !value || !size)
        return Status::InvalidArgument("Invalid VMM range" LOC_MARK);
    return relocateSharedMemoryAddress(value, size, peer, -1, nullptr, true);
}

Status NVLinkTransport::unmapRemoteMemory(SegmentID peer, void* address) {
    std::lock_guard<std::mutex> guard(relocate_lock_);
    auto remote = vmm_mappings_.find(peer);
    if (remote == vmm_mappings_.end() ||
        !remote->second.count((uint64_t)address))
        return Status::InvalidArgument("VMM mapping does not exist" LOC_MARK);
    auto region = remote->second.find((uint64_t)address);
    peer_states_.at(peer)->generation.fetch_add(1, std::memory_order_release);
    if (region->second.memory.use_count() == 1)
        CHECK_STATUS(region->second.memory->release());
    remote->second.erase(region);
    if (remote->second.empty()) vmm_mappings_.erase(remote);
    return Status::OK();
}

Status NVLinkTransport::setPeerAccess() {
    int device_count = 0;
    int cuda_dev = 0;
    CHECK_CUDA(cudaGetDevice(&cuda_dev));
    CHECK_CUDA(cudaGetDeviceCount(&device_count));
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
