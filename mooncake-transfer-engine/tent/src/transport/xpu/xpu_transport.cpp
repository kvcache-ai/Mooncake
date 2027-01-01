// Copyright 2026 KVCache.AI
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

#include "tent/transport/xpu/xpu_transport.h"

#include <glog/logging.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <sstream>
#include <string_view>
#include <unordered_set>

#include "tent/common/status.h"
#include "tent/runtime/platform.h"
#include "tent/runtime/slab.h"

namespace mooncake {
namespace tent {

namespace {

// Identity of this process's pid namespace ("pid:[<inode>]"): a pid published
// by a peer is only meaningful to pidfd_open when both sides share it.
std::string pidNamespace() {
    char buf[64];
    ssize_t n = readlink("/proc/self/ns/pid", buf, sizeof(buf) - 1);
    if (n <= 0) return "";
    buf[n] = '\0';
    return buf;
}

// Exporter attribute:
// "<pid>-<base>-<size>-<handle hex>-<pid namespace>-<owner hex>-<generation>".
// The handle is the allocation's Level Zero IPC handle as produced in the
// exporter; it names a descriptor of that process, hence the pid. The owner
// is the hardware UUID of the device holding the allocation. The generation
// orders registrations on this host (see XpuTransport::ipc_generation_): a
// freed and reallocated buffer can reuse the same address, size and
// descriptor number, and only this field then tells the importer that its
// mapping is stale. It is the last field so attrGeneration can read it
// cheaply.
struct IpcAttr {
    pid_t pid = 0;
    uint64_t base = 0;
    uint64_t size = 0;
    XpuPlatform::IpcHandle handle{};
    std::string pid_namespace;
    XpuPlatform::DeviceUuid owner{};
    uint64_t generation = 0;
};

std::string toHex(const uint8_t *data, size_t size) {
    static const char kHex[] = "0123456789abcdef";
    std::string hex;
    hex.reserve(size * 2);
    for (size_t i = 0; i < size; ++i) {
        hex.push_back(kHex[data[i] >> 4]);
        hex.push_back(kHex[data[i] & 0xf]);
    }
    return hex;
}

bool fromHex(const std::string &hex, uint8_t *data, size_t size) {
    if (hex.size() != size * 2) return false;
    auto nibble = [](char c) -> int {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        if (c >= 'A' && c <= 'F') return c - 'A' + 10;
        return -1;
    };
    for (size_t i = 0; i < size; ++i) {
        const int hi = nibble(hex[2 * i]), lo = nibble(hex[2 * i + 1]);
        if (hi < 0 || lo < 0) return false;
        data[i] = static_cast<uint8_t>((hi << 4) | lo);
    }
    return true;
}

std::string formatIpcAttr(const IpcAttr &attr) {
    std::ostringstream ss;
    ss << attr.pid << '-' << attr.base << '-' << attr.size << '-'
       << toHex(attr.handle.data(), attr.handle.size()) << '-'
       << attr.pid_namespace << '-'
       << toHex(attr.owner.data(), attr.owner.size()) << '-' << attr.generation;
    return ss.str();
}

bool parseIpcAttr(const std::string &text, IpcAttr &attr) {
    std::vector<std::string> parts;
    std::stringstream ss(text);
    std::string token;
    while (std::getline(ss, token, '-')) parts.push_back(token);
    if (parts.size() != 7) return false;
    try {
        attr.pid = static_cast<pid_t>(std::stol(parts[0]));
        attr.base = std::stoull(parts[1]);
        attr.size = std::stoull(parts[2]);
        attr.generation = std::stoull(parts[6]);
    } catch (const std::exception &) {
        return false;
    }
    if (!fromHex(parts[3], attr.handle.data(), attr.handle.size()) ||
        !fromHex(parts[5], attr.owner.data(), attr.owner.size()))
        return false;
    attr.pid_namespace = parts[4];
    return attr.pid > 0 && attr.size > 0;
}

// Generation of an exporter attribute (its last field), or 0 if malformed.
uint64_t attrGeneration(std::string_view text) {
    const size_t dash = text.rfind('-');
    if (dash == std::string_view::npos) return 0;
    uint64_t generation = 0;
    auto [end, ec] = std::from_chars(text.data() + dash + 1,
                                     text.data() + text.size(), generation);
    if (ec != std::errc() || end != text.data() + text.size()) return 0;
    return generation;
}

// Failures worth retrying on a later request rather than caching.
bool isTransient(int err) {
    return err == EMFILE || err == ENFILE || err == ENOMEM || err == EAGAIN ||
           err == EINTR;
}

// True the first time the calling thread asks about descriptor snapshot
// `segment` of segment `target_id` in transport `owner`. Descriptors are
// cached per thread (SegmentManager), so each thread reconciles the imports
// once per snapshot it sees rather than on every request. Pointers are only
// compared, never dereferenced; a reused address merely skips one check.
bool firstLookAt(const void *owner, SegmentID target_id,
                 const SegmentDesc &segment) {
    thread_local const void *tl_owner = nullptr;
    thread_local std::unordered_map<SegmentID, const SegmentDesc *> tl_seen;
    if (tl_owner != owner) {
        tl_owner = owner;
        tl_seen.clear();
    }
    auto &seen = tl_seen[target_id];
    if (seen == &segment) return false;
    seen = &segment;
    return true;
}

uint64_t bootTimeNs() {
    timespec ts{};
    if (clock_gettime(CLOCK_BOOTTIME, &ts) != 0) return 0;
    return static_cast<uint64_t>(ts.tv_sec) * 1000000000ull +
           static_cast<uint64_t>(ts.tv_nsec);
}

// True when [addr, addr + length) lies within [base, base + size). Like
// xpu_detail::validateDmabufRange, the offset is checked before subtracting
// so no sum can wrap.
bool rangeWithin(uint64_t addr, uint64_t length, uint64_t base, uint64_t size) {
    if (addr < base) return false;
    const uint64_t offset = addr - base;
    return offset <= size && length <= size - offset;
}

}  // namespace

XpuTransport::XpuTransport()
    : installed_(false),
      ipc_enabled_(false),
      host_register_(false),
      platform_(nullptr) {}

XpuTransport::~XpuTransport() {
    auto status = uninstall();
    if (!status.ok()) {
        LOG(WARNING) << "XpuTransport: teardown left unreleased host DMA "
                        "buffers: "
                     << status.ToString();
    }
}

Status XpuTransport::install(std::string &local_segment_name,
                             std::shared_ptr<ControlService> metadata,
                             std::shared_ptr<Topology> local_topology,
                             std::shared_ptr<Config> conf) {
    if (installed_) {
        return Status::InvalidArgument(
            "XPU transport has been installed" LOC_MARK);
    }
    // Bind to the concrete XpuPlatform (as NVLinkTransport binds to
    // CudaPlatform); every device operation is driven through it.
    auto *platform = dynamic_cast<XpuPlatform *>(&Platform::getLoader());
    if (!platform) {
        return Status::InvalidArgument(
            "XPU transport requires the XpuPlatform to be active" LOC_MARK);
    }
    metadata_ = metadata;
    local_segment_name_ = local_segment_name;
    local_topology_ = local_topology;
    conf_ = conf;
    ipc_enabled_ = !(conf && conf->get("transports/xpu/disable_ipc", false));
    host_register_ = conf && conf->get("transports/xpu/host_register", false);
    if (metadata_) {
        auto local = metadata_->segmentManager().getLocal();
        if (local) machine_id_ = local->machine_id;
    }
    pid_namespace_ = pidNamespace();
    ipc_generation_ = bootTimeNs();
    stop_watcher_ = false;
    {
        std::lock_guard<std::mutex> host_lock(host_lock_);
        platform_ = platform;
        installed_ = true;
    }
    // Executes same-host copies only: the device<->host staging hop, the
    // intra-node device<->device copy (same XPU, or PCIe P2P between two XPUs
    // with peer access; the platform bounces through host memory otherwise),
    // and the same copy against a peer process's buffer once it has been
    // mapped in with Level Zero IPC (prepareRemoteBuffer). Direct cross-node
    // VRAM access is RdmaTransport's job (dma-buf registration).
    caps.gpu_to_dram = true;
    caps.dram_to_gpu = true;
    caps.gpu_to_gpu = true;
    return Status::OK();
}

Status XpuTransport::uninstall() {
    if (installed_) {
        std::unordered_map<SegmentID, SegmentImports> imports;
        std::thread watcher;
        {
            std::lock_guard<std::mutex> lock(imports_lock_);
            imports.swap(imports_);
            stop_watcher_ = true;
            watcher.swap(watcher_);
        }
        if (watcher.joinable()) {
            const uint64_t one = 1;
            if (write(watcher_wakeup_fd_, &one, sizeof(one)) < 0)
                PLOG(WARNING) << "XpuTransport: cannot wake exit watcher";
            watcher.join();
        }
        for (auto &[pid, pidfd] : exporters_) close(pidfd);
        exporters_.clear();
        if (watcher_wakeup_fd_ >= 0) close(watcher_wakeup_fd_);
        watcher_wakeup_fd_ = -1;
        imports.clear();  // closes the mappings outside imports_lock_
        metadata_.reset();
        local_topology_.reset();
        conf_.reset();
        std::lock_guard<std::mutex> host_lock(host_lock_);
        installed_ = false;
    }
    Status first_error = Status::OK();
    {
        std::lock_guard<std::mutex> host_lock(host_lock_);
        for (auto it = prepared_host_buffers_.begin();
             it != prepared_host_buffers_.end();) {
            if (!platform_) {
                first_error = Status::InternalError(
                    "XPU platform unavailable to release prepared host "
                    "buffer" LOC_MARK);
                break;
            }
            auto status = platform_->releaseHost(
                reinterpret_cast<void *>(it->addr), it->length);
            if (!status.ok()) {
                LOG(WARNING)
                    << "XpuTransport: failed to release prepared host buffer "
                    << reinterpret_cast<void *>(it->addr) << " (" << it->length
                    << " bytes) during uninstall: " << status.ToString();
                if (first_error.ok()) first_error = status;
                ++it;
                continue;
            }
            it = prepared_host_buffers_.erase(it);
        }
        if (prepared_host_buffers_.empty() && !installed_) {
            platform_ = nullptr;
        }
    }
    return first_error;
}

Status XpuTransport::allocateSubBatch(SubBatchRef &batch, size_t max_size) {
    auto xpu_batch = Slab<XpuSubBatch>::Get().allocate();
    if (!xpu_batch)
        return Status::InternalError(
            "Unable to allocate XPU sub-batch" LOC_MARK);
    batch = xpu_batch;
    xpu_batch->task_list.reserve(max_size);
    xpu_batch->max_size = max_size;
    return Status::OK();
}

Status XpuTransport::freeSubBatch(SubBatchRef &batch) {
    auto xpu_batch = dynamic_cast<XpuSubBatch *>(batch);
    if (!xpu_batch)
        return Status::InvalidArgument("Invalid XPU sub-batch" LOC_MARK);
    Slab<XpuSubBatch>::Get().deallocate(xpu_batch);
    batch = nullptr;
    return Status::OK();
}

Status XpuTransport::submitTransferTasks(
    SubBatchRef batch, const std::vector<Request> &request_list) {
    auto xpu_batch = dynamic_cast<XpuSubBatch *>(batch);
    if (!xpu_batch)
        return Status::InvalidArgument("Invalid XPU sub-batch" LOC_MARK);
    if (request_list.size() + xpu_batch->task_list.size() > xpu_batch->max_size)
        return Status::TooManyRequests("Exceed batch capacity" LOC_MARK);
    // Resolve every target before any copy starts, so a request whose peer
    // buffer is not mapped fails synchronously with no half-appended tasks
    // left behind; the engine then fails the task over to another transport.
    // The tasks hold the mappings until their copies are done (see
    // XpuSubmission): a mapping dropped meanwhile is closed by its last
    // holder.
    //
    // Every copy is executed by this process: the target is either a local
    // address (LOCAL_SEGMENT_ID: a staging hop or an intra-node
    // device<->device copy) or the local mapping of a peer process's XPU
    // buffer. At least one side must be XPU VRAM. In a staging hop exactly
    // one side is: the local stage copies VRAM<->host staging buffer, and a
    // delegated remote stage copies the peer's host staging buffer<->its VRAM
    // (so the target is the device side there). In a local device<->device
    // request both sides are, as they are when the target is an imported
    // peer buffer. Which side is the device depends on the stage, so the
    // direction is expressed as dataflow: READ pulls the target into
    // `source`, WRITE pushes `source` into the target; the platform derives
    // H2D/D2H/D2D from its pointer classification, which resolves base and
    // interior USM pointers (own, foreign and imported) alike.
    std::vector<uint64_t> targets;
    std::vector<XpuPlatform::CopyRequest> copies;
    targets.reserve(request_list.size());
    copies.reserve(request_list.size());
    auto submission = std::make_shared<XpuSubmission>();
    auto &mappings = submission->mappings;
    for (auto &request : request_list) {
        uint64_t target = request.target_offset;
        if (request.target_id != LOCAL_SEGMENT_ID) {
            auto mapping = relocate(request.target_id,
                                    platform_->deviceIndex(request.source),
                                    target, request.length);
            if (!mapping) {
                return Status::InvalidArgument(
                    "XPU transport: target buffer of remote segment is not "
                    "mapped into this process" LOC_MARK);
            }
            if (mappings.empty() || mappings.back() != mapping)
                mappings.push_back(std::move(mapping));
        }
        targets.push_back(target);
        void *target_ptr = reinterpret_cast<void *>(target);
        if (request.opcode == Request::READ)
            copies.push_back({request.source, target_ptr, request.length});
        else
            copies.push_back({target_ptr, request.source, request.length});
    }
    std::vector<XpuPlatform::CopyResult> results;
    platform_->submitCopies(copies, results, submission->fence);
    for (size_t i = 0; i < request_list.size(); ++i) {
        // emplace_back default-constructs in place: XpuTask holds std::atomic
        // members and is therefore non-movable, and the reserved capacity in
        // allocateSubBatch guarantees no reallocation.
        auto &task = xpu_batch->task_list.emplace_back();
        task.request = request_list[i];
        task.target_addr = targets[i];
        task.transferred_bytes = 0;
        switch (results[i]) {
            case XpuPlatform::CopyResult::kSubmitted:
                task.submission = submission;
                task.in_flight.store(true, std::memory_order_release);
                break;
            case XpuPlatform::CopyResult::kNotDevice:
                // A routing bug or an unclassified external USM pointer; a
                // plain host memcpy would silently corrupt the transfer.
                LOG(ERROR) << "XpuTransport: neither source="
                           << task.request.source << " nor target="
                           << reinterpret_cast<void *>(task.target_addr)
                           << " is XPU device memory. This indicates a "
                              "routing bug or an unclassified external USM "
                              "pointer.";
                task.status_word = TransferStatusEnum::FAILED;
                break;
            case XpuPlatform::CopyResult::kFailed:
                LOG(WARNING)
                    << "XpuTransport: local copy of " << task.request.length
                    << " bytes from " << copies[i].src << " to "
                    << copies[i].dst << " failed";
                task.status_word = TransferStatusEnum::FAILED;
                break;
        }
    }
    xpu_batch->notifyProgress();
    return Status::OK();
}

Status XpuTransport::getTransferStatus(SubBatchRef batch, int task_id,
                                       TransferStatus &status) {
    auto xpu_batch = dynamic_cast<XpuSubBatch *>(batch);
    if (!xpu_batch)
        return Status::InvalidArgument("Invalid XPU sub-batch" LOC_MARK);
    if (task_id < 0 || task_id >= (int)xpu_batch->task_list.size()) {
        return Status::InvalidArgument("Invalid task id" LOC_MARK);
    }
    auto &task = xpu_batch->task_list[task_id];
    if (task.status_word.load() == TransferStatusEnum::PENDING &&
        task.in_flight.load(std::memory_order_acquire)) {
        auto &submission = *task.submission;
        const auto copy = XpuPlatform::copyStatus(submission.fence);
        if (copy != XpuPlatform::CopyStatus::kPending &&
            !submission.mappings_released.exchange(true))
            submission.mappings.clear();
        if (copy == XpuPlatform::CopyStatus::kCompleted) {
            task.transferred_bytes = task.request.length;
            task.status_word = TransferStatusEnum::COMPLETED;
        } else if (copy == XpuPlatform::CopyStatus::kFailed) {
            LOG(WARNING) << "XpuTransport: waiting for the copy of "
                         << task.request.length << " bytes failed";
            task.status_word = TransferStatusEnum::FAILED;
        }
    }
    status =
        TransferStatus{task.status_word.load(), task.transferred_bytes.load()};
    return Status::OK();
}

Status XpuTransport::addMemoryBuffer(BufferDesc &desc,
                                     const MemoryOptions &options) {
    LocationParser location(desc.location);
    // Tag both XPU device buffers and host staging buffers so the staging
    // policy can route the local VRAM<->host hop through this transport.
    // Routing keys on the target (host) buffer's transports, so the host buffer
    // must carry TransportType::XPU as well (mirrors NVLinkTransport).
    if (location.type() != "xpu" && location.type() != "cpu" &&
        location.type() != kWildcardLocation) {
        return Status::OK();  // Not our buffer; leave it untagged.
    }
    // Idempotent: a buffer may be re-registered, so avoid duplicate XPU tags.
    if (std::find(desc.transports.begin(), desc.transports.end(),
                  TransportType::XPU) == desc.transports.end()) {
        desc.transports.push_back(TransportType::XPU);
    }
    // Prepare TENT's internal host staging pools (and caller host buffers when
    // `transports/xpu/host_register` is opted into) for Level Zero DMA so
    // VRAM<->DRAM copies avoid driver bounce buffers. Best-effort: if the
    // backend does not use host imports or the import fails, copies still run
    // through ordinary pageable memory.
    if (location.type() != "xpu" && (options.internal || host_register_)) {
        std::lock_guard<std::mutex> host_lock(host_lock_);
        if (installed_ && platform_) {
            const bool already_prepared = std::any_of(
                prepared_host_buffers_.begin(), prepared_host_buffers_.end(),
                [&](const HostRange &entry) {
                    return entry.addr == desc.addr &&
                           entry.length == desc.length;
                });
            if (!already_prepared) {
                prepared_host_buffers_.reserve(prepared_host_buffers_.size() +
                                               1);
                const auto prep = platform_->prepareHost(
                    reinterpret_cast<void *>(desc.addr), desc.length);
                if (prep == XpuPlatform::HostPrepareStatus::kPrepared) {
                    prepared_host_buffers_.push_back({desc.addr, desc.length});
                } else if (prep == XpuPlatform::HostPrepareStatus::kFailed) {
                    LOG_FIRST_N(WARNING, 1)
                        << "XpuTransport: failed to prepare host buffer "
                        << reinterpret_cast<void *>(desc.addr) << " ("
                        << desc.length
                        << " bytes) for DMA; copies will use pageable host "
                           "memory";
                }
            }
        }
    }
    // Publish the Level Zero IPC handle of an XPU buffer so a peer process on
    // this host can map it (prepareRemoteBuffer). The handle stays valid until
    // the allocation is freed. desc.addr/length are left as registered -- the
    // attribute carries the allocation's own base and size -- so RDMA
    // registration of the same buffer is unaffected. A buffer that cannot be
    // exported (non-Level-Zero device, range spanning two allocations) simply
    // carries no attribute and is reached through RDMA or staging like before.
    if (ipc_enabled_ && location.type() == "xpu") {
        XpuPlatform::IpcExport exported;
        auto status = platform_->exportIpc(reinterpret_cast<void *>(desc.addr),
                                           desc.length, exported);
        if (status.ok()) {
            IpcAttr attr;
            attr.pid = getpid();
            attr.handle = exported.handle;
            attr.base = exported.base;
            attr.size = exported.size;
            attr.pid_namespace = pid_namespace_;
            attr.owner = exported.owner;
            attr.generation = ++ipc_generation_;
            desc.transport_attrs[TransportType::XPU] = formatIpcAttr(attr);
        } else {
            LOG(INFO) << "XpuTransport: buffer " << (void *)desc.addr << " ("
                      << desc.length
                      << " bytes) is not shareable with peer processes: "
                      << status.ToString();
            desc.transport_attrs.erase(TransportType::XPU);
        }
    }
    return Status::OK();
}

Status XpuTransport::removeMemoryBuffer(BufferDesc &desc) {
    {
        std::lock_guard<std::mutex> host_lock(host_lock_);
        if (platform_) {
            for (auto it = prepared_host_buffers_.begin();
                 it != prepared_host_buffers_.end(); ++it) {
                if (it->addr != desc.addr || it->length != desc.length)
                    continue;
                auto status = platform_->releaseHost(
                    reinterpret_cast<void *>(desc.addr), desc.length);
                if (!status.ok()) return status;
                prepared_host_buffers_.erase(it);
                if (prepared_host_buffers_.empty() && !installed_) {
                    platform_ = nullptr;
                }
                break;
            }
        }
    }
    // Keep buffer metadata consistent with addMemoryBuffer by dropping the tag.
    desc.transports.erase(
        std::remove(desc.transports.begin(), desc.transports.end(),
                    TransportType::XPU),
        desc.transports.end());
    desc.transport_attrs.erase(TransportType::XPU);
    return Status::OK();
}

bool XpuTransport::tracksLocalBuffer(const BufferDesc &desc) const {
    std::lock_guard<std::mutex> host_lock(host_lock_);
    return std::any_of(
        prepared_host_buffers_.begin(), prepared_host_buffers_.end(),
        [&](const HostRange &entry) {
            return entry.addr == desc.addr && entry.length == desc.length;
        });
}

bool XpuTransport::sharesHost(SegmentID target_id, const SegmentDesc &segment,
                              const BufferDesc &entry) const {
    if (!installed_ || !ipc_enabled_ || target_id == LOCAL_SEGMENT_ID)
        return false;
    auto it = entry.transport_attrs.find(TransportType::XPU);
    if (it == entry.transport_attrs.end() || it->second.empty()) return false;
    // machine_id embeds the boot id, so equal values mean this very host.
    return !machine_id_.empty() && segment.machine_id == machine_id_;
}

bool XpuTransport::mayMapRemoteBuffer(SegmentID target_id,
                                      const SegmentDesc &segment,
                                      const BufferDesc &entry,
                                      void *local_source) {
    if (!sharesHost(target_id, segment, entry)) return false;
    const std::string failure_key =
        entry.transport_attrs.at(TransportType::XPU) + '@' +
        std::to_string(platform_->deviceIndex(local_source));
    std::lock_guard<std::mutex> lock(imports_lock_);
    auto it = imports_.find(target_id);
    return it == imports_.end() || !it->second.failed.count(failure_key);
}

void XpuTransport::reconcileLocked(SegmentImports &imports,
                                   const SegmentDesc &segment,
                                   std::vector<ImportEntry> &dropped) {
    std::unordered_set<std::string_view> published;
    uint64_t newest = 0;
    if (segment.type == SegmentType::Memory) {
        for (auto &buffer : segment.getMemory().buffers) {
            auto it = buffer.transport_attrs.find(TransportType::XPU);
            if (it == buffer.transport_attrs.end()) continue;
            published.insert(it->second);
            newest = std::max(newest, attrGeneration(it->second));
        }
    }
    // An attribute missing from `segment` is gone only if `segment` was
    // published after it, i.e. carries a newer registration.
    auto retired = [&](const std::string &attr, uint64_t generation) {
        return generation <= newest && !published.count(attr);
    };
    auto &entries = imports.entries;
    for (auto e = entries.begin(); e != entries.end();) {
        if (!retired(e->attr, e->generation)) {
            ++e;
            continue;
        }
        dropped.push_back(std::move(*e));
        e = entries.erase(e);
    }
    for (auto f = imports.failed.begin(); f != imports.failed.end();) {
        const std::string attr = f->first.substr(0, f->first.rfind('@'));
        if (retired(attr, f->second))
            f = imports.failed.erase(f);
        else
            ++f;
    }
}

bool XpuTransport::prepareRemoteBuffer(SegmentID target_id,
                                       const SegmentDesc &segment,
                                       const BufferDesc &entry,
                                       void *local_source) {
    if (!sharesHost(target_id, segment, entry)) return false;
    const std::string &attr_text = entry.transport_attrs.at(TransportType::XPU);
    // The device that drives the copy: the one holding the local source, or
    // (-1) none for a host source, which the peer buffer's own device copies.
    const int source_device = platform_->deviceIndex(local_source);
    const std::string failure_key =
        attr_text + '@' + std::to_string(source_device);

    // Declared before the lock so that mappings dropped below are closed
    // after it is released.
    std::vector<ImportEntry> dropped;
    std::lock_guard<std::mutex> lock(imports_lock_);
    auto &imports = imports_[target_id];
    auto &entries = imports.entries;
    const bool cached =
        std::any_of(entries.begin(), entries.end(), [&](const auto &e) {
            return e.attr == attr_text && e.serves(source_device);
        });
    // Drop the mappings of buffers the peer no longer publishes (removed, or
    // freed and registered again under a new attribute) so the exporter can
    // reclaim their memory. Checked once per thread and descriptor snapshot,
    // and before importing a new attribute, rather than on every request.
    const bool first_look = firstLookAt(this, target_id, segment);
    if (!cached || first_look) reconcileLocked(imports, segment, dropped);
    if (cached) return true;
    if (imports.failed.count(failure_key)) return false;
    auto fail = [&](bool transient) {
        if (!transient)
            imports.failed.emplace(failure_key, attrGeneration(attr_text));
        return false;
    };

    IpcAttr attr;
    if (!parseIpcAttr(attr_text, attr) ||
        attr.pid_namespace != pid_namespace_ ||
        !rangeWithin(entry.addr, entry.length, attr.base, attr.size)) {
        LOG_EVERY_N(WARNING, 1000)
            << "XpuTransport: peer buffer " << (void *)entry.addr
            << " in segment " << segment.name
            << " carries an XPU IPC attribute this process cannot use ("
            << attr_text << "); using another route";
        return fail(false);
    }
    // Map on the source's device, which reaches the peer's VRAM over PCIe
    // P2P (or Xe Link) through the mapping, so it needs peer access to the
    // device holding it. A host source is copied by that device itself.
    const int owner = platform_->deviceByUuid(attr.owner);
    const int device_index = source_device >= 0 ? source_device : owner;
    if (owner < 0 || !platform_->canAccessPeer(device_index, owner)) {
        LOG_EVERY_N(INFO, 1000)
            << "XpuTransport: peer buffer " << (void *)entry.addr
            << " in segment " << segment.name << " is on "
            << (owner < 0 ? std::string("a device not visible here")
                          : "xpu:" + std::to_string(owner))
            << ", which xpu:" << device_index
            << " has no peer access to; using another route";
        return fail(false);
    }
    void *ptr = nullptr;
    errno = 0;
    auto status = platform_->importIpc(attr.handle, attr.pid, attr.size,
                                       device_index, &ptr);
    if (!status.ok()) {
        const int err = errno;
        LOG_EVERY_N(WARNING, 1000)
            << "XpuTransport: cannot map peer buffer " << (void *)entry.addr
            << " of process " << attr.pid << " in segment " << segment.name
            << " on xpu:" << device_index << ": " << status.ToString()
            << (err == EPERM
                    ? " (fetching the exporter's dma-buf needs ptrace access "
                      "to it: same user with kernel.yama.ptrace_scope <= 1, "
                      "or CAP_SYS_PTRACE)"
                    : "")
            << (err ? std::string(" [") + std::strerror(err) + "]" : "")
            << "; using another route";
        return fail(isTransient(err));
    }
    LOG(INFO) << "XpuTransport: mapped peer buffer " << (void *)attr.base
              << " (" << attr.size << " bytes, xpu:" << owner << ") of segment "
              << segment.name << " at " << ptr << " on xpu:" << device_index;
    XpuPlatform *platform = platform_;
    std::shared_ptr<void> mapping(ptr, [platform](void *mapped) {
        auto status = platform->closeImport(mapped);
        if (!status.ok())
            LOG(WARNING) << "XpuTransport: closing imported buffer failed: "
                         << status.ToString();
    });
    entries.push_back(ImportEntry{attr_text, attr.pid, attr.base, attr.size,
                                  attr.generation, owner, device_index,
                                  std::move(mapping)});
    if (!watchExporterLocked(attr.pid)) {
        // The exporter exited meanwhile: nothing can use the mapping, and
        // keeping it would pin the memory it held.
        dropped.push_back(std::move(entries.back()));
        entries.pop_back();
        return false;
    }
    return true;
}

bool XpuTransport::watchExporterLocked(pid_t pid) {
    // A buffer of this very process is mapped through a dup'ed descriptor
    // and goes away with it.
    if (pid == getpid() || exporters_.count(pid)) return true;
#ifdef SYS_pidfd_open
    if (watcher_wakeup_fd_ < 0) {
        watcher_wakeup_fd_ = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
        if (watcher_wakeup_fd_ < 0) {
            PLOG(WARNING) << "XpuTransport: cannot watch peer processes; "
                             "mappings of exited peers stay open until their "
                             "segment is closed";
            return true;
        }
    }
    const int pidfd = static_cast<int>(syscall(SYS_pidfd_open, pid, 0));
    if (pidfd < 0) {
        if (errno == ESRCH) return false;
        PLOG_EVERY_N(WARNING, 1000)
            << "XpuTransport: cannot watch process " << pid
            << "; its mappings stay open until its segment is closed";
        return true;
    }
    exporters_.emplace(pid, pidfd);  // pidfd_open sets close-on-exec
    if (!watcher_.joinable())
        watcher_ = std::thread(&XpuTransport::watchExporters, this);
    const uint64_t one = 1;
    if (write(watcher_wakeup_fd_, &one, sizeof(one)) < 0)
        PLOG(WARNING) << "XpuTransport: cannot wake exit watcher";
#endif
    return true;
}

void XpuTransport::watchExporters() {
    std::vector<pollfd> fds;
    std::vector<pid_t> pids;
    for (;;) {
        fds.assign(1, pollfd{watcher_wakeup_fd_, POLLIN, 0});
        pids.clear();
        {
            std::lock_guard<std::mutex> lock(imports_lock_);
            if (stop_watcher_) return;
            for (auto &[pid, pidfd] : exporters_) {
                fds.push_back(pollfd{pidfd, POLLIN, 0});
                pids.push_back(pid);
            }
        }
        if (poll(fds.data(), fds.size(), -1) < 0) {
            if (errno == EINTR) continue;
            PLOG(ERROR) << "XpuTransport: exit watcher stopped; mappings of "
                           "exited peers stay open until their segment is "
                           "closed";
            return;
        }
        if (fds[0].revents) {
            uint64_t count;
            if (read(watcher_wakeup_fd_, &count, sizeof(count)) < 0 &&
                errno != EAGAIN)
                PLOG(WARNING) << "XpuTransport: exit watcher wake-up";
        }
        // Only the bookkeeping runs under imports_lock_; the pidfds and the
        // mappings are closed, and the exits logged, after it is released.
        std::vector<ImportEntry> dropped;
        std::vector<std::pair<int, size_t>> exited;  // (fds index, mappings)
        {
            std::lock_guard<std::mutex> lock(imports_lock_);
            for (size_t i = 1; i < fds.size(); ++i) {
                // A pidfd polls readable once its process has exited.
                if (!fds[i].revents) continue;
                const pid_t pid = pids[i - 1];
                exporters_.erase(pid);
                const size_t before = dropped.size();
                for (auto &[target_id, imports] : imports_) {
                    auto &entries = imports.entries;
                    for (auto e = entries.begin(); e != entries.end();) {
                        if (e->pid != pid) {
                            ++e;
                            continue;
                        }
                        dropped.push_back(std::move(*e));
                        e = entries.erase(e);
                    }
                }
                exited.emplace_back(i, dropped.size() - before);
            }
        }
        for (auto [i, count] : exited) {
            close(fds[i].fd);
            LOG(INFO) << "XpuTransport: peer process " << pids[i - 1]
                      << " exited; closing its " << count
                      << " mapped buffer(s)";
        }
    }
}

void XpuTransport::closeRemoteSegment(SegmentID target_id) {
    SegmentImports dropped;  // closed after imports_lock_ is released
    std::lock_guard<std::mutex> lock(imports_lock_);
    auto it = imports_.find(target_id);
    if (it == imports_.end()) return;
    dropped = std::move(it->second);
    imports_.erase(it);
}

std::shared_ptr<void> XpuTransport::relocate(SegmentID target_id,
                                             int source_device, uint64_t &addr,
                                             uint64_t length) {
    std::lock_guard<std::mutex> lock(imports_lock_);
    auto it = imports_.find(target_id);
    if (it == imports_.end()) return nullptr;
    for (auto &entry : it->second.entries) {
        if (!entry.serves(source_device) ||
            !rangeWithin(addr, length, entry.base, entry.size))
            continue;
        addr =
            addr - entry.base + reinterpret_cast<uint64_t>(entry.mapping.get());
        return entry.mapping;
    }
    return nullptr;
}

}  // namespace tent
}  // namespace mooncake
