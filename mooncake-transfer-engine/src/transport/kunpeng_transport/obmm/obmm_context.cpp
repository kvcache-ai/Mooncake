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

#include "transport/kunpeng_transport/obmm/obmm_context.h"

#include <glog/logging.h>
#include <json/json.h>
#include <signal.h>
#include <sys/mman.h>
#include <setjmp.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <climits>
#include <cstring>
#include <fstream>
#include <limits>
#include <mutex>
#include <set>
#include <sstream>
#include <vector>

#include "buffer_range_index.h"
#include "common.h"
#include "config.h"
#include "transport/kunpeng_transport/obmm/obmm_device.h"

namespace mooncake {

namespace {

constexpr char kTokenPrefix[] = "obmm:";
constexpr size_t kDefaultParallelThreshold = 1 << 20;
constexpr size_t kDefaultCopyThreads = 4;
// A mirror that no transfer used for this long is unmapped.
constexpr uint64_t kDefaultMappingIdleSeconds = 60;
// A target whose exporter answered and rejected the handshake or mismatched
// it is not resolved again before this much time has passed. It matches the
// target refresh cooldown of UbTransport.
constexpr auto kResolveRetryCooldown = std::chrono::milliseconds(100);
// A target whose exporter could not be reached waits longer before another
// handshake: an unreachable exporter fails slowly, and cooling down from the
// end of the attempt keeps a dead peer to one handshake and no forced
// metadata fetch per interval. A newer descriptor already in the metadata
// cache is still resolved at once.
constexpr auto kUnreachableRetryCooldown = std::chrono::seconds(1);

constexpr char kBackendKey[] = "ub_backend";
constexpr char kBackendName[] = "obmm";

using obmm::envSize;
using obmm::parseUnsigned;
using obmm::probeDeviceSize;

// SIGBUS containment. The memory behind a device mapping can disappear while
// it is copied from or to: an exporter that is killed, unexports or is powered
// off leaves a reader whose next access to the mirror raises SIGBUS, which
// would end the reader. Every access to a device mapping therefore runs
// inside a FaultGuard, and the handler turns a synchronous fault on the
// thread's guarded mapping into a failed copy. Any other SIGBUS is not ours:
// it goes to the handler that was installed before this one, or to the
// default action.

struct FaultGuard {
    const char* begin;
    const char* end;
    sigjmp_buf resume;
};

// The access the interrupted thread is running, if any.
thread_local FaultGuard* t_active_guard = nullptr;
// Guarded by busHandlerMutex() once the handler is installed.
struct sigaction g_previous_bus_handler{};
bool g_previous_bus_handler_valid = false;

void onSigBus(int, siginfo_t* info, void* context) {
    FaultGuard* guard = t_active_guard;
    // Only a synchronous fault (si_code > 0) can come from a copy. A SIGBUS
    // that a process sent with kill() or sigqueue() has no faulting access
    // and is never taken over.
    const bool synchronous = info->si_code > 0;
    const auto* address = static_cast<const char*>(info->si_addr);
    // A fault inside the guarded mapping is ours. So is a fault with no
    // address on a thread that is copying through a guard: on arm64 a
    // synchronous external abort with an invalid fault address register
    // reaches user space with si_addr 0, and that is what losing remote
    // memory can look like. The thread is inside memcpy() on the mapping,
    // so nothing else there can have raised SIGBUS.
    if (synchronous && guard &&
        (address == nullptr ||
         (address >= guard->begin && address < guard->end))) {
        // Resumes guardedCopy() below with the signal mask it had before the
        // fault; the mask is restored because sigsetjmp() saved it.
        siglongjmp(guard->resume, 1);
    }
    if (g_previous_bus_handler_valid) {
        const struct sigaction& previous = g_previous_bus_handler;
        if ((previous.sa_flags & SA_SIGINFO) && previous.sa_sigaction) {
            previous.sa_sigaction(SIGBUS, info, context);
            return;
        }
        if (!(previous.sa_flags & SA_SIGINFO) && previous.sa_handler &&
            previous.sa_handler != SIG_IGN) {
            previous.sa_handler(SIGBUS);
            return;
        }
    }
    // No handler before ours: restore the default action and raise the signal
    // again. Returning would only re-run the faulting access for a
    // synchronous fault; a signal that was sent to the process needs the
    // raise() to end it as it would have without this handler.
    struct sigaction action{};
    action.sa_handler = SIG_DFL;
    sigaction(SIGBUS, &action, nullptr);
    raise(SIGBUS);
}

std::mutex& busHandlerMutex() {
    static std::mutex mutex;
    return mutex;
}
// Guarded by busHandlerMutex().
bool g_bus_handler_installed = false;

void installBusHandler() {
    std::lock_guard<std::mutex> lock(busHandlerMutex());
    if (g_bus_handler_installed) return;
    struct sigaction action{};
    action.sa_sigaction = onSigBus;
    action.sa_flags = SA_SIGINFO;
    g_previous_bus_handler_valid =
        sigaction(SIGBUS, &action, &g_previous_bus_handler) == 0;
    g_bus_handler_installed = true;
}

}  // namespace

void resetObmmBusHandlerForTest() {
    std::lock_guard<std::mutex> lock(busHandlerMutex());
    if (!g_bus_handler_installed) return;
    if (g_previous_bus_handler_valid) {
        sigaction(SIGBUS, &g_previous_bus_handler, nullptr);
    }
    g_previous_bus_handler = {};
    g_previous_bus_handler_valid = false;
    g_bus_handler_installed = false;
}

namespace {

// Copies [src, src+len) and returns false when an access to [device,
// device_end) raised SIGBUS. A copy into [device, device_end) also waits for
// its stores to complete before reporting done (see `dsb st` below). Must
// stay out of line: after a fault, execution resumes in this frame, skipping
// everything memcpy() owned, so nothing that holds a lock or has a
// destructor may run between sigsetjmp() and the return.
__attribute__((noinline)) bool guardedCopy(void* dst, const void* src,
                                           size_t len, const char* device,
                                           const char* device_end) {
    installBusHandler();
    FaultGuard guard{device, device_end, {}};
    FaultGuard* previous = t_active_guard;
    t_active_guard = &guard;
    // The compiler may move the guard stores around memcpy(), which it does
    // not see touching the guard; the fences keep the guard set for exactly
    // the copy.
    std::atomic_signal_fence(std::memory_order_seq_cst);
    if (sigsetjmp(guard.resume, 1) == 0) {
        std::atomic_signal_fence(std::memory_order_seq_cst);
        memcpy(dst, src, len);
        std::atomic_signal_fence(std::memory_order_seq_cst);
#if defined(__aarch64__)
        // std::atomic_thread_fence is `dmb ish` on arm64: it orders stores
        // but does not wait for them. Each thread that wrote into the device
        // mapping issues `dsb st` for its own part so stores complete before
        // it reports done; READs and header reads write to local memory and
        // skip it. Cross-node visibility still needs NC mappings and write
        // relay disabled.
        const uintptr_t begin = reinterpret_cast<uintptr_t>(dst);
        if (begin >= reinterpret_cast<uintptr_t>(device) &&
            begin < reinterpret_cast<uintptr_t>(device_end)) {
            asm volatile("dsb st" ::: "memory");
        }
#endif
        t_active_guard = previous;
        return true;
    }
    t_active_guard = previous;
    return false;
}

std::optional<Json::Value> parsePayload(const std::string& text) {
    if (text.empty()) return std::nullopt;
    Json::Value payload;
    Json::CharReaderBuilder builder;
    std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    if (!reader->parse(text.data(), text.data() + text.size(), &payload,
                       nullptr) ||
        !payload.isObject()) {
        return std::nullopt;
    }
    return payload;
}

std::string writePayload(const Json::Value& payload) {
    Json::StreamWriterBuilder writer;
    writer["indentation"] = "";
    return Json::writeString(writer, payload);
}

}  // namespace

ObmmMapping::ObmmMapping(std::string path, Identity identity, void* base,
                         size_t size)
    : path(std::move(path)), identity(identity), base(base), size(size) {}

namespace {

std::optional<ObmmMapping::Identity> identityOfPath(const std::string& path) {
    struct stat st{};
    if (stat(path.c_str(), &st)) return std::nullopt;
    return obmm::identityOf(st);
}

}  // namespace

ObmmMapping::~ObmmMapping() {
    if (munmap(base, size)) {
        PLOG(WARNING) << "ObmmContext: munmap failed for " << path;
    }
}

std::string ObmmSegmentToken::encode() const {
    return std::string(kTokenPrefix) + device + ":" + std::to_string(offset) +
           ":" + std::to_string(boot_id);
}

std::optional<ObmmSegmentToken> ObmmSegmentToken::parse(
    const std::string& token) {
    const size_t prefix_len = sizeof(kTokenPrefix) - 1;
    if (token.compare(0, prefix_len, kTokenPrefix) != 0) return std::nullopt;
    // "obmm:<device>:<offset>:<boot id>"; a device path holds no colon.
    const size_t boot_colon = token.rfind(':');
    if (boot_colon == std::string::npos || boot_colon <= prefix_len) {
        return std::nullopt;
    }
    auto boot_id = parseUnsigned(token.substr(boot_colon + 1), 10);
    const size_t offset_colon = token.rfind(':', boot_colon - 1);
    if (!boot_id || *boot_id == 0 || offset_colon == std::string::npos ||
        offset_colon <= prefix_len) {
        return std::nullopt;
    }
    auto offset = parseUnsigned(
        token.substr(offset_colon + 1, boot_colon - offset_colon - 1), 10);
    if (!offset) return std::nullopt;
    return ObmmSegmentToken{token.substr(prefix_len, offset_colon - prefix_len),
                            *offset, *boot_id};
}

std::optional<ObmmPeerMap> ObmmPeerMap::parseInline(const std::string& spec) {
    ObmmPeerMap result;
    std::stringstream entries(spec);
    std::string entry;
    while (std::getline(entries, entry, ',')) {
        if (entry.empty()) continue;
        const size_t eq = entry.find('=');
        const size_t colon = entry.find(':');
        if (eq == std::string::npos || colon == std::string::npos ||
            colon == 0 || colon + 1 >= eq || eq + 1 >= entry.size()) {
            LOG(ERROR) << "ObmmPeerMap: malformed entry '" << entry
                       << "', expected host:/dev/peer=/dev/mirror";
            return std::nullopt;
        }
        result.map_[{entry.substr(0, colon),
                     entry.substr(colon + 1, eq - colon - 1)}] =
            entry.substr(eq + 1);
    }
    return result;
}

std::optional<ObmmPeerMap> ObmmPeerMap::parseJson(
    const std::string& json, const std::string& local_host) {
    Json::Value root;
    Json::CharReaderBuilder builder;
    std::unique_ptr<Json::CharReader> reader(builder.newCharReader());
    std::string errors;
    if (!reader->parse(json.data(), json.data() + json.size(), &root,
                       &errors) ||
        !root.isObject()) {
        LOG(ERROR) << "ObmmPeerMap: invalid JSON: " << errors;
        return std::nullopt;
    }
    ObmmPeerMap result;
    for (const auto& host : root.getMemberNames()) {
        const Json::Value& devices = root[host];
        if (!devices.isObject()) return std::nullopt;
        for (const auto& device : devices.getMemberNames()) {
            const Json::Value& readers = devices[device];
            if (!readers.isObject()) return std::nullopt;
            const Json::Value& mirror = readers[local_host];
            if (mirror.isNull()) continue;
            if (!mirror.isString() || mirror.asString().empty()) {
                return std::nullopt;
            }
            result.map_[{host, device}] = mirror.asString();
        }
    }
    return result;
}

std::optional<ObmmPeerMap> ObmmPeerMap::fromEnv(const std::string& local_host) {
    if (const char* spec = std::getenv("MC_UB_OBMM_PEER_MAP"); spec && *spec) {
        return parseInline(spec);
    }
    const char* file = std::getenv("MC_UB_OBMM_PEER_MAP_FILE");
    if (!file || !*file) return ObmmPeerMap{};
    std::ifstream in(file);
    if (!in) {
        LOG(ERROR) << "ObmmPeerMap: cannot read " << file;
        return std::nullopt;
    }
    std::stringstream content;
    content << in.rdbuf();
    return parseJson(content.str(), local_host);
}

std::optional<std::string> ObmmPeerMap::mirrorFor(
    const std::string& host, const std::string& device) const {
    auto it = map_.find({host, device});
    if (it == map_.end()) return std::nullopt;
    return it->second;
}

ObmmCopyPool::ObmmCopyPool(size_t threads) {
    for (size_t i = 1; i < threads; ++i) {
        workers_.emplace_back([this] { worker(); });
    }
}

ObmmCopyPool::~ObmmCopyPool() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stop_ = true;
    }
    work_cv_.notify_all();
    for (auto& thread : workers_) thread.join();
}

bool ObmmCopyPool::copyPart(const Job& job, size_t part) {
    const size_t chunk = (job.len + job.parts - 1) / job.parts;
    const size_t begin = part * chunk;
    if (begin >= job.len) return true;
    return guardedCopy(job.dst + begin, job.src + begin,
                       std::min(chunk, job.len - begin), job.device,
                       job.device_end);
}

bool ObmmCopyPool::copy(void* dst, const void* src, size_t len,
                        const char* device, size_t device_len) {
    jobs_.fetch_add(1, std::memory_order_relaxed);
    // One job at a time keeps the pool's threads from being oversubscribed
    // by concurrent submitters; the others wait instead of spinning.
    std::lock_guard<std::mutex> submit(submit_mutex_);
    Job job{static_cast<char*>(dst),
            static_cast<const char*>(src),
            len,
            threads(),
            device,
            device + device_len,
            /*next_part=*/1,
            0};
    {
        std::lock_guard<std::mutex> lock(mutex_);
        job.pending = job.parts - 1;
        job_ = &job;
    }
    work_cv_.notify_all();
    const bool mine = copyPart(job, 0);
    std::unique_lock<std::mutex> lock(mutex_);
    done_cv_.wait(lock, [&] { return job.pending == 0; });
    job_ = nullptr;
    return mine && !job.failed.load();
}

void ObmmCopyPool::worker() {
    std::unique_lock<std::mutex> lock(mutex_);
    while (true) {
        work_cv_.wait(lock, [&] {
            return stop_ || (job_ && job_->next_part < job_->parts);
        });
        if (stop_) return;
        Job* job = job_;
        const size_t part = job->next_part++;
        lock.unlock();
        if (!copyPart(*job, part)) job->failed.store(true);
        lock.lock();
        if (--job->pending == 0) done_cv_.notify_all();
    }
}

ObmmContext::ObmmContext(UbTransport& engine, const std::string& device_name,
                         int max_endpoints)
    : UbContext(engine, device_name, max_endpoints) {}

ObmmContext::~ObmmContext() { deconstruct(); }

std::string ObmmContext::hostOf(const std::string& server_name) {
    return parseHostNameWithPort(server_name).first;
}

// Every device is mapped noncacheable; see obmm::openDevice().
std::shared_ptr<ObmmMapping> ObmmContext::mapDevice(const std::string& path,
                                                    uint64_t size_override) {
    int fd = obmm::openDevice(path);
    if (fd < 0) {
        PLOG(ERROR) << "ObmmContext: cannot open " << path;
        return nullptr;
    }
    struct stat st{};
    if (fstat(fd, &st)) {
        PLOG(ERROR) << "ObmmContext: cannot stat " << path;
        close(fd);
        return nullptr;
    }
    const uint64_t size = probeDeviceSize(path, fd, size_override);
    if (size == 0) {
        close(fd);
        LOG(ERROR) << "ObmmContext: cannot determine the size of " << path
                   << " (set MC_UB_OBMM_DEV_SIZE for the exported device)";
        return nullptr;
    }
    void* base = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (base == MAP_FAILED) {
        PLOG(ERROR) << "ObmmContext: mmap of " << path << " (" << size
                    << " bytes) failed";
        return nullptr;
    }
    LOG(INFO) << "ObmmContext: mapped " << path << " size=" << size;
    return std::make_shared<ObmmMapping>(path, obmm::identityOf(st), base,
                                         size);
}

// Reuses a live mapping only while the path still names the same node. When
// the deployment re-imports a peer device at the same path, the new node gets
// a new mapping; the old one stays valid for copies that still hold it.
std::shared_ptr<ObmmMapping> ObmmContext::sharedMapping(
    const std::string& path) {
    std::lock_guard<std::mutex> lock(mapping_mutex_);
    if (own_ && own_->path == path) return own_;
    auto& slot = mappings_[path];
    if (auto existing = slot.lock()) {
        if (identityOfPath(path) == existing->identity) return existing;
    }
    auto mapping = mapDevice(path, /*size_override=*/0);
    if (mapping) slot = mapping;
    return mapping;
}

int ObmmContext::construct(GlobalConfig&) {
    // The exported device belongs to this process alone. The lock is taken
    // before anything is written to the device, so a process that lost the
    // race leaves the header of the owner's device untouched.
    std::string error;
    device_lock_ = obmm::acquireDeviceLock(device_name_, error);
    if (!device_lock_) {
        LOG(ERROR) << "ObmmContext: cannot export " << device_name_ << ": "
                   << error;
        return ERR_CONTEXT;
    }
    own_ = mapDevice(device_name_, envSize("MC_UB_OBMM_DEV_SIZE", 0));
    if (!own_) {
        device_lock_.reset();
        return ERR_DEVICE_NOT_FOUND;
    }
    if (!device_lock_->header_written) {
        obmm::writeDeviceHeader(own_->base, device_lock_->boot_id,
                                device_lock_->pid);
        device_lock_->header_written = true;
    }
    exported_size_ = own_->size;
    // Probe the full size through the existing noncacheable device handle.
    if (uint64_t full = probeDeviceSize(device_name_, device_lock_->fd, 0)) {
        exported_size_ = full;
    }
    local_host_ = hostOf(engine_.localServerName());
    peer_map_ = ObmmPeerMap::fromEnv(local_host_);
    if (!peer_map_) return ERR_INVALID_ARGUMENT;
    parallel_threshold_ =
        envSize("MC_UB_OBMM_PARALLEL_THRESHOLD", kDefaultParallelThreshold);
    mapping_idle_ = std::chrono::seconds(
        envSize("MC_UB_OBMM_MAPPING_IDLE_SECONDS", kDefaultMappingIdleSeconds));
    const size_t threads =
        envSize("MC_UB_OBMM_COPY_THREADS", kDefaultCopyThreads);
    if (threads > 1) copy_pool_ = std::make_unique<ObmmCopyPool>(threads);
    LOG(INFO) << "ObmmContext: noncacheable mappings require write relay "
                 "to be disabled by the deployment (not checked at runtime)";
    LOG(INFO) << "ObmmContext: " << peer_map_->size()
              << " mirror entries, copy threads "
              << std::max<size_t>(threads, 1) << ", mirrors idle for "
              << mapping_idle_.count() << " s are released";
    return 0;
}

int ObmmContext::deconstruct() {
    copy_pool_.reset();
    {
        std::unique_lock<std::shared_mutex> lock(resolve_mutex_);
        resolved_.clear();
        resolve_failed_.clear();
    }
    std::lock_guard<std::mutex> lock(mapping_mutex_);
    mappings_.clear();
    own_.reset();
    // Released last: the device is this process's until its mapping is gone.
    device_lock_.reset();
    return 0;
}

std::string ObmmContext::getEid() { return kTokenPrefix + device_name_; }

bool ObmmContext::isObmmSegment(const UbTransport::SegmentDesc& desc) {
    if (desc.protocol != "ub") return false;
    const size_t prefix_len = sizeof(kTokenPrefix) - 1;
    for (const auto& device : desc.devices) {
        if (device.eid.compare(0, prefix_len, kTokenPrefix) == 0) return true;
    }
    return false;
}

bool ObmmContext::isObmmHandshake(const TransferMetadata::HandShakeDesc& desc) {
    auto payload = parsePayload(desc.payload);
    return payload && (*payload)[kBackendKey].isString() &&
           (*payload)[kBackendKey].asString() == kBackendName;
}

std::string ObmmContext::toString() {
    return "ObmmContext(" + device_name_ + ")";
}

std::shared_ptr<UbEndPoint> ObmmContext::makeEndpoint() {
    return std::make_shared<ObmmEndPoint>();
}

int ObmmContext::registerMemoryRegion(uint64_t va, size_t length) {
    if (length == 0) return ERR_INVALID_ARGUMENT;
    // Reads /proc, so outside the lock.
    const auto device_offset = deviceOffsetOf(va, length);
    // The header page is never part of a buffer a peer can reach; reject
    // the registration here rather than the whole segment at every reader.
    if (device_offset && *device_offset < obmm::kDeviceHeaderSize) {
        LOG(ERROR) << "ObmmContext: buffer " << reinterpret_cast<void*>(va)
                   << "+" << length << " overlaps the header of "
                   << device_name_ << " (device offset " << *device_offset
                   << "); a buffer in the device must start at offset "
                   << obmm::kDeviceHeaderSize << " or later";
        return ERR_INVALID_ARGUMENT;
    }
    std::unique_lock<std::shared_mutex> lock(region_mutex_);
    const uint32_t index = static_cast<uint32_t>(region_tags_.size());
    region_tags_.push_back(va);
    regions_.push_back({va, length, index, device_offset});
    return 0;
}

// /proc/self/maps lists mappings in address order. The range may span several
// adjacent entries (mprotect() splits a mapping), which must continue the
// same device at contiguous offsets.
std::optional<uint64_t> ObmmContext::deviceOffsetOf(uint64_t va,
                                                    size_t length) const {
    if (!own_ || length == 0) return std::nullopt;
    std::ifstream maps("/proc/self/maps");
    if (!maps) {
        PLOG(WARNING) << "ObmmContext: cannot read /proc/self/maps";
        return std::nullopt;
    }
    // Overlay filesystems may report another device and inode in maps than
    // stat() does, so the canonical path also identifies the device.
    char resolved[PATH_MAX];
    const std::string own_path =
        realpath(own_->path.c_str(), resolved) ? resolved : own_->path;
    const uint64_t end = va + length;
    std::optional<uint64_t> device_offset;
    uint64_t next_start = 0, next_offset = 0;
    std::string line;
    while (std::getline(maps, line)) {
        unsigned long long start, stop, offset, inode;
        unsigned int major, minor;
        int path_pos = 0;
        if (sscanf(line.c_str(), "%llx-%llx %*s %llx %x:%x %llu %n", &start,
                   &stop, &offset, &major, &minor, &inode, &path_pos) != 6) {
            continue;
        }
        const bool own_device =
            inode != 0 &&
            ((inode == own_->identity.ino &&
              static_cast<uint64_t>(makedev(major, minor)) ==
                  own_->identity.dev) ||
             (path_pos > 0 &&
              line.compare(path_pos, std::string::npos, own_path) == 0));
        if (!device_offset) {
            if (va < start || va >= stop) continue;
            if (!own_device) return std::nullopt;
            device_offset = offset + (va - start);
        } else if (start != next_start || !own_device ||
                   offset != next_offset) {
            return std::nullopt;
        }
        if (end <= stop) {
            if (*device_offset > exported_size_ ||
                length > exported_size_ - *device_offset) {
                return std::nullopt;
            }
            return device_offset;
        }
        next_start = stop;
        next_offset = offset + (stop - start);
    }
    return std::nullopt;
}

int ObmmContext::unregisterMemoryRegion(uint64_t va) {
    std::unique_lock<std::shared_mutex> lock(region_mutex_);
    for (auto it = regions_.begin(); it != regions_.end();) {
        if (it->va <= va && va < it->va + it->length) {
            region_tags_[it->index] = 0;
            it = regions_.erase(it);
        } else {
            ++it;
        }
    }
    return 0;
}

// A buffer inside the exported device is reachable by peers and publishes
// its device offset. Any other buffer (DRAM client buffers) is reachable
// only by this process: a CPU copy can use any local address, so it still
// gets an l_seg slot but publishes an empty token.
int ObmmContext::buildLocalBufferDesc(uint64_t addr,
                                      UbTransport::BufferDesc& buffer_desc) {
    std::shared_lock<std::shared_mutex> lock(region_mutex_);
    for (const auto& region : regions_) {
        if (!bufferCoversPoint(region.va, region.length, addr)) continue;
        std::string token =
            region.device_offset
                ? ObmmSegmentToken{device_name_, *region.device_offset,
                                   device_lock_->boot_id}
                      .encode()
                : "local";
        buffer_desc.tseg.push_back(std::move(token));
        buffer_desc.l_seg_index.push_back(region.index);
        return 0;
    }
    LOG(ERROR) << "ObmmContext: address " << addr << " is not registered";
    return ERR_CONTEXT;
}

void* ObmmContext::localSegWithIndex(unsigned value) {
    std::shared_lock<std::shared_mutex> lock(region_mutex_);
    if (value >= region_tags_.size() || region_tags_[value] == 0) {
        return nullptr;
    }
    return reinterpret_cast<void*>(region_tags_[value]);
}

int ObmmContext::onHandshake(const TransferMetadata::HandShakeDesc& peer_desc,
                             TransferMetadata::HandShakeDesc& local_desc) {
    local_desc.local_nic_path = nicPath();
    local_desc.peer_nic_path = peer_desc.local_nic_path;
    const std::string device = getNicNameFromNicPath(peer_desc.peer_nic_path);
    if (device != device_name_) {
        local_desc.reply_msg =
            "OBMM device " + device + " is not exported by " +
            engine_.localServerName() + ", which exports " + device_name_;
        LOG(ERROR) << "ObmmContext: " << local_desc.reply_msg;
        return ERR_REJECT_HANDSHAKE;
    }
    Json::Value payload;
    payload[kBackendKey] = kBackendName;
    payload["device_size"] = Json::UInt64(exported_size_);
    // What the reader must find in the header of the device it mapped.
    payload["boot_id"] = Json::UInt64(device_lock_->boot_id);
    local_desc.payload = writePayload(payload);
    return 0;
}

bool ObmmContext::readHeader(const ObmmMapping& mapping,
                             obmm::DeviceHeader& header) {
    const auto* base = static_cast<const char*>(mapping.base);
    if (guardedCopy(&header, base, sizeof(header), base, base + mapping.size)) {
        return true;
    }
    LOG(ERROR) << "ObmmContext: cannot read the header of " << mapping.path
               << "; dropping the mapping";
    invalidateMapping(mapping);
    return false;
}

// The exporter's reply must name the boot ID that the descriptor's token
// carries: that is what ties the descriptor to one run of the exporter.
bool ObmmContext::verifyMirror(const std::string& server_name,
                               const std::string& device,
                               const ObmmMapping& mirror, uint64_t boot_id,
                               std::string& error, bool& unreachable) {
    unreachable = false;
    TransferMetadata::HandShakeDesc local_desc, peer_desc;
    Json::Value request;
    request[kBackendKey] = kBackendName;
    local_desc.payload = writePayload(request);
    local_desc.local_nic_path = nicPath();
    local_desc.peer_nic_path = MakeNicPath(server_name, device);
    const std::string what = "OBMM handshake with " + server_name + " for " +
                             device + " (mirror " + mirror.path + ")";
    int rc = engine_.sendHandshake(server_name, local_desc, peer_desc);
    if (rc) {
        // TransferMetadata::sendHandshake() returns ERR_METADATA for both
        // connection failures and rejections, but a rejection leaves
        // peer_desc.reply_msg non-empty; an undecodable reply returns
        // ERR_INVALID_ARGUMENT. Both of those mean the peer was reached.
        unreachable = rc != ERR_INVALID_ARGUMENT && peer_desc.reply_msg.empty();
        error = what + " failed: " + std::to_string(rc);
        return false;
    }
    if (!isObmmHandshake(peer_desc)) {
        error = what + ": peer does not run the OBMM backend";
        return false;
    }
    auto payload = parsePayload(peer_desc.payload);
    if (!(*payload)["device_size"].isUInt64()) {
        error = what + ": reply carries no device size";
        return false;
    }
    if (!(*payload)["boot_id"].isUInt64()) {
        error = what + ": reply carries no boot ID";
        return false;
    }
    const uint64_t peer_size = (*payload)["device_size"].asUInt64();
    if (peer_size != mirror.size) {
        error = what + ": peer device is " + std::to_string(peer_size) +
                " bytes, mirror is " + std::to_string(mirror.size) +
                " bytes (check MC_UB_OBMM_PEER_MAP)";
        return false;
    }
    const uint64_t exporter_boot_id = (*payload)["boot_id"].asUInt64();
    if (exporter_boot_id != boot_id) {
        error = what + ": the descriptor was published by exporter run " +
                std::to_string(boot_id) + ", but the exporter now runs " +
                std::to_string(exporter_boot_id);
        return false;
    }
    // The size of a mirror says nothing about which device it maps. The
    // header of the exported device carries the boot ID of its exporter,
    // which only the exporter and the device itself know.
    obmm::DeviceHeader header{};
    if (!readHeader(mirror, header)) {
        error = what + ": cannot read the exported device through the mirror";
        return false;
    }
    if (!obmm::validDeviceHeader(header) || header.boot_id != boot_id) {
        error = what +
                ": the mirror does not show the exported device "
                "(header boot ID " +
                std::to_string(header.boot_id) + ", exporter reports " +
                std::to_string(boot_id) + "; check MC_UB_OBMM_PEER_MAP)";
        return false;
    }
    return true;
}

// Maps every exported buffer of `desc` that this host is configured to reach.
// Descriptors come from peers, so the device path they name is never opened
// directly: a peer device is reached only through the mirror the deployment
// listed for it. That includes a device another process of this host exports,
// which the peer map names as its own mirror. The only device opened without
// a peer map entry is the one this process exports, for its own segment;
// a device is owned by one process (see obmm::acquireDeviceLock()). Other
// buffers are skipped, so a transfer into them fails instead of reaching
// other memory.
//
// Every buffer's token names the boot ID of the exporter run that published
// it. The buffer is resolved only when the exporter still reports that boot
// ID and the mirror's header shows it: a descriptor that an earlier run of
// the exporter published names an offset that may now belong to other memory.
bool ObmmContext::buildResolved(std::shared_ptr<UbTransport::SegmentDesc> desc,
                                ResolvedSegment& result, std::string& error,
                                bool& unreachable) {
    unreachable = false;
    result.source = desc;
    if (!isObmmSegment(*desc)) {
        error = "segment " + desc->name + " is not served by the OBMM backend";
        return false;
    }
    // Another process's device is checked with its exporter once per
    // descriptor, so a wrong or stale mirror fails here instead of copying
    // into other memory.
    const bool other_process = desc->name != engine_.localServerName();
    std::set<std::pair<std::string, std::string>> verified;
    for (const auto& buffer : desc->buffers) {
        if (buffer.tseg.empty()) continue;
        auto token = ObmmSegmentToken::parse(buffer.tseg.front());
        if (!token) continue;
        std::string path;
        if (auto mirror =
                peer_map_->mirrorFor(hostOf(desc->name), token->device)) {
            path = *mirror;
        } else if (!other_process && token->device == device_name_) {
            path = device_name_;
        } else {
            continue;
        }
        if (token->offset < obmm::kDeviceHeaderSize) {
            error = "buffer at " + std::to_string(buffer.addr) + " of " +
                    desc->name + " overlaps the header of device " +
                    token->device;
            return false;
        }
        auto mapping = sharedMapping(path);
        if (!mapping || mapping->failed) {
            error = "cannot map OBMM device " + path;
            return false;
        }
        if (!other_process && path == device_name_) {
            // The own device: no handshake, but the token still has to name
            // this run of the process.
            if (token->boot_id != device_lock_->boot_id) {
                error = "segment " + desc->name +
                        " was published by an earlier run of this process "
                        "(boot ID " +
                        std::to_string(token->boot_id) + ")";
                return false;
            }
        } else if (!verified.count({path, token->device})) {
            if (!verifyMirror(desc->name, token->device, *mapping,
                              token->boot_id, error, unreachable)) {
                return false;
            }
            verified.insert({path, token->device});
        }
        if (token->offset > mapping->size ||
            buffer.length > mapping->size - token->offset) {
            error = "buffer at " + std::to_string(buffer.addr) + " of " +
                    desc->name + " exceeds device " + path;
            return false;
        }
        result.buffers.push_back({std::move(mapping), token->boot_id,
                                  buffer.addr, token->offset, buffer.length});
    }
    return true;
}

// The metadata cache returns a new descriptor once a peer republishes (for
// example after re-exporting), which replaces the entry here. A failed
// resolve leaves no entry behind and is not repeated for the same descriptor
// before its cooldown (kResolveRetryCooldown, or kUnreachableRetryCooldown
// when the exporter could not be reached, both measured from the end of the
// attempt); a forced refresh (a metadata fetch) shares the per-target
// cooldown of the transport whether or not it helps. While the unreachable
// cooldown lasts, no forced metadata fetch and no handshake happen for the
// target unless a newer descriptor is already in the metadata cache.
std::shared_ptr<const ObmmContext::ResolvedSegment> ObmmContext::resolveSegment(
    SegmentID target_id, bool force, std::string& error, bool* unreachable) {
    if (unreachable) *unreachable = false;
    bool suppress_force = false;
    {
        std::shared_lock<std::shared_mutex> lock(resolve_mutex_);
        auto failed = resolve_failed_.find(target_id);
        if (failed != resolve_failed_.end() && failed->second.unreachable &&
            std::chrono::steady_clock::now() - failed->second.at <
                kUnreachableRetryCooldown) {
            const auto source = failed->second.source;
            const std::string cached_error = failed->second.error;
            lock.unlock();
            // Non-forced lookup only. A fetch can return a new descriptor
            // pointer for unchanged metadata, which would defeat a pointer
            // comparison against source; compare contents and version so
            // only a genuinely newer cached descriptor resolves during
            // cooldown.
            auto cached_desc = engine_.meta()->getSegmentDescByID(
                target_id, /*force_update=*/false);
            if (!cached_desc ||
                (source && *cached_desc == *source &&
                 cached_desc->metadata_version == source->metadata_version)) {
                error = cached_error;
                if (unreachable) *unreachable = true;
                return nullptr;
            }
            suppress_force = true;
        }
    }

    const bool refresh =
        force && !suppress_force && engine_.tryBeginTargetRefresh(target_id);
    auto desc = engine_.meta()->getSegmentDescByID(target_id, refresh);
    const auto now = std::chrono::steady_clock::now();
    const int64_t now_ns = now.time_since_epoch().count();
    {
        // Fast path: the cached buffers are immutable, so a submit that finds
        // them only needs the shared lock.
        std::shared_lock<std::shared_mutex> lock(resolve_mutex_);
        auto entry = resolved_.find(target_id);
        if (entry != resolved_.end() && entry->second->source == desc) {
            entry->second->last_used_ns.store(now_ns,
                                              std::memory_order_relaxed);
            return entry->second;
        }
    }
    std::unique_lock<std::shared_mutex> lock(resolve_mutex_);
    if (!desc) {
        // Do not keep the mappings of a segment metadata has dropped.
        resolved_.erase(target_id);
        resolve_failed_.erase(target_id);
        error = "unknown target segment " + std::to_string(target_id);
        return nullptr;
    }
    if (!refresh) {
        auto failed = resolve_failed_.find(target_id);
        // A failure is not retried for the descriptor it happened with; a
        // newer descriptor is resolved at once.
        if (failed != resolve_failed_.end() && failed->second.source == desc &&
            now - failed->second.at < (failed->second.unreachable
                                           ? kUnreachableRetryCooldown
                                           : kResolveRetryCooldown)) {
            error = failed->second.error;
            if (unreachable) *unreachable = failed->second.unreachable;
            return nullptr;
        }
    }
    lock.unlock();
    auto segment = std::make_shared<ResolvedSegment>();
    bool failed_unreachable = false;
    if (!buildResolved(desc, *segment, error, failed_unreachable)) {
        // The exporter rejected the handshake or cannot be reached: release
        // the buffers resolved earlier, and the mappings only they held.
        lock.lock();
        resolved_.erase(target_id);
        // Time the failure from the end of the attempt, not its start: a slow
        // handshake must not leave the cooldown already expired.
        resolve_failed_[target_id] = {segment->source,
                                      std::chrono::steady_clock::now(), error,
                                      failed_unreachable};
        if (unreachable) *unreachable = failed_unreachable;
        return nullptr;
    }
    lock.lock();
    // The mapping may have been dropped while the buffers were built outside
    // the lock; an entry that refers to it would fail every submit from the
    // cache. Treat it as a failed resolve.
    for (const auto& entry : segment->buffers) {
        if (entry.mapping->failed) {
            error = "the memory behind " + entry.mapping->path +
                    " of segment " + std::to_string(target_id) + " is gone";
            resolve_failed_[target_id] = {segment->source,
                                          std::chrono::steady_clock::now(),
                                          error, false};
            return nullptr;
        }
    }
    resolve_failed_.erase(target_id);
    segment->last_used_ns.store(now_ns, std::memory_order_relaxed);
    std::shared_ptr<const ResolvedSegment> cached = std::move(segment);
    resolved_[target_id] = cached;
    return cached;
}

void ObmmContext::invalidateResolved(SegmentID target_id) {
    {
        std::unique_lock<std::shared_mutex> lock(resolve_mutex_);
        resolved_.erase(target_id);
        resolve_failed_.erase(target_id);
    }
    // The descriptor in the metadata cache may be the stale one; fetch it
    // when the target's refresh cooldown allows, so that a later submit
    // resolves the target against what the exporter publishes now.
    if (engine_.tryBeginTargetRefresh(target_id)) {
        engine_.meta()->getSegmentDescByID(target_id, /*force_update=*/true);
    }
}

void ObmmContext::invalidateMapping(const ObmmMapping& mapping) {
    mapping.failed.store(true);
    {
        std::unique_lock<std::shared_mutex> lock(resolve_mutex_);
        for (auto it = resolved_.begin(); it != resolved_.end();) {
            const auto& buffers = it->second->buffers;
            if (std::any_of(buffers.begin(), buffers.end(),
                            [&](const Resolved& entry) {
                                return entry.mapping.get() == &mapping;
                            })) {
                it = resolved_.erase(it);
            } else {
                ++it;
            }
        }
    }
    std::lock_guard<std::mutex> mappings_lock(mapping_mutex_);
    for (auto it = mappings_.begin(); it != mappings_.end(); ++it) {
        if (it->second.lock().get() == &mapping) {
            mappings_.erase(it);
            break;
        }
    }
}

void ObmmContext::sweepIdleResolved() {
    if (mapping_idle_ == mapping_idle_.zero()) return;
    const int64_t idle_ns = mapping_idle_.count();
    const int64_t now_ns =
        std::chrono::steady_clock::now().time_since_epoch().count();
    int64_t last = last_sweep_ns_.load(std::memory_order_relaxed);
    if (now_ns - last < idle_ns ||
        !last_sweep_ns_.compare_exchange_strong(last, now_ns,
                                                std::memory_order_relaxed)) {
        return;
    }
    std::unique_lock<std::shared_mutex> lock(resolve_mutex_);
    for (auto it = resolved_.begin(); it != resolved_.end();) {
        if (now_ns - it->second->last_used_ns.load(std::memory_order_relaxed) >=
            idle_ns) {
            resolve_failed_.erase(it->first);
            it = resolved_.erase(it);
        } else {
            ++it;
        }
    }
}

// True when every device `target` reaches still shows, in its header, the
// exporter run its buffers were resolved for. Otherwise forgets what was
// resolved for `target_id` and returns false.
bool ObmmContext::mappingsIntact(const ResolvedSegment& target,
                                 SegmentID target_id) {
    // The header reads bracket the copies; keep the loads from moving past
    // the fences on either side, or the checks would say nothing about the
    // memory the copies touched.
    std::atomic_thread_fence(std::memory_order_seq_cst);
    std::vector<const ObmmMapping*> checked;
    for (const auto& entry : target.buffers) {
        if (std::find(checked.begin(), checked.end(), entry.mapping.get()) !=
            checked.end()) {
            continue;
        }
        checked.push_back(entry.mapping.get());
        if (entry.mapping->failed) {
            LOG(ERROR) << "ObmmContext: the memory behind "
                       << entry.mapping->path << " of segment " << target_id
                       << " is gone";
            // The entry was resolved while another thread dropped the
            // mapping; forget it like any other resolved buffer of a device
            // that is gone, so that the next submit maps the device again.
            invalidateResolved(target_id);
            return false;
        }
        obmm::DeviceHeader header{};
        if (!readHeader(*entry.mapping, header)) {
            // readHeader() dropped the mapping; forget the buffers built on
            // it, so that the next submit maps the device again.
            invalidateResolved(target_id);
            return false;
        }
        if (!obmm::validDeviceHeader(header) ||
            header.boot_id != entry.boot_id) {
            LOG(ERROR) << "ObmmContext: " << entry.mapping->path
                       << " no longer shows the device exported by segment "
                       << target_id << " (header boot ID " << header.boot_id
                       << ", resolved for " << entry.boot_id
                       << "); resolving the segment again";
            invalidateResolved(target_id);
            return false;
        }
    }
    std::atomic_thread_fence(std::memory_order_seq_cst);
    return true;
}

bool ObmmContext::isRegisteredLocked(uint64_t addr, size_t length) const {
    for (const auto& region : regions_) {
        if (bufferCoversRange(region.va, region.length, addr, length)) {
            return true;
        }
    }
    return false;
}

// Copies each slice on its own and returns the first error after all of
// them were attempted.
int ObmmContext::copySlices(Transport::Slice* const* slices, size_t count,
                            const ResolvedSegment* target) {
    int result = 0;
    for (size_t i = 0; i < count; ++i) {
        if (int rc = copyRun(slices + i, 1, target); rc && !result) {
            result = rc;
        }
    }
    return result;
}

int ObmmContext::copyRun(Transport::Slice* const* slices, size_t count,
                         const ResolvedSegment* target) {
    const Transport::Slice* first = slices[0];
    size_t length = 0;
    for (size_t i = 0; i < count; ++i) length += slices[i]->length;
    const uint64_t dest = first->ub.dest_addr;
    void* remote = nullptr;
    const ObmmMapping* mapping = nullptr;
    bool source_registered = false, dest_registered = false;
    {
        // Registration is only checked here. The lock is released before any
        // byte moves, so registering memory is not held up by copies in
        // progress; unregistering memory that a copy still uses is the
        // caller's error, as with the other transports.
        std::shared_lock<std::shared_mutex> registered(region_mutex_);
        source_registered = isRegisteredLocked(
            reinterpret_cast<uint64_t>(first->source_addr), length);
        dest_registered = target || isRegisteredLocked(dest, length);
    }
    if (count > 1 && (!source_registered || !dest_registered)) {
        // Slices are cut where a registration ends, but a run of slices may
        // still cross from one registered buffer into the next; such a run
        // is copied slice by slice, outside the registration lock.
        return copySlices(slices, count, target);
    }
    if (!source_registered) {
        LOG(ERROR) << "ObmmContext: local buffer " << first->source_addr << "+"
                   << length << " is not registered";
        return ERR_ADDRESS_NOT_REGISTERED;
    }
    if (!dest_registered) {
        LOG(ERROR) << "ObmmContext: local target " << dest << "+" << length
                   << " is not registered";
        return ERR_ADDRESS_NOT_REGISTERED;
    }
    if (!target) remote = reinterpret_cast<void*>(dest);
    if (target) {
        // The resolved buffers are immutable, and their mappings stay mapped
        // for as long as this submit holds the target.
        for (const auto& entry : target->buffers) {
            if (bufferCoversRange(entry.buffer_addr, entry.length, dest,
                                  length)) {
                mapping = entry.mapping.get();
                // An access faulted on it earlier in this batch (or another
                // one): fail without touching it again.
                if (mapping->failed) return ERR_CONTEXT;
                remote = static_cast<char*>(mapping->base) +
                         entry.device_offset + (dest - entry.buffer_addr);
                break;
            }
        }
        if (!remote) {
            if (count > 1) return copySlices(slices, count, target);
            LOG(ERROR) << "ObmmContext: address " << dest << "+" << length
                       << " is not in an OBMM buffer of segment "
                       << first->target_id
                       << " reachable from this host (check "
                          "MC_UB_OBMM_PEER_MAP)";
            return ERR_ADDRESS_NOT_REGISTERED;
        }
    }

    void* dst = first->opcode == Transport::TransferRequest::WRITE
                    ? remote
                    : first->source_addr;
    const void* src = first->opcode == Transport::TransferRequest::WRITE
                          ? first->source_addr
                          : remote;
    // A copy that touches a device mapping runs under the SIGBUS guard: the
    // exporter may have reclaimed the memory behind it.
    bool copied;
    if (mapping && copy_pool_ && length >= parallel_threshold_) {
        const auto* base = static_cast<const char*>(mapping->base);
        copied = copy_pool_->copy(dst, src, length, base, mapping->size);
    } else if (mapping) {
        const auto* base = static_cast<const char*>(mapping->base);
        copied = guardedCopy(dst, src, length, base, base + mapping->size);
    } else {
        memcpy(dst, src, length);
        copied = true;
    }
    if (!copied) {
        LOG(ERROR) << "ObmmContext: copy of " << length << " bytes to segment "
                   << first->target_id << " faulted on device " << mapping->path
                   << "; the memory behind the mapping is gone";
        invalidateMapping(*mapping);
        return ERR_CONTEXT;
    }
    // Order local accesses on the submitting thread. WRITEs into the device
    // mapping already issued `dsb st` on each copying thread (guardedCopy),
    // which waits for its stores; cross-node visibility still relies on NC
    // mappings and UB non-relay semantics.
    std::atomic_thread_fence(std::memory_order_seq_cst);
    return 0;
}

// Slices are handled per target, in the order of the target's first
// appearance. Slices that continue one another in the source and the target
// (the pieces of one request, cut at slice_size) are copied as one buffer, so
// a request of at least MC_UB_OBMM_PARALLEL_THRESHOLD is split across the
// copy threads. The mirrors of a target are checked once before and once
// after its copies: an exporter that restarted meanwhile changes the header
// of its device, and the copies of that target fail instead of reporting
// data that was read from, or written to, memory the descriptor no longer
// describes.
int ObmmContext::submitPostSend(
    const std::vector<Transport::Slice*>& slice_list) {
    sweepIdleResolved();
    std::unordered_map<SegmentID, std::shared_ptr<const ResolvedSegment>>
        targets;
    std::unordered_map<SegmentID, std::string> errors;
    auto target_of = [&](Transport::Slice* slice, bool force,
                         bool* unreachable = nullptr) {
        std::string error;
        auto segment =
            resolveSegment(slice->target_id, force, error, unreachable);
        if (!segment) errors[slice->target_id] = error;
        targets[slice->target_id] = segment;
    };
    auto covers = [](const ResolvedSegment& segment, uint64_t addr,
                     size_t length) {
        for (const auto& entry : segment.buffers) {
            if (bufferCoversRange(entry.buffer_addr, entry.length, addr,
                                  length)) {
                return true;
            }
        }
        return false;
    };
    // Both slices belong to one task and one target, and the second starts
    // where the first ends on both sides.
    auto continues = [](const Transport::Slice* previous,
                        const Transport::Slice* next) {
        return previous->task.load() == next->task.load() &&
               previous->opcode == next->opcode &&
               static_cast<const char*>(next->source_addr) ==
                   static_cast<const char*>(previous->source_addr) +
                       previous->length &&
               next->ub.dest_addr == previous->ub.dest_addr + previous->length;
    };

    std::vector<SegmentID> order;
    std::unordered_map<SegmentID, std::vector<Transport::Slice*>> slices_of;
    for (auto* slice : slice_list) {
        if (slice->target_id != LOCAL_SEGMENT_ID &&
            !targets.count(slice->target_id)) {
            bool unreachable = false;
            target_of(slice, /*force=*/false, &unreachable);
            const auto& segment = targets[slice->target_id];
            if ((!segment && !unreachable) ||
                (segment &&
                 !covers(*segment, slice->ub.dest_addr, slice->length))) {
                // A target that could not be resolved (its exporter
                // restarted or rejected the handshake) or whose buffers do
                // not cover the address is fetched from metadata again
                // before its slices fail: resolveSegment() allows that once
                // per cooldown, so a stale descriptor heals by itself. An
                // unreachable failure gets no immediate forced retry: its
                // 1 s cooldown forbids forced fetches and handshakes.
                target_of(slice, /*force=*/true);
            }
        }
        auto& slices = slices_of[slice->target_id];
        if (slices.empty()) order.push_back(slice->target_id);
        slices.push_back(slice);
    }

    for (SegmentID target_id : order) {
        auto& slices = slices_of[target_id];
        const ResolvedSegment* target =
            target_id == LOCAL_SEGMENT_ID ? nullptr : targets[target_id].get();
        auto fail_all = [&](const std::string& reason) {
            if (!reason.empty()) LOG(ERROR) << "ObmmContext: " << reason;
            for (auto* slice : slices) slice->markFailed();
        };
        if (target_id != LOCAL_SEGMENT_ID && !target) {
            fail_all(errors[target_id]);
            continue;
        }
        if (target && !mappingsIntact(*target, target_id)) {
            fail_all(std::string());
            continue;
        }
        std::vector<int> results(slices.size(), 0);
        for (size_t i = 0; i < slices.size();) {
            size_t end = i + 1;
            while (end < slices.size() &&
                   continues(slices[end - 1], slices[end])) {
                ++end;
            }
            results[i] = copyRun(slices.data() + i, end - i, target);
            for (size_t k = i + 1; k < end; ++k) results[k] = results[i];
            i = end;
        }
        // Nothing is reported before this check, so a target whose exporter
        // changed under the batch fails as a whole.
        if (target && !mappingsIntact(*target, target_id)) {
            fail_all(std::string());
            continue;
        }
        for (size_t i = 0; i < slices.size(); ++i) {
            if (results[i] == 0) {
                slices[i]->markSuccess();
            } else {
                slices[i]->markFailed();
            }
        }
    }
    return 0;
}

}  // namespace mooncake
