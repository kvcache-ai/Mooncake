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

#include <fcntl.h>
#include <glog/logging.h>
#include <json/json.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <climits>
#include <cstring>
#include <fstream>
#include <limits>
#include <set>
#include <sstream>

#include "buffer_range_index.h"
#include "common.h"
#include "config.h"
#include "transport/kunpeng_transport/obmm/obmm_device.h"

namespace mooncake {

namespace {

constexpr char kTokenPrefix[] = "obmm:";
constexpr size_t kDefaultParallelThreshold = 1 << 20;
constexpr size_t kDefaultCopyThreads = 4;

constexpr char kBackendKey[] = "ub_backend";
constexpr char kBackendName[] = "obmm";

using obmm::envSize;
using obmm::parseUnsigned;
using obmm::probeDeviceSize;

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

std::optional<ObmmMapping::Identity> identityOf(const struct stat& st) {
    return ObmmMapping::Identity{static_cast<uint64_t>(st.st_dev),
                                 static_cast<uint64_t>(st.st_ino),
                                 static_cast<uint64_t>(st.st_rdev)};
}

std::optional<ObmmMapping::Identity> identityOfPath(const std::string& path) {
    struct stat st{};
    if (stat(path.c_str(), &st)) return std::nullopt;
    return identityOf(st);
}

}  // namespace

ObmmMapping::~ObmmMapping() {
    if (munmap(base, size)) {
        PLOG(WARNING) << "ObmmContext: munmap failed for " << path;
    }
}

std::string ObmmSegmentToken::encode() const {
    return std::string(kTokenPrefix) + device + ":" + std::to_string(offset);
}

std::optional<ObmmSegmentToken> ObmmSegmentToken::parse(
    const std::string& token) {
    const size_t prefix_len = sizeof(kTokenPrefix) - 1;
    if (token.compare(0, prefix_len, kTokenPrefix) != 0) return std::nullopt;
    const size_t colon = token.rfind(':');
    if (colon == std::string::npos || colon <= prefix_len) return std::nullopt;
    auto offset = parseUnsigned(token.substr(colon + 1), 10);
    if (!offset) return std::nullopt;
    return ObmmSegmentToken{token.substr(prefix_len, colon - prefix_len),
                            *offset};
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

void ObmmCopyPool::copyPart(const Job& job, size_t part) {
    const size_t chunk = (job.len + job.parts - 1) / job.parts;
    const size_t begin = part * chunk;
    if (begin >= job.len) return;
    memcpy(job.dst + begin, job.src + begin, std::min(chunk, job.len - begin));
}

void ObmmCopyPool::copy(void* dst, const void* src, size_t len) {
    if (workers_.empty()) {
        memcpy(dst, src, len);
        return;
    }
    // One job at a time keeps the pool's threads from being oversubscribed
    // by concurrent submitters; the others wait instead of spinning.
    std::lock_guard<std::mutex> submit(submit_mutex_);
    Job job{static_cast<char*>(dst), static_cast<const char*>(src), len,
            threads()};
    {
        std::lock_guard<std::mutex> lock(mutex_);
        job.pending = job.parts - 1;
        job_ = &job;
    }
    work_cv_.notify_all();
    copyPart(job, 0);
    std::unique_lock<std::mutex> lock(mutex_);
    done_cv_.wait(lock, [&] { return job.pending == 0; });
    job_ = nullptr;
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
        copyPart(*job, part);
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
    return std::make_shared<ObmmMapping>(path, *identityOf(st), base, size);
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
    own_ = mapDevice(device_name_, envSize("MC_UB_OBMM_DEV_SIZE", 0));
    if (!own_) return ERR_DEVICE_NOT_FOUND;
    exported_size_ = own_->size;
    if (int fd = open(device_name_.c_str(), O_RDONLY | O_CLOEXEC); fd >= 0) {
        if (uint64_t full = probeDeviceSize(device_name_, fd, 0)) {
            exported_size_ = full;
        }
        close(fd);
    }
    local_host_ = hostOf(engine_.localServerName());
    peer_map_ = ObmmPeerMap::fromEnv(local_host_);
    if (!peer_map_) return ERR_INVALID_ARGUMENT;
    parallel_threshold_ =
        envSize("MC_UB_OBMM_PARALLEL_THRESHOLD", kDefaultParallelThreshold);
    const size_t threads =
        envSize("MC_UB_OBMM_COPY_THREADS", kDefaultCopyThreads);
    if (threads > 1) copy_pool_ = std::make_unique<ObmmCopyPool>(threads);
    LOG(INFO) << "ObmmContext: " << peer_map_->size()
              << " mirror entries, copy threads "
              << std::max<size_t>(threads, 1);
    return 0;
}

int ObmmContext::deconstruct() {
    copy_pool_.reset();
    {
        std::unique_lock<std::shared_mutex> lock(resolve_mutex_);
        resolved_.clear();
    }
    std::lock_guard<std::mutex> lock(mapping_mutex_);
    mappings_.clear();
    own_.reset();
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
                ? ObmmSegmentToken{device_name_, *region.device_offset}.encode()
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
    local_desc.payload = writePayload(payload);
    return 0;
}

bool ObmmContext::verifyMirror(const std::string& server_name,
                               const std::string& device,
                               const ObmmMapping& mirror, std::string& error) {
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
    const uint64_t peer_size = (*payload)["device_size"].asUInt64();
    if (peer_size != mirror.size) {
        error = what + ": peer device is " + std::to_string(peer_size) +
                " bytes, mirror is " + std::to_string(mirror.size) +
                " bytes (check MC_UB_OBMM_PEER_MAP)";
        return false;
    }
    return true;
}

// Maps every exported buffer of `desc` that this host is configured to reach.
// Descriptors come from peers, so the device path they name is never opened
// directly: a peer device is reached only through the mirror the deployment
// listed for it, and a same-host device only if it is this transport's own
// device or one the deployment listed for this host. Other buffers are
// skipped, so a transfer into them fails instead of reaching other memory.
std::optional<ObmmContext::ResolvedSegment> ObmmContext::buildResolved(
    std::shared_ptr<UbTransport::SegmentDesc> desc, std::string& error) {
    if (!isObmmSegment(*desc)) {
        error = "segment " + desc->name + " is not served by the OBMM backend";
        return std::nullopt;
    }
    const std::string host = hostOf(desc->name);
    const bool remote = host != local_host_;
    // Another process's device is checked with its exporter once per
    // descriptor, so a wrong or stale mirror fails here instead of copying
    // into other memory.
    const bool other_process = desc->name != engine_.localServerName();
    std::set<std::string> verified;
    ResolvedSegment result;
    for (const auto& buffer : desc->buffers) {
        if (buffer.tseg.empty()) continue;
        auto token = ObmmSegmentToken::parse(buffer.tseg.front());
        if (!token) continue;
        std::string path;
        if (auto mirror = peer_map_->mirrorFor(host, token->device)) {
            path = *mirror;
        } else if (!remote && token->device == device_name_) {
            path = device_name_;
        } else {
            continue;
        }
        auto mapping = sharedMapping(path);
        if (!mapping) {
            error = "cannot map OBMM device " + path;
            return std::nullopt;
        }
        if (other_process && !verified.count(token->device)) {
            if (!verifyMirror(desc->name, token->device, *mapping, error)) {
                return std::nullopt;
            }
            verified.insert(token->device);
        }
        if (token->offset > mapping->size ||
            buffer.length > mapping->size - token->offset) {
            error = "buffer at " + std::to_string(buffer.addr) + " of " +
                    desc->name + " exceeds device " + path;
            return std::nullopt;
        }
        result.buffers.push_back(
            {std::move(mapping), buffer.addr, token->offset, buffer.length});
    }
    result.source = std::move(desc);
    return result;
}

// The metadata cache returns a new descriptor once a peer republishes (for
// example after re-exporting), which replaces the entry here.
std::shared_ptr<const ObmmContext::ResolvedSegment> ObmmContext::resolveSegment(
    SegmentID target_id, bool force, std::string& error) {
    auto desc = engine_.meta()->getSegmentDescByID(target_id, force);
    if (!desc) {
        // Do not keep the mappings of a segment metadata has dropped.
        std::unique_lock<std::shared_mutex> lock(resolve_mutex_);
        resolved_.erase(target_id);
        error = "unknown target segment " + std::to_string(target_id);
        return nullptr;
    }
    {
        std::shared_lock<std::shared_mutex> lock(resolve_mutex_);
        auto it = resolved_.find(target_id);
        if (it != resolved_.end() && it->second->source == desc) {
            return it->second;
        }
    }
    auto built = buildResolved(std::move(desc), error);
    if (!built) return nullptr;
    auto segment = std::make_shared<const ResolvedSegment>(std::move(*built));
    std::unique_lock<std::shared_mutex> lock(resolve_mutex_);
    resolved_[target_id] = segment;
    return segment;
}

bool ObmmContext::isRegisteredLocked(uint64_t addr, size_t length) const {
    for (const auto& region : regions_) {
        if (bufferCoversRange(region.va, region.length, addr, length)) {
            return true;
        }
    }
    return false;
}

int ObmmContext::copySliceLocked(Transport::Slice* slice,
                                 const ResolvedSegment* target) {
    const uint64_t dest = slice->ub.dest_addr;
    const size_t length = slice->length;
    void* remote = nullptr;
    if (!isRegisteredLocked(reinterpret_cast<uint64_t>(slice->source_addr),
                            length)) {
        LOG(ERROR) << "ObmmContext: local buffer "
                   << static_cast<void*>(slice->source_addr) << "+" << length
                   << " is not registered";
        return ERR_ADDRESS_NOT_REGISTERED;
    }

    if (!target) {
        if (!isRegisteredLocked(dest, length)) {
            LOG(ERROR) << "ObmmContext: local target " << dest << "+" << length
                       << " is not registered";
            return ERR_ADDRESS_NOT_REGISTERED;
        }
        remote = reinterpret_cast<void*>(dest);
    } else {
        for (const auto& entry : target->buffers) {
            if (bufferCoversRange(entry.buffer_addr, entry.length, dest,
                                  length)) {
                remote = static_cast<char*>(entry.mapping->base) +
                         entry.device_offset + (dest - entry.buffer_addr);
                break;
            }
        }
        if (!remote) {
            LOG(ERROR) << "ObmmContext: address " << dest << "+" << length
                       << " is not in an OBMM buffer of segment "
                       << slice->target_id
                       << " reachable from this host (check "
                          "MC_UB_OBMM_PEER_MAP)";
            return ERR_ADDRESS_NOT_REGISTERED;
        }
    }

    void* dst = slice->opcode == Transport::TransferRequest::WRITE
                    ? remote
                    : slice->source_addr;
    const void* src = slice->opcode == Transport::TransferRequest::WRITE
                          ? slice->source_addr
                          : remote;
    if (copy_pool_ && length >= parallel_threshold_) {
        copy_pool_->copy(dst, src, length);
    } else {
        memcpy(dst, src, length);
    }
    // Writes through a mirror are visible to the exporter only once they
    // leave this core; publish them before the slice reports success.
    std::atomic_thread_fence(std::memory_order_seq_cst);
    return 0;
}

// Each target is resolved once for the whole call, so every slice of a
// request copies against the same descriptor and mappings even if the peer
// republishes meanwhile. A target that no slice can reach is refreshed once
// from metadata before its slices fail.
int ObmmContext::submitPostSend(
    const std::vector<Transport::Slice*>& slice_list) {
    std::unordered_map<SegmentID, std::shared_ptr<const ResolvedSegment>>
        targets;
    std::unordered_map<SegmentID, std::string> errors;
    auto target_of = [&](Transport::Slice* slice, bool force) {
        std::string error;
        auto segment = resolveSegment(slice->target_id, force, error);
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
    for (auto* slice : slice_list) {
        if (slice->target_id == LOCAL_SEGMENT_ID ||
            targets.count(slice->target_id)) {
            continue;
        }
        target_of(slice, /*force=*/false);
        const auto& segment = targets[slice->target_id];
        if (segment && !covers(*segment, slice->ub.dest_addr, slice->length)) {
            target_of(slice, /*force=*/true);
        }
    }

    // Both local ranges must stay registered until the copies finish;
    // unregistering takes this lock exclusively.
    std::shared_lock<std::shared_mutex> registered(region_mutex_);
    for (auto* slice : slice_list) {
        const ResolvedSegment* target = nullptr;
        if (slice->target_id != LOCAL_SEGMENT_ID) {
            target = targets[slice->target_id].get();
            if (!target) {
                LOG(ERROR) << "ObmmContext: " << errors[slice->target_id];
                slice->markFailed();
                continue;
            }
        }
        if (copySliceLocked(slice, target) == 0) {
            slice->markSuccess();
        } else {
            slice->markFailed();
        }
    }
    return 0;
}

}  // namespace mooncake
