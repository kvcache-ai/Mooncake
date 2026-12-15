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

#include "tent/transport/barex/barex_transport.h"

#include <arpa/inet.h>
#include <glog/logging.h>
#include <ifaddrs.h>
#include <net/if.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <future>
#include <limits>
#include <random>
#include <sstream>
#include <thread>

#include "tent/common/config.h"
#include "tent/runtime/slab.h"
#include "tent/runtime/topology.h"
#include "tent/thirdparty/nlohmann/json.h"

#ifdef USE_CUDA
#include <cuda.h>
#include "tent/platform/cuda_utils.h"
#endif

#ifndef CMAKE_INCLUDE
#define CMAKE_INCLUDE 1
#endif
#include <accl/barex/barex.h>
#include <accl/barex/xchannel.h>
#include <accl/barex/xconfig_util.h>
#include <accl/barex/xconnector.h>
#include <accl/barex/xcontext.h>
#include <accl/barex/xdevice_manager.h>
#include <accl/barex/xlistener.h>
#include <accl/barex/xsimple_mempool.h>
#include <accl/barex/xthreadpool.h>

namespace mooncake {
namespace tent {

namespace {

using accl::barex::BAREX_ERR_MR;
using accl::barex::BAREX_SUCCESS;
using accl::barex::BarexResult;
using accl::barex::BarexResultStrings;
using accl::barex::ContextConfig;
using accl::barex::CPU;
using accl::barex::device_type;
using accl::barex::GPU;
using accl::barex::memp_t;
using accl::barex::rw_memp_t;
using accl::barex::TCP_V4;
using accl::barex::TIMER_5S;
using accl::barex::x_msg_header;
using accl::barex::XChannel;
using accl::barex::XChannelCallback;
using accl::barex::XConfigUtil;
using accl::barex::XConnector;
using accl::barex::XContext;
using accl::barex::XDevice;
using accl::barex::XDeviceManager;
using accl::barex::XListener;
using accl::barex::XSimpleMempool;
using accl::barex::XThreadpool;

constexpr int kBarexAttrKey = static_cast<int>(TransportType::BAREX);

class EmptyBarexCallback : public XChannelCallback {
   public:
    void OnRecvCall(XChannel* /*channel*/, char* /*buf*/, size_t /*len*/,
                    x_msg_header /*header*/) override {}
};

std::string barexResultName(BarexResult res) {
    auto it = BarexResultStrings.find(res);
    if (it != BarexResultStrings.end()) {
        return std::string(it->second) + " (" + std::to_string(int(res)) + ")";
    }
    return "BAREX_RESULT(" + std::to_string(int(res)) + ")";
}

bool hasTransport(const BufferDesc& desc, TransportType type) {
    return std::find(desc.transports.begin(), desc.transports.end(), type) !=
           desc.transports.end();
}

int pickAvailableTcpPort() {
    int min_port = 17000;
    int max_port = 35000;
    if (const char* env = std::getenv("ACCL_MIN_PORT")) {
        int v = std::atoi(env);
        if (v > 1024 && v < 65536) min_port = v;
    }
    if (const char* env = std::getenv("ACCL_MAX_PORT")) {
        int v = std::atoi(env);
        if (v > min_port && v < 65536) max_port = v;
    }
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<int> dist(min_port, max_port);
    for (int attempt = 0; attempt < 256; ++attempt) {
        int candidate = dist(gen);
        int fd = ::socket(AF_INET, SOCK_STREAM, 0);
        if (fd < 0) continue;
        int opt = 1;
        ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_ANY);
        addr.sin_port = htons(static_cast<uint16_t>(candidate));
        if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0) {
            ::close(fd);
            return candidate;
        }
        ::close(fd);
    }
    return 0;
}

std::string detectPrimaryIpv4() {
    struct ifaddrs* ifaddr = nullptr;
    if (getifaddrs(&ifaddr) != 0) return "";
    std::string chosen;
    for (auto* ifa = ifaddr; ifa != nullptr; ifa = ifa->ifa_next) {
        if (!ifa->ifa_addr || ifa->ifa_addr->sa_family != AF_INET) continue;
        if ((ifa->ifa_flags & IFF_UP) == 0 || (ifa->ifa_flags & IFF_LOOPBACK))
            continue;
        char buf[INET_ADDRSTRLEN] = {};
        auto* sin = reinterpret_cast<sockaddr_in*>(ifa->ifa_addr);
        if (inet_ntop(AF_INET, &sin->sin_addr, buf, sizeof(buf))) {
            chosen = buf;
            if (std::string(ifa->ifa_name) == "eth0") break;
        }
    }
    freeifaddrs(ifaddr);
    return chosen;
}

template <typename MapT>
bool mapHasOverlap(const MapT& m, uint64_t addr, uint64_t length) {
    auto it = m.upper_bound(
        BarexBufferKey{addr, std::numeric_limits<uint64_t>::max()});
    if (it != m.begin()) {
        auto prev = std::prev(it);
        if (prev->first.first + prev->first.second > addr) return true;
    }
    if (it != m.end() && addr + length > it->first.first) return true;
    return false;
}

}  // namespace

std::string encodeBarexPeerAttr(const BarexPeerAttr& attr) {
    nlohmann::json j;
    j["ip"] = attr.ip;
    j["port"] = attr.port;
    nlohmann::json nics = nlohmann::json::array();
    for (const auto& nic : attr.nics) {
        nics.push_back({{"id", nic.id}, {"name", nic.name}});
    }
    j["nics"] = std::move(nics);
    return j.dump();
}

Status decodeBarexPeerAttr(const std::string& raw, BarexPeerAttr& attr) {
    try {
        auto j = nlohmann::json::parse(raw);
        attr.ip = j.at("ip").get<std::string>();
        attr.port = j.at("port").get<int>();
        attr.nics.clear();
        if (j.contains("nics") && j["nics"].is_array()) {
            for (const auto& n : j["nics"]) {
                BarexPeerNicInfo info;
                info.id = n.at("id").get<int>();
                info.name = n.at("name").get<std::string>();
                attr.nics.push_back(std::move(info));
            }
        }
        if (attr.ip.empty() || attr.port <= 0) {
            return Status::MalformedJson(
                "BarexPeerAttr missing valid ip or port" LOC_MARK);
        }
        return Status::OK();
    } catch (const std::exception& e) {
        return Status::MalformedJson(
            std::string("Failed to decode BarexPeerAttr: ") + e.what() +
            LOC_MARK);
    }
}

std::string encodeBarexBufferAttr(const BarexBufferAttr& attr) {
    nlohmann::json j;
    j["is_gpu"] = attr.is_gpu;
    j["device_id"] = attr.device_id;
    nlohmann::json chunks = nlohmann::json::array();
    for (const auto& c : attr.chunks) {
        nlohmann::json nic_rkeys = nlohmann::json::object();
        for (const auto& kv : c.nic_rkeys) {
            nic_rkeys[std::to_string(kv.first)] = kv.second;
        }
        chunks.push_back({{"addr", c.addr},
                          {"length", c.length},
                          {"nic_rkeys", std::move(nic_rkeys)}});
    }
    j["chunks"] = std::move(chunks);
    return j.dump();
}

Status decodeBarexBufferAttr(const std::string& raw, uint64_t base_addr,
                             uint64_t total_length, BarexBufferAttr& attr) {
    try {
        auto j = nlohmann::json::parse(raw);
        attr.is_gpu = j.value("is_gpu", false);
        attr.device_id = j.value("device_id", 0);
        attr.chunks.clear();
        uint64_t expected_addr = base_addr;
        uint64_t covered = 0;
        for (const auto& c : j.at("chunks")) {
            BarexMrChunk chunk;
            chunk.addr = c.at("addr").get<uint64_t>();
            chunk.length = c.at("length").get<uint64_t>();
            if (c.contains("nic_rkeys") && c["nic_rkeys"].is_object()) {
                for (auto it = c["nic_rkeys"].begin();
                     it != c["nic_rkeys"].end(); ++it) {
                    int nic_id = std::stoi(it.key());
                    chunk.nic_rkeys[nic_id] = it.value().get<uint32_t>();
                }
            } else if (c.contains("rkey")) {
                int nic_id = c.value("nic_id", 0);
                chunk.nic_rkeys[nic_id] = c.at("rkey").get<uint32_t>();
            }
            if (chunk.length == 0 || chunk.addr != expected_addr ||
                chunk.nic_rkeys.empty()) {
                return Status::MalformedJson(
                    "BarexBufferAttr chunks are non-contiguous, empty, or "
                    "missing per-NIC rkeys" LOC_MARK);
            }
            expected_addr += chunk.length;
            covered += chunk.length;
            attr.chunks.push_back(std::move(chunk));
        }
        if (attr.chunks.empty() || covered != total_length) {
            return Status::MalformedJson(
                "BarexBufferAttr chunk coverage does not match buffer "
                "length" LOC_MARK);
        }
        return Status::OK();
    } catch (const std::exception& e) {
        return Status::MalformedJson(
            std::string("Failed to decode BarexBufferAttr: ") + e.what() +
            LOC_MARK);
    }
}

Status planBarexTransferSpans(const std::vector<BarexMrChunk>& local_chunks,
                              const std::vector<BarexMrChunk>& remote_chunks,
                              uint64_t local_addr, uint64_t remote_addr,
                              uint64_t length, uint64_t max_slice_bytes,
                              int local_nic_id, int remote_nic_id,
                              std::vector<BarexPlannedSpan>& out_spans) {
    out_spans.clear();
    if (length == 0) {
        return Status::InvalidArgument(
            "Barex transfer length must be > 0" LOC_MARK);
    }
    if (local_chunks.empty() || remote_chunks.empty()) {
        return Status::AddressNotRegistered(
            "Barex local or remote MR chunk list is empty" LOC_MARK);
    }
    if (local_addr + length < local_addr ||
        remote_addr + length < remote_addr) {
        return Status::InvalidArgument(
            "Barex transfer address + length overflow" LOC_MARK);
    }

    auto find_chunk = [](const std::vector<BarexMrChunk>& chunks,
                         uint64_t addr) -> size_t {
        for (size_t i = 0; i < chunks.size(); ++i) {
            if (addr >= chunks[i].addr &&
                addr < chunks[i].addr + chunks[i].length) {
                return i;
            }
        }
        return chunks.size();
    };

    size_t li = find_chunk(local_chunks, local_addr);
    size_t ri = find_chunk(remote_chunks, remote_addr);
    if (li >= local_chunks.size()) {
        return Status::AddressNotRegistered(
            "Barex local address is outside registered MR chunks" LOC_MARK);
    }
    if (ri >= remote_chunks.size()) {
        return Status::AddressNotRegistered(
            "Barex remote address is outside registered MR chunks" LOC_MARK);
    }

    const uint64_t slice_cap =
        max_slice_bytes > 0 ? max_slice_bytes : kBarexDefaultMaxSliceBytes;
    uint64_t remaining = length;
    uint64_t cur_local = local_addr;
    uint64_t cur_remote = remote_addr;

    while (remaining > 0) {
        if (li >= local_chunks.size() || ri >= remote_chunks.size()) {
            out_spans.clear();
            return Status::AddressNotRegistered(
                "Barex transfer extends beyond registered MR chunks" LOC_MARK);
        }
        const auto& lc = local_chunks[li];
        const auto& rc = remote_chunks[ri];
        if (cur_local < lc.addr || cur_local >= lc.addr + lc.length ||
            cur_remote < rc.addr || cur_remote >= rc.addr + rc.length) {
            out_spans.clear();
            return Status::InvalidArgument(
                "Barex MR chunk list has a gap" LOC_MARK);
        }

        uint32_t lkey = 0;
        if (!lc.lookupLkey(local_nic_id, lkey)) {
            out_spans.clear();
            return Status::RdmaError(
                "Barex local MR chunk has no lkey registered for channel "
                "local_nic_id=" +
                std::to_string(local_nic_id) + LOC_MARK);
        }
        uint32_t rkey = 0;
        if (!rc.lookupRkey(remote_nic_id, rkey)) {
            out_spans.clear();
            return Status::RdmaError(
                "Barex remote MR chunk has no rkey registered for channel "
                "peer_nic_id=" +
                std::to_string(remote_nic_id) + LOC_MARK);
        }

        const uint64_t local_avail = (lc.addr + lc.length) - cur_local;
        const uint64_t remote_avail = (rc.addr + rc.length) - cur_remote;
        const uint64_t step = std::min<uint64_t>(
            {remaining, local_avail, remote_avail, slice_cap});

        BarexPlannedSpan span;
        span.local_addr = cur_local;
        span.remote_addr = cur_remote;
        span.length = step;
        span.lkey = lkey;
        span.rkey = rkey;
        span.local_nic_id = local_nic_id;
        span.remote_nic_id = remote_nic_id;
        span.local_chunk_idx = li;
        span.remote_chunk_idx = ri;
        out_spans.push_back(span);

        cur_local += step;
        cur_remote += step;
        remaining -= step;
        if (cur_local == lc.addr + lc.length) ++li;
        if (cur_remote == rc.addr + rc.length) ++ri;
    }
    return Status::OK();
}

Status validateCudaNonVmmAddress(const void* ptr) {
#ifdef USE_CUDA
    if (!ptr) {
        return Status::InvalidArgument(
            "Barex VMM check received null pointer" LOC_MARK);
    }
    if (!ensureCudaDriverInit()) {
        return Status::CudaError(
            "Barex VMM check failed closed: cuInit(0) failed" LOC_MARK);
    }
    CUmemGenericAllocationHandle handle = 0;
    CUresult res = cuMemRetainAllocationHandle(&handle, const_cast<void*>(ptr));
    if (res == CUDA_SUCCESS) {
        (void)cuMemRelease(handle);
        return Status::InvalidArgument(
            "BarexTransport rejected CUDA VMM (cuMemMap / "
            "expandable_segments:True) VRAM buffer on PPU-ZW810E "
            "(alixpu_peermem/vsolar_0 requires contiguous cudaMalloc VRAM). "
            "Set PYTORCH_CUDA_ALLOC_CONF=expandable_segments:False." LOC_MARK);
    }
    if (res == CUDA_ERROR_INVALID_VALUE) {
        return Status::OK();
    }
    return Status::CudaError(
        "BarexTransport VMM check failed closed: unexpected "
        "cuMemRetainAllocationHandle() CUresult=" +
        std::to_string(static_cast<int>(res)) + LOC_MARK);
#else
    (void)ptr;
    return Status::OK();
#endif
}

bool BarexRuntimeCore::deregisterBufferChunks(
    const std::shared_ptr<BarexLocalBuffer>& buf, std::string& err_msg) {
    if (!buf) return true;
    if (buf->active_ops.load(std::memory_order_acquire) > 0) {
        err_msg = "Refusing DeregUserMr while active_ops > 0";
        return false;
    }
    if (buf->deregistered.load(std::memory_order_acquire)) return true;

    // 1. Snapshot chunk handles under buffers_mutex (never holding mempool_mu).
    std::vector<BarexMrChunk> chunks_snapshot;
    std::vector<uint8_t> dereg_flags;
    {
        std::shared_lock<std::shared_mutex> guard(buffers_mutex);
        chunks_snapshot = buf->chunks;
        dereg_flags = buf->chunk_deregistered;
    }
    if (dereg_flags.size() != chunks_snapshot.size()) {
        dereg_flags.assign(chunks_snapshot.size(), 0);
    }

    // 2. Run DeregUserMr out of buffers_mutex on the local snapshot.
    const device_type dtype = buf->is_gpu ? GPU : CPU;
    bool all_ok = true;
    {
        std::shared_lock<std::shared_mutex> mg(mempool_mu);
        if (!mempool) {
            err_msg = "Barex mempool is null during DeregUserMr";
            return false;
        }
        for (size_t idx = chunks_snapshot.size(); idx > 0; --idx) {
            const size_t i = idx - 1;
            if (dereg_flags[i]) continue;
            const auto& chunk = chunks_snapshot[i];
            BarexResult br = mempool->DeregUserMr(
                reinterpret_cast<void*>(chunk.addr), dtype);
            if (br == BAREX_SUCCESS) {
                dereg_flags[i] = 1;
            } else {
                all_ok = false;
                if (err_msg.empty()) {
                    std::ostringstream oss;
                    oss << "Barex DeregUserMr failed for addr=0x" << std::hex
                        << chunk.addr << std::dec << ": "
                        << barexResultName(br);
                    err_msg = oss.str();
                }
                LOG(ERROR) << "Barex DeregUserMr failed for addr=0x" << std::hex
                           << chunk.addr << std::dec << ": "
                           << barexResultName(br);
            }
        }
    }

    // 3. Re-acquire unique buffers_mutex BEFORE mutating buf->chunks so no
    //    concurrent reader holding buffers_mutex can ever observe a race.
    {
        std::unique_lock<std::shared_mutex> guard(buffers_mutex);
        if (all_ok) {
            buf->chunks.clear();
            buf->chunk_deregistered.clear();
            buf->deregistered.store(true, std::memory_order_release);
            return true;
        }
        std::vector<BarexMrChunk> surviving;
        surviving.reserve(chunks_snapshot.size());
        for (size_t i = 0; i < chunks_snapshot.size(); ++i) {
            if (!dereg_flags[i]) {
                surviving.push_back(chunks_snapshot[i]);
            }
        }
        buf->chunks = std::move(surviving);
        buf->chunk_deregistered.assign(buf->chunks.size(), 0);
    }
    return false;
}

bool BarexRuntimeCore::hasOverlappingQuarantinedLocked(uint64_t addr,
                                                       uint64_t length) const {
    if (addr == 0) return false;
    if (length == 0) {
        // Point lookup for unregisterLocalMemory(addr, 0): match any
        // quarantined record containing addr.
        auto it = buffers.upper_bound(
            BarexBufferKey{addr, std::numeric_limits<uint64_t>::max()});
        if (it != buffers.begin()) {
            auto prev = std::prev(it);
            if (prev->second &&
                prev->second->quarantined.load(std::memory_order_acquire) &&
                prev->first.first <= addr &&
                addr < prev->first.first + prev->first.second) {
                return true;
            }
        }
        return false;
    }
    if (addr + length < addr) return false;
    const uint64_t end = addr + length;
    auto it = buffers.lower_bound(BarexBufferKey{addr, 0});
    if (it != buffers.begin()) {
        auto prev = std::prev(it);
        if (prev->second &&
            prev->second->quarantined.load(std::memory_order_acquire) &&
            prev->first.first + prev->first.second > addr) {
            return true;
        }
    }
    for (; it != buffers.end() && it->first.first < end; ++it) {
        if (it->second &&
            it->second->quarantined.load(std::memory_order_acquire) &&
            it->first.first + it->first.second > addr) {
            return true;
        }
    }
    return false;
}

std::vector<std::shared_ptr<BarexLocalBuffer>>
BarexRuntimeCore::findMatchingOrOverlappingQuarantinedLocked(
    uint64_t addr, uint64_t length) const {
    std::vector<std::shared_ptr<BarexLocalBuffer>> matches;
    if (addr == 0) return matches;
    if (length == 0) {
        auto it = buffers.upper_bound(
            BarexBufferKey{addr, std::numeric_limits<uint64_t>::max()});
        if (it != buffers.begin()) {
            auto prev = std::prev(it);
            if (prev->second &&
                prev->second->quarantined.load(std::memory_order_acquire) &&
                prev->first.first <= addr &&
                addr < prev->first.first + prev->first.second) {
                matches.push_back(prev->second);
            }
        }
        return matches;
    }
    if (addr + length < addr) return matches;
    const BarexBufferKey exact{addr, length};
    auto exact_it = buffers.find(exact);
    if (exact_it != buffers.end() && exact_it->second) {
        matches.push_back(exact_it->second);
    }
    const uint64_t end = addr + length;
    auto it = buffers.lower_bound(BarexBufferKey{addr, 0});
    if (it != buffers.begin()) {
        auto prev = std::prev(it);
        if (prev->first != exact && prev->second &&
            prev->second->quarantined.load(std::memory_order_acquire) &&
            prev->first.first + prev->first.second > addr) {
            matches.push_back(prev->second);
        }
    }
    for (; it != buffers.end() && it->first.first < end; ++it) {
        if (it->first != exact && it->second &&
            it->second->quarantined.load(std::memory_order_acquire) &&
            it->first.first + it->first.second > addr) {
            matches.push_back(it->second);
        }
    }
    return matches;
}

void BarexRuntimeCore::releaseBufferPin(
    const std::shared_ptr<BarexLocalBuffer>& buf) {
    if (!buf) return;
    if (buf->active_ops.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        if (buf->deregister_deferred.load(std::memory_order_acquire)) {
            // Atomically claim exclusive deregistration under buffers_mutex so
            // releaseBufferPin() and teardown can never double-DeregUserMr.
            bool claimed = false;
            {
                std::unique_lock<std::shared_mutex> guard(buffers_mutex);
                if (buf->active_ops.load(std::memory_order_acquire) == 0 &&
                    !buf->deregistered.load(std::memory_order_acquire) &&
                    !buf->deregistering.load(std::memory_order_acquire)) {
                    buf->deregistering.store(true, std::memory_order_release);
                    claimed = true;
                }
            }
            if (!claimed) return;

            std::string err;
            bool ok = deregisterBufferChunks(buf, err);
            std::unique_lock<std::shared_mutex> guard(buffers_mutex);
            buf->deregistering.store(false, std::memory_order_release);
            if (ok) {
                const BarexBufferKey key{buf->addr, buf->length};
                auto it = buffers.find(key);
                if (it != buffers.end() && it->second.get() == buf.get()) {
                    buffers.erase(it);
                }
            } else {
                // Keep the single record in buffers (now containing only
                // surviving failed chunks) marked quarantined=true.
                buf->quarantined.store(true, std::memory_order_release);
            }
        }
    }
}

void BarexRuntimeCore::onInflightOpFinished() {
    if (inflight_ops.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        std::lock_guard<std::mutex> g(drain_mu);
        drain_cv.notify_all();
    }
}

void BarexRuntimeCore::destroyClientResourcesClean() {
    if (connector) {
        connector->Shutdown();
        connector->WaitStop();
        delete connector;
        connector = nullptr;
    }
    for (XContext* ctx : client_contexts) {
        if (ctx) {
            ctx->Shutdown();
            ctx->WaitStop();
            delete ctx;
        }
    }
    client_contexts.clear();
    if (client_threadpool) {
        client_threadpool->Shutdown();
        client_threadpool->WaitStop();
        delete client_threadpool;
        client_threadpool = nullptr;
    }
    {
        std::unique_lock<std::shared_mutex> mg(mempool_mu);
        if (mempool) {
            mempool->Shutdown();
            mempool->WaitStop();
            delete mempool;
            mempool = nullptr;
        }
    }
}

BarexTransport::BarexTransport() = default;

BarexTransport::~BarexTransport() { (void)uninstall(); }

std::string BarexTransport::resolveBindAddress() const {
    if (!params_.bind_address.empty()) return params_.bind_address;
    if (const char* env = std::getenv("MC_BAREX_BIND_ADDRESS")) {
        if (*env != '\0') return std::string(env);
    }
    auto colon = local_segment_name_.rfind(':');
    if (colon != std::string::npos && colon > 0) {
        std::string host = local_segment_name_.substr(0, colon);
        if (host != "0.0.0.0" && host != "localhost" && host != "127.0.0.1") {
            return host;
        }
    }
    return detectPrimaryIpv4();
}

Status BarexTransport::install(std::string& local_segment_name,
                               std::shared_ptr<ControlService> metadata,
                               std::shared_ptr<Topology> local_topology,
                               std::shared_ptr<Config> conf) {
    std::lock_guard<std::mutex> guard(lifecycle_mutex_);
    if (installed_) {
        return Status::InvalidArgument(
            "Barex transport has already been installed" LOC_MARK);
    }
    if (!metadata) {
        return Status::InvalidArgument(
            "Barex transport metadata is null" LOC_MARK);
    }
    if (conf) {
        params_.bind_address =
            conf->get("transports/barex/bind_address", params_.bind_address);
        params_.listen_port =
            conf->get("transports/barex/listen_port", params_.listen_port);
        params_.thread_count =
            conf->get("transports/barex/thread_count", params_.thread_count);
        params_.channels_per_peer = conf->get(
            "transports/barex/channels_per_peer", params_.channels_per_peer);
        params_.max_vram_mr_chunk_bytes =
            conf->get("transports/barex/max_vram_mr_chunk_bytes",
                      params_.max_vram_mr_chunk_bytes);
        params_.max_cpu_mr_chunk_bytes =
            conf->get("transports/barex/max_cpu_mr_chunk_bytes",
                      params_.max_cpu_mr_chunk_bytes);
        params_.max_slice_bytes = conf->get("transports/barex/max_slice_bytes",
                                            params_.max_slice_bytes);
        params_.connect_timeout_ms = conf->get(
            "transports/barex/connect_timeout_ms", params_.connect_timeout_ms);
        params_.quiesce_timeout_ms = conf->get(
            "transports/barex/quiesce_timeout_ms", params_.quiesce_timeout_ms);
        params_.reject_vmm_buffers = conf->get(
            "transports/barex/reject_vmm_buffers", params_.reject_vmm_buffers);
    }
    if (const char* env = std::getenv("MC_BAREX_MAX_VRAM_MR_BYTES")) {
        uint64_t val = std::strtoull(env, nullptr, 10);
        if (val > 0) params_.max_vram_mr_chunk_bytes = val;
    }
    if (params_.max_vram_mr_chunk_bytes == 0) {
        params_.max_vram_mr_chunk_bytes = kBarexDefaultMaxVramMrChunkBytes;
    }
    if (params_.max_cpu_mr_chunk_bytes == 0) {
        params_.max_cpu_mr_chunk_bytes = kBarexDefaultMaxCpuMrChunkBytes;
    }
    if (params_.max_slice_bytes == 0) {
        params_.max_slice_bytes = kBarexDefaultMaxSliceBytes;
    }
    if (params_.channels_per_peer <= 0) params_.channels_per_peer = 1;
    if (params_.thread_count <= 0) params_.thread_count = 4;

    local_segment_name_ = local_segment_name;
    metadata_ = metadata;
    local_topology_ = local_topology;
    advertised_ip_ = resolveBindAddress();
    if (advertised_ip_.empty()) {
        return Status::InvalidArgument(
            "BarexTransport could not resolve a non-loopback bind IPv4 "
            "address; set transports/barex/bind_address or "
            "MC_BAREX_BIND_ADDRESS" LOC_MARK);
    }

    core_ = std::make_shared<BarexRuntimeCore>();
    Status st = openBarexResources();
    if (!st.ok()) {
        closeBarexResources();
        metadata_.reset();
        return st;
    }

    st = publishPeerAttr();
    if (!st.ok()) {
        closeBarexResources();
        metadata_.reset();
        return st;
    }

    caps.dram_to_dram = true;
#ifdef USE_CUDA
    caps.dram_to_gpu = true;
    caps.gpu_to_dram = true;
    caps.gpu_to_gpu = true;
#endif
    installed_ = true;
    LOG(INFO) << "TENT BarexTransport installed on " << advertised_ip_ << ":"
              << listen_port_ << " (nics=" << devices_.size()
              << ", max_vram_mr_chunk_bytes=" << params_.max_vram_mr_chunk_bytes
              << ", reject_vmm_buffers=" << params_.reject_vmm_buffers << ")";
    return Status::OK();
}

Status BarexTransport::openBarexResources() {
    XDeviceManager* mgr = nullptr;
    BarexResult res = XDeviceManager::Singleton(mgr);
    if (res != BAREX_SUCCESS || !mgr) {
        return Status::DeviceNotFound(
            "Barex XDeviceManager::Singleton failed: " + barexResultName(res) +
            LOC_MARK);
    }

    devices_ = mgr->AllDevices();
    if (devices_.empty()) {
        return Status::DeviceNotFound(
            "Barex discovered no RDMA devices" LOC_MARK);
    }

    static std::atomic<uint64_t> instance_id{0};
    const std::string tag =
        "tent-barex-" + std::to_string(instance_id.fetch_add(1));

    {
        std::unique_lock<std::shared_mutex> mg(core_->mempool_mu);
        res =
            XSimpleMempool::NewInstance(core_->mempool, tag + "-mp", devices_);
        if (res != BAREX_SUCCESS || !core_->mempool) {
            return Status::RdmaError(
                "Barex XSimpleMempool::NewInstance failed: " +
                barexResultName(res) + LOC_MARK);
        }
    }

    res = XThreadpool::NewInstance(server_threadpool_, params_.thread_count,
                                   tag + "-srv-tp");
    if (res != BAREX_SUCCESS || !server_threadpool_) {
        return Status::RdmaError(
            "Barex server XThreadpool::NewInstance failed: " +
            barexResultName(res) + LOC_MARK);
    }

    res = XThreadpool::NewInstance(core_->client_threadpool,
                                   params_.thread_count, tag + "-cli-tp");
    if (res != BAREX_SUCCESS || !core_->client_threadpool) {
        return Status::RdmaError(
            "Barex client XThreadpool::NewInstance failed: " +
            barexResultName(res) + LOC_MARK);
    }

    auto core_ref = core_;
    for (XDevice* dev : devices_) {
        ContextConfig srv_cfg = XConfigUtil::DefaultContextConfig();
        XContext* srv_ctx = nullptr;
        res = XContext::NewInstance(srv_ctx, srv_cfg, new EmptyBarexCallback(),
                                    dev, core_->mempool, server_threadpool_);
        if (res != BAREX_SUCCESS || !srv_ctx) {
            return Status::RdmaError("Barex server XContext creation failed: " +
                                     barexResultName(res) + LOC_MARK);
        }
        // Capture shared_ptr<BarexRuntimeCore>, NEVER raw `this`.
        (void)srv_ctx->SetChannelConnectedHook([core_ref](XChannel* ch) {
            if (!ch) return;
            if (core_ref->shutting_down.load(std::memory_order_acquire)) {
                ch->Close();
                ch->Destroy();
                return;
            }
            std::lock_guard<std::mutex> g(core_ref->inbound_channels_mu);
            core_ref->inbound_channels.insert(ch);
        });
        (void)srv_ctx->SetChannelClosedHook([core_ref](XChannel* ch) {
            std::lock_guard<std::mutex> g(core_ref->inbound_channels_mu);
            core_ref->inbound_channels.erase(ch);
        });
        res = srv_ctx->Start();
        if (res != BAREX_SUCCESS) {
            srv_ctx->Shutdown();
            srv_ctx->WaitStop();
            delete srv_ctx;
            return Status::RdmaError("Barex server XContext::Start failed: " +
                                     barexResultName(res) + LOC_MARK);
        }
        server_contexts_.push_back(srv_ctx);

        ContextConfig cli_cfg = XConfigUtil::DefaultContextConfig();
        XContext* cli_ctx = nullptr;
        res = XContext::NewInstance(cli_ctx, cli_cfg, new EmptyBarexCallback(),
                                    dev, core_->mempool,
                                    core_->client_threadpool);
        if (res != BAREX_SUCCESS || !cli_ctx) {
            return Status::RdmaError("Barex client XContext creation failed: " +
                                     barexResultName(res) + LOC_MARK);
        }
        res = cli_ctx->Start();
        if (res != BAREX_SUCCESS) {
            cli_ctx->Shutdown();
            cli_ctx->WaitStop();
            delete cli_ctx;
            return Status::RdmaError("Barex client XContext::Start failed: " +
                                     barexResultName(res) + LOC_MARK);
        }
        core_->client_contexts.push_back(cli_ctx);
    }

    const int max_tries = (params_.listen_port == 0) ? 16 : 1;
    bool listening = false;
    for (int attempt = 0; attempt < max_tries; ++attempt) {
        int port = (params_.listen_port == 0) ? pickAvailableTcpPort()
                                              : params_.listen_port;
        if (port <= 0) {
            return Status::RdmaError(
                "Barex failed to allocate TCP listen port" LOC_MARK);
        }
        XListener* l = nullptr;
        res = XListener::NewInstance(l, 2, port, TIMER_5S, server_contexts_,
                                     TCP_V4);
        if (res != BAREX_SUCCESS || !l) continue;
        res = l->Listen();
        if (res == BAREX_SUCCESS) {
            listener_ = l;
            listen_port_ = port;
            listening = true;
            break;
        }
        l->Shutdown();
        l->WaitStop();
        delete l;
    }
    if (!listening) {
        return Status::RdmaError("Barex XListener::Listen failed" LOC_MARK);
    }

    res = XConnector::NewInstance(core_->connector, 2, TIMER_5S,
                                  core_->client_contexts);
    if (res != BAREX_SUCCESS || !core_->connector) {
        return Status::RdmaError("Barex XConnector::NewInstance failed: " +
                                 barexResultName(res) + LOC_MARK);
    }

    return Status::OK();
}

void BarexTransport::stopInboundServerPath() {
    if (listener_) {
        listener_->Shutdown();
        listener_->WaitStop();
        delete listener_;
        listener_ = nullptr;
    }
    if (core_) {
        std::vector<XChannel*> inbound;
        {
            std::lock_guard<std::mutex> g(core_->inbound_channels_mu);
            inbound.assign(core_->inbound_channels.begin(),
                           core_->inbound_channels.end());
            core_->inbound_channels.clear();
        }
        for (XChannel* ch : inbound) {
            if (!ch) continue;
            ch->Close();
            ch->Destroy();
        }
    }
    for (XContext* ctx : server_contexts_) {
        if (ctx) {
            ctx->Shutdown();
            ctx->WaitStop();
            delete ctx;
        }
    }
    server_contexts_.clear();
    if (server_threadpool_) {
        server_threadpool_->Shutdown();
        server_threadpool_->WaitStop();
        delete server_threadpool_;
        server_threadpool_ = nullptr;
    }
}

void BarexTransport::closeManagedChannel(
    const std::shared_ptr<BarexManagedChannel>& barex_ch) {
    if (!barex_ch) return;
    XChannel* raw = nullptr;
    {
        std::lock_guard<std::mutex> g(barex_ch->op_mu);
        if (barex_ch->closed.exchange(true, std::memory_order_acq_rel)) return;
        raw = barex_ch->raw;
        barex_ch->raw = nullptr;
    }
    if (!raw) return;
    if (core_ && core_->connector) {
        auto done = std::make_shared<std::promise<void>>();
        auto fut = done->get_future();
        BarexResult cr = core_->connector->CloseChannel(
            raw, [barex_ch, raw, done](accl::barex::Status /*s*/) {
                if (!barex_ch->destroyed.exchange(true,
                                                  std::memory_order_acq_rel)) {
                    raw->Destroy();
                }
                try {
                    done->set_value();
                } catch (...) {
                }
            });
        if (cr == BAREX_SUCCESS) {
            if (fut.wait_for(std::chrono::milliseconds(500)) !=
                std::future_status::ready) {
                if (!barex_ch->destroyed.exchange(true,
                                                  std::memory_order_acq_rel)) {
                    raw->Destroy();
                }
            }
        } else {
            if (!barex_ch->destroyed.exchange(true,
                                              std::memory_order_acq_rel)) {
                raw->Destroy();
            }
        }
    } else {
        if (!barex_ch->destroyed.exchange(true, std::memory_order_acq_rel)) {
            raw->Destroy();
        }
    }
}

void BarexTransport::closeAllPeerChannels() {
    std::vector<std::shared_ptr<BarexManagedChannel>> to_close;
    {
        std::lock_guard<std::mutex> guard(peers_mutex_);
        for (auto& kv : peers_) {
            if (!kv.second) continue;
            for (auto& barex_ch : kv.second->channels) {
                if (barex_ch) to_close.push_back(barex_ch);
            }
            kv.second->channels.clear();
        }
    }
    for (const auto& barex_ch : to_close) {
        closeManagedChannel(barex_ch);
    }
}

void BarexTransport::closeBarexResources() {
    if (core_) {
        core_->shutting_down.store(true, std::memory_order_release);
        std::lock_guard<std::mutex> ng(core_->notify_mu);
        core_->notify_disabled = true;
    }

    stopInboundServerPath();
    closeAllPeerChannels();
    {
        std::lock_guard<std::mutex> guard(peers_mutex_);
        peers_.clear();
    }

    if (!core_) {
        listen_port_ = 0;
        devices_.clear();
        return;
    }

    // Walk ONLY core_->buffers (sole source of truth), exclusively claiming
    // deregistering=true under buffers_mutex before calling
    // deregisterBufferChunks() outside the lock.
    std::vector<std::shared_ptr<BarexLocalBuffer>> to_deregister;
    {
        std::unique_lock<std::shared_mutex> guard(core_->buffers_mutex);
        for (auto& kv : core_->buffers) {
            auto& buf = kv.second;
            if (!buf) continue;
            if (buf->active_ops.load(std::memory_order_acquire) == 0 &&
                !buf->deregistered.load(std::memory_order_acquire) &&
                !buf->deregistering.load(std::memory_order_acquire)) {
                buf->deregistering.store(true, std::memory_order_release);
                to_deregister.push_back(buf);
            } else if (buf->active_ops.load(std::memory_order_acquire) > 0) {
                buf->quarantined.store(true, std::memory_order_release);
                buf->deregister_deferred.store(true, std::memory_order_release);
            }
        }
    }

    for (const auto& buf : to_deregister) {
        std::string err;
        bool ok = core_->deregisterBufferChunks(buf, err);
        std::unique_lock<std::shared_mutex> guard(core_->buffers_mutex);
        buf->deregistering.store(false, std::memory_order_release);
        if (ok) {
            const BarexBufferKey key{buf->addr, buf->length};
            auto it = core_->buffers.find(key);
            if (it != core_->buffers.end() && it->second.get() == buf.get()) {
                core_->buffers.erase(it);
            }
        } else {
            buf->quarantined.store(true, std::memory_order_release);
        }
    }

    size_t quarantined_count = 0;
    uint64_t remaining_inflight = 0;
    bool has_active_quarantined = false;
    {
        std::shared_lock<std::shared_mutex> guard(core_->buffers_mutex);
        quarantined_count = core_->buffers.size();
        remaining_inflight =
            core_->inflight_ops.load(std::memory_order_acquire);
        has_active_quarantined =
            (quarantined_count > 0) || (remaining_inflight > 0);
    }

    if (has_active_quarantined) {
        // Rare timeout-abandonment path: armed callbacks still hold
        // shared_ptr<BarexRuntimeCore> so core_ (and its mempool/contexts/
        // threadpool/connector) stay alive safely until callbacks drain.
        LOG(ERROR) << "Barex teardown detaching RuntimeCore due to active "
                      "quarantined MRs ("
                   << quarantined_count << " MRs, " << remaining_inflight
                   << " inflight ops)";
        core_.reset();
    } else {
        core_->destroyClientResourcesClean();
        core_.reset();
    }

    listen_port_ = 0;
    devices_.clear();
}

Status BarexTransport::publishPeerAttr() {
    BarexPeerAttr attr;
    attr.ip = advertised_ip_;
    attr.port = listen_port_;
    for (XDevice* dev : devices_) {
        if (dev) attr.nics.push_back({dev->GetId(), dev->GetName()});
    }
    const std::string encoded = encodeBarexPeerAttr(attr);
    CHECK_STATUS(metadata_->segmentManager().updateLocal(
        [&](SegmentDesc& desc) -> Status {
            if (desc.type != SegmentType::Memory) {
                return Status::InvalidMetadataType(
                    "Barex requires a local memory segment" LOC_MARK);
            }
            std::get<MemorySegmentDesc>(desc.detail)
                .transport_attrs[kBarexAttrKey] = encoded;
            return Status::OK();
        }));
    return metadata_->segmentManager().synchronizeLocal();
}

Status BarexTransport::unpublishPeerAttr() {
    if (!metadata_) return Status::OK();
    CHECK_STATUS(metadata_->segmentManager().updateLocal(
        [&](SegmentDesc& desc) -> Status {
            if (desc.type == SegmentType::Memory) {
                std::get<MemorySegmentDesc>(desc.detail)
                    .transport_attrs.erase(kBarexAttrKey);
            }
            return Status::OK();
        }));
    return metadata_->segmentManager().synchronizeLocal();
}

Status BarexTransport::quiesce() {
    std::shared_ptr<BarexRuntimeCore> core;
    {
        std::lock_guard<std::mutex> guard(lifecycle_mutex_);
        core = core_;
        if (core) {
            core->shutting_down.store(true, std::memory_order_release);
        }
        stopInboundServerPath();
    }

    closeAllPeerChannels();

    if (!core) return Status::OK();

    bool drained = false;
    {
        std::unique_lock<std::mutex> lk(core->drain_mu);
        drained = core->drain_cv.wait_for(
            lk, std::chrono::milliseconds(params_.quiesce_timeout_ms), [&]() {
                return core->inflight_ops.load(std::memory_order_acquire) == 0;
            });
    }

    // Disable task->notify_progress() under core->notify_mu BEFORE quiesce()
    // returns (on BOTH clean drain and timeout) so no late Barex completion
    // callback can ever dereference a destroyed TransferEngineImpl*.
    {
        std::lock_guard<std::mutex> ng(core->notify_mu);
        core->notify_disabled = true;
    }

    if (!drained) {
        size_t quarantined_count = 0;
        {
            std::unique_lock<std::shared_mutex> guard(core->buffers_mutex);
            for (auto& kv : core->buffers) {
                if (kv.second->active_ops.load(std::memory_order_acquire) > 0) {
                    kv.second->quarantined.store(true,
                                                 std::memory_order_release);
                    kv.second->deregister_deferred.store(
                        true, std::memory_order_release);
                    ++quarantined_count;
                }
            }
        }
        const uint64_t remaining =
            core->inflight_ops.load(std::memory_order_acquire);
        LOG(ERROR) << "Barex quiesce timed out with " << remaining
                   << " ops in flight; quarantined " << quarantined_count
                   << " active MRs";
        return Status::TimedOut(
            "Barex quiesce timed out with " + std::to_string(remaining) +
            " in-flight ops; active MRs quarantined" LOC_MARK);
    }
    return Status::OK();
}

Status BarexTransport::uninstall() {
    if (!installed_) return Status::OK();
    Status q_status = quiesce();
    if (!q_status.ok()) {
        LOG(WARNING) << "Barex uninstall proceeding with quarantined MRs after "
                        "quiesce error: "
                     << q_status.ToString();
    }
    std::lock_guard<std::mutex> guard(lifecycle_mutex_);
    if (!installed_) return Status::OK();
    Status st = unpublishPeerAttr();
    if (!st.ok()) {
        LOG(WARNING) << "Barex metadata cleanup failed: " << st.ToString();
    }
    closeBarexResources();
    metadata_.reset();
    installed_ = false;
    return q_status;
}

Status BarexTransport::allocateSubBatch(SubBatchRef& batch, size_t max_size) {
    auto* barex_batch = Slab<BarexSubBatch>::Get().allocate();
    if (!barex_batch) {
        return Status::InternalError(
            "Unable to allocate Barex sub-batch" LOC_MARK);
    }
    barex_batch->task_list.reserve(max_size);
    barex_batch->max_size = max_size;
    batch = barex_batch;
    return Status::OK();
}

Status BarexTransport::freeSubBatch(SubBatchRef& batch) {
    auto* barex_batch = dynamic_cast<BarexSubBatch*>(batch);
    if (!barex_batch) {
        return Status::InvalidArgument("Invalid Barex sub-batch" LOC_MARK);
    }
    barex_batch->task_list.clear();
    Slab<BarexSubBatch>::Get().deallocate(barex_batch);
    batch = nullptr;
    return Status::OK();
}

bool BarexTransport::rangesOverlapLocked(uint64_t addr, uint64_t length) const {
    return mapHasOverlap(core_->buffers, addr, length) ||
           mapHasOverlap(core_->pending_registrations, addr, length);
}

bool BarexTransport::pinLocalBuffer(uint64_t addr, uint64_t length,
                                    BufferPin& out_pin) {
    if (!core_ || addr + length < addr) return false;
    std::shared_lock<std::shared_mutex> guard(core_->buffers_mutex);
    auto it = core_->buffers.upper_bound(
        BarexBufferKey{addr, std::numeric_limits<uint64_t>::max()});
    if (it == core_->buffers.begin()) return false;
    --it;
    const auto& buf = it->second;
    if (!buf || addr < buf->addr || addr + length > buf->addr + buf->length) {
        return false;
    }
    if (buf->deregistering.load(std::memory_order_acquire) ||
        buf->quarantined.load(std::memory_order_acquire) ||
        buf->deregister_deferred.load(std::memory_order_acquire)) {
        return false;
    }
    buf->active_ops.fetch_add(1, std::memory_order_acq_rel);
    out_pin = BufferPin(core_, buf);
    return true;
}

Status BarexTransport::addMemoryBuffer(BufferDesc& desc,
                                       const MemoryOptions& options) {
    if (options.perm == kGlobalReadOnly) {
        return Status::InvalidArgument(
            "BarexTransport does not support kGlobalReadOnly permissions "
            "(ACCL-Barex RegUserMr registers RW MRs only)" LOC_MARK);
    }
    if (!installed_ || !core_ ||
        core_->shutting_down.load(std::memory_order_acquire)) {
        return Status::InternalError(
            "Barex transport is not installed or shutting down" LOC_MARK);
    }
    if (desc.addr == 0 || desc.length == 0 ||
        desc.addr + desc.length < desc.addr) {
        return Status::InvalidArgument(
            "Barex addMemoryBuffer requires valid non-null addr and length > "
            "0" LOC_MARK);
    }

    const BarexBufferKey key{desc.addr, desc.length};
    {
        std::unique_lock<std::shared_mutex> guard(core_->buffers_mutex);
        if (core_->buffers.find(key) != core_->buffers.end() ||
            core_->pending_registrations.find(key) !=
                core_->pending_registrations.end()) {
            return Status::InvalidArgument(
                "Barex buffer (addr, length) is already registered" LOC_MARK);
        }
        if (rangesOverlapLocked(desc.addr, desc.length)) {
            return Status::InvalidArgument(
                "Barex buffer overlaps an existing or pending registered "
                "buffer" LOC_MARK);
        }
        core_->pending_registrations[key] = true;
    }

    struct PendingGuard {
        std::shared_ptr<BarexRuntimeCore> core;
        BarexBufferKey key;
        bool active = true;
        ~PendingGuard() {
            if (!active || !core) return;
            std::unique_lock<std::shared_mutex> g(core->buffers_mutex);
            core->pending_registrations.erase(key);
        }
    } pending_guard{core_, key, true};

    LocationParser parser(desc.location);
    bool is_gpu = (parser.type() == "cuda");
    int device_id = is_gpu ? std::max(0, parser.index()) : 0;

#ifdef USE_CUDA
    if (parser.type() == kWildcardLocation) {
        CudaPointerInfo info;
        if (getCudaPointerInfo(reinterpret_cast<const void*>(desc.addr),
                               info) == CUDA_SUCCESS &&
            info.isCuda()) {
            is_gpu = true;
            device_id = std::max(0, info.device);
        }
    }
#endif

    if (is_gpu && params_.reject_vmm_buffers) {
        CHECK_STATUS(validateCudaNonVmmAddress(
            reinterpret_cast<const void*>(desc.addr)));
    }

    const uint64_t chunk_cap = is_gpu ? params_.max_vram_mr_chunk_bytes
                                      : params_.max_cpu_mr_chunk_bytes;
    const device_type dtype = is_gpu ? GPU : CPU;

    std::vector<BarexMrChunk> chunks;
    uint64_t remaining = desc.length;
    uint64_t cur_addr = desc.addr;

    // Roll back any already-registered chunks on partial registration failure.
    // Check every DeregUserMr return status; any chunk that fails to deregister
    // is inserted as a quarantined tombstone in core_->buffers BEFORE removing
    // (desc.addr, desc.length) from pending_registrations so no overlapping
    // registration can ever enter a range with a still-live MR.
    auto rollback_registered_chunks =
        [&](const std::vector<BarexMrChunk>& reg_chunks) {
            std::vector<BarexMrChunk> stranded;
            for (auto rit = reg_chunks.rbegin(); rit != reg_chunks.rend();
                 ++rit) {
                BarexResult dbr = core_->mempool->DeregUserMr(
                    reinterpret_cast<void*>(rit->addr), dtype);
                if (dbr != BAREX_SUCCESS) {
                    LOG(ERROR) << "Barex registration rollback DeregUserMr "
                                  "failed for addr=0x"
                               << std::hex << rit->addr << std::dec << ": "
                               << barexResultName(dbr)
                               << "; quarantining chunk tombstone";
                    stranded.push_back(*rit);
                }
            }
            if (!stranded.empty()) {
                std::sort(stranded.begin(), stranded.end(),
                          [](const BarexMrChunk& a, const BarexMrChunk& b) {
                              return a.addr < b.addr;
                          });
                // Preserve the original requested (desc.addr, desc.length) key
                // on the quarantined record while storing ONLY surviving failed
                // chunks inside tomb->chunks so unregisterLocalMemory(addr, 0)
                // point lookups always find it even if chunk 0 rolled back.
                auto tomb = std::make_shared<BarexLocalBuffer>();
                tomb->addr = desc.addr;
                tomb->length = desc.length;
                tomb->is_gpu = is_gpu;
                tomb->published = false;
                tomb->perm = options.perm;
                tomb->device_id = device_id;
                tomb->chunks = std::move(stranded);
                tomb->chunk_deregistered.assign(tomb->chunks.size(), 0);
                tomb->quarantined.store(true, std::memory_order_release);

                std::unique_lock<std::shared_mutex> guard(core_->buffers_mutex);
                core_->buffers[key] = std::move(tomb);
                core_->pending_registrations.erase(key);
                pending_guard.active = false;
            }
        };

    {
        std::shared_lock<std::shared_mutex> mg(core_->mempool_mu);
        if (!core_->mempool ||
            core_->shutting_down.load(std::memory_order_acquire)) {
            return Status::InternalError(
                "Barex mempool is unavailable or shutting down" LOC_MARK);
        }
        while (remaining > 0) {
            const uint64_t chunk_len = std::min<uint64_t>(remaining, chunk_cap);
            void* chunk_ptr = reinterpret_cast<void*>(cur_addr);

            if (is_gpu && params_.reject_vmm_buffers && cur_addr != desc.addr) {
                Status vmm_st = validateCudaNonVmmAddress(chunk_ptr);
                if (!vmm_st.ok()) {
                    rollback_registered_chunks(chunks);
                    return vmm_st;
                }
            }

            memp_t mp;
            BarexResult br = core_->mempool->RegUserMr(mp, chunk_ptr, chunk_len,
                                                       dtype, device_id);
            if (br != BAREX_SUCCESS || mp.mrs.empty()) {
                rollback_registered_chunks(chunks);
                std::ostringstream oss;
                oss << "BarexTransport RegUserMr failed on chunk "
                    << chunks.size() << " (len=" << chunk_len
                    << ", is_gpu=" << (is_gpu ? 1 : 0)
                    << "): " << barexResultName(br);
                if (is_gpu && br == BAREX_ERR_MR) {
                    oss << " (check 64 MiB vsolar_0 VRAM MR cap [ENOMEM] and "
                           "disable expandable_segments/VMM [EINVAL])";
                }
                return Status::RdmaError(oss.str() + LOC_MARK);
            }

            BarexMrChunk chunk;
            chunk.addr = cur_addr;
            chunk.length = chunk_len;
            for (const auto& kv : mp.mrs) {
                if (kv.second) {
                    chunk.nic_lkeys[kv.first] = kv.second->lkey;
                    chunk.nic_rkeys[kv.first] = kv.second->rkey;
                }
            }
            if (chunk.nic_lkeys.empty()) {
                chunks.push_back(std::move(chunk));
                rollback_registered_chunks(chunks);
                return Status::RdmaError(
                    "BarexTransport RegUserMr returned null ibv_mr "
                    "entries" LOC_MARK);
            }
            chunks.push_back(std::move(chunk));

            cur_addr += chunk_len;
            remaining -= chunk_len;
        }
    }

    auto local = std::make_shared<BarexLocalBuffer>();
    local->addr = desc.addr;
    local->length = desc.length;
    local->is_gpu = is_gpu;
    local->perm = options.perm;
    local->published = (options.perm == kGlobalReadWrite);
    local->device_id = device_id;
    local->chunks = chunks;
    local->chunk_deregistered.assign(local->chunks.size(), 0);

    {
        std::unique_lock<std::shared_mutex> guard(core_->buffers_mutex);
        core_->pending_registrations.erase(key);
        pending_guard.active = false;
        core_->buffers.emplace(key, std::move(local));
    }

    if (options.perm == kLocalReadWrite) {
        return Status::OK();
    }

    BarexBufferAttr attr;
    attr.is_gpu = is_gpu;
    attr.device_id = device_id;
    attr.chunks = std::move(chunks);
    desc.transport_attrs[TransportType::BAREX] = encodeBarexBufferAttr(attr);
    if (!hasTransport(desc, TransportType::BAREX)) {
        desc.transports.push_back(TransportType::BAREX);
    }
    return Status::OK();
}

Status BarexTransport::addMemoryBuffer(std::vector<BufferDesc>& desc_list,
                                       const MemoryOptions& options) {
    if (options.perm == kGlobalReadOnly) {
        return Status::InvalidArgument(
            "BarexTransport does not support kGlobalReadOnly permissions "
            "(ACCL-Barex RegUserMr registers RW MRs only)" LOC_MARK);
    }
    std::vector<size_t> registered_indices;
    registered_indices.reserve(desc_list.size());
    for (size_t i = 0; i < desc_list.size(); ++i) {
        Status st = addMemoryBuffer(desc_list[i], options);
        if (!st.ok()) {
            for (auto rit = registered_indices.rbegin();
                 rit != registered_indices.rend(); ++rit) {
                (void)removeMemoryBuffer(desc_list[*rit]);
            }
            return st;
        }
        registered_indices.push_back(i);
    }
    return Status::OK();
}

Status BarexTransport::removeMemoryBuffer(BufferDesc& desc) {
    if (!core_) return Status::OK();
    std::vector<std::shared_ptr<BarexLocalBuffer>> claimed_targets;
    {
        std::unique_lock<std::shared_mutex> guard(core_->buffers_mutex);
        auto matches = core_->findMatchingOrOverlappingQuarantinedLocked(
            desc.addr, desc.length);
        if (matches.empty()) {
            return Status::OK();
        }
        for (const auto& buf : matches) {
            if (buf->deregistering.load(std::memory_order_acquire)) {
                return Status::TooManyRequests(
                    "Barex buffer deregistration already in progress" LOC_MARK);
            }
            if (buf->active_ops.load(std::memory_order_acquire) > 0) {
                if (buf->quarantined.load(std::memory_order_acquire)) {
                    return Status::RdmaError(
                        "Barex quarantined buffer still has active in-flight "
                        "RDMA ops" LOC_MARK);
                }
                // Live non-quarantined buffer: return TooManyRequests WITHOUT
                // setting deregister_deferred, WITHOUT erasing from buffers,
                // and WITHOUT scrubbing desc so retries hit Barex cleanly.
                return Status::TooManyRequests(
                    "Barex buffer has active in-flight RDMA ops; retry "
                    "removeMemoryBuffer once transfers complete" LOC_MARK);
            }
        }
        // Claim exclusive deregistering=true for every matched record (both
        // exact and any overlapping quarantined record) while keeping them in
        // core_->buffers across out-of-lock DeregUserMr.
        claimed_targets.reserve(matches.size());
        for (auto& buf : matches) {
            buf->deregistering.store(true, std::memory_order_release);
            claimed_targets.push_back(buf);
        }
    }

    std::string first_dereg_err;
    bool all_ok = true;
    for (const auto& target : claimed_targets) {
        std::string dereg_err;
        bool ok = core_->deregisterBufferChunks(target, dereg_err);
        std::unique_lock<std::shared_mutex> guard(core_->buffers_mutex);
        target->deregistering.store(false, std::memory_order_release);
        if (ok) {
            const BarexBufferKey tkey{target->addr, target->length};
            auto it = core_->buffers.find(tkey);
            if (it != core_->buffers.end() &&
                it->second.get() == target.get()) {
                core_->buffers.erase(it);
            }
        } else {
            all_ok = false;
            if (first_dereg_err.empty()) first_dereg_err = dereg_err;
            // Keep single record in core_->buffers (with only surviving failed
            // chunks remaining in target->chunks) marked quarantined=true.
            target->quarantined.store(true, std::memory_order_release);
        }
    }

    desc.transport_attrs.erase(TransportType::BAREX);
    desc.transports.erase(
        std::remove(desc.transports.begin(), desc.transports.end(),
                    TransportType::BAREX),
        desc.transports.end());
    if (!all_ok) {
        desc.barex_scrubbed = true;
        return Status::RdmaError(first_dereg_err + LOC_MARK);
    }
    return Status::OK();
}

bool BarexTransport::tracksLocalBuffer(const BufferDesc& desc) const {
    if (!core_) return false;
    std::shared_lock<std::shared_mutex> guard(core_->buffers_mutex);
    if (desc.length > 0 &&
        core_->buffers.find(BarexBufferKey{desc.addr, desc.length}) !=
            core_->buffers.end()) {
        return true;
    }
    return core_->hasOverlappingQuarantinedLocked(desc.addr, desc.length);
}

bool BarexTransport::hasQuarantinedBuffer(const BufferDesc& desc) const {
    if (!core_) return false;
    std::shared_lock<std::shared_mutex> guard(core_->buffers_mutex);
    return core_->hasOverlappingQuarantinedLocked(desc.addr, desc.length);
}

Status BarexTransport::removeQuarantinedBuffer(const BufferDesc& desc) {
    if (!core_) return Status::OK();
    std::vector<std::shared_ptr<BarexLocalBuffer>> claimed_targets;
    {
        std::unique_lock<std::shared_mutex> guard(core_->buffers_mutex);
        auto matches = core_->findMatchingOrOverlappingQuarantinedLocked(
            desc.addr, desc.length);
        // Filter strictly to quarantined entries so a live healthy buffer
        // concurrently re-registered at the same range is NEVER touched.
        std::vector<std::shared_ptr<BarexLocalBuffer>> quarantined_matches;
        for (const auto& buf : matches) {
            if (buf && buf->quarantined.load(std::memory_order_acquire)) {
                quarantined_matches.push_back(buf);
            }
        }
        if (quarantined_matches.empty()) {
            return Status::OK();
        }
        for (const auto& buf : quarantined_matches) {
            if (buf->deregistering.load(std::memory_order_acquire)) {
                return Status::TooManyRequests(
                    "Barex quarantined buffer deregistration already in "
                    "progress" LOC_MARK);
            }
            if (buf->active_ops.load(std::memory_order_acquire) > 0) {
                return Status::RdmaError(
                    "Barex quarantined buffer still has active in-flight RDMA "
                    "ops" LOC_MARK);
            }
        }
        claimed_targets.reserve(quarantined_matches.size());
        for (auto& buf : quarantined_matches) {
            buf->deregistering.store(true, std::memory_order_release);
            claimed_targets.push_back(buf);
        }
    }

    std::string first_dereg_err;
    bool all_ok = true;
    for (const auto& target : claimed_targets) {
        std::string dereg_err;
        bool ok = core_->deregisterBufferChunks(target, dereg_err);
        std::unique_lock<std::shared_mutex> guard(core_->buffers_mutex);
        target->deregistering.store(false, std::memory_order_release);
        if (ok) {
            const BarexBufferKey tkey{target->addr, target->length};
            auto it = core_->buffers.find(tkey);
            if (it != core_->buffers.end() &&
                it->second.get() == target.get()) {
                core_->buffers.erase(it);
            }
        } else {
            all_ok = false;
            if (first_dereg_err.empty()) first_dereg_err = dereg_err;
            target->quarantined.store(true, std::memory_order_release);
        }
    }
    if (!all_ok) {
        return Status::RdmaError(first_dereg_err + LOC_MARK);
    }
    return Status::OK();
}

Status BarexTransport::ensurePeerChannels(
    PeerEntry& peer,
    std::vector<std::shared_ptr<BarexManagedChannel>>& replaced_channels) {
    if (!peer.channels.empty()) {
        bool any_active = false;
        for (const auto& barex_ch : peer.channels) {
            if (!barex_ch) continue;
            std::lock_guard<std::mutex> g(barex_ch->op_mu);
            if (!barex_ch->closed.load(std::memory_order_acquire) &&
                barex_ch->raw && barex_ch->raw->IsActive()) {
                any_active = true;
                break;
            }
        }
        if (any_active) return Status::OK();
        for (auto& stale : peer.channels) {
            if (stale) replaced_channels.push_back(std::move(stale));
        }
        peer.channels.clear();
    }

    std::vector<std::shared_ptr<BarexManagedChannel>> opened;
    opened.reserve(static_cast<size_t>(params_.channels_per_peer));
    for (int i = 0; i < params_.channels_per_peer; ++i) {
        struct ConnectState {
            std::mutex mu;
            std::condition_variable cv;
            bool done = false;
            bool timed_out = false;
            XChannel* ch = nullptr;
            bool ok = false;
            std::string err;
        };
        auto state = std::make_shared<ConnectState>();

        BarexResult br = core_->connector->Connect(
            peer.attr.ip, peer.attr.port,
            [state](XChannel* ch, accl::barex::Status s) {
                bool abandon = false;
                {
                    std::lock_guard<std::mutex> g(state->mu);
                    if (state->timed_out) {
                        abandon = true;
                    } else {
                        state->ch = ch;
                        state->ok = s.IsOk() && (ch != nullptr);
                        if (!state->ok) state->err = s.ErrMsg();
                        state->done = true;
                        state->cv.notify_one();
                    }
                }
                if (abandon && ch) {
                    ch->Close();
                    ch->Destroy();
                }
            },
            TCP_V4);
        if (br != BAREX_SUCCESS) {
            for (auto& barex_ch : opened)
                replaced_channels.push_back(std::move(barex_ch));
            return Status::RdmaError("Barex XConnector::Connect failed to " +
                                     peer.attr.ip + ":" +
                                     std::to_string(peer.attr.port) + ": " +
                                     barexResultName(br) + LOC_MARK);
        }

        XChannel* connected_ch = nullptr;
        bool connect_ok = false;
        std::string connect_err;
        {
            std::unique_lock<std::mutex> lk(state->mu);
            state->cv.wait_for(
                lk, std::chrono::milliseconds(params_.connect_timeout_ms),
                [&]() { return state->done; });
            // Always inspect state->done under state->mu so a channel that
            // connected right at the deadline is never stranded.
            if (!state->done) {
                state->timed_out = true;
                lk.unlock();
                for (auto& barex_ch : opened)
                    replaced_channels.push_back(std::move(barex_ch));
                return Status::TimedOut(
                    "Barex XConnector::Connect timed out to " + peer.attr.ip +
                    ":" + std::to_string(peer.attr.port) + LOC_MARK);
            }
            connected_ch = state->ch;
            connect_ok = state->ok;
            connect_err = state->err;
            state->ch = nullptr;
        }

        if (!connect_ok || !connected_ch) {
            for (auto& barex_ch : opened)
                replaced_channels.push_back(std::move(barex_ch));
            return Status::RdmaError(
                "Barex XConnector::Connect async failure to " + peer.attr.ip +
                ":" + std::to_string(peer.attr.port) + ": " + connect_err +
                LOC_MARK);
        }
        auto barex_ch = std::make_shared<BarexManagedChannel>();
        barex_ch->raw = connected_ch;
        opened.push_back(std::move(barex_ch));
    }
    peer.channels = std::move(opened);
    return Status::OK();
}

Status BarexTransport::resolveTarget(const Request& request,
                                     ResolvedTarget& target) {
    SegmentDescRef pin;
    std::vector<std::shared_ptr<BarexManagedChannel>> replaced_channels;
    Status st = metadata_->segmentManager().withCachedSegment(
        request.target_id, pin, [&](SegmentDesc* segment) -> Status {
            if (!segment || segment->type != SegmentType::Memory) {
                return Status::NeedsRefreshCache(
                    "Barex target is not a memory segment" LOC_MARK);
            }
            BufferDesc* buffer =
                segment->findBuffer(request.target_offset, request.length);
            if (!buffer || !hasTransport(*buffer, TransportType::BAREX)) {
                return Status::NeedsRefreshCache(
                    "Barex target buffer is not registered" LOC_MARK);
            }

            std::lock_guard<std::mutex> guard(peers_mutex_);
            auto& peer = peers_[request.target_id];
            if (!peer || peer->snapshot.get() != segment) {
                const auto& attrs = segment->getMemory().transport_attrs;
                auto it = attrs.find(kBarexAttrKey);
                if (it == attrs.end()) {
                    if (peer) {
                        for (auto& ch : peer->channels) {
                            if (ch) replaced_channels.push_back(std::move(ch));
                        }
                    }
                    peer.reset();
                    return Status::NeedsRefreshCache(
                        "Barex peer missing endpoint metadata" LOC_MARK);
                }
                auto entry = std::make_shared<PeerEntry>();
                Status dec_st = decodeBarexPeerAttr(it->second, entry->attr);
                if (!dec_st.ok()) {
                    if (peer) {
                        for (auto& ch : peer->channels) {
                            if (ch) replaced_channels.push_back(std::move(ch));
                        }
                    }
                    peer.reset();
                    return dec_st;
                }
                if (peer) {
                    if (peer->attr.ip == entry->attr.ip &&
                        peer->attr.port == entry->attr.port) {
                        entry->channels = std::move(peer->channels);
                    } else {
                        for (auto& ch : peer->channels) {
                            if (ch) replaced_channels.push_back(std::move(ch));
                        }
                    }
                }
                entry->snapshot = pin;
                peer = std::move(entry);
            }

            CHECK_STATUS(ensurePeerChannels(*peer, replaced_channels));

            const BarexBufferKey rkey{buffer->addr, buffer->length};
            auto& remote = peer->buffers[rkey];
            if (!remote) {
                auto it = buffer->transport_attrs.find(TransportType::BAREX);
                if (it == buffer->transport_attrs.end()) {
                    peer->buffers.erase(rkey);
                    return Status::NeedsRefreshCache(
                        "Barex target buffer missing chunk metadata" LOC_MARK);
                }
                auto entry = std::make_shared<PeerBufferEntry>();
                entry->addr = buffer->addr;
                entry->length = buffer->length;
                Status dec_st = decodeBarexBufferAttr(
                    it->second, buffer->addr, buffer->length, entry->attr);
                if (!dec_st.ok()) {
                    peer->buffers.erase(rkey);
                    return dec_st;
                }
                remote = std::move(entry);
            }

            target.peer = peer;
            target.buffer = remote;
            return Status::OK();
        });

    for (const auto& old_barex_ch : replaced_channels) {
        closeManagedChannel(old_barex_ch);
    }
    return st;
}

Status BarexTransport::submitTransferTasks(
    SubBatchRef batch, const std::vector<Request>& request_list) {
    auto* barex_batch = dynamic_cast<BarexSubBatch*>(batch);
    if (!barex_batch) {
        return Status::InvalidArgument("Invalid Barex sub-batch" LOC_MARK);
    }
    std::lock_guard<std::mutex> guard(lifecycle_mutex_);
    if (!installed_ || !core_ ||
        core_->shutting_down.load(std::memory_order_acquire)) {
        return Status::InternalError(
            "Barex transport is shutting down" LOC_MARK);
    }
    if (request_list.size() + barex_batch->task_list.size() >
        barex_batch->max_size) {
        return Status::TooManyRequests("Exceed Barex batch capacity" LOC_MARK);
    }

    struct PlannedTask {
        std::shared_ptr<BarexTask> task;
        BufferPin local_pin;
        std::shared_ptr<BarexManagedChannel> channel;
        Request::OpCode opcode = Request::WRITE;
        std::shared_ptr<std::vector<rw_memp_t>> items;
        size_t total_bytes = 0;
    };
    std::vector<PlannedTask> planned;
    planned.reserve(request_list.size());

    for (const auto& req : request_list) {
        if (req.opcode != Request::READ && req.opcode != Request::WRITE) {
            return Status::InvalidArgument("Invalid Barex opcode" LOC_MARK);
        }
        if (req.producer_event != nullptr) {
            return Status::NotImplemented(
                "BarexTransport does not support producer_event "
                "ordering" LOC_MARK);
        }
        const uint64_t src_addr = reinterpret_cast<uint64_t>(req.source);
        BufferPin local_pin;
        if (!pinLocalBuffer(src_addr, req.length, local_pin)) {
            return Status::AddressNotRegistered(
                "Barex source buffer is not registered or is being "
                "unregistered" LOC_MARK);
        }
        ResolvedTarget target;
        CHECK_STATUS(resolveTarget(req, target));

        std::vector<std::shared_ptr<BarexManagedChannel>> pool_copy;
        uint64_t start_idx = 0;
        {
            std::lock_guard<std::mutex> pguard(peers_mutex_);
            pool_copy = target.peer->channels;
            if (!pool_copy.empty()) {
                start_idx = target.peer->rr_cursor.fetch_add(
                    1, std::memory_order_relaxed);
            }
        }
        std::shared_ptr<BarexManagedChannel> barex_ch;
        int local_nic_id = -1;
        int peer_nic_id = -1;
        for (size_t offset = 0; offset < pool_copy.size(); ++offset) {
            auto& cand = pool_copy[(start_idx + offset) % pool_copy.size()];
            if (!cand) continue;
            std::lock_guard<std::mutex> cg(cand->op_mu);
            if (!cand->closed.load(std::memory_order_acquire) && cand->raw &&
                cand->raw->IsActive()) {
                local_nic_id = cand->raw->GetLocalNicId();
                peer_nic_id = cand->raw->GetPeerNicId();
                barex_ch = cand;
                break;
            }
        }
        if (!barex_ch) {
            return Status::RdmaError(
                "Barex peer has no active healthy channels" LOC_MARK);
        }

        std::vector<BarexPlannedSpan> spans;
        CHECK_STATUS(planBarexTransferSpans(
            local_pin.buf->chunks, target.buffer->attr.chunks, src_addr,
            req.target_offset, req.length, params_.max_slice_bytes,
            local_nic_id, peer_nic_id, spans));

        auto task = std::make_shared<BarexTask>();
        task->request = req;
        task->local_buf = local_pin.buf;
        task->channel = barex_ch;
        task->progress_batch_id = barex_batch->progress_batch_id;
        task->notify_progress = barex_batch->notify_progress;
        task->pending_ops.store(1, std::memory_order_relaxed);
        task->status_word.store(TransferStatusEnum::PENDING,
                                std::memory_order_relaxed);

        auto items = std::make_shared<std::vector<rw_memp_t>>();
        items->reserve(spans.size());
        for (const auto& sp : spans) {
            rw_memp_t item;
            item.sg.addr = sp.local_addr;
            item.sg.length = static_cast<uint32_t>(sp.length);
            item.sg.lkey = sp.lkey;
            item.data.d_type = local_pin.buf->is_gpu ? GPU : CPU;
            item.data.device_id = local_pin.buf->device_id;
            item.r_addr = sp.remote_addr;
            item.r_key = sp.rkey;
            item.r_ttl_ms = UINT64_MAX;
            items->push_back(item);
        }

        planned.push_back({std::move(task), std::move(local_pin),
                           std::move(barex_ch), req.opcode, std::move(items),
                           req.length});
    }

    // Dispatch phase: callbacks capture shared_ptr<BarexRuntimeCore> (NEVER
    // raw `this`), so even after timeout-abandonment teardown callbacks stay
    // memory-safe.
    auto core_ref = core_;
    const size_t orig_size = barex_batch->task_list.size();
    for (auto& pt : planned) {
        barex_batch->task_list.push_back(pt.task);
        core_ref->inflight_ops.fetch_add(1, std::memory_order_acq_rel);

        auto task_ref = pt.task;
        auto local_ref = pt.local_pin.handoff();
        const size_t total_bytes = pt.total_bytes;
        auto cb = [core_ref, task_ref, local_ref,
                   total_bytes](accl::barex::Status s) {
            task_ref->onOpDone(s.IsOk(), total_bytes, core_ref);
            core_ref->releaseBufferPin(local_ref);
            core_ref->onInflightOpFinished();
        };

        BarexResult br = accl::barex::BAREX_ERR_CHANNEL_STAT;
        {
            std::lock_guard<std::mutex> cg(pt.channel->op_mu);
            if (!pt.channel->closed.load(std::memory_order_acquire) &&
                pt.channel->raw && pt.channel->raw->IsActive()) {
                br = (pt.opcode == Request::WRITE)
                         ? pt.channel->raw->WriteBatch(pt.items, cb, true)
                         : pt.channel->raw->ReadBatch(pt.items, cb, true);
            }
        }
        if (br != BAREX_SUCCESS) {
            core_ref->releaseBufferPin(local_ref);
            core_ref->onInflightOpFinished();
            task_ref->onOpDone(false, 0, core_ref);
            if (barex_batch->task_list.size() == orig_size + 1) {
                barex_batch->task_list.resize(orig_size);
                return Status::RdmaError(
                    "Barex WriteBatch/ReadBatch post failed: " +
                    barexResultName(br) + LOC_MARK);
            }
            for (size_t j = barex_batch->task_list.size() - orig_size;
                 j < planned.size(); ++j) {
                planned[j].local_pin.release();
                planned[j].task->onOpDone(false, 0, core_ref);
                barex_batch->task_list.push_back(planned[j].task);
            }
            return Status::OK();
        }
    }

    return Status::OK();
}

Status BarexTransport::getTransferStatus(SubBatchRef batch, int task_id,
                                         TransferStatus& status) {
    auto* barex_batch = dynamic_cast<BarexSubBatch*>(batch);
    if (!barex_batch || task_id < 0 ||
        static_cast<size_t>(task_id) >= barex_batch->task_list.size()) {
        return Status::InvalidArgument(
            "Invalid Barex sub-batch or task_id" LOC_MARK);
    }
    const auto& task = barex_batch->task_list[static_cast<size_t>(task_id)];
    status.s = task->status_word.load(std::memory_order_acquire);
    status.transferred_bytes =
        task->transferred_bytes.load(std::memory_order_relaxed);
    return Status::OK();
}

}  // namespace tent
}  // namespace mooncake
