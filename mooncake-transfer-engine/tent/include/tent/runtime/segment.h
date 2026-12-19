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

#ifndef SEGMENT_H
#define SEGMENT_H

#include <glog/logging.h>
#include <netdb.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#include "tent/common/concurrent/rw_spinlock.h"
#include "tent/common/concurrent/thread_local_storage.h"
#include "tent/runtime/metastore.h"
#include "tent/rpc/rpc.h"
#include "tent/runtime/topology.h"
#include "tent/thirdparty/nlohmann/json.h"

namespace mooncake {
namespace tent {
using json = nlohmann::json;
using SegmentID = uint64_t;

struct DeviceDesc {
    std::string name;
    std::unordered_map<TransportType, std::string> transport_attrs;

    // backward compatilble
    uint32_t lid;
    std::string gid;

   public:
    NLOHMANN_DEFINE_TYPE_INTRUSIVE(DeviceDesc, name, lid, gid, transport_attrs);
};

struct Region {
    uint64_t size;
    std::string location;

   public:
    NLOHMANN_DEFINE_TYPE_INTRUSIVE(Region, size, location);
};

struct BufferDesc {
    uint64_t addr;
    uint64_t length;
    std::string location;
    std::vector<TransportType> transports;
    std::vector<Region> regions;
    std::unordered_map<TransportType, std::string> transport_attrs;
    // mutable elements
    int ref_count{0};

    // backward compatilble
    std::vector<uint32_t> rkey;
    std::string shm_path;
    std::string mnnvl_handle;
    std::vector<uint32_t> lkey;  // not uploaded, available in local only

    bool internal{false};
    // Local registration policy, deliberately excluded from JSON metadata.
    Permission permission{kGlobalReadWrite};
    // Local-only ownership token; copies in registry snapshots retain identity.
    std::shared_ptr<const uint8_t> mnnvl_host_pin;

   public:
    NLOHMANN_DEFINE_TYPE_INTRUSIVE(BufferDesc, addr, length, location,
                                   transports, regions, transport_attrs, rkey,
                                   shm_path, mnnvl_handle, internal);
};

struct FileBufferDesc {
    std::string path;
    uint64_t length;
    uint64_t offset;

   public:
    NLOHMANN_DEFINE_TYPE_INTRUSIVE(FileBufferDesc, path, length, offset);
};

struct MemorySegmentDesc {
    static constexpr size_t kLinearSearchThreshold = 4;

    Topology topology;
    std::unordered_map<std::string, std::string> device_attrs;
    std::vector<BufferDesc> buffers;
    std::vector<DeviceDesc> devices;

    // Transport-specific attributes (key-value pairs per transport type)
    // int maps to TransportType enum
    std::unordered_map<int, std::string> transport_attrs;

    // Runtime-only prefix-max-end index over `buffers` (excluded from JSON).
    // Valid only when buffers.size() > kLinearSearchThreshold, addresses are
    // non-decreasing, and no entry overflows uint64_t addition. Direct
    // mutations to `buffers` must call clearBufferIndex() or
    // rebuildBufferIndex() before indexed lookups.
    std::vector<uint64_t> buffer_prefix_max_end;
    uint64_t indexed_front_addr{0};
    uint64_t indexed_back_addr{0};
    uint64_t indexed_back_length{0};

   public:
    void clearBufferIndex() noexcept {
        buffer_prefix_max_end.clear();
        indexed_front_addr = 0;
        indexed_back_addr = 0;
        indexed_back_length = 0;
    }

    void rebuildBufferIndex() {
        clearBufferIndex();
        if (buffers.size() <= kLinearSearchThreshold) {
            return;
        }
        std::vector<uint64_t> prefix_max;
        prefix_max.reserve(buffers.size());
        uint64_t prev_addr = 0;
        uint64_t running_max = 0;
        for (size_t i = 0; i < buffers.size(); ++i) {
            const auto& entry = buffers[i];
            if (i > 0 && entry.addr < prev_addr) {
                return;
            }
            const uint64_t end = entry.addr + entry.length;
            if (end < entry.addr) {
                return;
            }
            prev_addr = entry.addr;
            running_max = std::max(running_max, end);
            prefix_max.push_back(running_max);
        }
        buffer_prefix_max_end = std::move(prefix_max);
        indexed_front_addr = buffers.front().addr;
        indexed_back_addr = buffers.back().addr;
        indexed_back_length = buffers.back().length;
    }

    bool hasValidBufferIndex() const noexcept {
        return !buffer_prefix_max_end.empty() &&
               buffer_prefix_max_end.size() == buffers.size() &&
               buffers.front().addr == indexed_front_addr &&
               buffers.back().addr == indexed_back_addr &&
               buffers.back().length == indexed_back_length;
    }

    // Get transport attributes for a specific transport type
    std::string& getTransportAttrs(int transport_type) {
        return transport_attrs[transport_type];
    }

    // Get transport attributes (const version)
    const std::string* getTransportAttrs(int transport_type) const {
        auto it = transport_attrs.find(transport_type);
        if (it != transport_attrs.end()) {
            return &it->second;
        }
        return nullptr;
    }
};

inline void to_json(json& j, const MemorySegmentDesc& m) {
    j = json{{"device_attrs", m.device_attrs},
             {"buffers", m.buffers},
             {"devices", m.devices},
             {"topology", m.topology.toString()},
             {"transport_attrs", m.transport_attrs}};
}

inline void from_json(const json& j, MemorySegmentDesc& m) {
    j.at("device_attrs").get_to(m.device_attrs);
    j.at("buffers").get_to(m.buffers);
    m.rebuildBufferIndex();
    j.at("devices").get_to(m.devices);
    if (j.contains("topology")) {
        auto s = j.at("topology").get<std::string>();
        m.topology.parse(s);
    }
    if (j.contains("transport_attrs")) {
        j.at("transport_attrs").get_to(m.transport_attrs);
    }
}

struct FileSegmentDesc {
    std::vector<FileBufferDesc> buffers;

   public:
    NLOHMANN_DEFINE_TYPE_INTRUSIVE(FileSegmentDesc, buffers);
};

enum class SegmentType { Memory, File };

inline void to_json(json& j, const SegmentType& t) {
    j = (t == SegmentType::Memory ? "memory" : "file");
}

inline void from_json(const json& j, SegmentType& t) {
    auto s = j.get<std::string>();
    if (s == "memory")
        t = SegmentType::Memory;
    else if (s == "file")
        t = SegmentType::File;
    else
        throw std::runtime_error("unknown segment type: " + s);
}

struct SegmentDesc {
    std::string name;
    SegmentType type;
    std::string machine_id;
    std::string rpc_server_addr;
    std::variant<MemorySegmentDesc, FileSegmentDesc> detail;

    // In dual-NIC setups (MC_RDMA_BIND_ADDRESS), the RDMA-reachable
    // address may differ from the TCP-routable segment name.  When
    // non-empty, NIC paths are constructed using this value instead
    // of `name`.
    std::string rdma_server_name;

   public:
    BufferDesc* findBuffer(uint64_t base, uint64_t length);
    DeviceDesc* findDevice(const std::string& name);
    const MemorySegmentDesc& getMemory() const {
        return std::get<MemorySegmentDesc>(detail);
    }

    // Returns the server name to use for NIC path construction.
    // Uses rdma_server_name when available, otherwise falls back
    // to name.
    const std::string& nicPathServerName() const {
        return rdma_server_name.empty() ? name : rdma_server_name;
    }
};

inline void to_json(json& j, const SegmentDesc& s) {
    j = json{{"name", s.name},
             {"type", s.type},
             {"machine_id", s.machine_id},
             {"rpc_server_addr", s.rpc_server_addr}};
    if (!s.rdma_server_name.empty()) {
        j["rdma_server_name"] = s.rdma_server_name;
    }
    if (s.type == SegmentType::Memory) {
        j["detail"] = std::get<MemorySegmentDesc>(s.detail);
    } else {
        j["detail"] = std::get<FileSegmentDesc>(s.detail);
    }
}

inline void from_json(const json& j, SegmentDesc& s) {
    j.at("name").get_to(s.name);
    j.at("type").get_to(s.type);
    j.at("machine_id").get_to(s.machine_id);
    j.at("rpc_server_addr").get_to(s.rpc_server_addr);
    if (j.contains("rdma_server_name")) {
        j.at("rdma_server_name").get_to(s.rdma_server_name);
    }
    if (s.type == SegmentType::Memory) {
        s.detail = j.at("detail").get<MemorySegmentDesc>();
    } else {
        s.detail = j.at("detail").get<FileSegmentDesc>();
    }
}

using SegmentDescRef = std::shared_ptr<SegmentDesc>;

// Coalesce a contiguous per-page NUMA probe into a small list of
// routing-hint Regions. Each bucket emits one Region carrying the bucket's
// majority NUMA label; receivers consume Region as a max-overlap NIC hint.
//
// Precondition: `entries` must tile the buffer as a gap-free, address-ordered
// sequence (as produced by Platform::getLocation). Passing a non-contiguous or
// unsorted vector still yields a monotonic byte offset and therefore mislabels
// the address space; sort/validate at the call site if a producer cannot
// guarantee this.
//
// Invariants: sum(out[i].size) == sum(entries[i].len), and ordering is
// preserved. The per-bucket NUMA label is the byte-weighted majority, so
// sub-bucket labels are deliberately lost -- this is a lossy routing hint, not
// a faithful copy of the fine-grained probe.
inline std::vector<Region> coalesceRegions(
    const std::vector<RangeLocation>& entries, size_t max_buckets = 128,
    size_t min_bucket_bytes = static_cast<size_t>(1) << 20) {
    std::vector<Region> out;
    if (entries.empty()) return out;

    size_t total = 0;
    for (auto& e : entries) total += e.len;
    size_t computed = max_buckets > 0 ? total / max_buckets +
                                            (total % max_buckets != 0 ? 1 : 0)
                                      : 0;
    // Defensive floor: bucket_bytes == 0 would loop forever / divide by zero.
    // Hit only when caller passes both min_bucket_bytes=0 and max_buckets=0.
    size_t bucket_bytes =
        std::max<size_t>(1, std::max(min_bucket_bytes, computed));

    std::vector<std::pair<std::string, size_t>> votes;
    size_t bucket = 0;

    auto add_vote = [&](const std::string& loc, size_t n) {
        for (auto& v : votes) {
            if (v.first == loc) {
                v.second += n;
                return;
            }
        }
        votes.emplace_back(loc, n);
    };
    auto flush = [&]() {
        if (bucket == 0) return;
        const std::string* best = nullptr;
        size_t best_n = 0;
        for (auto& v : votes) {
            // Strict > preserves "first-seen wins" on ties.
            if (v.second > best_n) {
                best_n = v.second;
                best = &v.first;
            }
        }
        out.push_back(Region{bucket, *best});
        votes.clear();
        bucket = 0;
    };

    for (auto& e : entries) {
        add_vote(e.location, e.len);
        bucket += e.len;
        if (bucket >= bucket_bytes) flush();
    }
    flush();
    return out;
}

}  // namespace tent
}  // namespace mooncake

#endif  // SEGMENT_H
