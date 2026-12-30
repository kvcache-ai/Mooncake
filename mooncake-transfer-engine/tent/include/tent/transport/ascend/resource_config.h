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

#ifndef TENT_ASCEND_RESOURCE_CONFIG_H_
#define TENT_ASCEND_RESOURCE_CONFIG_H_

#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

#include "tent/common/config.h"
#include "tent/runtime/segment.h"

namespace mooncake {
namespace tent {

constexpr int32_t kAscendDefaultTransferTimeoutMs = 10000;
constexpr int32_t kAscendDefaultBasePort = 20000;
constexpr size_t kAscendDefaultThreadPoolSize = 16;
constexpr size_t kAscendMaxThreadPoolSize = 32;
// Disconnect timeout used when aborting the HIXL sessions of a timed-out route.
// A caller-judged timeout must Disconnect the peer: HIXL never reports TIMEOUT
// itself and has no cancel API, and Disconnect is what aborts the in-flight
// device DMA of that peer.
constexpr int32_t kAscendTimeoutDisconnectMs = 1000;
constexpr const char* kDefaultLocalCommRes = R"({"version":"1.3"})";
constexpr const char* kHixlNameAttr = "hixl_name";
constexpr const char* kHixlNamesAttr = "hixl_names";
constexpr const char* kHixlPhysicalIdsAttr = "hixl_physical_ids";
constexpr const char* kHixlBootIdAttr = "hixl_boot_id";

struct AscendDirectOptions {
    int32_t transfer_timeout_ms = kAscendDefaultTransferTimeoutMs;
    int32_t base_port = kAscendDefaultBasePort;
    size_t thread_pool_size = kAscendDefaultThreadPoolSize;
    bool agent_mode = false;
    bool store_te_init = false;
    bool native_stream_wait = false;
    size_t completion_event_pool_capacity = 0;
    bool use_fabric_mem = false;
    bool use_shmem = false;
    bool standalone_pairwise = false;
    bool roce_mode = false;
    std::string rdma_tc;
    std::string rdma_sl;
    std::string local_comm_res = kDefaultLocalCommRes;
    std::string global_resource_config;
};

const char* GetAscendEnv(const char* primary, const char* fallback = nullptr);
bool ParseEnvEnabled(const char* name);
bool ParseEnvEnabled(const char* primary, const char* fallback);

// TE support for configuring HIXL's comm_resource_config.nic_topo_path in the
// (already role-resolved) GlobalResourceConfig: fills it from the custom
// topology path (topology/custom_json_path) when the HIXL option is empty.
// Rules:
//   - custom_topo_json empty                            -> returned unchanged
//   - nic_topo_path already set (flat or nested, string, non-empty)
//                                                       -> returned unchanged
//   - otherwise the custom topology path is written under the nested
//     "comm_resource_config" object when one exists (any stale flat key is
//     dropped), otherwise as the flat key
//     "comm_resource_config.nic_topo_path". An empty input yields a minimal
//     {"comm_resource_config.nic_topo_path":"..."} object.
// A non-empty but unparsable input is returned unchanged (HIXL rejects it).
std::string InjectNicTopoPathFromCustomTopoTent(
    const std::string& resolved_config, const std::string& custom_topo_json);

AscendDirectOptions LoadAscendDirectOptions(
    const std::shared_ptr<Config>& conf);

std::map<std::string, std::string> BuildHixlInitOptions(
    const AscendDirectOptions& options);

// RoCE/HCCS dataplane listen port. Distinct from the HIXL engine TCP name.
uint16_t HixlRoceListenPort(uint16_t hixl_port);

// Copy HIXL init options and set comm_resource_config.listen_port.
std::map<std::string, std::string> WithHixlListenPort(
    const std::map<std::string, std::string>& init, uint16_t listen_port);

std::string HostIpFromSegmentName(const std::string& segment_name);
std::string MakeHixlEngineName(const std::string& host_ip, uint16_t port);
uint16_t FindHixlListenPort(int32_t base_port, int32_t device_id,
                            const std::vector<uint16_t>& excluded_ports = {});

std::vector<std::string> ParseHixlNames(const MemorySegmentDesc& detail);
std::string ResolveRemoteHixlName(const MemorySegmentDesc& detail,
                                  uint64_t dest_addr);

// Resolves the destination engine's HIXL name for many requests that target one
// segment, for example the thousands of page requests of a page-granular
// batch. Construction parses the segment's hixl_names JSON and the per-buffer
// engine mapping once; Resolve() then only walks the small range table.
// Reparsing the JSON per request dominated submission for a peer segment that
// publishes many engines (for example the 16-engine segment holder of
// standalone mode).
class HixlNameResolver {
   public:
    HixlNameResolver() = default;
    explicit HixlNameResolver(const MemorySegmentDesc& detail);

    // HIXL engine name that owns dest_addr, or an empty string when the
    // segment publishes no engine name.
    const std::string& Resolve(uint64_t dest_addr) const;

    // Endpoint indices whose buffers cover the whole [dest, dest+length),
    // deduplicated in registration order (primary first). One published name
    // yields {0}. Empty means the caller should use Resolve() for the legacy
    // point match.
    void CoveringNameIndices(uint64_t dest_addr, size_t length,
                             std::vector<size_t>& out) const;
    std::vector<size_t> CoveringNameIndices(uint64_t dest_addr,
                                            size_t length) const;

    size_t NameCount() const { return names_.size(); }
    const std::string& NameAt(size_t index) const;
    int32_t PhysicalIdAt(size_t index) const;
    const std::string& BootId() const { return boot_id_; }
    // True when no two ranges partially overlap (any overlapping entries share
    // identical [begin, begin+length)), so every slice within a buffer covers
    // the exact same set of engine indices.
    bool HasUniformRanges() const { return uniform_ranges_; }

   private:
    struct BufferRange {
        uint64_t begin;
        uint64_t length;
        size_t name_idx;
    };

    std::vector<std::string> names_;
    std::vector<int32_t> physical_ids_;
    std::string boot_id_;
    std::vector<BufferRange> ranges_;
    bool uniform_ranges_{true};

    static const std::string empty_;
};

}  // namespace tent
}  // namespace mooncake

#endif  // TENT_ASCEND_RESOURCE_CONFIG_H_
