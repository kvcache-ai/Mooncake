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

#ifndef TOPOLOGY_H
#define TOPOLOGY_H

#include <glog/logging.h>
#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>  // Ubuntu
#else
#include <json/json.h>  // CentOS
#endif
#include <netdb.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "common.h"

namespace mooncake {
struct TopologyEntry {
    std::string name;
    std::vector<std::string> preferred_hca;
    std::vector<std::string> avail_hca;

    bool operator==(const TopologyEntry &other) const = default;

    Json::Value toJson() const {
        Json::Value matrix(Json::arrayValue);
        Json::Value hca_list(Json::arrayValue);
        for (auto &hca : preferred_hca) {
            hca_list.append(hca);
        }
        matrix.append(hca_list);
        hca_list.clear();
        for (auto &hca : avail_hca) {
            hca_list.append(hca);
        }
        matrix.append(hca_list);
        return matrix;
    }
};

struct CudaHcaCandidate {
    std::string name;
    std::string pci_root;
    int pci_distance = -1;
    bool same_numa = false;
};

// Select preferred_hca / avail_hca for one GPU. Same-NUMA HCAs take priority
// when any exist. When `gpu_pci_root` is non-empty and every candidate HCA has
// a non-empty PCI root different from `gpu_pci_root`, prefer candidate HCAs
// whose Data Direct root matches `gpu_pci_root` before falling back to minimum
// `pci_distance`.
TopologyEntry buildCudaTopologyEntry(
    const std::string &gpu_name, const std::string &gpu_pci_root,
    const std::vector<CudaHcaCandidate> &all_hca,
    const std::function<const std::map<std::string, std::string> &()>
        &get_data_direct_roots = {});

using TopologyMatrix =
    std::unordered_map<std::string /* storage type */, TopologyEntry>;

class Topology {
   public:
    Topology();

    ~Topology();

    bool empty() const;

    void clear();

    int discover() {
        std::vector<std::string> filter;
        return discover(filter);
    }

    // exclude_efa drops AWS EFA NICs. They are verbs devices too, but only
    // expose SRD, so the RDMA transport (RC QPs) cannot use them. RDMA
    // auto-discovery sets it; callers setting up the EFA transport must not.
    int discover(const std::vector<std::string> &filter,
                 bool exclude_efa = false);

    int parse(const std::string &topology_json);

    // Parses a local topology, keeping only HCAs whose names appear in
    // device_filter. Each entry keeps its preferred/avail order. An empty
    // filter keeps every HCA, the same as parse(topology_json).
    int parse(const std::string &topology_json,
              const std::vector<std::string> &device_filter);

    int disableDevice(const std::string &device_name);

    std::string toString() const;

    Json::Value toJson() const;

    bool operator==(const Topology &other) const;
    bool operator!=(const Topology &other) const { return !(*this == other); }

    // If `device_filter` is set, only the devices it accepts are selectable;
    // the selection rule then applies to them. With every device accepted, or
    // without `device_filter`, the result is unchanged. Returns
    // ERR_DEVICE_NOT_FOUND when the entry is absent or empty, and
    // ERR_ADDRESS_NOT_REGISTERED when it exists but `device_filter` rejects
    // all of its devices, so callers can tell the two apart before falling
    // back to another entry.
    int selectDevice(const std::string storage_type, int retry_count = 0,
                     const std::function<bool(int)> &device_filter = {});
    int selectDevice(const std::string storage_type, std::string_view hint,
                     int retry_count = 0);
    // With a peer-affinity mapping for local_hca, `device_filter` applies to
    // the mapped devices only and never falls back to the whole entry.
    int selectDeviceByLocalHca(
        const std::string storage_type, std::string_view local_hca,
        int retry_count = 0,
        const std::function<bool(int)> &device_filter = {});

    // Resolve a named HCA in one topology entry without applying fallback
    // selection. Returns ERR_DEVICE_NOT_FOUND when either the entry or HCA is
    // absent. This lets callers explicitly try a location and then wildcard.
    int getDeviceIndex(const std::string &storage_type,
                       std::string_view device_name) const;

    TopologyMatrix getMatrix() const { return matrix_; }

    const std::vector<std::string> &getHcaList() const { return hca_list_; }

    // False when first attempts pick at random (MC_PATH_ROUNDROBIN=0).
    bool isRoundRobin() const { return use_round_robin_; }

    // For a refetched peer descriptor, whose newly parsed topology would
    // otherwise start from its first HCA again.
    void continueRoundRobinFrom(const Topology &previous) {
        round_robin_counter_ = previous.round_robin_counter_;
    }

   private:
    int resolve();

   private:
    TopologyMatrix matrix_;
    std::vector<std::string> hca_list_;
    bool use_round_robin_;

    // Counts first-attempt picks. Every topology has its own counter because a
    // submission picks from two, the local one and the peer's. If both advanced
    // one counter, each pick would only reach part of the HCAs whenever the
    // number of advances per submission shares a factor with the HCA count.
    struct RoundRobinCounter {
        std::atomic<uint32_t> value{0};
        RoundRobinCounter() = default;
        RoundRobinCounter(const RoundRobinCounter &other)
            : value(other.value.load(std::memory_order_relaxed)) {}
        RoundRobinCounter &operator=(const RoundRobinCounter &other) {
            value.store(other.value.load(std::memory_order_relaxed),
                        std::memory_order_relaxed);
            return *this;
        }
        // The next index among `count` equally ranked HCAs.
        size_t next(size_t count) {
            if (count == 1) return 0;
            return value.fetch_add(1, std::memory_order_relaxed) % count;
        }
    };
    RoundRobinCounter round_robin_counter_;

    struct ResolvedTopologyEntry {
        std::vector<int> preferred_hca;
        std::vector<int> avail_hca;
        // Maps for efficient name-to-index lookup
        std::unordered_map<std::string, int> preferred_hca_name_to_index_map_;
        std::unordered_map<std::string, int> avail_hca_name_to_index_map_;

        // Helper method for efficient name-to-index lookup
        int getHcaIndex(const std::string &hca_name) const {
            // First try to find in preferred HCA map
            auto it = preferred_hca_name_to_index_map_.find(hca_name);
            if (it != preferred_hca_name_to_index_map_.end()) {
                return it->second;
            }

            // Then try to find in available HCA map
            it = avail_hca_name_to_index_map_.find(hca_name);
            return (it != avail_hca_name_to_index_map_.end()) ? it->second : -1;
        }
    };
    std::unordered_map<std::string /* storage type */, ResolvedTopologyEntry>
        resolved_matrix_;
    std::unordered_map<std::string /* local HCA */,
                       std::unordered_map<std::string /* storage type */,
                                          std::vector<int> /* peer HCA ids */>>
        resolved_hca_peer_affinity_by_local_;
};

// For each location in `matrix` (e.g. "cuda:3"), the indices into
// `device_names` of its preferred HCAs, in preference order and without
// duplicates. `device_names` is the transport's opened device list, so an
// index names both the NIC and its slot in a buffer's lkey/rkey arrays.
// Preferred HCAs absent from `device_names` are skipped; a location left with
// none is omitted rather than mapped to an empty vector.
std::unordered_map<std::string, std::vector<size_t>> buildPreferredNicIndexMap(
    const TopologyMatrix &matrix, const std::vector<std::string> &device_names);

}  // namespace mooncake

#endif  // TOPOLOGY_H
