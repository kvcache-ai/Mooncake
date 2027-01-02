// Copyright 2025 KVCache.AI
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

#include "utils.h"

#include <gflags/gflags.h>
#include <numa.h>
#include <cctype>
#include <cstdio>
#include <charconv>
#include <iostream>
#include <optional>
#include <string_view>

#ifdef USE_XPU
#include "tent/runtime/platform.h"
#endif

DEFINE_string(seg_name, "", "Memory segment name for the local side");
DEFINE_string(seg_type, "DRAM",
              "Memory segment type for the target side: DRAM|VRAM "
              "(case-insensitive)");
DEFINE_string(
    seg_type_mix, "",
    "Comma-separated segment types for mixed DRAM+VRAM runs, e.g. "
    "\"dram,vram\". When set, target registers buffers of each listed type "
    "in one segment, and initiator threads round-robin across them so a "
    "single tebench process drives traffic over multiple memory types "
    "concurrently. Empty falls back to --seg_type. Select transports "
    "with --xport_type or MC_TENT_CONF.");
DEFINE_string(target_seg_name, "",
              "Target segment name for the initiator side. A comma-separated "
              "list enables multi-target initiator mode.");
DEFINE_string(
    op_type, "read",
    "Operation type to benchmark: read|write|mix|write_seed|read_verify");
DEFINE_bool(check_consistency, false,
            "Check one --write_layout without timing, or validate data "
            "with alternating WRITE/READ transfers; the latter reports "
            "op_type=mix regardless of --op_type=read|write|mix.");
DEFINE_uint64(total_buffer_size, 1UL << 30,
              "Total buffer size for testing (in bytes).");
DEFINE_uint64(start_block_size, 4096, "Start block size (in bytes).");
DEFINE_uint64(max_block_size, 1UL << 26, "Maximum block size (in bytes).");
DEFINE_uint64(start_batch_size, 1, "Start batch size (number of requests).");
DEFINE_uint64(max_batch_size, 1, "Maximum batch size (number of requests).");
DEFINE_int32(duration, 5, "Number of duration per test case.");
DEFINE_int32(warmup_ms, 1000,
             "Warmup time per test case in milliseconds (0 disables warmup).");
DEFINE_bool(cold_path, false,
            "Time engine init, buffer allocation and registration, segment "
            "open, the first transfers and unregistration once, print them "
            "as one [cold] line per process and exit. Uses the start block "
            "and batch sizes and one thread, or one thread per target when "
            "--target_seg_name lists several.");
DEFINE_int32(cold_connected_targets, 0,
             "With --cold_path and several targets: connect to the first N "
             "targets beforehand and report their transfer latency before and "
             "while the others connect (0 connects to all targets at once).");
DEFINE_uint64(cold_start_at_ms, 0,
              "With --cold_path: wait until this Unix time in milliseconds "
              "before the first transfers, so that several initiator "
              "processes connect at the same time (0 does not wait).");
DEFINE_int32(start_num_threads, 1,
             "Start number of concurrent worker threads.");
DEFINE_int32(max_num_threads, 1,
             "Maximum number of concurrent worker threads.");
DEFINE_uint64(target_offset, 0,
              "Base offset added to every target buffer address. Useful when "
              "multiple initiator processes share one target segment.");
DEFINE_uint64(
    target_range_size, 0,
    "Per-initiator target range size. 0 disables range validation; "
    "non-zero requires every target address to stay inside the range.");
DEFINE_string(target_access, "fixed",
              "Target offset of each operation within the thread's window: "
              "fixed (same offset every time) or random (a random "
              "operation-aligned slot, never the previous one). Rewriting one "
              "SSD block back to back can be far slower than writing "
              "different blocks; random avoids that.");
DEFINE_uint64(target_window_size, 0,
              "Bytes of target each thread spreads its operations over, e.g. "
              "file size / thread count. Requires --target_access=random "
              "and a multiple of 4096. Threads' windows do not overlap. 0 "
              "uses the largest operation span, which is also the minimum.");
DEFINE_string(addr_layout, "",
              "Per-batch address layout: \"\"|contiguous (default), "
              "uniform:<N>, skewed:<N>, random:<N>[:<seed>], or "
              "comma-separated run lengths summing to batch_size. Adjacent "
              "runs are separated by one empty block.");
DEFINE_string(write_layout, "",
              "Initiator CSV file: source_offset,target_offset,length in "
              "bytes per line, one fixed WRITE batch instead of a sweep.");
DEFINE_string(
    qos_classes, "",
    "QoS classes as name:threads:slo_us:weight[:isolated_gbps],...; "
    "enables per-class QoS metrics and requires a fixed thread count.");
DEFINE_string(qos_classes_json, "",
              "QoS classes as a JSON array of objects with name, threads, "
              "slo_us, weight, and optional isolated_gbps fields.");
DEFINE_string(
    workload_classes_json, "",
    "Mixed traffic classes as a JSON array with name, threads, block_size, "
    "batch_size, intent_type, slo_us, weight, and optional deadline_us and "
    "isolated_gbps fields. Overrides the block/batch sweep.");
DEFINE_double(qos_link_capacity_gbps, 0.0,
              "Link capacity in GB/s for total utilization (0 reports N/A).");
DEFINE_string(qos_output_jsonl, "",
              "Append versioned QoS metric records to this JSONL file.");
DEFINE_string(result_output_jsonl, "",
              "Append versioned benchmark result records, including "
              "per-target metrics, to this JSONL file.");
DEFINE_string(
    split_output_jsonl, "",
    "Initiator only: append one JSONL line per transfer with submit_us, "
    "wait_us, and polls. Empty (default) disables the log: no extra timers "
    "and no I/O. Enable to split Avg Tx into submit vs completion wait.");
DEFINE_uint64(request_interval_us, 0,
              "Per-thread delay before issuing each transfer batch, in "
              "microseconds. 0 disables pacing. Closed loop: the wait starts "
              "after the previous transfer completes, so each thread issues "
              "at most 1 / (interval + transfer latency) requests per "
              "second. The wait busy-yields, so a pacing thread may keep "
              "a core occupied.");
DEFINE_uint64(deadline_us, 0,
              "tent only: relative per-transfer deadline in microseconds for "
              "tight worker threads (0 disables deadline tagging); cannot be "
              "combined with --workload_classes_json.");
DEFINE_int32(deadline_tight_threads, 0,
             "tent only: workers [0, N) that carry --deadline_us; remaining "
             "workers have no deadline; cannot be combined with "
             "--workload_classes_json.");
DEFINE_bool(deadline_bw_arbitration, false,
            "tent only: enable deadline-aware RDMA bandwidth arbitration.");
DEFINE_int32(local_gpu_id, 0,
             "Local device ordinal for VRAM, -1 for all visible devices. "
             "Selects an MLU or XPU device with --backend=tent in USE_MLU "
             "or USE_XPU builds.");
DEFINE_int32(local_numa_id, -1,
             "tent only: NUMA node for local DRAM buffers (including "
             "--seg_type_mix). -1 allocates on all configured nodes; "
             "a non-negative ID allocates one buffer on that node.");
DEFINE_int32(target_gpu_id, 0,
             "Offset for round-robin assignment across target buffers; "
             "-1 uses 0.");
DEFINE_string(metadata_type, "p2p",
              "Type of metadata service: p2p|etcd|redis|http");
DEFINE_string(metadata_url_list, "",
              "List of metadata service URLs, comma-separated.");
DEFINE_int32(
    rpc_server_port, 0,
    "RPC server port used for p2p metadata service (0 = auto-select).");
DEFINE_string(xport_type, "",
              "Transport type: "
              "rdma|tcp|hp_tcp|shm|mnnvl|nvlink|gds|iouring|ub|sunrise_link|"
              "mpcomm|flagcx|efa|fabric");
DEFINE_string(backend, "tent",
              "Transport backend: classic|tent|nixl (nixl needs "
              "-DENABLE_NIXL_BENCH=ON)");
DEFINE_bool(use_hugepage, false,
            "classic DRAM: SHM allocates on hugetlbfs; RDMA allocates with "
            "MAP_HUGETLB so ibv_reg_mr does not explode NIC PTEs on 4K pages. "
            "Length must be a multiple of hugepage_size. No 4K fallback.");
DEFINE_string(hugepage_size, "0",
              "Hugepage size: 2MB, 512MB, or 1GB (same as "
              "MC_STORE_HUGEPAGE_SIZE), or the size in bytes "
              "(2097152, 536870912, 1073741824). "
              "0 defaults to 2MB when --use_hugepage is set.");
DEFINE_string(
    hugetlbfs_path, "",
    "classic shm hugepage mount. Empty uses the size-specific "
    "default (/dev/hugepages, /dev/hugepages-512M, /dev/hugepages-1G).");
DEFINE_bool(notifi, false,
            "Enable RDMA notification for performance measurement.");
DEFINE_string(tent_transport_hint, "unspec",
              "tent only: per-request transport_hint. "
              "unspec|rdma|tcp|hp_tcp|shm|nvlink|gds|io_uring|mnnvl|ascend|"
              "ub|sunrise_link|mpcomm|fabric");
DEFINE_bool(nixl_reuse_xfer, false,
            "nixl only: create each thread's request once and repost it, "
            "timing only post and completion");
DEFINE_string(tent_intent_type, "unspec",
              "tent only: intent_type attached to every benchmark request. "
              "unspec|foreground_get|background_prefetch|migration|checkpoint|"
              "weight_loading|staging_internal");

namespace mooncake {
namespace tent {
std::string XferBenchConfig::seg_name;
std::string XferBenchConfig::seg_type;
std::string XferBenchConfig::seg_type_mix;
std::string XferBenchConfig::target_seg_name;
std::string XferBenchConfig::op_type;
bool XferBenchConfig::check_consistency = false;

size_t XferBenchConfig::total_buffer_size = 0;
size_t XferBenchConfig::start_block_size = 0;
size_t XferBenchConfig::max_block_size = 0;
size_t XferBenchConfig::start_batch_size = 0;
size_t XferBenchConfig::max_batch_size = 0;
int XferBenchConfig::duration = 0;
int XferBenchConfig::warmup_ms = 1000;
bool XferBenchConfig::cold_path = false;
int XferBenchConfig::cold_connected_targets = 0;
uint64_t XferBenchConfig::cold_start_at_ms = 0;
int XferBenchConfig::max_num_threads = 0;
int XferBenchConfig::start_num_threads = 0;
size_t XferBenchConfig::target_offset = 0;
size_t XferBenchConfig::target_range_size = 0;
std::string XferBenchConfig::target_access;
size_t XferBenchConfig::target_window_size = 0;
std::string XferBenchConfig::addr_layout;
std::string XferBenchConfig::write_layout;
std::string XferBenchConfig::qos_classes;
std::string XferBenchConfig::qos_classes_json;
std::string XferBenchConfig::workload_classes_json;
double XferBenchConfig::qos_link_capacity_gbps = 0.0;
std::string XferBenchConfig::qos_output_jsonl;
std::string XferBenchConfig::result_output_jsonl;
std::string XferBenchConfig::split_output_jsonl;
uint64_t XferBenchConfig::request_interval_us = 0;
uint64_t XferBenchConfig::deadline_us = 0;
int XferBenchConfig::deadline_tight_threads = 0;
bool XferBenchConfig::deadline_bw_arbitration = false;

std::string XferBenchConfig::metadata_type;
std::string XferBenchConfig::metadata_url_list;
int XferBenchConfig::rpc_server_port = 0;
std::string XferBenchConfig::xport_type;
std::string XferBenchConfig::backend;
bool XferBenchConfig::use_hugepage = false;
size_t XferBenchConfig::hugepage_size = 0;
std::string XferBenchConfig::hugetlbfs_path;
bool XferBenchConfig::notifi = false;
bool XferBenchConfig::nixl_reuse_xfer = false;
std::string XferBenchConfig::tent_transport_hint;
std::string XferBenchConfig::tent_intent_type;

int XferBenchConfig::local_gpu_id = 0;
int XferBenchConfig::local_numa_id = -1;
int XferBenchConfig::target_gpu_id = 0;

namespace {

std::string_view trimFlag(std::string_view text) {
    while (!text.empty() &&
           std::isspace(static_cast<unsigned char>(text.front()))) {
        text.remove_prefix(1);
    }
    while (!text.empty() &&
           std::isspace(static_cast<unsigned char>(text.back()))) {
        text.remove_suffix(1);
    }
    return text;
}

bool equalsIgnoreCase(std::string_view a, std::string_view b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) {
        unsigned char ca = static_cast<unsigned char>(a[i]);
        unsigned char cb = static_cast<unsigned char>(b[i]);
        if (ca >= 'A' && ca <= 'Z')
            ca = static_cast<unsigned char>(ca - 'A' + 'a');
        if (cb >= 'A' && cb <= 'Z')
            cb = static_cast<unsigned char>(cb - 'A' + 'a');
        if (ca != cb) return false;
    }
    return true;
}

// Store labels 2MB/512MB/1GB, or a raw byte count. Empty/"0" → 0.
std::optional<size_t> parseHugepageSizeFlag(std::string_view raw) {
    raw = trimFlag(raw);
    if (raw.empty() || raw == "0") return 0;
    if (equalsIgnoreCase(raw, "2MB")) return 2ULL << 20;
    if (equalsIgnoreCase(raw, "512MB")) return 512ULL << 20;
    if (equalsIgnoreCase(raw, "1GB")) return 1ULL << 30;
    size_t bytes = 0;
    const auto* first = raw.data();
    const auto* last = raw.data() + raw.size();
    const auto [ptr, ec] = std::from_chars(first, last, bytes);
    if (ec == std::errc{} && ptr == last) return bytes;
    return std::nullopt;
}

}  // namespace

void XferBenchConfig::loadFromFlags() {
    // Case-insensitive, as TENT already accepted "dram"/"vram"; the backends
    // compare against "DRAM"/"VRAM".
    seg_type = FLAGS_seg_type;
    for (auto& c : seg_type)
        c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
    seg_type_mix = FLAGS_seg_type_mix;
    seg_name = FLAGS_seg_name;
    target_seg_name = FLAGS_target_seg_name;
    op_type = FLAGS_op_type;
    check_consistency = FLAGS_check_consistency;

    total_buffer_size = FLAGS_total_buffer_size;
    start_block_size = FLAGS_start_block_size;
    max_block_size = FLAGS_max_block_size;
    start_batch_size = FLAGS_start_batch_size;
    max_batch_size = FLAGS_max_batch_size;
    start_num_threads = FLAGS_start_num_threads;
    max_num_threads = FLAGS_max_num_threads;
    target_offset = FLAGS_target_offset;
    target_range_size = FLAGS_target_range_size;
    target_access = FLAGS_target_access;
    target_window_size = FLAGS_target_window_size;
    addr_layout = FLAGS_addr_layout;
    write_layout = FLAGS_write_layout;
    qos_classes = FLAGS_qos_classes;
    qos_classes_json = FLAGS_qos_classes_json;
    workload_classes_json = FLAGS_workload_classes_json;
    qos_link_capacity_gbps = FLAGS_qos_link_capacity_gbps;
    qos_output_jsonl = FLAGS_qos_output_jsonl;
    result_output_jsonl = FLAGS_result_output_jsonl;
    split_output_jsonl = FLAGS_split_output_jsonl;
    request_interval_us = FLAGS_request_interval_us;
    deadline_us = FLAGS_deadline_us;
    deadline_tight_threads = FLAGS_deadline_tight_threads;
    deadline_bw_arbitration = FLAGS_deadline_bw_arbitration;
    duration = FLAGS_duration;
    warmup_ms = FLAGS_warmup_ms;
    cold_path = FLAGS_cold_path;
    cold_connected_targets = FLAGS_cold_connected_targets;
    cold_start_at_ms = FLAGS_cold_start_at_ms;

    metadata_type = FLAGS_metadata_type;
    metadata_url_list = FLAGS_metadata_url_list;
    rpc_server_port = FLAGS_rpc_server_port;

    xport_type = FLAGS_xport_type;
    backend = FLAGS_backend;
    use_hugepage = FLAGS_use_hugepage;
    const auto parsed_hp = parseHugepageSizeFlag(FLAGS_hugepage_size);
    hugepage_size = parsed_hp.value_or(static_cast<size_t>(-1));
    hugetlbfs_path = FLAGS_hugetlbfs_path;
    notifi = FLAGS_notifi;
    nixl_reuse_xfer = FLAGS_nixl_reuse_xfer;
    tent_transport_hint = FLAGS_tent_transport_hint;
    tent_intent_type = FLAGS_tent_intent_type;

    local_gpu_id = FLAGS_local_gpu_id;
    local_numa_id = FLAGS_local_numa_id;
    target_gpu_id = FLAGS_target_gpu_id;
}

bool XferBenchConfig::validateLocalNuma(std::string& error) {
    error.clear();
    if (local_numa_id == -1) return true;
    if (local_numa_id < -1) {
        error = "--local_numa_id must be -1 or a non-negative NUMA node ID";
        return false;
    }
    if (backend != "tent") {
        error = "--local_numa_id requires --backend=tent";
        return false;
    }
    auto types = splitCommaSeparated(seg_type_mix);
    if (types.empty()) types.push_back(seg_type);
    if (std::none_of(types.begin(), types.end(), [](const auto& type) {
            return equalsIgnoreCase(type, "dram");
        })) {
        error = "--local_numa_id requires DRAM in --seg_type or --seg_type_mix";
        return false;
    }
    std::vector<int> nodes;
    return resolveDramNumaNodes(nodes, error);
}

bool selectDramNumaNodes(int local_numa_id, bool numa_ok, int max_node,
                         const std::function<bool(int)>& usable,
                         std::vector<int>& nodes, std::string& error) {
    error.clear();
    nodes.clear();
    if (local_numa_id < -1) {
        error = "--local_numa_id must be -1 or a non-negative NUMA node ID";
        return false;
    }
    if (local_numa_id == -1) {
        if (!numa_ok) {
            nodes.push_back(0);
            return true;
        }
        for (int n = 0; n <= max_node; ++n) {
            if (usable(n)) nodes.push_back(n);
        }
        if (nodes.empty()) {
            error = "no NUMA node with memory is available for DRAM buffers";
            return false;
        }
        return true;
    }
    // Check node IDs, not the node count: NUMA IDs can be sparse. This does
    // not assert Fabric capability, which remains the transport's job.
    if (!numa_ok || local_numa_id > max_node || !usable(local_numa_id)) {
        error = "--local_numa_id=" + std::to_string(local_numa_id) +
                " is not an available NUMA node with host memory";
        return false;
    }
    nodes.push_back(local_numa_id);
    return true;
}

bool XferBenchConfig::resolveDramNumaNodes(std::vector<int>& nodes,
                                           std::string& error) {
    const bool numa_ok = numa_available() >= 0;
    // numa_all_nodes_ptr is the set this process may allocate from, so it
    // honors cpuset.mems and numactl --membind.
    auto usable = [](int n) {
        return numa_all_nodes_ptr &&
               numa_bitmask_isbitset(numa_all_nodes_ptr, n) &&
               numa_node_size64(n, nullptr) > 0;
    };
    return selectDramNumaNodes(local_numa_id, numa_ok,
                               numa_ok ? numa_max_node() : -1, usable, nodes,
                               error);
}

const std::vector<double>& XferMetricStats::sortedSamples() const {
    if (!sorted_valid) {
        sorted_samples = samples;
        std::sort(sorted_samples.begin(), sorted_samples.end());
        sorted_valid = true;
    }
    return sorted_samples;
}

double XferMetricStats::percentile(double p) const {
    if (samples.empty()) return 0.0;
    if (p <= 0) return min();
    if (p >= 100) return max();
    const std::vector<double>& sorted = sortedSamples();
    double rank = (p / 100.0) * (sorted.size() - 1);
    size_t idx = static_cast<size_t>(rank);
    double frac = rank - idx;
    if (idx + 1 < sorted.size()) {
        return sorted[idx] * (1.0 - frac) + sorted[idx + 1] * frac;
    } else {
        return sorted[idx];
    }
}

static std::vector<std::pair<std::string, std::string>>& coldPhases() {
    static std::vector<std::pair<std::string, std::string>> phases;
    return phases;
}

void recordColdPhase(const std::string& name, double us) {
    if (!XferBenchConfig::cold_path) return;
    char value[64];
    std::snprintf(value, sizeof(value), "%.1f", us);
    coldPhases().emplace_back(name, value);
}

void recordColdPhaseNs(const std::string& name, uint64_t ns) {
    recordColdPhase(name, static_cast<double>(ns) / kNanosecondsPerMicrosecond);
}

void recordColdCount(const std::string& name, uint64_t count) {
    if (!XferBenchConfig::cold_path) return;
    coldPhases().emplace_back(name, std::to_string(count));
}

void clearColdPhases() { coldPhases().clear(); }

std::string coldPhaseLine(const std::string& role) {
    std::string out = "[cold] role=" + role;
    for (const auto& [name, value] : coldPhases()) {
        out += " " + name + "=" + value;
    }
    return out;
}

void printStatsHeader() {
    // clang-format off
    std::cout << std::left
              << std::setw(14) << "BlkSize (B)"
              << std::setw(8) << "Batch"
              << std::setw(14) << "BW (GB/s)"
              << std::setw(18) << "Avg Inst GB/s"
              << std::setw(14) << "Avg Lat (us)"
              << std::setw(14) << "Avg Tx (us)"
              << std::setw(14) << "P99 Tx (us)"
              << std::setw(14) << "P999 Tx (us)"
              << std::endl;
    std::cout << std::string(160, '-') << std::endl;
    // clang-format on
}

void printStats(size_t block_size, size_t batch_size,
                const XferBenchStats& stats, int num_threads,
                uint64_t layout_payload) {
    size_t total_data_transferred = 0;
    double avg_latency = 0, throughput_gb = 0;
    auto num_ops = stats.transfer_duration.count();
    double total_duration = stats.total_duration.avg();
    total_data_transferred =
        layout_payload ? checkedMul(layout_payload, num_ops, "layout bytes")
                       : block_size * batch_size * num_ops;
    // An empty run (e.g. --duration=0) keeps its row, with zero rates.
    if (num_ops != 0) avg_latency = (total_duration * num_threads / num_ops);
    if (total_duration > 0)
        throughput_gb =
            (((double)total_data_transferred / (1000 * 1000 * 1000)) /
             (total_duration / 1e6));  // In GB/Sec
    const double avg_instant_gbps = stats.instant_bandwidth.avg();

    // Tabulate print with fixed width for each string
    // clang-format off
    std::cout << std::left << std::fixed << std::setprecision(6)
              << std::setw(14) << (layout_payload ? "explicit" : std::to_string(block_size))
              << std::setw(8)  << batch_size
              << std::setw(14) << throughput_gb
              << std::setw(18) << avg_instant_gbps
              << std::setprecision(1)
              << std::setw(14) << avg_latency
              << std::setw(14) << stats.transfer_duration.avg()
              << std::setw(14) << stats.transfer_duration.p99()
              << std::setw(14) << stats.transfer_duration.p999()
              << std::endl;
    // clang-format on
}

void printDeadlineGroupStats(const char* group, size_t block_size,
                             size_t batch_size, const XferBenchStats& stats,
                             int num_threads, uint64_t deadline_us) {
    if (num_threads <= 0 || stats.transfer_duration.count() == 0) return;
    const double duration_s = stats.total_duration.avg() / 1e6;
    const double bytes = static_cast<double>(block_size) * batch_size *
                         stats.transfer_duration.count();
    const double throughput_gbs = bytes / 1e9 / duration_s;
    std::cout << "  [deadline-" << group << "] threads=" << num_threads;
    if (deadline_us != 0) std::cout << " deadline_us=" << deadline_us;
    std::cout << " operations=" << stats.transfer_duration.count()
              << " throughput=" << std::fixed << std::setprecision(6)
              << throughput_gbs << " GB/s" << std::endl;
}

std::vector<std::string> splitCommaSeparated(const std::string& value) {
    std::vector<std::string> result;
    std::stringstream ss(value);
    std::string token;
    while (std::getline(ss, token, ',')) {
        const size_t begin = token.find_first_not_of(" \t\r\n");
        if (begin == std::string::npos) continue;
        const size_t end = token.find_last_not_of(" \t\r\n");
        result.push_back(token.substr(begin, end - begin + 1));
    }
    return result;
}

uint8_t stableDataSeed(uint64_t target_addr) {
    uint64_t value = target_addr;
    value ^= value >> 33;
    value *= 0xff51afd7ed558ccdULL;
    value ^= value >> 33;
    uint8_t seed = static_cast<uint8_t>(value);
    return seed == 0 ? 1 : seed;
}

#ifdef USE_XPU
bool isXpuMemory(void* ptr) {
    return Platform::getLoader().getMemoryType(ptr) == MTYPE_XPU;
}

void copyXpuData(void* dst, void* src, size_t length) {
    auto status = Platform::getLoader().copy(dst, src, length);
    LOG_ASSERT(status.ok()) << "XPU copy failed: " << status.ToString();
}
#endif

}  // namespace tent
}  // namespace mooncake
