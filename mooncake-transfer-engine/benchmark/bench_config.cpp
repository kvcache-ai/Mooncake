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

// common.h must precede tent/common/types.h (via bench_config.h), which
// #defines LOCAL_SEGMENT_ID.
#include "common.h"
#include "bench_config.h"

#include <algorithm>
#include <charconv>
#include <cmath>
#include <limits>
#include <numeric>
#include <random>
#include <sstream>
#include <string_view>

namespace mooncake {
namespace tent {

namespace {

bool fail(std::string* error, std::string message) {
    if (error) *error = std::move(message);
    return false;
}

bool parseUint64(std::string_view text, uint64_t* value) {
    const auto begin = text.find_first_not_of(" \t");
    if (begin == std::string_view::npos) return false;
    text = text.substr(begin, text.find_last_not_of(" \t") - begin + 1);
    const char* end = text.data() + text.size();
    const auto [ptr, ec] = std::from_chars(text.data(), end, *value);
    return ec == std::errc{} && ptr == end;
}

std::vector<std::string_view> split(std::string_view text, char delim) {
    std::vector<std::string_view> parts;
    size_t pos = 0;
    while (true) {
        const size_t next = text.find(delim, pos);
        parts.push_back(text.substr(pos, next - pos));
        if (next == std::string_view::npos) return parts;
        pos = next + 1;
    }
}

bool parseRunLengths(std::string_view spec, uint64_t batch_size,
                     std::vector<uint64_t>* lengths, std::string* error) {
    uint64_t sum = 0;
    for (std::string_view token : split(spec, ',')) {
        uint64_t len = 0;
        if (!parseUint64(token, &len) || len == 0)
            return fail(error, "invalid --addr_layout run length '" +
                                   std::string(token) + "'");
        if (len > batch_size - sum)
            return fail(error, "--addr_layout run lengths exceed batch_size " +
                                   std::to_string(batch_size));
        sum += len;
        lengths->push_back(len);
    }
    if (sum != batch_size)
        return fail(error, "--addr_layout run lengths must sum to batch_size " +
                               std::to_string(batch_size));
    return true;
}

std::vector<uint64_t> randomRuns(uint64_t batch_size, uint64_t runs,
                                 uint64_t seed) {
    std::vector<uint64_t> cuts(batch_size - 1);
    std::iota(cuts.begin(), cuts.end(), 1);
    std::mt19937_64 rng(seed);
    for (uint64_t i = 0; i + 1 < runs; ++i)
        std::swap(cuts[i], cuts[i + rng() % (cuts.size() - i)]);
    cuts.resize(runs - 1);
    std::sort(cuts.begin(), cuts.end());
    cuts.push_back(batch_size);
    std::vector<uint64_t> lengths;
    uint64_t prev = 0;
    for (uint64_t cut : cuts) {
        lengths.push_back(cut - prev);
        prev = cut;
    }
    return lengths;
}

bool parseRuns(std::string_view spec, uint64_t batch_size,
               std::vector<uint64_t>* lengths, std::string* error) {
    if (spec.empty() || spec == "contiguous") {
        lengths->assign(1, batch_size);
        return true;
    }
    if (spec.find(',') != std::string_view::npos)
        return parseRunLengths(spec, batch_size, lengths, error);
    const auto parts = split(spec, ':');
    uint64_t runs = 0;
    uint64_t seed = 0;
    const bool ok_arity =
        (parts.size() == 2) || (parts.size() == 3 && parts[0] == "random" &&
                                parseUint64(parts[2], &seed));
    if (!ok_arity || !parseUint64(parts[1], &runs) || runs == 0 ||
        runs > batch_size) {
        return fail(error, "invalid --addr_layout '" + std::string(spec) +
                               "' for batch_size " +
                               std::to_string(batch_size));
    }
    if (parts[0] == "uniform") {
        lengths->assign(runs, batch_size / runs);
        for (uint64_t i = 0; i < batch_size % runs; ++i) ++(*lengths)[i];
    } else if (parts[0] == "skewed") {
        lengths->assign(runs, 1);
        (*lengths)[0] = batch_size - (runs - 1);
    } else if (parts[0] == "random") {
        *lengths = randomRuns(batch_size, runs, seed);
    } else {
        return fail(error, "unknown --addr_layout shape '" +
                               std::string(parts[0]) + "'");
    }
    return true;
}

template <typename T>
bool validateSweepBounds(const char* name, T start, T max, std::string* error) {
    if (start <= 0) {
        return fail(error,
                    std::string("--start_") + name + " must be positive");
    }
    if (start > max) {
        std::ostringstream os;
        os << "--start_" << name << " (" << start << ") must not exceed --max_"
           << name << " (" << max << ")";
        return fail(error, os.str());
    }
    // The sweep doubles the value while it is <= max, so 2 * max must fit.
    const T limit = std::numeric_limits<T>::max() / 2;
    if (max > limit) {
        std::ostringstream os;
        os << "--max_" << name << " (" << max << ") must be at most " << limit;
        return fail(error, os.str());
    }
    return true;
}

bool validateHugepage(std::string* error) {
    if (XferBenchConfig::backend != "classic" ||
        (XferBenchConfig::xport_type != "shm" &&
         XferBenchConfig::xport_type != "rdma")) {
        return fail(error,
                    "--use_hugepage requires --backend=classic and "
                    "--xport_type=shm or rdma");
    }
    const char* kBadHugepageSize =
        "--hugepage_size must be 2MB, 512MB, 1GB, or a byte "
        "count (2097152, 536870912, 1073741824)";
    if (XferBenchConfig::hugepage_size == static_cast<size_t>(-1)) {
        return fail(error, kBadHugepageSize);
    }
    const size_t hp = XferBenchConfig::hugepage_size == 0
                          ? mooncake::SharedMemoryOptions::kHugepage2MB
                          : XferBenchConfig::hugepage_size;
    if (!mooncake::SharedMemoryOptions::isSupportedHugepageSize(hp)) {
        return fail(error, kBadHugepageSize);
    }
    if (XferBenchConfig::total_buffer_size % hp != 0) {
        return fail(error,
                    "--total_buffer_size must be a multiple of "
                    "hugepage_size");
    }
    return true;
}

bool validateAddrBuffers(std::string* error) {
    const std::string& split = XferBenchConfig::addr_buffer_split;
    if (split != "run" && split != "request") {
        return fail(error, "--addr_buffer_split must be run or request, got '" +
                               split + "'");
    }
    const uint64_t buffers = XferBenchConfig::addr_buffers;
    if (buffers == 0) return fail(error, "--addr_buffers must be positive");
    if (buffers == 1) return true;
    if (XferBenchConfig::xport_type == "shm") {
        return fail(error,
                    "--addr_buffers > 1 cannot be combined with "
                    "--xport_type=shm");
    }
    if (XferBenchConfig::seg_type != "DRAM" ||
        !XferBenchConfig::seg_type_mix.empty()) {
        return fail(error,
                    "--addr_buffers > 1 requires --seg_type=DRAM without "
                    "--seg_type_mix");
    }
    if (XferBenchConfig::total_buffer_size % buffers != 0) {
        return fail(error,
                    "--total_buffer_size must be a multiple of --addr_buffers");
    }
    return true;
}

bool validateInitiatorAddrBuffers(std::string* error) {
    if (XferBenchConfig::addr_buffers == 1) return true;
    if (XferBenchConfig::max_num_threads != 1) {
        return fail(error, "--addr_buffers > 1 requires --max_num_threads=1");
    }
    if (XferBenchConfig::target_offset != 0 ||
        XferBenchConfig::target_range_size != 0 ||
        XferBenchConfig::target_window_size != 0) {
        return fail(error,
                    "--addr_buffers > 1 cannot be combined with "
                    "--target_offset, --target_range_size or "
                    "--target_window_size");
    }
    return true;
}

bool parseClasses(BenchConfig* config, std::string* error) {
    auto& workload_classes = config->workload_classes;
    auto& qos_classes = config->qos_classes;
    if (!XferBenchConfig::workload_classes_json.empty() &&
        (!XferBenchConfig::qos_classes.empty() ||
         !XferBenchConfig::qos_classes_json.empty())) {
        return fail(error,
                    "Use --workload_classes_json or QoS class flags, not both");
    }
    if (!XferBenchConfig::qos_classes.empty() &&
        !XferBenchConfig::qos_classes_json.empty()) {
        return fail(error,
                    "Use only one of --qos_classes or --qos_classes_json");
    }
    std::string detail;
    if (!XferBenchConfig::workload_classes_json.empty()) {
        if (!parseWorkloadClassesJson(XferBenchConfig::workload_classes_json,
                                      &workload_classes, &detail)) {
            return fail(error, "Invalid --workload_classes_json: " + detail);
        }
        qos_classes = qosClassesFromWorkload(workload_classes);
    } else if (!XferBenchConfig::qos_classes_json.empty()) {
        if (!parseQosClassesJson(XferBenchConfig::qos_classes_json,
                                 &qos_classes, &detail)) {
            return fail(error, "Invalid --qos_classes_json: " + detail);
        }
    } else if (!XferBenchConfig::qos_classes.empty()) {
        if (!parseQosClasses(XferBenchConfig::qos_classes, &qos_classes,
                             &detail)) {
            return fail(error, "Invalid --qos_classes: " + detail);
        }
    }
    if (!qos_classes.empty()) {
        if (XferBenchConfig::start_num_threads !=
            XferBenchConfig::max_num_threads) {
            return fail(
                error,
                "QoS metrics require start_num_threads == max_num_threads");
        }
        if (!validateQosClasses(qos_classes, XferBenchConfig::start_num_threads,
                                &detail)) {
            return fail(error, "Invalid QoS classes: " + detail);
        }
        if (!workload_classes.empty() &&
            !validateWorkloadClasses(
                workload_classes, XferBenchConfig::start_num_threads,
                XferBenchConfig::total_buffer_size, &detail)) {
            return fail(error, "Invalid workload classes: " + detail);
        }
    }
    return true;
}

bool validateDeadlineAndIntent(const BenchConfig& config, std::string* error) {
    const auto& workload_classes = config.workload_classes;
    if (XferBenchConfig::qos_link_capacity_gbps < 0.0 ||
        !std::isfinite(XferBenchConfig::qos_link_capacity_gbps)) {
        return fail(error,
                    "qos_link_capacity_gbps must be finite and non-negative");
    }
    if (XferBenchConfig::deadline_tight_threads < 0 ||
        XferBenchConfig::deadline_tight_threads >
            XferBenchConfig::max_num_threads) {
        return fail(error,
                    "deadline_tight_threads must be in [0, max_num_threads]");
    }
    if (XferBenchConfig::deadline_us > 0 &&
        XferBenchConfig::backend != "tent") {
        return fail(error,
                    "deadline tagging is supported only by the tent backend");
    }
    if (!workload_classes.empty() &&
        XferBenchConfig::tent_intent_type != "unspec") {
        return fail(error,
                    "--tent_intent_type cannot be combined with per-class "
                    "intent_type");
    }
    if (!workload_classes.empty() &&
        (XferBenchConfig::deadline_us != 0 ||
         XferBenchConfig::deadline_tight_threads != 0)) {
        return fail(error,
                    "--deadline_us and --deadline_tight_threads cannot be "
                    "combined with per-class workload deadlines");
    }
    if (!workload_classes.empty() && XferBenchConfig::backend != "tent") {
        for (const auto& workload : workload_classes) {
            if (workload.deadline_us != 0 ||
                workload.intent_type != IntentType::INTENT_UNSPEC) {
                return fail(error,
                            "per-class deadline_us and intent_type require "
                            "the tent backend");
            }
        }
    }
    return true;
}

bool validateColdPath(const BenchConfig& config, std::string* error) {
    if (!XferBenchConfig::cold_path) return true;
    const std::string& op_type = XferBenchConfig::op_type;
    if ((op_type != "read" && op_type != "write") ||
        XferBenchConfig::check_consistency ||
        XferBenchConfig::target_access != "fixed") {
        return fail(error,
                    "--cold_path requires --op_type=read or write and "
                    "--target_access=fixed without --check_consistency");
    }
    if (!config.qos_classes.empty()) {
        return fail(error,
                    "--cold_path cannot be combined with QoS or workload "
                    "classes");
    }
    if (XferBenchConfig::deadline_us != 0 ||
        XferBenchConfig::deadline_tight_threads != 0 ||
        XferBenchConfig::request_interval_us != 0 ||
        XferBenchConfig::tent_intent_type != "unspec") {
        return fail(error,
                    "--cold_path cannot be combined with --deadline_us, "
                    "--deadline_tight_threads, --request_interval_us or "
                    "--tent_intent_type");
    }
    if (!XferBenchConfig::result_output_jsonl.empty() ||
        !XferBenchConfig::qos_output_jsonl.empty()) {
        return fail(error,
                    "--cold_path cannot be combined with "
                    "--result_output_jsonl or --qos_output_jsonl");
    }
    return true;
}

bool validateSweep(std::string* error) {
    if (!validateSweepBounds("num_threads", XferBenchConfig::start_num_threads,
                             XferBenchConfig::max_num_threads, error) ||
        !validateSweepBounds("block_size", XferBenchConfig::start_block_size,
                             XferBenchConfig::max_block_size, error) ||
        !validateSweepBounds("batch_size", XferBenchConfig::start_batch_size,
                             XferBenchConfig::max_batch_size, error)) {
        return false;
    }
    const size_t max_block = XferBenchConfig::max_block_size;
    const size_t max_batch = XferBenchConfig::max_batch_size;
    if (max_block > std::numeric_limits<size_t>::max() / max_batch) {
        std::ostringstream os;
        os << "--max_block_size x --max_batch_size overflows (" << max_block
           << " x " << max_batch << ")";
        return fail(error, os.str());
    }
    if (XferBenchConfig::duration <= 0) {
        return fail(error, "--duration must be positive");
    }
    if (XferBenchConfig::warmup_ms < 0) {
        return fail(error, "--warmup_ms must be non-negative");
    }
    return true;
}

bool validateLayouts(const BenchConfig& config, std::string* error) {
    if (!validateInitiatorAddrBuffers(error)) return false;
    AddressLayout layout;
    if (!config.workload_classes.empty()) {
        for (const auto& workload : config.workload_classes) {
            if (!buildAddressLayoutFromFlags(
                    workload.block_size, workload.batch_size, &layout, error)) {
                return false;
            }
        }
        return true;
    }
    for (size_t batch = XferBenchConfig::start_batch_size;
         batch <= XferBenchConfig::max_batch_size; batch *= 2) {
        if (!buildAddressLayoutFromFlags(XferBenchConfig::max_block_size, batch,
                                         &layout, error)) {
            return false;
        }
    }
    return true;
}

}  // namespace

bool buildAddressLayout(const std::string& spec, uint64_t block_size,
                        uint64_t batch_size, AddressLayout* layout,
                        std::string* error) {
    if (block_size == 0 || batch_size == 0)
        return fail(error, "block_size and batch_size must be positive");
    AddressLayout result;
    if (!parseRuns(spec, batch_size, &result.run_lengths, error)) return false;
    const uint64_t runs = result.run_lengths.size();
    const uint64_t max = std::numeric_limits<uint64_t>::max();
    if (runs - 1 > max - batch_size ||
        batch_size + (runs - 1) > max / block_size)
        return fail(error, "address span overflows");
    result.span_bytes = (batch_size + (runs - 1)) * block_size;
    if (runs > 1) {
        result.offsets.reserve(batch_size);
        uint64_t block = 0;
        for (uint64_t run = 0; run < runs; ++run) {
            for (uint64_t i = 0; i < result.run_lengths[run]; ++i, ++block)
                result.offsets.push_back((block + run) * block_size);
        }
    }
    *layout = std::move(result);
    return true;
}

bool spreadOverBuffers(uint64_t buffers, const std::string& split,
                       uint64_t piece_bytes, uint64_t block_size,
                       AddressLayout* layout, std::string* error) {
    if (buffers <= 1) return true;
    const bool by_request = split == "request";
    if (layout->span_bytes > piece_bytes)
        return fail(error, "address span " +
                               std::to_string(layout->span_bytes) +
                               " does not fit in one --addr_buffers piece of " +
                               std::to_string(piece_bytes) + " bytes");
    const uint64_t batch_size = std::accumulate(
        layout->run_lengths.begin(), layout->run_lengths.end(), uint64_t{0});
    if (layout->offsets.empty()) {
        layout->offsets.resize(batch_size);
        for (uint64_t i = 0; i < batch_size; ++i)
            layout->offsets[i] = i * block_size;
    }
    uint64_t request = 0;
    for (uint64_t run = 0; run < layout->run_lengths.size(); ++run) {
        for (uint64_t i = 0; i < layout->run_lengths[run]; ++i, ++request) {
            const uint64_t piece = (by_request ? request : run) % buffers;
            layout->offsets[request] += piece * piece_bytes;
        }
    }
    if (by_request) layout->run_lengths.assign(batch_size, 1);
    layout->piece_bytes = piece_bytes;
    return true;
}

bool buildAddressLayoutFromFlags(uint64_t block_size, uint64_t batch_size,
                                 AddressLayout* layout, std::string* error) {
    return buildAddressLayout(XferBenchConfig::addr_layout, block_size,
                              batch_size, layout, error) &&
           spreadOverBuffers(XferBenchConfig::addr_buffers,
                             XferBenchConfig::addr_buffer_split,
                             XferBenchConfig::addrBufferBytes(), block_size,
                             layout, error);
}

uint64_t sweepSpanBytes() {
    uint64_t span =
        XferBenchConfig::max_block_size * XferBenchConfig::max_batch_size;
    AddressLayout layout;
    for (size_t batch = XferBenchConfig::start_batch_size;
         batch <= XferBenchConfig::max_batch_size; batch *= 2) {
        if (buildAddressLayout(XferBenchConfig::addr_layout,
                               XferBenchConfig::max_block_size, batch, &layout,
                               nullptr)) {
            span = std::max(span, layout.span_bytes);
        }
    }
    return span;
}

bool parseOpMode(OpMode* mode, std::string* error) {
    *mode = OpMode{};
    const std::string& op_type = XferBenchConfig::op_type;
    if (XferBenchConfig::check_consistency &&
        (op_type == "write_seed" || op_type == "read_verify")) {
        return fail(error,
                    "--check_consistency cannot be combined with "
                    "write_seed/read_verify");
    }
    if (XferBenchConfig::check_consistency || op_type == "mix") {
        mode->mixed_opcode = true;
    } else if (op_type == "read") {
        mode->opcode = READ;
    } else if (op_type == "write") {
        mode->opcode = WRITE;
    } else if (op_type == "write_seed") {
        mode->opcode = WRITE;
        mode->write_seed = true;
    } else if (op_type == "read_verify") {
        mode->opcode = READ;
        mode->read_verify = true;
    } else {
        return fail(error,
                    "Invalid args: workload only support "
                    "read|write|mix|write_seed|read_verify");
    }
    const std::string& target_access = XferBenchConfig::target_access;
    mode->random_access = target_access == "random";
    if (!mode->random_access && target_access != "fixed") {
        return fail(error,
                    "Invalid args: --target_access only supports "
                    "fixed|random");
    }
    if (!mode->random_access && XferBenchConfig::target_window_size != 0) {
        return fail(error,
                    "--target_window_size requires --target_access=random");
    }
    // The window is also the per-thread stride, and file targets are opened
    // with O_DIRECT, which needs aligned offsets.
    if (XferBenchConfig::target_window_size % 4096 != 0) {
        return fail(error, "--target_window_size must be a multiple of 4096");
    }
    // Seeded data is checked at the offset it was written to, which a moving
    // offset in a separate write_seed run would not revisit.
    if (mode->random_access && (mode->write_seed || mode->read_verify)) {
        return fail(error,
                    "--target_access=" + target_access +
                        " cannot be combined with write_seed/read_verify");
    }
    return true;
}

bool validateConfig(BenchConfig* config, std::string* error) {
    *config = BenchConfig{};
    // Both backends allocate only these two types; anything else left the
    // classic runner with no buffers and crashed on a modulo by zero.
    if (XferBenchConfig::seg_type != "DRAM" &&
        XferBenchConfig::seg_type != "VRAM") {
        return fail(error, "--seg_type must be DRAM or VRAM, got '" +
                               XferBenchConfig::seg_type + "'");
    }
    if (XferBenchConfig::use_hugepage && !validateHugepage(error)) return false;
    if (!validateAddrBuffers(error)) return false;
    if (!parseClasses(config, error)) return false;
    if (!validateDeadlineAndIntent(*config, error)) return false;
    // The target ignores the operation and sweep flags.
    if (XferBenchConfig::target_seg_name.empty()) return true;
    if (!validateColdPath(*config, error)) return false;
    if (!parseOpMode(&config->op_mode, error)) return false;
    return validateSweep(error) && validateLayouts(*config, error);
}

}  // namespace tent
}  // namespace mooncake
