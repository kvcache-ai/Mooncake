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

#ifndef TEBENCH_BENCH_CONFIG_H
#define TEBENCH_BENCH_CONFIG_H

#include <algorithm>
#include <cstdint>
#include <string>
#include <vector>

#include "utils.h"
#include "workload_config.h"

namespace mooncake {
namespace tent {

// Per-batch block offsets relative to local and target worker bases. Adjacent
// runs are separated by one empty block so coalescing engines cannot merge
// across runs; contiguous layouts leave `offsets` empty.
struct AddressLayout {
    std::vector<uint64_t> run_lengths;
    std::vector<uint64_t> offsets;
    uint64_t span_bytes = 0;
    uint64_t piece_bytes = 0;

    bool isDiscrete() const { return !offsets.empty(); }
    const uint64_t* offsetData() const {
        return offsets.empty() ? nullptr : offsets.data();
    }
};

// Parses --addr_layout ("", "contiguous", "uniform:<N>", "skewed:<N>",
// "random:<N>[:<seed>]", or comma-separated run lengths summing to batch_size).
bool buildAddressLayout(const std::string& spec, uint64_t block_size,
                        uint64_t batch_size, AddressLayout* layout,
                        std::string* error);

bool spreadOverBuffers(uint64_t buffers, const std::string& split,
                       uint64_t piece_bytes, uint64_t block_size,
                       AddressLayout* layout, std::string* error);

bool buildAddressLayoutFromFlags(uint64_t block_size, uint64_t batch_size,
                                 AddressLayout* layout, std::string* error);

inline void fillOrVerifyLayoutRuns(uint64_t base, uint64_t block_size,
                                   const AddressLayout& layout, uint8_t seed,
                                   bool verify) {
    if (!layout.isDiscrete()) {
        verify ? verifyData((void*)base, layout.span_bytes, seed)
               : fillData((void*)base, layout.span_bytes, seed);
        return;
    }
    uint64_t idx = 0;
    for (size_t run = 0; run < layout.run_lengths.size(); ++run) {
        void* ptr = (void*)(base + layout.offsets[idx]);
        const size_t len = layout.run_lengths[run] * block_size;
        const uint8_t val = static_cast<uint8_t>(seed + run);
        verify ? verifyData(ptr, len, val) : fillData(ptr, len, val);
        idx += layout.run_lengths[run];
    }
}

inline void fillOrVerifyLayoutGaps(uint64_t base, uint64_t block_size,
                                   const AddressLayout& layout, uint8_t seed,
                                   bool verify) {
    std::vector<uint64_t> offsets = layout.offsets;
    std::sort(offsets.begin(), offsets.end());
    for (size_t i = 0; i + 1 < offsets.size(); ++i) {
        const uint64_t end = offsets[i] + block_size;
        if (layout.piece_bytes != 0 &&
            offsets[i] / layout.piece_bytes !=
                offsets[i + 1] / layout.piece_bytes) {
            continue;
        }
        if (offsets[i + 1] > end) {
            void* ptr = (void*)(base + end);
            const size_t len = offsets[i + 1] - end;
            verify ? verifyData(ptr, len, seed) : fillData(ptr, len, seed);
        }
    }
}

// How each worker issues operations, derived from --op_type,
// --check_consistency and --target_access.
struct OpMode {
    OpCode opcode = READ;
    bool mixed_opcode = false;
    bool write_seed = false;
    bool read_verify = false;
    bool random_access = false;
};

// Flag values parsed and checked once before the run starts.
struct BenchConfig {
    OpMode op_mode;
    std::vector<QosClassConfig> qos_classes;
    std::vector<WorkloadClassConfig> workload_classes;
};

// Largest per-thread span of any batch in the block/batch sweep.
uint64_t sweepSpanBytes();

// Parses the operation mode from XferBenchConfig. Returns false and sets
// *error if the flags are invalid.
bool parseOpMode(OpMode* mode, std::string* error);

// Validates all XferBenchConfig flags and fills *config. Initiator-only flags
// are checked only when --target_seg_name is set. Returns false and sets
// *error on the first invalid flag.
bool validateConfig(BenchConfig* config, std::string* error);

}  // namespace tent
}  // namespace mooncake

#endif  // TEBENCH_BENCH_CONFIG_H
