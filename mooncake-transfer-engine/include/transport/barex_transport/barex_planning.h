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

#ifndef BAREX_PLANNING_H_
#define BAREX_PLANNING_H_

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <vector>

// Pure request-planning helpers for BarexTransport. Kept free of the accl_barex
// SDK so that the slicing arithmetic, the per-channel split, the opcode
// partition and the key-slot eligibility rules can be unit tested without
// hardware or USE_BAREX.
namespace mooncake {
namespace barex {

// Default planning granularity. A request is cut into blocks of roughly this
// size so that one large transfer can spread over several NICs. Unrelated to
// eic_max_block_size, which only bounds registration chunks.
//
// The transport passes globalConfig().slice_size (MC_SLICE_SIZE) here, so the
// grid can be widened exactly like the RDMA transport's. It matters a lot: the
// per-message cost of the SDK is fixed, so 1 MiB posted as 16 x 64 KiB messages
// reaches only about half the bandwidth of the same bytes in one message.
constexpr size_t kPlanningBlockSize = 65536;

// Blocks are rounded up to this so consecutive slices stay aligned.
constexpr size_t kBlockAlignment = 4096;

struct SlicePlan {
    // Bytes per slice. The last slice may be shorter, or longer when the
    // trailing fragment is folded into it.
    size_t block_size = 0;
    // Number of slices the request is cut into; 0 for a zero-length request.
    size_t slice_count = 0;
};

// Cut `length` into blocks of about `planning_block`, using at most
// `max_slices` of them. `planning_block` defaults to the built-in 64 KiB grid;
// the transport passes the configured slice size instead. `reg_chunk_max` is
// the size of one registered buffer chunk (eic_max_block_size): device
// selection resolves a range spanning at most two chunks, so the block size is
// capped there. The cap can push the slice count above `max_slices` for very
// large requests - correctness of the device lookup wins over the planning
// target.
inline SlicePlan planSlices(uint64_t length, size_t max_slices,
                            size_t reg_chunk_max,
                            size_t planning_block = kPlanningBlockSize) {
    SlicePlan plan;
    if (length == 0) return plan;
    if (planning_block == 0) planning_block = kPlanningBlockSize;

    size_t num_slices = static_cast<size_t>(
        (length + planning_block - 1) / planning_block);
    if (max_slices > 0) num_slices = std::min(num_slices, max_slices);
    num_slices = std::max<size_t>(1, num_slices);

    size_t block = static_cast<size_t>(length / num_slices);
    if (num_slices > 1) {
        block = ((block + kBlockAlignment - 1) / kBlockAlignment) *
                kBlockAlignment;
    }
    if (reg_chunk_max > 0) block = std::min(block, reg_chunk_max);
    if (block == 0) block = 1;

    plan.block_size = block;
    plan.slice_count = static_cast<size_t>((length + block - 1) / block);
    return plan;
}

// True when the tail left after `offset` should be folded into the current
// slice instead of being posted as one more tiny transfer. A folded slice is
// `length - offset` bytes wide, so it has to respect the registration chunk cap
// as well: a slice wider than one chunk spans three buffers as soon as it
// starts near a chunk boundary, which selectDeviceByDichotomy cannot resolve.
// With `reg_chunk_max == 0` the cap is not applied.
inline bool mergeFinalSlice(uint64_t length, uint64_t offset,
                            size_t block_size, size_t fragment_limit,
                            size_t reg_chunk_max) {
    if (offset >= length) return false;
    const uint64_t remaining = length - offset;
    if (remaining > block_size + fragment_limit) return false;
    return reg_chunk_max == 0 || remaining <= reg_chunk_max;
}

// Split `total_size` slices into `channel_count` contiguous ranges, spreading
// the remainder over the first ranges so that sizes differ by at most one.
// Ranges past `total_size` are empty, which callers detect via start == end.
inline std::vector<std::pair<int, int>> channelRanges(int total_size,
                                                      int channel_count) {
    if (channel_count <= 0) return {};
    std::vector<std::pair<int, int>> ranges(channel_count);
    if (total_size < channel_count) {
        for (int i = 0; i < total_size; ++i) {
            ranges[i] = {i, i + 1};
        }
        for (int i = total_size; i < channel_count; ++i) {
            ranges[i] = {total_size, total_size};
        }
    } else {
        int batch = total_size / channel_count;
        int remainder = total_size % channel_count;
        int start = 0;
        for (int i = 0; i < channel_count; ++i) {
            int size = batch + (i < remainder ? 1 : 0);
            int end = start + size;
            ranges[i] = {start, end};
            start = end;
        }
    }
    return ranges;
}

struct OpcodeSplit {
    std::vector<int> read;
    std::vector<int> write;
};

// Partition the positions from `begin` up to but excluding `end` into READ
// and non-READ lists, preserving order.
// One posting call carries a single opcode, so a batch that mixes both has to
// be split before being handed to WriteBatch/ReadBatch.
template <typename IsReadFn>
OpcodeSplit splitByOpcode(int begin, int end, IsReadFn is_read) {
    OpcodeSplit split;
    for (int idx = begin; idx < end; ++idx) {
        if (is_read(idx)) {
            split.read.push_back(idx);
        } else {
            split.write.push_back(idx);
        }
    }
    return split;
}

// A buffer's lkey/rkey arrays hold one entry per local NIC, and
// registerLocalMemoryBase leaves a 0 where the registration produced no MR for
// that NIC. A 0 therefore means "this NIC cannot reach the buffer" rather than
// a usable key: an lkey only means something inside its own device's protection
// domain, so a device may only be selected when its own slot is populated.
template <typename Key>
inline bool deviceHasKey(const std::vector<Key> &keys, int device) {
    return device >= 0 && static_cast<size_t>(device) < keys.size() &&
           keys[device] != 0;
}

// Resolve the peer key for the NIC a channel landed on. Returns nullptr when
// the peer published no key for that NIC, in which case the caller has to fail
// the range instead of posting some other key.
template <typename Key>
inline const Key *peerKeyForNic(const std::vector<Key> &dest_rkeys,
                                int peer_nic) {
    if (peer_nic < 0 || static_cast<size_t>(peer_nic) >= dest_rkeys.size())
        return nullptr;
    return dest_rkeys[peer_nic] == 0 ? nullptr : &dest_rkeys[peer_nic];
}

}  // namespace barex
}  // namespace mooncake

#endif  // BAREX_PLANNING_H_