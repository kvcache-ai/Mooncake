// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
//
// Wire shapes of the gather read RPCs. This header exists so the
// wire-compatibility tests serialize and deserialize the exact structs the
// service uses; a copy in the test would silently drift when a field is
// added or reordered. It is internal: callers use GatherReadClient.
#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include <ylt/struct_pack.hpp>

#include "gather_read.h"

namespace mooncake::store {

struct GatherServiceInfo {
    uint64_t owner_window_bytes = 0;
    uint32_t workers = 0;
    uint32_t pipeline_depth = 0;
    uint64_t chunk_bytes = 0;
};

struct GatherRequest {
    std::string session;
    uint64_t sequence = 0;
    std::string destination_segment;
    uint64_t destination = 0;
    uint64_t capacity = 0;
    std::vector<GatherReadRange> ranges;
    // 0 = pack small fragments through staging, 1 = write directly from the
    // owner's registered source memory. Compatibility tag 1 keeps the
    // existing get_into_ranges wire layout stable during rolling upgrades.
    struct_pack::compatible<uint8_t, 1> strategy;
};

// read_batch is a new RPC, so it has its own request shape instead of
// duplicating the first target into the legacy single-target fields.
struct GatherBatchRequest {
    std::string session;
    uint64_t sequence = 0;
    std::string destination_segment;
    std::vector<GatherReadTarget> targets;
};

}  // namespace mooncake::store
