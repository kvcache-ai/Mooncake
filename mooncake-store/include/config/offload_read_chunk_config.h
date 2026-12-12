#pragma once

#include <cstddef>
#include <cstdint>

namespace mooncake {

// Reader side of LOCAL_DISK (SSD offload) batch reads: how one owner's keys
// are split into owner RPCs, and whether a batch call reads its owners one
// after another or through one pool (see offload_read_scheduler.h). Off by
// default.
struct OffloadReadChunkConfig {
    static constexpr uint64_t kDefaultChunkBytes = 0;
    static constexpr size_t kDefaultChunkConcurrency = 4;
    static constexpr size_t kMaxChunkConcurrency = 64;
    static constexpr size_t kDefaultChunkRetries = 1;
    static constexpr size_t kMaxChunkRetries = 3;

    // MOONCAKE_OFFLOAD_READ_CHUNK_BYTES: byte cap per owner RPC; 0 sends each
    // owner's keys as one RPC.
    uint64_t chunk_bytes = kDefaultChunkBytes;
    // MOONCAKE_OFFLOAD_READ_CHUNK_CONCURRENCY: chunks of one owner's read in
    // flight, 1 to kMaxChunkConcurrency; with `pool`, chunks of one batch
    // call in flight, across all of its owners.
    size_t chunk_concurrency = kDefaultChunkConcurrency;
    // MOONCAKE_OFFLOAD_READ_POOL: read the chunks of every owner of a batch
    // call through one pool of chunk_concurrency slots, with failures per
    // chunk (ReadOffloadObjectsPooled), instead of one owner after another.
    bool pool = false;
    // MOONCAKE_OFFLOAD_READ_OVERLAP_DRAM: with `pool`,
    // batch_get_into_multi_buffers starts the SSD chunk reads before its DRAM
    // BatchGet and waits for them after it.
    bool overlap_dram = true;
    // MOONCAKE_OFFLOAD_READ_CHUNK_RETRIES: with `pool`, chunk re-reads per
    // batch call after a TRANSFER_FAIL, 0 to kMaxChunkRetries.
    size_t chunk_retries = kDefaultChunkRetries;

    static OffloadReadChunkConfig FromEnvironment();
};

}  // namespace mooncake
