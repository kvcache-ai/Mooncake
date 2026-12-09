#pragma once

#include <memory>
#include <functional>
#include <future>
#include <string>
#include <vector>

#include "gds/local_disk_read.h"
#include "types.h"

struct CUstream_st;

namespace mooncake {

// Caller-validated layout metadata replaces explicit per-fragment slices.
// The callback uses worker-private pinned/device scratch and enqueues scatter
// on that worker's stream. Scratch, source and destinations live until drain.
struct GdsCompactScatter {
    size_t record_bytes = 0;
    std::vector<Slice> destination_ranges;
    std::function<bool(size_t, const void*, void*, void*, size_t, CUstream_st*)>
        enqueue;
};

// Experimental read-only staging. One persistent GPU slot and read context
// per worker; the caller retains the owner's lease until Read has drained.
// Whole reads take FIFO turns within this pool; their records run in parallel.
class GdsReadStager {
   public:
    explicit GdsReadStager(std::string path);
    ~GdsReadStager();
    GdsReadStager(const GdsReadStager&) = delete;
    GdsReadStager& operator=(const GdsReadStager&) = delete;

    tl::expected<void, ErrorCode> Read(
        const LocalDiskReadLease& lease,
        const std::vector<std::vector<Slice>>& destinations);
    // Lazy per-record spans keep metadata bounded. Optional pinned host
    // destinations preserve AIS FillOnMiss; copies drain before returning.
    tl::expected<void, ErrorCode> ReadPrepared(
        const LocalDiskReadLease& lease,
        const std::function<bool(size_t, std::vector<Slice>&)>& destinations,
        const std::vector<void*>& host_destinations);
    tl::expected<void, ErrorCode> ReadCompact(
        const LocalDiskReadLease& lease, const GdsCompactScatter& scatter,
        const std::vector<void*>& host_destinations);
    // The stage owns the host reservation through DMA completion. GPU writes
    // drain before return. A false host result must never enter a host cache.
    tl::expected<void, ErrorCode> ReadWithHostFutures(
        const LocalDiskReadLease& lease,
        const std::function<bool(size_t, std::vector<Slice>&)>& destinations,
        const GdsCompactScatter* scatter, const std::vector<void*>& hosts,
        std::shared_ptr<void> host_owner,
        std::vector<std::shared_future<bool>>& host_ready);
    uint64_t completed_records() const;

   private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake
