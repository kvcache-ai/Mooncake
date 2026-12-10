// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <algorithm>
#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <vector>
#include "transfer_engine.h"
#include "transfer_task.h"
#include "types.h"

namespace mooncake::store {
struct GatherReadRange {
    uint64_t offset;  // Absolute address in a mounted CPU Store segment.
    uint64_t length;
};

// One owner and one contiguous destination run, possibly spanning keys.
struct GatherReadPlan {
    std::string endpoint;
    std::vector<size_t> transfers;
    std::vector<GatherReadRange> ranges;
    void* destination = nullptr;
    size_t bytes = 0;
};
std::vector<GatherReadPlan> PlanGatherReads(
    const std::vector<TransferEngine::ScatterTransferRange>& transfers,
    const std::vector<std::string>& endpoints);

// Experimental GET-via-WRITE switch. When MC_STORE_READ_VIA_WRITE is enabled,
// plain Store reads are submitted as owner-initiated RDMA WRITEs through the
// gather service instead of reader-initiated RDMA READs.
bool ForceReadViaWrite();

// When enabled, a rejected owner-push request fails instead of falling back to
// a reader-initiated READ. Only meaningful with MC_STORE_READ_VIA_WRITE=1.
bool ForceReadViaWriteStrict();

enum class GatherReadCompletion : uint8_t {
    Completed,
    Rejected,
    FailedDrained,
    Unknown,
    Pending,
    SessionExpired,
};

struct GatherReadResult {
    GatherReadCompletion completion = GatherReadCompletion::Rejected;
    std::string error;
    uint64_t bytes = 0;
    // Populated only on drained failure, sorted and coalesced. Offsets are
    // relative to the requested destination, not source addresses.
    struct_pack::compatible<std::vector<GatherReadRange>, 1> completed_ranges;
    bool completedRange(uint64_t offset, uint64_t length) const {
        if (ok()) return offset <= bytes && length <= bytes - offset;
        if (completion != GatherReadCompletion::FailedDrained ||
            !completed_ranges)
            return false;
        const auto& spans = *completed_ranges;
        auto it = std::upper_bound(spans.begin(), spans.end(), offset,
                                   [](uint64_t value, const auto& range) {
                                       return value < range.offset;
                                   });
        if (it == spans.begin()) return false;
        const auto& range = *std::prev(it);
        return offset - range.offset <= range.length &&
               length <= range.length - (offset - range.offset);
    }
    bool ok() const { return completion == GatherReadCompletion::Completed; }
    bool rejected() const {
        return completion == GatherReadCompletion::Rejected ||
               completion == GatherReadCompletion::SessionExpired;
    }
    bool drained() const {
        return ok() || rejected() ||
               completion == GatherReadCompletion::FailedDrained;
    }
};

struct GatherReadOptions {
    size_t workers = 8;
    size_t chunk_bytes = 512 * 1024;
    size_t pipeline_depth = 2;
    size_t max_ranges = 131072;
    size_t max_bytes = 8ULL * 1024 * 1024 * 1024;
};

// Store-owned service for mounted CPU segments. removeSource waits for active
// packing/transfers before the caller can release the backing allocation.
// The shared TE must outlive the service and must not be reconfigured
// meanwhile. Uses a separate RPC endpoint; does not alter TE handshakes or
// scatter.
class GatherReadService {
   public:
    GatherReadService(std::shared_ptr<TransferEngine> engine,
                      GatherReadOptions options = {},
                      const std::string& owner_name = "");
    ~GatherReadService();
    GatherReadService(const GatherReadService&) = delete;
    GatherReadService& operator=(const GatherReadService&) = delete;
    // Port zero selects an available port. Publish this endpoint separately
    // from the ordinary TE endpoint. The service is for trusted cluster peers.
    void start(const std::string& listen_address, uint16_t port = 0);
    uint16_t port() const;
    void addSource(void* base, size_t bytes);
    void removeSource(void* base);

   private:
    class Impl;
    std::unique_ptr<Impl> impl_;
    friend class GatherReadClient;
};

class GatherReadOperation {
   public:
    GatherReadResult wait() const;
    // Pending means no cancellation: the destination must remain live.
    GatherReadResult waitFor(std::chrono::milliseconds timeout) const;

   private:
    struct State;
    explicit GatherReadOperation(std::shared_ptr<State> state);
    std::shared_ptr<State> state_;
    friend class GatherReadClient;
};

// One persistent RPC connection and at most one in-flight operation per client.
// Independent clients may run concurrently, sharing the same TransferEngine.
// No automatic retry or fallback after submission. Unknown means the control
// connection failed. The implementation reconnects and fences the session
// before reporting a terminal result; it never retries a data write.
class GatherReadClient {
   public:
    GatherReadClient(
        std::shared_ptr<TransferEngine> engine,
        const std::string& service_endpoint,
        std::chrono::milliseconds rpc_timeout = std::chrono::seconds(60),
        const std::string& expected_owner = "");
    ~GatherReadClient();
    bool available() const;
    bool retired() const;
    // Concatenate ranges in their supplied order, including duplicates.
    // destination must be registered with remote_accessible=true in engine.
    // destination_lifetime must keep both allocation and registration alive;
    // it is held by the operation, including after Unknown completion.
    // GPU consumers must establish GPUDirect RDMA visibility before use.
    GatherReadOperation submitGatherRead(
        const std::vector<GatherReadRange>& ranges, void* destination,
        size_t destination_capacity, std::shared_ptr<void> destination_lifetime,
        bool direct = false);

   private:
    class Impl;
    std::shared_ptr<Impl> impl_;
};

// Wrap an accepted gather operation in a TransferFuture. A rejected request
// wrote no bytes and falls back to the supplied READ path; a request that
// started writing is never replayed.
std::optional<mooncake::TransferFuture> MakeWriteReadFuture(
    std::optional<GatherReadOperation> operation,
    std::function<std::optional<mooncake::TransferFuture>()> fallback);

// A completed TransferFuture carrying an error. Used by strict read-via-write
// mode when no owner-push operation can be submitted.
std::optional<mooncake::TransferFuture> MakeFailedReadFuture(
    mooncake::ErrorCode code);

}  // namespace mooncake::store
