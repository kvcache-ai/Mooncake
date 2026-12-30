// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <algorithm>
#include <chrono>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>
#include "transfer_engine.h"
#include "transfer_task.h"
#include "types.h"

namespace mooncake::store {
inline constexpr size_t kOwnerPushTargetsPerRpc = 1024;
inline constexpr uint64_t kMaxGatherBatchBytes = 8ULL << 30;
class OwnerPushBudgetLease;

struct GatherReadRange {
    uint64_t offset;  // Absolute address in a mounted CPU Store segment.
    uint64_t length;
};

// One contiguous destination run inside the reader's mounted segment.
// A batch request may contain multiple targets; the owner writes each target
// independently and returns a result per target.
struct GatherReadTarget {
    uint64_t destination = 0;
    uint64_t capacity = 0;
    std::vector<GatherReadRange> ranges;
    // 0 = pack small fragments through staging, 1 = write directly from the
    // owner's registered source memory.
    uint8_t strategy = 0;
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
// plain Store reads are submitted as owner-initiated WRITEs through the gather
// service instead of reader-initiated READs.
bool ForceReadViaWrite();

// The transport protocol used by owner-push. Defaults to "rdma"; deployments
// whose self-developed NIC uses a different transport name can override it
// with MC_STORE_OWNER_PUSH_PROTOCOL without changing the Store protocol.
std::string OwnerPushProtocol();
bool IsOwnerPushProtocol(const std::string& protocol);

// When enabled, owner-push requests never fall back to a reader-initiated
// READ. Transient capacity pressure is handled by the client/session pool and
// the owner worker queue. Only meaningful with MC_STORE_READ_VIA_WRITE=1.
bool ForceReadViaWriteStrict();
inline bool ForceReadViaWriteNoFallback() {
    return ForceReadViaWrite() && ForceReadViaWriteStrict();
}

// Data RPC timeout (MC_STORE_OWNER_PUSH_EXEC_MS). Recovery fences the
// session before exposing a terminal result.
std::chrono::milliseconds OwnerPushExecTimeout();

// Clears the process-wide cached gather-read environment. Production resolves
// the configuration once; tests that intentionally mutate the process
// environment use this hook between cases.
void ResetGatherReadConfigForTest();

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

// Aggregated result for a multi-target owner-push request. Target results use
// the same wire shape as a single request, so success paths stay compact and
// failures retain exact completed spans per target.
struct GatherReadBatchResult {
    GatherReadCompletion completion = GatherReadCompletion::Rejected;
    std::string error;
    uint64_t bytes = 0;
    std::vector<GatherReadResult> targets;  // Same order as the request.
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
    // Control-plane RPC threads. Data handlers suspend on the worker pool, so
    // these only serve open/fence/close; but a fence blocks while its read
    // still holds the session, so one thread per worker keeps the worst case
    // covered. Zero selects max(workers, 8).
    size_t rpc_threads = 0;
    size_t chunk_bytes = 512 * 1024;
    size_t pipeline_depth = 2;
    size_t max_ranges = 131072;
    size_t max_bytes = kMaxGatherBatchBytes;
    // Unset uses MC_STORE_OWNER_PUSH_QUEUE_MS (default 3000 ms).
    std::optional<std::chrono::milliseconds> queue_timeout;
    // Upper bound on targets accepted in one batch RPC and on the aggregate
    // range count / byte budget across all targets. Prevents a single client
    // from turning one owner queue slot into an unbounded request.
    size_t max_batch_targets = 16384;
};

struct OwnerPushSettings {
    GatherReadOptions service;
    size_t clients = 8;
    size_t prewarm_threads = 4;
    std::chrono::milliseconds wait_timeout{5000};
    bool batch_ranges = true;
};

const OwnerPushSettings& GetOwnerPushSettings();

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

class GatherReadBatchOperation;
class GatherReadOperation {
   public:
    explicit GatherReadOperation(GatherReadBatchOperation single_target);
    GatherReadResult wait() const;
    // Pending means no cancellation: the destination must remain live.
    GatherReadResult waitFor(std::chrono::milliseconds timeout) const;

   private:
    struct State;
    explicit GatherReadOperation(std::shared_ptr<State> state);
    std::shared_ptr<State> state_;
    friend class GatherReadClient;
};

class GatherReadBatchOperation {
   public:
    GatherReadBatchResult wait() const;
    GatherReadBatchResult waitFor(std::chrono::milliseconds timeout) const;

   private:
    struct State;
    explicit GatherReadBatchOperation(std::shared_ptr<State> state);
    std::shared_ptr<State> state_;
    friend class GatherReadClient;
};

// Borrowed outputs cannot be quarantined. Share registered scratch buffers
// across sessions, returning them only after the consumer finishes copying.
class GatherReadStagingPool
    : public std::enable_shared_from_this<GatherReadStagingPool> {
   public:
    explicit GatherReadStagingPool(std::shared_ptr<TransferEngine> engine)
        : engine_(std::move(engine)) {
        idle_.reserve(kMaxSlots);
    }
    std::shared_ptr<void> acquire(size_t bytes);

   private:
    static constexpr size_t kMaxSlots = 64;
    static constexpr size_t kMaxIdleBytes = 64ULL << 20;
    struct Buffer {
        std::shared_ptr<void> memory;
        size_t capacity;
    };
    void recycle(Buffer buffer);
    std::shared_ptr<TransferEngine> engine_;
    std::mutex mutex_;  // protects idle_ and idle_bytes_
    std::vector<Buffer> idle_;
    size_t idle_bytes_ = 0;
};

// One persistent RPC connection and at most one in-flight operation per client.
// Independent clients may run concurrently, sharing the same TransferEngine.
// No automatic retry or fallback after submission. Unknown means the control
// connection failed. The implementation reconnects and fences the session
// before reporting a terminal result; it never retries a data write. Fencing
// waits at least one second per attempt, so a data timeout shorter than a
// control round trip can still observe the drained result.
class GatherReadClient {
   public:
    GatherReadClient(
        std::shared_ptr<TransferEngine> engine,
        const std::string& service_endpoint,
        std::chrono::milliseconds rpc_timeout = std::chrono::seconds(60),
        const std::string& expected_owner = "");
    // Destroying the handle does not cancel an operation that was already
    // submitted: the operation keeps the session, connection and destination
    // registration alive until it drains or the fence budget quarantines it.
    ~GatherReadClient();
    bool available() const;
    bool retired() const;
    // The owner's app-level in-flight window (workers * chunk * depth),
    // queried once when the connection is opened. Returns nullopt when the
    // owner does not expose the info RPC (an older build).
    std::optional<uint64_t> ownerWindowBytes() const;
    // Concatenate ranges in their supplied order, including duplicates.
    // destination must be registered with remote_accessible=true in engine.
    // destination_lifetime must keep both allocation and registration alive;
    // it is held by the operation, including after Unknown completion.
    // GPU consumers must establish GPUDirect RDMA visibility before use.
    GatherReadOperation submitGatherRead(
        const std::vector<GatherReadRange>& ranges, void* destination,
        size_t destination_capacity, std::shared_ptr<void> destination_lifetime,
        bool direct = false,
        std::shared_ptr<OwnerPushBudgetLease> budget_lease = nullptr);

    // Submit several independent destination runs through one RPC and one
    // session sequence. The returned operation owns destination_lifetime until
    // every target has drained.
    GatherReadBatchOperation submitGatherReadBatch(
        const std::vector<GatherReadTarget>& targets,
        std::shared_ptr<void> destination_lifetime,
        std::shared_ptr<OwnerPushBudgetLease> budget_lease = nullptr);

    // Reserve the single in-flight slot up front so callers can pick a client
    // under their own lock and start the RPC without holding it. Every
    // submitReserved* fallible path releases the slot.
    bool tryReserve();
    GatherReadOperation submitReservedGatherRead(
        const std::vector<GatherReadRange>& ranges, void* destination,
        size_t destination_capacity, std::shared_ptr<void> destination_lifetime,
        bool direct = false,
        std::shared_ptr<OwnerPushBudgetLease> budget_lease = nullptr);
    GatherReadBatchOperation submitReservedGatherReadBatch(
        const std::vector<GatherReadTarget>& targets,
        std::shared_ptr<void> destination_lifetime,
        std::shared_ptr<OwnerPushBudgetLease> budget_lease = nullptr);
    // Store callers borrow arbitrary output buffers. Only expose registered
    // staging memory to the peer and copy drained data on the waiting thread.
    GatherReadBatchOperation submitReservedStagedBatch(
        const std::vector<GatherReadTarget>& targets,
        GatherReadStagingPool& staging,
        std::shared_ptr<OwnerPushBudgetLease> budget_lease = nullptr);
    void release();

    // Called after an in-flight operation releases the connection (success,
    // drained failure, or quarantine). Used by the client pool to wake waiters
    // without polling.
    void setOnRelease(std::function<void()> on_release);

   private:
    GatherReadBatchOperation submitBatch(
        const std::vector<GatherReadTarget>& targets,
        std::shared_ptr<void> lifetime, GatherReadStagingPool* staging,
        std::shared_ptr<OwnerPushBudgetLease> budget_lease);
    class Impl;
    std::shared_ptr<Impl> impl_;
};

// Wrap an accepted gather operation in a TransferFuture. When a fallback is
// supplied, a rejected request wrote no bytes and may use it; a request that
// started writing is never replayed. Strict/no-fallback callers pass an empty
// fallback.
std::optional<mooncake::TransferFuture> MakeWriteReadFuture(
    std::optional<GatherReadOperation> operation,
    std::function<std::optional<mooncake::TransferFuture>()> fallback);

// Batch counterpart of MakeWriteReadFuture. A rejected batch wrote no bytes and
// may use fallback; a batch that started writing is never replayed.
std::optional<mooncake::TransferFuture> MakeWriteReadBatchFuture(
    std::optional<GatherReadBatchOperation> operation,
    std::function<std::optional<mooncake::TransferFuture>()> fallback);

// A completed TransferFuture carrying an error. Used by strict read-via-write
// mode when no owner-push operation can be submitted.
std::optional<mooncake::TransferFuture> MakeFailedReadFuture(
    mooncake::ErrorCode code);

// Runs on the service RPC thread at the start of session open, before the
// session lock. Production leaves this empty.
void SetGatherSessionOpenHookForTest(void (*hook)());

}  // namespace mooncake::store
