#pragma once

// Per-key runtime state records: the in-flight replication, offloading and
// promotion bookkeeping that belongs to one object key. Moved out of
// MasterService unchanged; each record is small state, not a container.

#include <glog/logging.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <list>
#include <map>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>

#include <boost/container/small_vector.hpp>
#include <ylt/util/tl/expected.hpp>

#include "replica.h"
#include "types.h"

namespace mooncake {

// One producer's contiguous byte contribution within an in-flight PiecePut
// assembly. Lives only in ObjectState while writing and disappears on publish.
struct PieceSpan {
    uint64_t offset{0};
    uint64_t length{0};
    UUID writer{};
    std::chrono::system_clock::time_point start_time{};
    bool completed{false};
};

// Normalized placement and policy spec captured when the first producer opens
// a PiecePut round; joining producers compare against it directly.
struct PieceWriteSpec {
    uint64_t total_size{0};
    size_t replica_num{0};
    ObjectDataType data_type{ObjectDataType::UNKNOWN};
    KVCacheKind kv_cache_kind{KVCacheKind::UNSPECIFIED};
    bool hard_pinned{false};
    std::string fabric_domain;
    std::string group_id;
    std::string residency_affinity_id;
    std::string session_id;
    ResolvedSoftPinRequest soft_pin{};

    bool operator==(const PieceWriteSpec&) const = default;
};

// Runtime assembly progress for a PiecePut write. Ordinary ObjectMetadata owns
// the fixed full-size MEMORY replicas, TotalLength(), and put_start_time.
struct PieceWriteState {
    static constexpr size_t kMaxSpans = 128;

    enum class FinishAction {
        kPartial,
        kComplete,
        kAbort,
    };

    std::string write_id;
    PieceWriteSpec spec;
    uint64_t completed_bytes{0};
    std::chrono::system_clock::time_point last_progress{};
    std::vector<ReplicaID> replica_ids;
    boost::container::small_vector<PieceSpan, 8> spans;

    static PieceWriteState Open(std::string write_id, PieceWriteSpec spec,
                                std::span<const Replica> allocated,
                                uint64_t offset, uint64_t length,
                                const UUID& writer,
                                std::chrono::system_clock::time_point now) {
        PieceWriteState state;
        state.write_id = std::move(write_id);
        state.spec = std::move(spec);
        state.last_progress = now;
        state.replica_ids.reserve(allocated.size());
        for (const auto& replica : allocated) {
            state.replica_ids.push_back(replica.id());
        }
        state.spans.push_back(PieceSpan{
            .offset = offset,
            .length = length,
            .writer = writer,
            .start_time = now,
            .completed = false,
        });
        return state;
    }

    ErrorCode Join(const UUID& client_id, std::string_view incoming_write_id,
                   uint64_t offset, uint64_t length,
                   const PieceWriteSpec& incoming_spec,
                   std::chrono::system_clock::time_point now,
                   std::string_view key = {}) {
        if (write_id != incoming_write_id) {
            VLOG(1) << "PiecePut join rejected: write_id mismatch"
                    << ", key=" << key << ", active=" << write_id
                    << ", incoming=" << incoming_write_id;
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
        if (spec != incoming_spec) {
            VLOG(1) << "PiecePut join rejected: config mismatch"
                    << ", key=" << key << ", write_id=" << incoming_write_id;
            return ErrorCode::INVALID_PARAMS;
        }
        if (HasOverlap(offset, length)) {
            VLOG(1) << "PiecePut join rejected: overlapping span"
                    << ", key=" << key << ", offset=" << offset
                    << ", size=" << length;
            return ErrorCode::INVALID_WRITE;
        }
        if (spans.size() >= kMaxSpans) {
            LOG(WARNING) << "PiecePut join rejected: span limit exceeded"
                         << ", key=" << key
                         << ", write_id=" << incoming_write_id
                         << ", max_spans=" << kMaxSpans;
            return ErrorCode::INVALID_PARAMS;
        }
        spans.push_back(PieceSpan{
            .offset = offset,
            .length = length,
            .writer = client_id,
            .start_time = now,
            .completed = false,
        });
        last_progress = now;
        return ErrorCode::OK;
    }

    // A round expires if any in-flight (uncompleted) span has exceeded the
    // per-write timeout, or if the incomplete assembly has had no accepted
    // start/commit progress for `timeout`.
    bool IsExpired(std::chrono::system_clock::time_point now,
                   std::chrono::seconds timeout) const noexcept {
        for (const auto& span : spans) {
            if (!span.completed && span.start_time + timeout <= now) {
                return true;
            }
        }
        return last_progress + timeout <= now;
    }

    // Anchor for delayed replica release so quarantine covers the latest write
    // activity across all spans in this round.
    std::chrono::system_clock::time_point ReleaseAnchor() const noexcept {
        auto anchor = last_progress;
        for (const auto& span : spans) {
            if (span.start_time > anchor) {
                anchor = span.start_time;
            }
        }
        return anchor;
    }

    bool MatchesIncarnation(
        std::string_view incoming_write_id, uint64_t expected_total_size,
        std::span<const ReplicaID> incoming_replica_ids) const noexcept {
        return write_id == incoming_write_id &&
               spec.total_size == expected_total_size &&
               std::ranges::equal(replica_ids, incoming_replica_ids);
    }

    tl::expected<FinishAction, ErrorCode> FinishSpan(
        const UUID& client_id, uint64_t offset, bool commit,
        std::chrono::system_clock::time_point now, std::string_view key = {}) {
        auto it = FindSpanByOffset(offset);
        if (it == spans.end()) {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        if (it->writer != client_id) {
            VLOG(1) << "PiecePut finish rejected: illegal client"
                    << ", key=" << key << ", client_id=" << client_id
                    << ", owner=" << it->writer;
            return tl::make_unexpected(ErrorCode::ILLEGAL_CLIENT);
        }
        if (it->completed) {
            return tl::make_unexpected(ErrorCode::INVALID_WRITE);
        }
        if (!commit) {
            spans.erase(it);
            return spans.empty() ? FinishAction::kAbort
                                 : FinishAction::kPartial;
        }
        it->completed = true;
        completed_bytes += it->length;
        last_progress = now;
        return completed_bytes == spec.total_size ? FinishAction::kComplete
                                                  : FinishAction::kPartial;
    }

    std::vector<Replica::Descriptor> SliceReplicas(
        std::span<const Replica> replicas, uint64_t offset,
        uint64_t piece_size) const {
        std::vector<Replica::Descriptor> descriptors;
        descriptors.reserve(replica_ids.size());
        for (const auto id : replica_ids) {
            const auto* replica = FindReplica(replicas, id);
            DCHECK(replica != nullptr);
            descriptors.push_back(
                replica->get_sliced_descriptor(offset, piece_size));
        }
        return descriptors;
    }

    // Verifies that all fixed allocation targets for this assembly still exist
    // as live PROCESSING MEMORY replicas on the object.
    bool AreTargetsValid(std::span<const Replica> replicas) const noexcept {
        if (replica_ids.empty() || replicas.size() != replica_ids.size()) {
            return false;
        }
        for (const auto id : replica_ids) {
            const auto* replica = FindReplica(replicas, id);
            if (replica == nullptr || !replica->is_memory_replica() ||
                !replica->is_processing() ||
                replica->has_invalid_mem_handle()) {
                return false;
            }
        }
        return true;
    }

   private:
    static const Replica* FindReplica(std::span<const Replica> replicas,
                                      ReplicaID id) noexcept {
        const auto it = std::find_if(
            replicas.begin(), replicas.end(),
            [id](const Replica& replica) { return replica.id() == id; });
        return it != replicas.end() ? &(*it) : nullptr;
    }

    bool HasOverlap(uint64_t offset, uint64_t length) const noexcept {
        for (const auto& span : spans) {
            if (offset < span.offset + span.length &&
                span.offset < offset + length) {
                return true;
            }
        }
        return false;
    }

    boost::container::small_vector<PieceSpan, 8>::iterator FindSpanByOffset(
        uint64_t offset) noexcept {
        return std::find_if(
            spans.begin(), spans.end(),
            [offset](const PieceSpan& span) { return span.offset == offset; });
    }
};

// Bounded short-lived fence recording abnormally aborted PiecePut rounds
// (target unmount, client offboarding, or timeout expiry) so late peers
// sharing the same (tenant_id, key, write_id) receive a deterministic error
// instead of silently opening a fresh incomplete round. Lock-free when empty.
class AbortedPieceWriteFence {
   public:
    static constexpr size_t kMaxEntries = 65536;

    void Record(std::string_view tenant_id, std::string_view key,
                std::string_view write_id, ErrorCode reason,
                std::chrono::system_clock::time_point expires_at,
                std::chrono::system_clock::time_point now) {
        if (write_id.empty()) {
            return;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        PruneExpiredLocked(now);
        const EntryKeyView lookup{tenant_id, key, write_id};
        if (const auto it = entries_.find(lookup); it != entries_.end()) {
            it->second->reason = reason;
            it->second->expires_at =
                std::max(it->second->expires_at, expires_at);
            order_.splice(order_.end(), order_, it->second);
            return;
        }
        if (order_.size() >= kMaxEntries) {
            entries_.erase(ViewOf(order_.front()));
            order_.pop_front();
        }
        order_.push_back(Node{
            .tenant_id = std::string(tenant_id),
            .key = std::string(key),
            .write_id = std::string(write_id),
            .reason = reason,
            .expires_at = expires_at,
        });
        const auto node_it = std::prev(order_.end());
        entries_.emplace(ViewOf(*node_it), node_it);
        has_entries_.store(true, std::memory_order_release);
    }

    std::optional<ErrorCode> Find(
        std::string_view tenant_id, std::string_view key,
        std::string_view write_id,
        std::chrono::system_clock::time_point now) const {
        if (!has_entries_.load(std::memory_order_acquire) || write_id.empty()) {
            return std::nullopt;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        const EntryKeyView lookup{tenant_id, key, write_id};
        const auto it = entries_.find(lookup);
        if (it == entries_.end()) {
            return std::nullopt;
        }
        if (it->second->expires_at <= now) {
            const auto node_it = it->second;
            entries_.erase(it);
            order_.erase(node_it);
            if (order_.empty()) {
                has_entries_.store(false, std::memory_order_release);
            }
            return std::nullopt;
        }
        return it->second->reason;
    }

    void Clear() {
        std::lock_guard<std::mutex> lock(mutex_);
        entries_.clear();
        order_.clear();
        has_entries_.store(false, std::memory_order_release);
    }

   private:
    struct Node {
        std::string tenant_id;
        std::string key;
        std::string write_id;
        ErrorCode reason{ErrorCode::INVALID_VERSION};
        std::chrono::system_clock::time_point expires_at{};
    };

    struct EntryKeyView {
        std::string_view tenant_id;
        std::string_view key;
        std::string_view write_id;

        bool operator<(const EntryKeyView& other) const noexcept {
            return std::tie(tenant_id, key, write_id) <
                   std::tie(other.tenant_id, other.key, other.write_id);
        }
    };

    using ListIter = std::list<Node>::iterator;

    static EntryKeyView ViewOf(const Node& node) noexcept {
        return {node.tenant_id, node.key, node.write_id};
    }

    void PruneExpiredLocked(
        std::chrono::system_clock::time_point now) const noexcept {
        while (!order_.empty() && order_.front().expires_at <= now) {
            entries_.erase(ViewOf(order_.front()));
            order_.pop_front();
        }
        if (order_.empty()) {
            has_entries_.store(false, std::memory_order_release);
        }
    }

    mutable std::atomic<bool> has_entries_{false};
    mutable std::mutex mutex_;
    // Declared before `entries_` so string_view keys are destroyed before the
    // owning `Node` storage.
    mutable std::list<Node> order_;
    mutable std::map<EntryKeyView, ListIter> entries_;
};

struct DynamicReplicaPending {
    UUID proposal_id{};
    UUID lease_id{};
    std::string source_segment;
    std::string target_segment;
    std::string target_domain;
    uint64_t version_epoch{0};
    int64_t expire_at_ms_epoch{0};
    UUID task_id{};
};

struct ReplicationTask {
    UUID client_id;
    std::chrono::system_clock::time_point start_time;
    enum class Type {
        COPY,
        MOVE,
    } type;
    ReplicaID source_id;
    std::vector<ReplicaID> replica_ids;
    UUID dynamic_replication_lease_id{};
    uint64_t dynamic_replication_version_epoch{0};
    bool durable_cleanup_pending{false};
    std::optional<ReplicaID> existing_move_target{};
    ReplicaPin source_pin{};
};

struct OffloadingTask {
    ReplicaID source_id;
    std::chrono::system_clock::time_point start_time;
    // Clients whose LocalDiskSegment::offloading_objects hold a mirror
    // for this key. One marker can cover several mirrors, since the
    // offload is pushed once per completed MEMORY replica and those
    // replicas may live on different clients.
    std::vector<UUID> mirror_clients;
    // RAII pin on the source MEMORY replica; auto-unpins when erased.
    ReplicaPin source_pin{};
    std::optional<uint64_t> weight_operation_id;
    // A copy LocalSsdManager tracks in flight (async offload-on-evict): the
    // id it was queued with (OffloadTaskItem::token); a report with another
    // one is not this copy's. 0 for an untracked copy.
    uint64_t token{0};
};

// Tracks an in-flight LOCAL_DISK -> MEMORY copy. The source
// LOCAL_DISK replica is refcnt-pinned for the duration of the task
// so it cannot be evicted.
//
// alloc_id pins down which staged PROCESSING MEMORY replica
enum class PromotionQueueResult {
    kQueued,
    kDisabled,
    kFrequencyRejected,
    kWatermarkRejected,
    kQueueCapRejected,
    kAlreadyInFlight,
    kMemoryReplicaPresent,
    kNoLocalDiskSource,
    kNotFound,
    kPushFailed,
};

enum class PromotionCandidateReason {
    kWatermark,
    kQueueCap,
    kPushFailed,
    kExecutionFailed,
};

struct PromotionCandidate {
    uint8_t sketch_score{0};
    std::chrono::steady_clock::time_point first_seen;
    std::chrono::steady_clock::time_point last_seen;
    std::chrono::steady_clock::time_point retry_after;
    PromotionCandidateReason last_reason{PromotionCandidateReason::kQueueCap};
    ErrorCode last_error{ErrorCode::OK};
    uint32_t retry_count{0};
    // Execution failures in this admission chain (AllocStart / TE-write /
    // SSD failures reported via NotifyPromotionFailure). Propagated into
    // PromotionTask at admission so the bound survives the candidate's
    // consumption; reset only when a genuinely new chain starts (fresh
    // insert with 0, e.g. after a give-up or a success).
    uint32_t execution_failures{0};
};

// NotifyPromotionSuccess should commit, so a concurrent Put on the
// same key cannot be confused with ours. 0 until
// PromotionAllocStart records the new replica.
//
// start_time is the reaper deadline anchor. Set at task admission
// and reset at PromotionAllocStart so each phase (queue-wait and
// active-transfer) gets its own full put_start_release_timeout_sec_
// window. Without the reset a backlogged task could enter active
// transfer with little TTL left, and the reaper could erase the
// staged replica by its allocation id mid-RDMA-write.
//
// holder_id is the client owning the source LOCAL_DISK segment and
// the only one authorized to commit (NotifyPromotionSuccess) or
// abort (NotifyPromotionFailure) the task. Without it, any client
// knowing the key could flip the staged PROCESSING replica to
// COMPLETE before the holder's RDMA write landed, exposing torn
// data to readers.
struct PromotionTask {
    ReplicaID source_id;    // the LOCAL_DISK replica being promoted
    ReplicaID alloc_id{0};  // the new MEMORY replica staged by AllocStart
    uint64_t object_size;
    std::chrono::system_clock::time_point start_time;
    UUID holder_id;  // owner of source LOCAL_DISK; only Notifier allowed
    // Execution failures so far in this admission chain. Read by
    // NotifyPromotionFailure before the task is erased and re-recorded as
    // execution_failures+1 until kMaxPromotionExecutionFailures. Note the
    // asymmetry with PromotionCandidate::execution_failures: admission
    // copies candidate -> task verbatim, failure re-record writes
    // task+1 -> candidate.
    uint32_t execution_failures{0};
    // SSD prefetch admission. NotifyPromotionSuccess grants a read lease
    // so the promoted replica survives until the follow-up get.
    bool from_prefetch{false};
    // RAII pin on the source LOCAL_DISK replica; auto-unpins when erased.
    ReplicaPin source_pin{};
};

}  // namespace mooncake
