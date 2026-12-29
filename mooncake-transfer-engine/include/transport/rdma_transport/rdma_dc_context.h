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

#ifndef RDMA_DC_CONTEXT_H
#define RDMA_DC_CONTEXT_H

#include <infiniband/verbs.h>

#include <atomic>
#include <climits>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "config.h"
#include "error.h"
#include "transport/transport.h"

namespace mooncake {

class RdmaContext;
class TransferMetadata;
struct RailCounters;

struct CachedDcPeerInfo {
    uint32_t lid{0};
    std::string gid;
    uint32_t dct_num{0};
    uint64_t dc_key{0};
};

// Resolves peer DCT metadata strictly from local in-memory metadata caches
// without performing network I/O on the transfer worker thread.
bool resolveCachedDcPeerInfo(TransferMetadata &meta,
                             Transport::SegmentID target_id,
                             const std::string &peer_nic_path,
                             CachedDcPeerInfo &out,
                             bool *segment_found = nullptr);

// Parses a colon-separated 16-byte GID string (e.g. "0000:0000:...").
// Returns 0 on success, ERR_INVALID_ARGUMENT on malformed input.
int parseRdmaGidString(const std::string &gid_str, ibv_gid &gid_out);

// Generates a non-zero 64-bit random DCT access key for an RNIC context.
uint64_t generateRandomDcKey();

// Selects a DCI index for a worker. For ROUND_ROBIN, rr_counter is owned
// exclusively by the calling worker thread and advanced on each selection.
size_t selectDciIndex(RdmaDcDciSelection policy,
                      const std::string &peer_nic_path, size_t num_dci,
                      uint64_t &rr_counter);

inline constexpr size_t kMaxDciPerWorker = 64;
inline constexpr size_t kDefaultMaxPeerCacheEntries = 4096;

struct DciBatchAssignment {
    size_t dci_index{0};
    size_t start{0};
    size_t count{0};
};

// Computes per-DCI slice assignments for a single submitPostSend batch.
// PEER_HASH assigns up to available_dcis[0] (preserving peer affinity);
// ROUND_ROBIN stripes evenly across available_dcis (matching RdmaEndPoint
// multi-QP striping). Writes at most max_out entries and returns count.
size_t planDciBatchStriping(RdmaDcDciSelection policy,
                            const std::pair<size_t, int> *available_dcis,
                            size_t available_count, size_t requested,
                            int cq_remaining, DciBatchAssignment *out,
                            size_t max_out);

// Returns the number of leading slices (at most max_count) that share the
// first slice's target_id. One worker queue entry is keyed by peer_nic_path
// only, so a batch can contain slices for more than one SegmentID; posting
// only this prefix keeps a single resolved peer target consistent.
size_t contiguousSameTargetPrefix(
    const std::vector<Transport::Slice *> &slice_list, size_t max_count);

inline constexpr uint32_t kDefaultDciMaxRecoveryAttempts = 5;
inline constexpr uint64_t kDefaultDciInitialBackoffNs = 10'000'000ULL;
inline constexpr uint64_t kDefaultDciMaxBackoffNs = 1'000'000'000ULL;

enum class DciState : uint8_t {
    HEALTHY = 0,
    NEEDS_DRAIN = 1,
    DRAINING = 2,
    RECOVERING = 3,
    BACKOFF = 4,
    QUARANTINED = 5,
};

struct DcPeerKey {
    uint32_t lid{0};
    std::string gid;
    uint32_t dct_num{0};
    uint64_t dc_key{0};
    int local_gid_index{-1};

    bool operator==(const DcPeerKey &other) const = default;
};

struct DcPeerTarget {
    std::string peer_nic_path;
    DcPeerKey key;
    ibv_ah *ah{nullptr};
    uint64_t inflight{0};
    bool retired{false};
    bool visited{false};
    RailCounters *rail_counters{nullptr};
    Transport::SegmentID target_id{0};
    bool has_target_id{false};
    std::list<std::string>::iterator fifo_it{};
    bool in_fifo{false};
    size_t retired_index{0};
};

// Per-worker peer AH cache. Accessed exclusively from the owning transfer
// worker thread during normal operation and torn down in deconstruct() after
// workers have joined, so no internal mutex is required. An ibv_ah is never
// destroyed while inflight > 0; superseded or evicted entries move to retired_
// until their last outstanding WR completes.
class DcPeerCache {
   public:
    using AhCreator =
        std::function<ibv_ah *(const DcPeerKey &, const ibv_gid &)>;
    using AhDestroyer = std::function<int(ibv_ah *)>;

    explicit DcPeerCache(size_t max_entries = kDefaultMaxPeerCacheEntries);
    DcPeerCache(AhCreator creator, AhDestroyer destroyer,
                size_t max_entries = kDefaultMaxPeerCacheEntries);
    ~DcPeerCache();

    DcPeerCache(const DcPeerCache &) = delete;
    DcPeerCache &operator=(const DcPeerCache &) = delete;

    // Hot-path lookup: returns the active non-retired target for
    // peer_nic_path when its cached target_id matches (zero locks, zero
    // metadata or GID parsing). Marks the entry visited for SIEVE eviction.
    // Returns nullptr on miss.
    DcPeerTarget *findActive(const std::string &peer_nic_path,
                             Transport::SegmentID target_id);

    // Returns a cached target matching key, or creates a new ibv_ah (retiring
    // any stale entry for peer_nic_path and evicting via SIEVE if at
    // capacity). Returns nullptr on AH failure.
    DcPeerTarget *getOrResolve(const std::string &peer_nic_path,
                               const DcPeerKey &key, const ibv_gid &peer_gid,
                               RailCounters *rail_counters = nullptr,
                               Transport::SegmentID target_id = 0);

    void onPost(DcPeerTarget *target);
    void onComplete(DcPeerTarget *target);

    void invalidatePeer(const std::string &peer_nic_path);
    void invalidateAll(uint64_t new_generation);
    void syncGeneration(uint64_t global_generation);
    void clearForce();

    size_t maxEntries() const { return max_entries_; }
    size_t activeCount() const { return active_.size(); }
    size_t retiredCount() const { return retired_.size(); }
    uint64_t observedGeneration() const { return observed_generation_; }

   private:
    using ActiveMap =
        std::unordered_map<std::string, std::unique_ptr<DcPeerTarget>>;
    using FifoList = std::list<std::string>;

    void retireEntry(ActiveMap::iterator it);
    void evictOne();
    void destroyAh(ibv_ah *ah) const;

    AhCreator ah_creator_;
    AhDestroyer ah_destroyer_;
    size_t max_entries_{kDefaultMaxPeerCacheEntries};
    ActiveMap active_;
    FifoList fifo_list_;
    std::optional<FifoList::iterator> hand_;
    std::vector<std::unique_ptr<DcPeerTarget>> retired_;
    uint64_t observed_generation_{0};
};

// Lock-free per-worker, per-DCI recovery state table. requestDrain() may be
// called from any thread (async event, CQ poller, monitor disconnect);
// processWorker() runs exclusively on the owning worker thread.
class DciRecoveryTable {
   public:
    DciRecoveryTable() = default;
    DciRecoveryTable(int num_workers, size_t num_dci_per_worker,
                     uint32_t max_attempts = kDefaultDciMaxRecoveryAttempts,
                     uint64_t initial_backoff_ns = kDefaultDciInitialBackoffNs,
                     uint64_t max_backoff_ns = kDefaultDciMaxBackoffNs);

    DciRecoveryTable(const DciRecoveryTable &) = delete;
    DciRecoveryTable &operator=(const DciRecoveryTable &) = delete;

    void reset(int num_workers, size_t num_dci_per_worker,
               uint32_t max_attempts = kDefaultDciMaxRecoveryAttempts,
               uint64_t initial_backoff_ns = kDefaultDciInitialBackoffNs,
               uint64_t max_backoff_ns = kDefaultDciMaxBackoffNs);

    int numWorkers() const { return static_cast<int>(num_workers_); }
    size_t numDciPerWorker() const { return num_dci_; }

    DciState state(int worker_id, size_t dci_idx) const;
    bool isHealthy(int worker_id, size_t dci_idx) const;
    bool isQuarantined(int worker_id, size_t dci_idx) const;
    bool requestDrain(int worker_id, size_t dci_idx);
    void requestDrainAll();
    bool hasPendingRecovery(int worker_id) const;

    template <typename MoveToErrFn, typename ResetToRtsFn>
    int processWorker(int worker_id, uint64_t now_ns,
                      const std::function<int(size_t)> &get_depth,
                      MoveToErrFn &&move_to_err, ResetToRtsFn &&reset_to_rts) {
        if (worker_id < 0 || static_cast<size_t>(worker_id) >= num_workers_) {
            return ERR_INVALID_ARGUMENT;
        }
        int ret = 0;
        for (size_t d = 0; d < num_dci_; ++d) {
            const size_t slot_idx = index(worker_id, d);
            auto &cell = states_[slot_idx];
            auto &slot_meta = meta_[slot_idx];
            const DciState st =
                static_cast<DciState>(cell.load(std::memory_order_acquire));
            if (st == DciState::HEALTHY || st == DciState::QUARANTINED) {
                continue;
            }

            if (st == DciState::BACKOFF && now_ns < slot_meta.next_retry_ns) {
                continue;
            }

            if (st == DciState::NEEDS_DRAIN || st == DciState::BACKOFF) {
                if (get_depth(d) > 0) {
                    const int rc = move_to_err(d);
                    if (rc != 0) {
                        // The QP could not be moved to ERR, so its outstanding
                        // WRs will not be flushed. Do not enter DRAINING
                        // (which only waits for depth zero); back off and
                        // quarantine through the bounded recovery policy.
                        recordResetFailure(cell, slot_meta, now_ns);
                        ret = rc < 0 ? rc : ERR_ENDPOINT;
                        if (cell.load(std::memory_order_acquire) ==
                                static_cast<uint8_t>(DciState::QUARANTINED) &&
                            get_depth(d) > 0) {
                            // Best-effort terminal cleanup: resetting the QP
                            // flushes outstanding WRs as WR_FLUSH_ERR so the
                            // slices retire through the normal flush path
                            // instead of staying WAITING forever.
                            (void)reset_to_rts(d);
                        }
                        continue;
                    }
                    cell.store(static_cast<uint8_t>(DciState::DRAINING),
                               std::memory_order_release);
                    continue;
                }
                cell.store(static_cast<uint8_t>(DciState::RECOVERING),
                           std::memory_order_release);
                const int rc = reset_to_rts(d);
                if (rc != 0) {
                    recordResetFailure(cell, slot_meta, now_ns);
                    ret = rc < 0 ? rc : ERR_ENDPOINT;
                } else {
                    slot_meta.consecutive_failures = 0;
                    slot_meta.next_retry_ns = 0;
                    publishHealthy(cell);
                }
            } else if (st == DciState::DRAINING) {
                if (get_depth(d) == 0) {
                    cell.store(static_cast<uint8_t>(DciState::RECOVERING),
                               std::memory_order_release);
                    const int rc = reset_to_rts(d);
                    if (rc != 0) {
                        recordResetFailure(cell, slot_meta, now_ns);
                        ret = rc < 0 ? rc : ERR_ENDPOINT;
                    } else {
                        slot_meta.consecutive_failures = 0;
                        slot_meta.next_retry_ns = 0;
                        publishHealthy(cell);
                    }
                }
            } else if (st == DciState::RECOVERING) {
                if (get_depth(d) > 0) {
                    cell.store(static_cast<uint8_t>(DciState::DRAINING),
                               std::memory_order_release);
                    continue;
                }
                const int rc = reset_to_rts(d);
                if (rc != 0) {
                    recordResetFailure(cell, slot_meta, now_ns);
                    ret = rc < 0 ? rc : ERR_ENDPOINT;
                } else {
                    slot_meta.consecutive_failures = 0;
                    slot_meta.next_retry_ns = 0;
                    publishHealthy(cell);
                }
            }
        }
        return ret;
    }

   private:
    // Publishes HEALTHY only if the slot is still in RECOVERING. A QP_FATAL
    // arriving while reset_to_rts() runs calls requestDrain() and re-arms
    // NEEDS_DRAIN; in that case leave NEEDS_DRAIN so the next pass drains and
    // resets the QP again instead of hiding the error.
    bool publishHealthy(std::atomic<uint8_t> &cell) {
        uint8_t expected = static_cast<uint8_t>(DciState::RECOVERING);
        return cell.compare_exchange_strong(
            expected, static_cast<uint8_t>(DciState::HEALTHY),
            std::memory_order_acq_rel, std::memory_order_acquire);
    }

    struct SlotMeta {
        uint32_t consecutive_failures{0};
        uint64_t next_retry_ns{0};
    };

    uint64_t computeBackoffNs(uint32_t failures) const {
        if (initial_backoff_ns_ == 0 || max_backoff_ns_ == 0) return 0;
        const uint32_t shift =
            failures > 1 ? std::min<uint32_t>(failures - 1, 20) : 0;
        uint64_t delay = initial_backoff_ns_;
        if (shift > 0 && delay <= (max_backoff_ns_ >> shift)) {
            delay <<= shift;
        } else if (shift > 0) {
            delay = max_backoff_ns_;
        }
        return std::min(delay, max_backoff_ns_);
    }

    void recordResetFailure(std::atomic<uint8_t> &cell, SlotMeta &slot_meta,
                            uint64_t now_ns) {
        ++slot_meta.consecutive_failures;
        if (max_recovery_attempts_ > 0 &&
            slot_meta.consecutive_failures >= max_recovery_attempts_) {
            slot_meta.next_retry_ns = 0;
            cell.store(static_cast<uint8_t>(DciState::QUARANTINED),
                       std::memory_order_release);
            return;
        }
        const uint64_t backoff =
            computeBackoffNs(slot_meta.consecutive_failures);
        slot_meta.next_retry_ns =
            (UINT64_MAX - now_ns < backoff) ? UINT64_MAX : now_ns + backoff;
        cell.store(static_cast<uint8_t>(DciState::BACKOFF),
                   std::memory_order_release);
    }

    bool validIndices(int worker_id, size_t dci_idx) const {
        return worker_id >= 0 &&
               static_cast<size_t>(worker_id) < num_workers_ &&
               dci_idx < num_dci_;
    }

    size_t index(int worker_id, size_t dci_idx) const {
        return static_cast<size_t>(worker_id) * num_dci_ + dci_idx;
    }

    size_t num_workers_{0};
    size_t num_dci_{0};
    uint32_t max_recovery_attempts_{kDefaultDciMaxRecoveryAttempts};
    uint64_t initial_backoff_ns_{kDefaultDciInitialBackoffNs};
    uint64_t max_backoff_ns_{kDefaultDciMaxBackoffNs};
    std::unique_ptr<std::atomic<uint8_t>[]> states_;
    std::vector<SlotMeta> meta_;
};

// Non-copyable RAII guard for a DCI verbs QP handle. Ensures partial worker
// initialization failures release previously created QPs automatically.
class OwnedDciQp {
   public:
    using Destroyer = int (*)(ibv_qp *);

    OwnedDciQp() = default;
    explicit OwnedDciQp(ibv_qp *qp, Destroyer destroyer = &ibv_destroy_qp);
    ~OwnedDciQp();

    OwnedDciQp(const OwnedDciQp &) = delete;
    OwnedDciQp &operator=(const OwnedDciQp &) = delete;

    OwnedDciQp(OwnedDciQp &&other) noexcept;
    OwnedDciQp &operator=(OwnedDciQp &&other) noexcept;

    ibv_qp *get() const { return qp_; }
    explicit operator bool() const { return qp_ != nullptr; }

    int reset(ibv_qp *new_qp = nullptr);

   private:
    ibv_qp *qp_{nullptr};
    Destroyer destroyer_{&ibv_destroy_qp};
};

inline constexpr uint32_t kDefaultDctMaxRecoveryAttempts = 10;
inline constexpr uint64_t kDefaultDctInitialBackoffNs = 200'000'000ULL;
inline constexpr uint64_t kDefaultDctMaxBackoffNs = 5'000'000'000ULL;

enum class QpFatalEventResult : uint8_t {
    kIgnored = 0,
    kDciRecoveryScheduled = 1,
    kLocalDctRecovered = 2,
    kLocalDctRecoveryPending = 3,
};

enum class DctRecoveryStatus : uint8_t {
    kIdle = 0,
    kWaiting = 1,
    kPending = 2,
    kRecovered = 3,
    kExhausted = 4,
};

// Coordinates local DCT recreation and metadata publication with exponential
// backoff. If recreate succeeds and metadata publication fails, subsequent
// retries invoke only publish_fn without tearing down the healthy DCT.
class DctRecoveryController {
   public:
    explicit DctRecoveryController(
        uint32_t max_attempts = kDefaultDctMaxRecoveryAttempts,
        uint64_t initial_backoff_ns = kDefaultDctInitialBackoffNs,
        uint64_t max_backoff_ns = kDefaultDctMaxBackoffNs);

    void reset();
    void markPending(bool needs_recreate, bool needs_publish);

    bool hasPending() const { return needs_recreate_ || needs_publish_; }
    bool isExhausted() const { return exhausted_; }
    bool needsRecreate() const { return needs_recreate_; }
    bool needsPublish() const { return needs_publish_; }
    uint32_t consecutiveFailures() const { return consecutive_failures_; }

    template <typename RecreateFn, typename PublishFn>
    DctRecoveryStatus step(uint64_t now_ns, RecreateFn &&recreate_fn,
                           PublishFn &&publish_fn) {
        if (!hasPending()) return DctRecoveryStatus::kIdle;
        if (exhausted_) return DctRecoveryStatus::kExhausted;
        if (consecutive_failures_ > 0 && now_ns < next_retry_ns_) {
            return DctRecoveryStatus::kWaiting;
        }

        if (needs_recreate_) {
            if (recreate_fn() != 0) {
                return recordFailure(now_ns);
            }
            needs_recreate_ = false;
        }
        if (needs_publish_) {
            if (publish_fn() != 0) {
                return recordFailure(now_ns);
            }
            needs_publish_ = false;
        }

        consecutive_failures_ = 0;
        next_retry_ns_ = 0;
        exhausted_ = false;
        return DctRecoveryStatus::kRecovered;
    }

   private:
    DctRecoveryStatus recordFailure(uint64_t now_ns);
    uint64_t computeBackoffNs(uint32_t failures) const;

    uint32_t max_attempts_{kDefaultDctMaxRecoveryAttempts};
    uint64_t initial_backoff_ns_{kDefaultDctInitialBackoffNs};
    uint64_t max_backoff_ns_{kDefaultDctMaxBackoffNs};
    bool needs_recreate_{false};
    bool needs_publish_{false};
    bool exhausted_{false};
    uint32_t consecutive_failures_{0};
    uint64_t next_retry_ns_{0};
};

// Manages per-context mlx5 Dynamically Connected resources: one shared DCT
// for incoming remote RDMA READ/WRITE requests and per-worker DCI QP pools.
// Owned by RdmaContext.
class RdmaDcContext {
   public:
    explicit RdmaDcContext(RdmaContext &context);
    ~RdmaDcContext();

    RdmaDcContext(const RdmaDcContext &) = delete;
    RdmaDcContext &operator=(const RdmaDcContext &) = delete;

    int construct(int num_workers, size_t num_dci_per_worker);
    int deconstruct();

    bool initialized() const {
        return initialized_.load(std::memory_order_acquire);
    }
    uint32_t dctNum() const { return dct_num_.load(std::memory_order_acquire); }
    uint64_t dcKey() const { return dc_key_; }
    size_t getTotalQPNumber() const;

    int submitPostSend(int worker_id, const std::string &peer_nic_path,
                       std::vector<Transport::Slice *> &slice_list,
                       std::vector<Transport::Slice *> &failed_slice_list,
                       size_t max_count = SIZE_MAX);

    void onSliceCompleted(int worker_id, Transport::Slice *slice);
    void onDciWcError(int worker_id, int dci_index,
                      const std::string &peer_nic_path);
    void processDciRecovery(int worker_id);
    bool hasPendingRecovery(int worker_id) const;

    // Recreates the local DCT under dct_mutex_ after GID changes and bumps
    // peer_cache_generation_ so workers rebuild peer AHs lazily.
    int refreshLocalDct(int gid_index, const ibv_gid &local_gid);
    void invalidateAllPeers();
    int drainAllDcis();
    QpFatalEventResult onQpFatalAsyncEvent(uint32_t qp_num);
    bool hasPendingDctRecovery() const;
    DctRecoveryStatus processPendingDctRecovery(uint64_t now_ns);
    void clearPendingDctRecovery();

#ifdef WITH_METRICS
    RailCounters *railCountersForSlice(const Transport::Slice *slice) const;
#endif

   private:
    struct Impl;

    RdmaContext &context_;
    std::atomic<bool> initialized_{false};
    std::atomic<uint32_t> dct_num_{0};
    uint64_t dc_key_{0};
    std::atomic<uint64_t> peer_cache_generation_{0};
    // Monitor-thread owned while workers run; cleared in deconstruct().
    DctRecoveryController dct_recovery_;
    std::atomic<bool> dct_recovery_pending_{false};
    mutable std::mutex
        dct_mutex_;  // Protects dct_qp_/dct_srq_/dct_cq_ lifecycle
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake

#endif  // RDMA_DC_CONTEXT_H
