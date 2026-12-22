// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>

namespace mooncake::store {

struct OwnerPushBudgetConfig {
    // Maximum reserved bytes across all active owners. Zero disables this cap.
    uint64_t max_bytes = 0;
    // Maximum number of owners with a reservation. Zero disables this cap.
    // Prefer max_inflight_ops/max_inflight_per_owner for incast shaping.
    uint32_t max_active_owners = 0;
    // Maximum concurrent owner-push operations across all owners. Zero
    // disables this cap.
    uint32_t max_inflight_ops = 0;
    // Maximum concurrent owner-push operations for one owner. Zero disables
    // this cap.
    uint32_t max_inflight_per_owner = 0;
    // Maximum time an admission waits for capacity. Zero means non-blocking.
    std::chrono::milliseconds wait_timeout{5000};
    // Observe over-budget admissions without blocking them.
    bool observe_only = false;

    bool enabled() const {
        return max_bytes > 0 || max_active_owners > 0 || max_inflight_ops > 0 ||
               max_inflight_per_owner > 0;
    }

    static OwnerPushBudgetConfig FromEnvironment();
};

struct OwnerPushBudgetState;

// A reader-side reservation for one in-flight owner-push operation. The
// reservation remains accounted while the owner may still be writing:
// Quarantine() keeps it charged after an Unknown result or fence timeout.
class OwnerPushBudgetLease {
   public:
    OwnerPushBudgetLease();
    ~OwnerPushBudgetLease();

    OwnerPushBudgetLease(const OwnerPushBudgetLease&) = delete;
    OwnerPushBudgetLease& operator=(const OwnerPushBudgetLease&) = delete;

    void Release();
    void Quarantine();
    bool active() const;
    uint64_t reserved_bytes() const;

   private:
    friend class OwnerPushBudget;
    friend struct OwnerPushBudgetState;

    OwnerPushBudgetLease(std::shared_ptr<OwnerPushBudgetState> state,
                         std::string owner, uint64_t request_bytes,
                         uint64_t reserved_bytes);

    std::shared_ptr<OwnerPushBudgetState> state_;
    std::string owner_;
    uint64_t request_bytes_ = 0;
    uint64_t reserved_bytes_ = 0;
    std::atomic<bool> active_{true};
};

// Per-reader admission control for owner-push data. It reserves an owner's
// max in-flight window at admission time, so a successful reservation bounds
// the aggregate bytes all active owners can have outstanding at this reader.
class OwnerPushBudget {
   public:
    struct Snapshot {
        uint64_t limit_bytes = 0;
        uint32_t limit_active_owners = 0;
        uint32_t limit_inflight_ops = 0;
        uint32_t limit_inflight_per_owner = 0;
        uint64_t reserved_bytes = 0;
        uint64_t inflight_ops = 0;
        uint32_t active_owners = 0;
        uint32_t quarantined_owners = 0;
        uint64_t wait_calls = 0;
        uint64_t wait_timeouts = 0;
        uint64_t observe_over_budget = 0;
    };

    explicit OwnerPushBudget(OwnerPushBudgetConfig config);
    static std::shared_ptr<OwnerPushBudget> FromEnvironment();

    // Reserves min(owner_window_bytes, current active requested bytes +
    // request_bytes) for |owner|. max_bytes limits the actual admitted bytes
    // across owners and may be smaller than owner_window_bytes; the check is
    // based on the bytes that can actually be in flight. Returns null when the
    // budget is disabled, the owner window is invalid, the admission is
    // rejected, or the admission wait times out.
    std::shared_ptr<OwnerPushBudgetLease> Acquire(const std::string& owner,
                                                  uint64_t owner_window_bytes,
                                                  uint64_t request_bytes);

    bool observeOnly() const;
    Snapshot GetSnapshot() const;

   private:
    std::shared_ptr<OwnerPushBudgetState> state_;
};

}  // namespace mooncake::store
