// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#include "owner_push_budget.h"

#include <algorithm>
#include <condition_variable>
#include <deque>
#include <limits>
#include <list>
#include <mutex>
#include <unordered_map>
#include <utility>

#include <glog/logging.h>

#include "environ.h"
#include "environment_variables.h"

namespace mooncake::store {
namespace {

uint64_t SaturatingAdd(uint64_t lhs, uint64_t rhs) {
    if (rhs > std::numeric_limits<uint64_t>::max() - lhs)
        return std::numeric_limits<uint64_t>::max();
    return lhs + rhs;
}

uint64_t SaturatingSub(uint64_t lhs, uint64_t rhs) {
    return rhs > lhs ? 0 : lhs - rhs;
}

}  // namespace

struct OwnerPushBudgetState
    : std::enable_shared_from_this<OwnerPushBudgetState> {
    using Clock = std::chrono::steady_clock;

    // This grace period estimates residual NIC load. It never authorizes
    // reuse of a destination whose write outcome is unknown.
    static constexpr auto kChargeGrace = std::chrono::seconds(1);
    struct Charge {
        Clock::time_point expires;
        std::string owner;
        uint64_t bytes;
    };

    struct Account {
        uint32_t active_ops = 0;
        uint64_t window_bytes = 0;
        uint64_t active_requested = 0;
        uint64_t quarantined_bytes = 0;
        uint64_t reserved_bytes = 0;
    };

    struct Waiter {
        std::condition_variable cv;
        Clock::time_point wake_at;
        bool granted = false;
        std::string owner;
        uint64_t owner_window_bytes = 0;
        uint64_t request_bytes = 0;
        std::shared_ptr<OwnerPushBudgetLease> lease;
    };

    explicit OwnerPushBudgetState(OwnerPushBudgetConfig config_)
        : config(config_) {}

    uint64_t ReservedFor(const Account& account, uint64_t window_bytes) const {
        return std::min(window_bytes, SaturatingAdd(account.active_requested,
                                                    account.quarantined_bytes));
    }

    void ApplyReservedDelta(Account& account, uint64_t old_reserved,
                            uint64_t new_reserved) {
        if (new_reserved >= old_reserved) {
            total_reserved =
                SaturatingAdd(total_reserved, new_reserved - old_reserved);
        } else {
            total_reserved =
                SaturatingSub(total_reserved, old_reserved - new_reserved);
        }
        account.reserved_bytes = new_reserved;
    }

    struct Admission {
        uint64_t old_reserved = 0;
        uint64_t new_reserved = 0;
        bool owners_full = false;
        bool inflight_full = false;
        bool owner_inflight_full = false;
        bool bytes_full = false;

        bool globallyBlocked() const {
            return owners_full || inflight_full || bytes_full;
        }

        bool blocked() const {
            return globallyBlocked() || owner_inflight_full;
        }
    };

    Admission Evaluate(const std::string& owner, uint64_t owner_window_bytes,
                       uint64_t request_bytes) const {
        const auto it = accounts.find(owner);
        const Account* account = it == accounts.end() ? nullptr : &it->second;
        const uint64_t window =
            account ? std::max(account->window_bytes, owner_window_bytes)
                    : owner_window_bytes;
        Admission admission;
        admission.old_reserved = account ? account->reserved_bytes : 0;
        const uint64_t new_requested = SaturatingAdd(
            account ? account->active_requested : 0, request_bytes);
        admission.new_reserved = std::min(
            window, SaturatingAdd(new_requested,
                                  account ? account->quarantined_bytes : 0));
        const uint64_t delta = admission.new_reserved - admission.old_reserved;
        const bool new_owner = account == nullptr;
        admission.owners_full = config.max_active_owners > 0 && new_owner &&
                                accounts.size() >= config.max_active_owners;
        admission.inflight_full = config.max_inflight_ops > 0 &&
                                  total_active_ops >= config.max_inflight_ops;
        admission.owner_inflight_full =
            config.max_inflight_per_owner > 0 && account &&
            account->active_ops >= config.max_inflight_per_owner;
        const bool request_exceeds_budget =
            config.max_bytes > 0 &&
            std::min(window, request_bytes) > config.max_bytes;
        admission.bytes_full =
            request_exceeds_budget ||
            (config.max_bytes > 0 &&
             delta >
                 config.max_bytes - std::min(config.max_bytes, total_reserved));
        return admission;
    }

    std::shared_ptr<OwnerPushBudgetLease> GrantLocked(
        const std::string& owner, uint64_t owner_window_bytes,
        uint64_t request_bytes) {
        const auto it = accounts.find(owner);
        Account& account =
            it == accounts.end()
                ? accounts.emplace(owner, Account{}).first->second
                : it->second;
        const uint64_t old_reserved = account.reserved_bytes;
        account.window_bytes =
            std::max(account.window_bytes, owner_window_bytes);
        ++account.active_ops;
        account.active_requested =
            SaturatingAdd(account.active_requested, request_bytes);
        ++total_active_ops;
        const uint64_t new_reserved =
            ReservedFor(account, account.window_bytes);
        ApplyReservedDelta(account, old_reserved, new_reserved);
        // The lease constructor is private; std::make_shared cannot see it
        // even from a friend, so construct it directly here.
        return std::shared_ptr<OwnerPushBudgetLease>(new OwnerPushBudgetLease(
            shared_from_this(), owner, request_bytes, new_reserved));
    }

    void ExpireChargesLocked() {
        if (charges.empty()) return;
        const auto now = Clock::now();
        while (!charges.empty() && charges.front().expires <= now) {
            const auto& charge = charges.front();
            auto& account = accounts.at(charge.owner);
            account.quarantined_bytes =
                SaturatingSub(account.quarantined_bytes, charge.bytes);
            ApplyReservedDelta(account, account.reserved_bytes,
                               ReservedFor(account, account.window_bytes));
            if (!account.active_ops && !account.quarantined_bytes)
                accounts.erase(charge.owner);
            charges.pop_front();
        }
    }

    // A global limit needs capacity to drain. Only a per-owner limit
    // allows requests for other owners to pass an older waiter.
    void DispatchLocked() {
        ExpireChargesLocked();
        for (auto it = waiters.begin(); it != waiters.end();) {
            Waiter* waiter = *it;
            const auto admission =
                Evaluate(waiter->owner, waiter->owner_window_bytes,
                         waiter->request_bytes);
            if (admission.globallyBlocked()) break;
            if (admission.owner_inflight_full) {
                ++it;
                continue;
            }
            waiter->lease =
                GrantLocked(waiter->owner, waiter->owner_window_bytes,
                            waiter->request_bytes);
            waiter->granted = true;
            auto* cv = &waiter->cv;
            it = waiters.erase(it);
            cv->notify_one();
        }
        // The oldest remaining waiter handles the next expiry, even when
        // the charge was added after it went to sleep. No timer thread or
        // further release is needed to restart the queue.
        if (!waiters.empty() && !charges.empty() &&
            waiters.front()->wake_at > charges.front().expires) {
            waiters.front()->wake_at = charges.front().expires;
            waiters.front()->cv.notify_one();
        }
    }

    std::shared_ptr<OwnerPushBudgetLease> Acquire(const std::string& owner,
                                                  uint64_t owner_window_bytes,
                                                  uint64_t request_bytes) {
        if (owner.empty() || owner_window_bytes == 0 || request_bytes == 0)
            return nullptr;

        std::unique_lock lock(mutex);
        ExpireChargesLocked();
        if (!config.observe_only && config.max_bytes > 0) {
            const auto it = accounts.find(owner);
            const uint64_t window =
                it == accounts.end()
                    ? owner_window_bytes
                    : std::max(it->second.window_bytes, owner_window_bytes);
            if (std::min(window, request_bytes) > config.max_bytes) {
                LOG_FIRST_N(WARNING, 1)
                    << "Owner-push reader budget " << config.max_bytes
                    << " cannot admit request " << request_bytes << " for "
                    << owner << " (owner window " << window << ")";
                return nullptr;
            }
        }

        if (config.observe_only) {
            const Admission admission =
                Evaluate(owner, owner_window_bytes, request_bytes);
            if (admission.blocked()) {
                ++observe_over_budget;
                LOG_FIRST_N(WARNING, 8)
                    << "Owner-push reader budget observe-only: over budget for "
                    << owner << " (reserved=" << total_reserved
                    << ", limit=" << config.max_bytes
                    << ", inflight=" << total_active_ops
                    << ", limit_inflight=" << config.max_inflight_ops
                    << ", owners=" << accounts.size()
                    << ", max_owners=" << config.max_active_owners << ")";
            }
            return GrantLocked(owner, owner_window_bytes, request_bytes);
        }

        Waiter waiter;
        waiter.owner = owner;
        waiter.owner_window_bytes = owner_window_bytes;
        waiter.request_bytes = request_bytes;
        const auto deadline = Clock::now() + config.wait_timeout;
        waiter.wake_at = deadline;
        waiters.push_back(&waiter);
        bool waited = false;
        DispatchLocked();
        while (!waiter.granted) {
            if (config.wait_timeout <= std::chrono::milliseconds(0)) {
                ++wait_timeouts;
                LOG_FIRST_N(WARNING, 8)
                    << "Owner-push reader budget rejected " << owner
                    << " without waiting (reserved=" << total_reserved
                    << ", limit=" << config.max_bytes
                    << ", inflight=" << total_active_ops
                    << ", limit_inflight=" << config.max_inflight_ops << ")";
                break;
            }
            if (!waited) {
                ++wait_calls;
                waited = true;
            }
            // DispatchLocked may shorten wake_at while the lock is released.
            const auto wake_at = waiter.wake_at;
            const auto status = waiter.cv.wait_until(lock, wake_at);
            if (waiter.granted) break;
            if (status == std::cv_status::timeout) {
                if (wake_at < deadline && Clock::now() < deadline) {
                    waiter.wake_at = deadline;
                    DispatchLocked();
                    continue;
                }
                ++wait_timeouts;
                LOG_FIRST_N(WARNING, 8)
                    << "Owner-push reader budget wait timed out for " << owner
                    << " after " << config.wait_timeout.count()
                    << " ms (reserved=" << total_reserved
                    << ", limit=" << config.max_bytes
                    << ", inflight=" << total_active_ops
                    << ", limit_inflight=" << config.max_inflight_ops
                    << ", owners=" << accounts.size() << ")";
                break;
            }
        }
        if (!waiter.granted) {
            waiters.remove(&waiter);
            // A timed-out head may have been holding back a smaller request.
            DispatchLocked();
            return nullptr;
        }
        return std::move(waiter.lease);
    }

    void Finish(const std::string& owner, uint64_t request_bytes,
                bool quarantine) {
        std::unique_lock lock(mutex);
        const auto it = accounts.find(owner);
        if (it == accounts.end()) return;
        Account& account = it->second;
        const uint64_t old_reserved = account.reserved_bytes;
        if (account.active_ops > 0) {
            --account.active_ops;
            total_active_ops = SaturatingSub(total_active_ops, 1);
        }
        account.active_requested =
            SaturatingSub(account.active_requested, request_bytes);
        if (quarantine) {
            // Each charge expires independently, including repeated losses
            // on a still-active endpoint. The fixed grace keeps FIFO order.
            charges.push_back(
                {Clock::now() + kChargeGrace, owner, request_bytes});
            account.quarantined_bytes =
                SaturatingAdd(account.quarantined_bytes, request_bytes);
        }
        const uint64_t new_reserved =
            ReservedFor(account, account.window_bytes);
        ApplyReservedDelta(account, old_reserved, new_reserved);
        if (account.active_ops == 0 && account.quarantined_bytes == 0)
            accounts.erase(it);
        DispatchLocked();
    }

    OwnerPushBudget::Snapshot GetSnapshot() {
        std::lock_guard lock(mutex);
        ExpireChargesLocked();
        OwnerPushBudget::Snapshot snapshot;
        snapshot.limit_bytes = config.max_bytes;
        snapshot.limit_active_owners = config.max_active_owners;
        snapshot.limit_inflight_ops = config.max_inflight_ops;
        snapshot.limit_inflight_per_owner = config.max_inflight_per_owner;
        snapshot.reserved_bytes = total_reserved;
        snapshot.inflight_ops = total_active_ops;
        snapshot.active_owners = static_cast<uint32_t>(accounts.size());
        for (const auto& [owner, account] : accounts) {
            (void)owner;
            if (account.quarantined_bytes > 0) ++snapshot.quarantined_owners;
        }
        snapshot.wait_calls = wait_calls;
        snapshot.wait_timeouts = wait_timeouts;
        snapshot.observe_over_budget = observe_over_budget;
        return snapshot;
    }

    std::mutex mutex;
    OwnerPushBudgetConfig config;
    std::unordered_map<std::string, Account> accounts;
    std::deque<Charge> charges;
    std::list<Waiter*> waiters;
    uint64_t total_reserved = 0;
    uint64_t total_active_ops = 0;
    uint64_t wait_calls = 0;
    uint64_t wait_timeouts = 0;
    uint64_t observe_over_budget = 0;
};

OwnerPushBudgetConfig OwnerPushBudgetConfig::FromEnvironment() {
    using Variables = OwnerPushBudgetEnvironmentVariables;
    const Environ& environ = Environ::Process();
    OwnerPushBudgetConfig config;
    config.max_bytes = environ.GetTypedOr(
        Variables::MC_STORE_OWNER_PUSH_READER_BUDGET_BYTES, uint64_t{0});
    config.max_active_owners = environ.GetTypedOr(
        Variables::MC_STORE_OWNER_PUSH_READER_MAX_OWNERS, uint32_t{0});
    config.max_active_owners =
        std::min<uint32_t>(config.max_active_owners, 4096);
    config.max_inflight_ops = environ.GetTypedOr(
        Variables::MC_STORE_OWNER_PUSH_READER_MAX_INFLIGHT_OPS, uint32_t{0});
    config.max_inflight_ops = std::min<uint32_t>(config.max_inflight_ops, 4096);
    config.max_inflight_per_owner = environ.GetTypedOr(
        Variables::MC_STORE_OWNER_PUSH_READER_MAX_INFLIGHT_PER_OWNER,
        uint32_t{0});
    config.max_inflight_per_owner =
        std::min<uint32_t>(config.max_inflight_per_owner, 4096);
    const int64_t wait_ms = environ.GetTypedOr(
        Variables::MC_STORE_OWNER_PUSH_BUDGET_WAIT_MS, int64_t{5000});
    config.wait_timeout = std::chrono::milliseconds(
        std::clamp<int64_t>(wait_ms, 0, 60 * 60 * 1000));
    config.observe_only = environ.GetTypedOr(
        Variables::MC_STORE_OWNER_PUSH_BUDGET_OBSERVE, false);
    return config;
}

std::shared_ptr<OwnerPushBudget> OwnerPushBudget::FromEnvironment() {
    auto config = OwnerPushBudgetConfig::FromEnvironment();
    if (!config.enabled()) return nullptr;
    return std::make_shared<OwnerPushBudget>(std::move(config));
}

OwnerPushBudget::OwnerPushBudget(OwnerPushBudgetConfig config)
    : state_(std::make_shared<OwnerPushBudgetState>(std::move(config))) {}

std::shared_ptr<OwnerPushBudgetLease> OwnerPushBudget::Acquire(
    const std::string& owner, uint64_t owner_window_bytes,
    uint64_t request_bytes) {
    if (!state_ || !state_->config.enabled()) return nullptr;
    return state_->Acquire(owner, owner_window_bytes, request_bytes);
}

bool OwnerPushBudget::observeOnly() const {
    return state_ && state_->config.observe_only;
}

OwnerPushBudget::Snapshot OwnerPushBudget::GetSnapshot() const {
    if (!state_) return {};
    return state_->GetSnapshot();
}

OwnerPushBudgetLease::OwnerPushBudgetLease() : active_(false) {}

OwnerPushBudgetLease::OwnerPushBudgetLease(
    std::shared_ptr<OwnerPushBudgetState> state, std::string owner,
    uint64_t request_bytes, uint64_t reserved_bytes)
    : state_(std::move(state)),
      owner_(std::move(owner)),
      request_bytes_(request_bytes),
      reserved_bytes_(reserved_bytes) {}

OwnerPushBudgetLease::~OwnerPushBudgetLease() { Release(); }

void OwnerPushBudgetLease::Release() {
    if (!state_ || !active_.exchange(false)) return;
    state_->Finish(owner_, request_bytes_, /*quarantine=*/false);
}

void OwnerPushBudgetLease::Quarantine() {
    if (!state_ || !active_.exchange(false)) return;
    state_->Finish(owner_, request_bytes_, /*quarantine=*/true);
}

bool OwnerPushBudgetLease::active() const { return active_.load(); }

uint64_t OwnerPushBudgetLease::reserved_bytes() const {
    return reserved_bytes_;
}

}  // namespace mooncake::store
