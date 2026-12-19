// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#include "owner_push_budget.h"

#include <algorithm>
#include <condition_variable>
#include <limits>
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
    struct Account {
        uint32_t active_ops = 0;
        uint64_t window_bytes = 0;
        uint64_t active_requested = 0;
        uint64_t quarantined_bytes = 0;
        uint64_t reserved_bytes = 0;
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
        bool bytes_full = false;

        bool blocked() const { return owners_full || bytes_full; }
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
        admission.bytes_full =
            config.max_bytes > 0 &&
            delta >
                config.max_bytes - std::min(config.max_bytes, total_reserved);
        return admission;
    }

    std::shared_ptr<OwnerPushBudgetLease> Acquire(const std::string& owner,
                                                  uint64_t owner_window_bytes,
                                                  uint64_t request_bytes) {
        if (owner.empty() || owner_window_bytes == 0 || request_bytes == 0)
            return nullptr;
        // Enforce mode never guesses a smaller window: admitting a request
        // whose owner can write more than the whole reader budget could
        // immediately overshoot the configured cap.
        if (!config.observe_only && config.max_bytes > 0 &&
            owner_window_bytes > config.max_bytes) {
            LOG_FIRST_N(WARNING, 1)
                << "Owner-push reader budget " << config.max_bytes
                << " is smaller than owner window " << owner_window_bytes
                << " for " << owner << "; admission will be rejected";
            return nullptr;
        }

        std::unique_lock lock(mutex);
        const auto deadline =
            std::chrono::steady_clock::now() + config.wait_timeout;
        bool waited = false;
        for (;;) {
            if (!Evaluate(owner, owner_window_bytes, request_bytes).blocked())
                break;
            if (config.observe_only) {
                ++observe_over_budget;
                LOG_FIRST_N(WARNING, 8)
                    << "Owner-push reader budget observe-only: over budget for "
                    << owner << " (reserved=" << total_reserved
                    << ", limit=" << config.max_bytes
                    << ", owners=" << accounts.size()
                    << ", max_owners=" << config.max_active_owners << ")";
                break;
            }
            if (config.wait_timeout <= std::chrono::milliseconds(0)) {
                ++wait_timeouts;
                LOG_FIRST_N(WARNING, 8)
                    << "Owner-push reader budget rejected " << owner
                    << " without waiting (reserved=" << total_reserved
                    << ", limit=" << config.max_bytes << ")";
                return nullptr;
            }
            if (!waited) {
                ++wait_calls;
                waited = true;
            }
            const bool admitted = cv.wait_until(lock, deadline, [&] {
                return !Evaluate(owner, owner_window_bytes, request_bytes)
                            .blocked();
            });
            if (!admitted) {
                ++wait_timeouts;
                LOG_FIRST_N(WARNING, 8)
                    << "Owner-push reader budget wait timed out for " << owner
                    << " after " << config.wait_timeout.count()
                    << " ms (reserved=" << total_reserved
                    << ", limit=" << config.max_bytes
                    << ", owners=" << accounts.size() << ")";
                return nullptr;
            }
        }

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
        const uint64_t new_reserved =
            ReservedFor(account, account.window_bytes);
        ApplyReservedDelta(account, old_reserved, new_reserved);
        cv.notify_all();
        // The lease constructor is private; std::make_shared cannot see it
        // even from a friend, so construct it directly here.
        return std::shared_ptr<OwnerPushBudgetLease>(new OwnerPushBudgetLease(
            shared_from_this(), owner, request_bytes, new_reserved));
    }

    void Release(const std::string& owner, uint64_t request_bytes) {
        std::lock_guard lock(mutex);
        const auto it = accounts.find(owner);
        if (it == accounts.end()) return;
        Account& account = it->second;
        const uint64_t old_reserved = account.reserved_bytes;
        if (account.active_ops > 0) --account.active_ops;
        account.active_requested =
            SaturatingSub(account.active_requested, request_bytes);
        const uint64_t new_reserved =
            ReservedFor(account, account.window_bytes);
        ApplyReservedDelta(account, old_reserved, new_reserved);
        if (account.active_ops == 0 && account.quarantined_bytes == 0)
            accounts.erase(it);
        cv.notify_all();
    }

    void Quarantine(const std::string& owner, uint64_t request_bytes) {
        std::lock_guard lock(mutex);
        const auto it = accounts.find(owner);
        if (it == accounts.end()) return;
        Account& account = it->second;
        const uint64_t old_reserved = account.reserved_bytes;
        if (account.active_ops > 0) --account.active_ops;
        account.active_requested =
            SaturatingSub(account.active_requested, request_bytes);
        account.quarantined_bytes =
            SaturatingAdd(account.quarantined_bytes, request_bytes);
        const uint64_t new_reserved =
            ReservedFor(account, account.window_bytes);
        ApplyReservedDelta(account, old_reserved, new_reserved);
        // Keep the account and its reservation charged: fence timeout means
        // the owner may still have writes in flight.
        cv.notify_all();
    }

    OwnerPushBudget::Snapshot GetSnapshot() const {
        std::lock_guard lock(mutex);
        OwnerPushBudget::Snapshot snapshot;
        snapshot.limit_bytes = config.max_bytes;
        snapshot.limit_active_owners = config.max_active_owners;
        snapshot.reserved_bytes = total_reserved;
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

    mutable std::mutex mutex;
    std::condition_variable cv;
    OwnerPushBudgetConfig config;
    std::unordered_map<std::string, Account> accounts;
    uint64_t total_reserved = 0;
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
    state_->Release(owner_, request_bytes_);
}

void OwnerPushBudgetLease::Quarantine() {
    if (!state_ || !active_.exchange(false)) return;
    state_->Quarantine(owner_, request_bytes_);
}

bool OwnerPushBudgetLease::active() const { return active_.load(); }

uint64_t OwnerPushBudgetLease::reserved_bytes() const {
    return reserved_bytes_;
}

}  // namespace mooncake::store
