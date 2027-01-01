#include "client/data_manager/common.h"

#include <glog/logging.h>

namespace mooncake {

const char* ToString(AllocationSource source) {
    switch (source) {
        case AllocationSource::PUT:
            return "put";
        case AllocationSource::PRE_WRITE:
            return "prewrite";
        case AllocationSource::WRITE_REMOTE_DATA:
            return "write_remote_data";
        case AllocationSource::MIGRATION:
            return "migration";
        case AllocationSource::ONBOARD:
            return "onboard";
        case AllocationSource::COUNT:
            break;
    }
    return "unknown";
}

const char* ToString(LifecycleState state) {
    switch (state) {
        case LifecycleState::RUNNING:
            return "running";
        case LifecycleState::STOPPING:
            return "stopping";
        case LifecycleState::STOPPED:
            return "stopped";
        case LifecycleState::DESTROYED:
            return "destroyed";
    }
    return "unknown";
}

namespace {
// Upper bound on synchronous reclaim rounds. More than this on the request
// path turns an allocation failure into a latency cliff.
constexpr uint32_t MAX_EVICT_ROUNDS = 8;
// Upper bound on the synchronous reclaim deadline, for the same reason.
constexpr std::chrono::milliseconds MAX_EVICT_TIMEOUT{1000};
}  // namespace

tl::expected<void, ErrorCode> ValidateAllocationFailurePolicy(
    const AllocationFailurePolicyConfig& config) {
    if (!config.try_evict) {
        // The remaining fields are unused when eviction is disabled, so they
        // are deliberately not validated: a stale value cannot change
        // behaviour.
        return {};
    }
    if (config.max_evict_rounds == 0 ||
        config.max_evict_rounds > MAX_EVICT_ROUNDS) {
        LOG(ERROR) << "allocation_failure.max_evict_rounds must be in [1, "
                   << MAX_EVICT_ROUNDS << "], got " << config.max_evict_rounds;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (config.evict_timeout <= std::chrono::milliseconds::zero() ||
        config.evict_timeout > MAX_EVICT_TIMEOUT) {
        LOG(ERROR) << "allocation_failure.evict_timeout_ms must be in (0, "
                   << MAX_EVICT_TIMEOUT.count() << "], got "
                   << config.evict_timeout.count();
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return {};
}

// ---------------------------------------------------------------------------
// AllocationFailureMetrics
// ---------------------------------------------------------------------------

AllocationFailureMetrics::AllocationFailureMetrics(
    const std::vector<UUID>& tiler_ids) {
    // Every slot is created here and never again, which is what lets the
    // request path treat this as read-only.
    counters_.reserve(tiler_ids.size());
    for (const auto& id : tiler_ids) {
        counters_.try_emplace(id);
    }
}

AllocationFailureCounters& AllocationFailureMetrics::counters_for(
    const UUID& tiler_id, AllocationSource source) {
    const size_t index = static_cast<size_t>(source);
    auto it = counters_.find(tiler_id);
    if (it == counters_.end()) {
        if (!warned_unknown_.exchange(true, std::memory_order_relaxed)) {
            LOG(ERROR) << "Allocation failure recorded for an unregistered "
                          "tier; counting it in the shared unknown slot";
        }
        return unknown_[index];
    }
    return it->second[index];
}

// ---------------------------------------------------------------------------
// LifecycleGate::Guard
// ---------------------------------------------------------------------------

LifecycleGate::Guard::Guard(Guard&& other) noexcept
    : owner_(std::move(other.owner_)) {
    other.owner_.reset();
}

LifecycleGate::Guard& LifecycleGate::Guard::operator=(Guard&& other) noexcept {
    if (this != &other) {
        if (owner_ != nullptr) {
            owner_->release_();
        }
        owner_ = std::move(other.owner_);
        other.owner_.reset();
    }
    return *this;
}

LifecycleGate::Guard::~Guard() {
    if (owner_ != nullptr) {
        owner_->release_();
        owner_.reset();
    }
}

bool LifecycleGate::Guard::is_usable() const {
    return owner_ != nullptr && !owner_->is_cancelled();
}

// ---------------------------------------------------------------------------
// LifecycleGate
// ---------------------------------------------------------------------------

tl::expected<LifecycleGate::Guard, ErrorCode> LifecycleGate::acquire() {
    // Count first, then re-check: a Stop() that slips in between is caught by
    // the second read, and the guard we hand back is already accounted for so
    // Stop cannot conclude "no in-flight work" while we are still here.
    inflight_.fetch_add(1, std::memory_order_acq_rel);
    if (state_.load(std::memory_order_acquire) != LifecycleState::RUNNING) {
        release_();
        return tl::make_unexpected(ErrorCode::SHUTTING_DOWN);
    }
    return Guard(shared_from_this());
}

void LifecycleGate::release_() {
    const uint64_t previous = inflight_.fetch_sub(1, std::memory_order_acq_rel);
    DCHECK_GT(previous, 0U) << "LifecycleGate in-flight counter underflow";
    if (previous == 1) {
        // Only a waiting Stop() cares, and it holds wait_mu_ around its
        // predicate check, so taking it here closes the lost-wakeup window.
        std::lock_guard<std::mutex> lock(wait_mu_);
        wait_cv_.notify_all();
    }
}

bool LifecycleGate::begin_stop() {
    LifecycleState expected = LifecycleState::RUNNING;
    return state_.compare_exchange_strong(expected, LifecycleState::STOPPING,
                                          std::memory_order_acq_rel);
}

bool LifecycleGate::wait_for_no_inflight(std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(wait_mu_);
    return wait_cv_.wait_for(lock, timeout, [this] {
        return inflight_.load(std::memory_order_acquire) == 0;
    });
}

void LifecycleGate::wait_for_no_inflight() {
    std::unique_lock<std::mutex> lock(wait_mu_);
    wait_cv_.wait(lock, [this] {
        return inflight_.load(std::memory_order_acquire) == 0;
    });
}

void LifecycleGate::begin_cancel() {
    cancelled_.store(true, std::memory_order_release);
    std::lock_guard<std::mutex> lock(wait_mu_);
    wait_cv_.notify_all();
}

bool LifecycleGate::is_cancelled() const {
    return cancelled_.load(std::memory_order_acquire);
}

void LifecycleGate::mark_stopped() {
    LifecycleState expected = LifecycleState::STOPPING;
    state_.compare_exchange_strong(expected, LifecycleState::STOPPED,
                                   std::memory_order_acq_rel);
}

bool LifecycleGate::mark_destroyed() {
    LifecycleState previous =
        state_.exchange(LifecycleState::DESTROYED, std::memory_order_acq_rel);
    return previous != LifecycleState::DESTROYED;
}

LifecycleState LifecycleGate::state() const {
    return state_.load(std::memory_order_acquire);
}

uint64_t LifecycleGate::inflight_for_test() const {
    return inflight_.load(std::memory_order_acquire);
}

}  // namespace mooncake
