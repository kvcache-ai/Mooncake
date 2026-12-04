#include "promotion_candidate_tracker.h"

#include <boost/scope/scope_fail.hpp>
#include <glog/logging.h>

#include <algorithm>

#include "master_metric_manager.h"

namespace mooncake {

bool PromotionCandidateTracker::Empty() const {
    return count_.load(std::memory_order_relaxed) == 0;
}

bool PromotionCandidateTracker::IsTransient(PromotionQueueResult result) {
    return result == PromotionQueueResult::kWatermarkRejected ||
           result == PromotionQueueResult::kQueueCapRejected ||
           result == PromotionQueueResult::kPushFailed;
}

std::vector<PromotionCandidateTracker::Key> PromotionCandidateTracker::Due(
    TimePoint now, size_t limit) const {
    std::vector<Key> keys;
    std::lock_guard<std::mutex> lock(mutex_);
    for (auto it = order_.begin();
         it != order_.end() && it->first <= now && keys.size() < limit; ++it) {
        keys.push_back(*it->second);
    }
    return keys;
}

// --- Per-object candidate ----------------------------------------------------

void PromotionCandidateTracker::RecordLocked(const TenantId& tenant_id,
                                             const std::string& key,
                                             uint8_t sketch_score,
                                             PromotionCandidateReason reason,
                                             ErrorCode last_error,
                                             uint32_t execution_failures) {
    const auto now = std::chrono::steady_clock::now();
    std::lock_guard lock(mutex_);
    const KeyView lookup{tenant_id, key};
    if (auto it = candidates_.find(lookup); it != candidates_.end()) {
        auto& candidate = it->second;
        Reschedule(it, now);
        candidate.last_seen = now;
        candidate.last_reason = reason;
        candidate.last_error = last_error;
        candidate.sketch_score = std::max(candidate.sketch_score, sketch_score);
        candidate.retry_count = 0;
        return;
    }
    if (candidates_.size() >= kLimit) {
                VLOG(1) << "promotion_candidate_dropped key=" << key
                << " reason=global_limit";
        MasterMetricManager::instance().inc_promotion_candidate_dropped_limit();
        return;
    }

    auto it = candidates_
                  .emplace(Key{tenant_id, key},
                           PromotionCandidate{
                               .sketch_score = sketch_score,
                               .first_seen = now,
                               .last_seen = now,
                               .retry_after = now,
                               .last_reason = reason,
                               .last_error = last_error,
                               .execution_failures = execution_failures})
                  .first;
    {
        boost::scope::scope_fail rollback([&] { candidates_.erase(it); });
        order_.emplace(now, &it->first);
    }
    count_.store(candidates_.size(), std::memory_order_relaxed);
    MasterMetricManager::instance().inc_promotion_candidate_recorded();
    VLOG(1) << "promotion_candidate_recorded key=" << key;
}

void PromotionCandidateTracker::EraseLocked(const TenantId& tenant_id,
                                            const std::string& key) {
    if (Empty()) return;
    std::lock_guard lock(mutex_);
    const auto it = candidates_.find(KeyView{tenant_id, key});
    if (it != candidates_.end()) Erase(it);
}

uint32_t PromotionCandidateTracker::ConsumeLocked(const TenantId& tenant_id,
                                                  const std::string& key) {
    std::lock_guard lock(mutex_);
    const auto it = candidates_.find(KeyView{tenant_id, key});
    if (it == candidates_.end()) return 0;
    const auto failures = it->second.execution_failures;
    Erase(it);
    return failures;
}

bool PromotionCandidateTracker::DueLocked(const TenantId& tenant_id,
                                          const std::string& key,
                                          TimePoint now) {
    std::lock_guard lock(mutex_);
    const auto it = candidates_.find(KeyView{tenant_id, key});
    if (it == candidates_.end()) return false;
    const auto& candidate = it->second;
    if (Stale(candidate, now)) {
        VLOG(1) << "promotion_candidate_expired key=" << key
                << " retry_count=" << candidate.retry_count;
        // retry_count == 0: the TTL elapsed before the retry loop reached it,
        // so the per-round batch was too small. retry_count > 0: it gave up
        // after retries.
        if (candidate.retry_count == 0) {
            MasterMetricManager::instance()
                .inc_promotion_candidate_expired_unevaluated();
        } else {
            MasterMetricManager::instance()
                .inc_promotion_candidate_expired_evaluated();
        }
        Erase(it);
        return false;
    }
    return candidate.retry_after <= now;
}

void PromotionCandidateTracker::BackoffLocked(const TenantId& tenant_id,
                                              const std::string& key,
                                              PromotionQueueResult result) {
    std::lock_guard lock(mutex_);
    const auto it = candidates_.find(KeyView{tenant_id, key});
    if (it == candidates_.end()) return;
    const auto now = std::chrono::steady_clock::now();
    auto& candidate = it->second;
    candidate.retry_count++;
    if (result == PromotionQueueResult::kWatermarkRejected) {
        candidate.last_reason = PromotionCandidateReason::kWatermark;
        candidate.last_error = ErrorCode::OK;
    } else if (result == PromotionQueueResult::kQueueCapRejected) {
        candidate.last_reason = PromotionCandidateReason::kQueueCap;
        candidate.last_error = ErrorCode::OK;
    } else {
        candidate.last_reason = PromotionCandidateReason::kPushFailed;
    }

    if (Stale(candidate, now)) {
        VLOG(1) << "promotion_candidate_gave_up key=" << key
                << " retries=" << candidate.retry_count;
        Erase(it);
        MasterMetricManager::instance()
            .inc_promotion_candidate_expired_evaluated();
    } else {
        Reschedule(it, now + Backoff(candidate.retry_count));
    }
}

// --- Internals --------------------------------------------------------------

std::chrono::milliseconds PromotionCandidateTracker::Backoff(
    uint32_t retry_count) {
    uint64_t backoff_ms = static_cast<uint64_t>(kInitialBackoff.count());
    for (uint32_t i = 1; i < retry_count; ++i) {
        backoff_ms = std::min<uint64_t>(
            backoff_ms * 2, static_cast<uint64_t>(kMaxBackoff.count()));
    }
    return std::chrono::milliseconds(backoff_ms);
}

bool PromotionCandidateTracker::Stale(const PromotionCandidate& candidate,
                                      TimePoint now) {
    return now - candidate.last_seen >= kTtl ||
           candidate.retry_count >= kMaxRetries;
}

void PromotionCandidateTracker::Reschedule(Candidates::iterator it,
                                           TimePoint due) {
    auto& deadline = it->second.retry_after;
    if (deadline == due) return;
    auto node = order_.extract({deadline, &it->first});
    node.value().first = due;
    order_.insert(std::move(node));
    deadline = due;
}

void PromotionCandidateTracker::Erase(Candidates::iterator it) {
    order_.erase({it->second.retry_after, &it->first});
    candidates_.erase(it);
    count_.store(candidates_.size(), std::memory_order_relaxed);
}

}  // namespace mooncake
