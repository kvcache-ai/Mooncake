#pragma once

// Promotion retry candidates: the keys whose LOCAL_DISK -> MEMORY promotion a
// transient gate turned away, kept so the retry loop can try them again.
//
// The tracker owns each candidate and files it by retry deadline. Callers
// hold the key lock for admission and teardown. The tracker mutex is a leaf
// protecting both indexes across different keys.

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "object_runtime_state.h"
#include "tenant_id.h"
#include "types.h"

namespace mooncake {

namespace test {
class MasterServiceTestPeer;
}  // namespace test

class PromotionCandidateTracker {
   public:
    struct Key {
        TenantId tenant_id;
        std::string key;

        friend bool operator==(const Key&, const Key&) = default;
    };

    PromotionCandidateTracker() = default;

    PromotionCandidateTracker(const PromotionCandidateTracker&) = delete;
    PromotionCandidateTracker& operator=(const PromotionCandidateTracker&) =
        delete;

    // Whether no candidate is held, so a retry round has nothing to do.
    bool Empty() const;

    // Whether a rejection is worth retrying: the gate it hit clears on its own.
    static bool IsTransient(PromotionQueueResult result);

    // Up to `limit` keys whose candidate is due by `now`, the longest overdue
    // first, as a snapshot to resolve again under each key's shard lock.
    std::vector<Key> Due(std::chrono::steady_clock::time_point now,
                         size_t limit) const;

    // --- Per-object candidate; the caller holds the shard lock -------------

    // Records or refreshes a candidate for this key in response to
    // new demand: the retry budget starts over, the execution-failure history
    // does not. A new candidate is dropped once the global limit is reached.
    void RecordLocked(const TenantId& tenant_id, const std::string& key,
                      uint8_t sketch_score, PromotionCandidateReason reason,
                      ErrorCode last_error, uint32_t execution_failures = 0);
    // Drops the retry entry for this key, if present.
    void EraseLocked(const TenantId& tenant_id, const std::string& key);
    // Drops the candidate as its promotion is admitted, returning the execution
    // failures its chain carries into the task: 0 for a fresh chain.
    uint32_t ConsumeLocked(const TenantId& tenant_id, const std::string& key);
    // Whether the object carries a candidate due for another try. One whose TTL
    // or retry budget ran out is dropped instead.
    bool DueLocked(const TenantId& tenant_id, const std::string& key,
                   std::chrono::steady_clock::time_point now);
    // Counts one more retry the transient gate `result` rejected, and backs the
    // candidate off, or drops it once its TTL or retry budget ran out.
    void BackoffLocked(const TenantId& tenant_id, const std::string& key,
                       PromotionQueueResult result);

   private:
    friend class test::MasterServiceTestPeer;

    struct KeyView {
        std::string_view tenant;
        std::string_view key;

        KeyView(const TenantId& tenant_id, std::string_view key)
            : tenant(tenant_id.value()), key(key) {}
        KeyView(const Key& owned) : KeyView(owned.tenant_id, owned.key) {}

        friend bool operator==(KeyView, KeyView) = default;
    };
    struct KeyHash {
        using is_transparent = void;
        size_t operator()(KeyView k) const noexcept {
            return std::hash<std::string_view>{}(k.tenant) ^
                   (std::hash<std::string_view>{}(k.key) * 1099511628211ULL);
        }
    };
    using TimePoint = std::chrono::steady_clock::time_point;

    static constexpr size_t kLimit = 50000;
    // Retry budget is sized to the condition it waits on: the watermark /
    // queue-cap / push-failure gates clear on the client's offload heartbeat
    // (10s-scale), not in milliseconds. The old budget (8 retries ≈ 2.3s)
    // expired candidates long before their condition could clear, silently
    // killing promotions whose only trigger was a one-off read. 64 retries
    // with a 5s backoff cap spans ~5 minutes (≈ 30 heartbeat ticks); the TTL
    // bounds how long an unread key can keep a slot.
    static constexpr uint32_t kMaxRetries = 64;
    static constexpr std::chrono::milliseconds kTtl{300000};
    static constexpr std::chrono::milliseconds kInitialBackoff{10};
    static constexpr std::chrono::milliseconds kMaxBackoff{5000};

    static std::chrono::milliseconds Backoff(uint32_t retry_count);
    static bool Stale(const PromotionCandidate& candidate, TimePoint now);
    using Candidates =
        std::unordered_map<Key, PromotionCandidate, KeyHash, std::equal_to<>>;
    void Reschedule(Candidates::iterator it, TimePoint due);
    void Erase(Candidates::iterator it);

    // Allows teardown of ordinary keys to skip the tracker lock when empty.
    std::atomic<size_t> count_{0};
    mutable std::mutex mutex_;
    Candidates candidates_;
    std::set<std::pair<TimePoint, const Key*>> order_;
};

}  // namespace mooncake
