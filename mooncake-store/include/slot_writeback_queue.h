#pragma once

#include <chrono>
#include <cstdint>
#include <deque>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace mooncake {

// One open slot for all DRAM writes. Only a PutEnd in a later time slot can
// seal it. The worker receives sealed batches and never reads the open slot.
class SlotWritebackQueue {
   public:
    using Clock = std::chrono::steady_clock;

    // The tenant-scoped key identifies the object. The ticket identifies
    // one registration so a queued entry cannot write a replacement object.
    struct Entry {
        std::string key;
        uint64_t ticket;
    };
    using Batch = std::vector<Entry>;

    // Records a completed DRAM write under the object's write lock. Use the
    // same positive slot duration for all writes. Tests can supply the clock
    // reading explicitly. A later slot seals the old batch immediately.
    // The caller wakes the worker when this returns true.
    bool Track(const std::string& key, std::chrono::milliseconds slot_duration,
               std::optional<Clock::time_point> now = {}) {
        std::lock_guard lock(mutex_);
        const auto elapsed =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                now.value_or(Clock::now()).time_since_epoch());
        const auto slot = elapsed / slot_duration;
        if (!open_slot_ || slot > *open_slot_) {
            if (!open_.empty()) {
                sealed_.push_back(std::exchange(open_, {}));
            }
            open_slot_ = slot;
        }
        if (by_key_.try_emplace(key, next_ticket_).second) {
            open_.push_back(Entry{key, next_ticket_++});
        }
        return !sealed_.empty();
    }

    // Returns the oldest sealed batch, or an empty batch if none is ready.
    Batch TakeSealed() {
        std::lock_guard lock(mutex_);
        if (sealed_.empty()) {
            return {};
        }
        auto batch = std::move(sealed_.front());
        sealed_.pop_front();
        return batch;
    }

    // Invalidates a registration under the object's write lock. Entries
    // already in a batch remain there and fail IsCurrent().
    void Forget(const std::string& key) {
        std::lock_guard lock(mutex_);
        by_key_.erase(key);
    }

    // Check while holding the object's write lock before attempting offload.
    bool IsCurrent(const Entry& entry) const {
        std::lock_guard lock(mutex_);
        const auto it = by_key_.find(entry.key);
        return it != by_key_.end() && it->second == entry.ticket;
    }

    // Keeps a current entry eligible for retry at the next rollover. Call
    // under the same write lock used for IsCurrent().
    void RetryOnRollover(Entry entry) {
        std::lock_guard lock(mutex_);
        open_.push_back(std::move(entry));
    }

   private:
    mutable std::mutex mutex_;
    std::optional<int64_t> open_slot_;
    Batch open_;
    std::deque<Batch> sealed_;
    uint64_t next_ticket_ = 1;
    std::unordered_map<std::string, uint64_t> by_key_;
};

}  // namespace mooncake
