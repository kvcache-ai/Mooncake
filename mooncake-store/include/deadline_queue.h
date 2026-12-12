#pragma once

#include <algorithm>
#include <functional>
#include <mutex>
#include <utility>
#include <vector>

#include "timer_scheduler.h"

namespace mooncake {

// Lightweight multi-deadline queue multiplexed onto a single TimerScheduler
// timer. Does not own a thread or condition variable: the caller owns the
// TimerScheduler lifecycle and stops it before destroying callback targets.
template <typename Entry>
class DeadlineQueue {
   public:
    using Clock = TimerScheduler::Clock;
    using Callback = std::function<void(const Entry&)>;

    DeadlineQueue(TimerScheduler& scheduler, Callback callback)
        : callback_(std::move(callback)),
          timer_(scheduler.CreateTimer(
              [this](TimerScheduler::Timer& self) { OnTick(self); })) {}

    DeadlineQueue(const DeadlineQueue&) = delete;
    DeadlineQueue& operator=(const DeadlineQueue&) = delete;

    // Enqueues `entry` to fire at or after `deadline`. Non-blocking; safe to
    // call from producer threads or from within the deadline callback.
    // False means the owner has stopped accepting work. The producer
    // can undo its state change before releasing its own guard.
    bool Schedule(Entry entry, Clock::time_point deadline) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (closed_) return false;
        entries_.push_back(Record{std::move(entry), deadline});
        RearmLocked();
        return true;
    }

    // Terminal for this queue. The owner joins callbacks via its scheduler.
    void Close() {
        std::lock_guard<std::mutex> lock(mutex_);
        closed_ = true;
        entries_.clear();
        timer_->Disable();
    }

    // Drops all pending entries matching `predicate` and updates the armed
    // timer deadline. Non-blocking.
    template <typename Predicate>
    void RemoveIf(Predicate predicate) {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto erased = std::erase_if(
            entries_, [&](const Record& rec) { return predicate(rec.entry); });
        if (erased > 0) {
            RearmLocked();
        }
    }

   private:
    struct Record {
        Entry entry;
        Clock::time_point deadline;
    };

    void RearmLocked() {
        if (entries_.empty()) {
            timer_->Disable();
            return;
        }
        const auto earliest =
            std::min_element(entries_.begin(), entries_.end(),
                             [](const Record& a, const Record& b) {
                                 return a.deadline < b.deadline;
                             });
        timer_->EnableAt(earliest->deadline);
    }

    void OnTick(TimerScheduler::Timer& self) {
        std::vector<Record> due;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            const auto now = Clock::now();
            for (auto it = entries_.begin(); it != entries_.end();) {
                if (it->deadline <= now) {
                    due.push_back(std::move(*it));
                    it = entries_.erase(it);
                } else {
                    ++it;
                }
            }
        }

        std::stable_sort(due.begin(), due.end(),
                         [](const Record& a, const Record& b) {
                             return a.deadline < b.deadline;
                         });
        for (const auto& record : due) {
            callback_(record.entry);
        }

        std::lock_guard<std::mutex> lock(mutex_);
        if (!entries_.empty()) {
            const auto earliest =
                std::min_element(entries_.begin(), entries_.end(),
                                 [](const Record& a, const Record& b) {
                                     return a.deadline < b.deadline;
                                 });
            self.EnableAt(earliest->deadline);
        }
    }

    Callback callback_;
    std::mutex mutex_;
    std::vector<Record> entries_;
    bool closed_{false};
    TimerScheduler::TimerPtr timer_;
};

}  // namespace mooncake
