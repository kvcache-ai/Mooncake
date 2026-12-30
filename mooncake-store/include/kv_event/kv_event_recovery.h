#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "random.h"

namespace mooncake {

// The cursor is the legacy (empty topic) PUB sequence, not an event ID.
// A cursor is valid only for the same epoch, tenant and key prefix.
struct KvRecoveryRequest {
    std::string tenant_id, prefix;
    uint64_t epoch{0}, sequence{0}, snapshot_id{0}, offset{0};
    bool probe{false};
};

struct KvRecoveryEvent {
    std::string event_type, object_key, medium, tenant_id, group_id, session_id;

    size_t Bytes() const {
        return sizeof(*this) + event_type.size() + object_key.size() +
               medium.size() + tenant_id.size() + group_id.size() +
               session_id.size();
    }
};

struct KvRecoveryPage {
    uint64_t epoch{0}, sequence{0}, snapshot_id{0}, next_offset{0};
    bool snapshot{false};
    std::vector<KvRecoveryEvent> events;
};

// Immutable pages let the admin handler serialize without holding publisher
// locks. Keep one bounded journal for all tenants; filter before serving.
class KvEventRecovery {
    using Events = std::vector<KvRecoveryEvent>;
    using Clock = std::chrono::steady_clock;
    struct Batch {
        uint64_t sequence;
        size_t bytes;
        std::shared_ptr<const Events> events;
    };
    struct Snapshot {
        std::string tenant, prefix;
        uint64_t id{0}, sequence{0};
        bool full{false};
        size_t bytes{0};
        Clock::time_point expires;
        std::shared_ptr<const Snapshot> base;
        Events events;

        size_t Size() const {
            return (base ? base->events.size() : 0) + events.size();
        }
        const KvRecoveryEvent& At(size_t i) const {
            if (!base) return events[i];
            const auto n = base->events.size();
            return i < n ? base->events[i] : events[i - n];
        }
    };

   public:
    // Called only by the publisher thread before sending the ZMQ frame.
    void Record(uint64_t sequence, uint64_t completed, Events events) {
        size_t bytes = sizeof(Batch);
        for (const auto& event : events) bytes += event.Bytes();
        auto data = std::make_shared<const Events>(std::move(events));
        {
            std::lock_guard lock(mutex_);
            if (sequence != sequence_ + 1) {
                history_.clear();
                bytes_ = 0;
            }
            history_.push_back({sequence, bytes, std::move(data)});
            bytes_ += bytes;
            while (bytes_ > kHistoryBytes ||
                   history_.size() > kHistoryBatches) {
                bytes_ -= history_.front().bytes;
                history_.pop_front();
            }
            sequence_ = sequence;
            completed_ = completed;
        }
        ready_.notify_all();
    }

    // scan emits readable keys from the master's live metadata. The scan is
    // fuzzy: replay every transition since its start through a post-scan
    // publisher fence. Reject the snapshot if that interval lost any batch.
    template <typename Scan, typename Fence>
    std::optional<KvRecoveryPage> Recover(const KvRecoveryRequest& req,
                                          Scan scan, Fence fence) {
        // Expired page buffers are reclaimed on the next call, including
        // lightweight cursor probes when the store is idle.
        {
            std::lock_guard lock(pages_mutex_);
            const auto now = Clock::now();
            while (!pages_.empty() && pages_.front()->expires <= now) {
                pages_.pop_front();
            }
        }
        if (req.probe) {
            std::lock_guard lock(mutex_);
            return KvRecoveryPage{epoch_, sequence_, 0, 0, false, {}};
        }
        if (req.snapshot_id != 0) {
            std::shared_ptr<const Snapshot> found;
            {
                std::lock_guard lock(pages_mutex_);
                for (const auto& entry : pages_) {
                    if (entry->id == req.snapshot_id &&
                        entry->tenant == req.tenant_id &&
                        entry->prefix == req.prefix &&
                        entry->expires > Clock::now() && req.epoch == epoch_ &&
                        req.sequence == entry->sequence) {
                        found = entry;
                        break;
                    }
                }
            }
            if (!found || req.offset >= found->Size()) return std::nullopt;
            return Page(*found, req.offset);
        }
        if (req.offset != 0) return std::nullopt;
        auto shot = std::make_shared<Snapshot>();
        shot->tenant = req.tenant_id;
        shot->prefix = req.prefix;
        shot->id = randomUniform<uint64_t>(1, UINT64_MAX);
        Tail tail;
        shot->full = req.epoch != epoch_ ||
                     !ReadSince(req.sequence, 0, shot->sequence, tail);
        auto append = [&](KvRecoveryEvent event) {
            shot->bytes += event.Bytes();
            if (shot->bytes > kSnapshotBytes) return false;
            shot->events.push_back(std::move(event));
            return true;
        };
        // Only cache misses contend for the scan slot. A follower checks
        // again after the leader publishes the immutable result. Neither the
        // publisher nor readers of existing pages wait for a scan.
        std::unique_lock scanning(scan_mutex_, std::defer_lock);
        if (shot->full) {
            if (auto hit = Reuse(*shot)) return Page(*hit, 0);
            if (!scanning.try_lock_for(std::chrono::seconds(5)))
                return std::nullopt;
            if (auto hit = Reuse(*shot)) return Page(*hit, 0);
            uint64_t start;
            {
                std::lock_guard lock(mutex_);
                start = sequence_;
            }
            if (!scan(append) ||
                !ReadSince(start, fence(), shot->sequence, tail))
                return std::nullopt;
        }
        if (!AppendTail(*shot, tail)) return std::nullopt;
        return Publish(std::move(shot));
    }

   private:
    using Tail = std::vector<std::shared_ptr<const Events>>;

    static bool AppendTail(Snapshot& shot, const Tail& tail) {
        for (const auto& events : tail) {
            for (const auto& event : *events) {
                if (event.tenant_id != shot.tenant ||
                    (event.event_type != "cleared" &&
                     !event.object_key.starts_with(shot.prefix)))
                    continue;
                shot.bytes += event.Bytes();
                if (shot.bytes + (shot.base ? shot.base->bytes : 0) >
                    kSnapshotBytes)
                    return false;
                shot.events.push_back(event);
            }
        }
        return true;
    }

    // Keep a single level of sharing. Every view references the original
    // scan directly and contains only its own filtered, ordered journal tail.
    std::shared_ptr<const Snapshot> Reuse(const Snapshot& request) {
        std::shared_ptr<const Snapshot> cached;
        {
            std::lock_guard lock(pages_mutex_);
            const auto now = Clock::now();
            for (auto it = pages_.rbegin(); it != pages_.rend(); ++it) {
                const auto& entry = *it;
                if (entry->full && entry->tenant == request.tenant &&
                    entry->prefix == request.prefix &&
                    (entry->base ? entry->base : entry)->expires >
                        now + kReuseMargin) {
                    cached = entry;
                    break;
                }
            }
        }
        if (!cached) return {};
        auto base = cached->base ? cached->base : cached;
        Tail tail;
        uint64_t through;
        if (!ReadSince(base->sequence, 0, through, tail)) return {};
        if (cached->sequence == through) return cached;

        auto view = std::make_shared<Snapshot>();
        view->tenant = request.tenant;
        view->prefix = request.prefix;
        view->id = request.id;
        view->sequence = through;
        view->full = true;
        view->base = std::move(base);
        if (!AppendTail(*view, tail)) return {};
        return Retain(std::move(view));
    }

    // Up to 16 cursors, some pinning the same base even after its original
    // cursor has expired. Charge each distinct base once, plus every suffix.
    size_t CachedBytes() const {
        std::array<const Snapshot*, kMaxCursors + 1> seen{};
        auto end = seen.begin();
        size_t total = 0;
        for (const auto& shot : pages_) {
            if (shot->base) total += shot->bytes;
            auto* base = shot->base ? shot->base.get() : shot.get();
            if (std::find(seen.begin(), end, base) == end) {
                total += base->bytes;
                *end++ = base;
            }
        }
        return total;
    }

    std::shared_ptr<const Snapshot> Retain(std::shared_ptr<Snapshot> shot) {
        std::lock_guard lock(pages_mutex_);
        // Concurrent callers can finish replaying the same suffix together.
        if (shot->base) {
            for (const auto& entry : pages_) {
                if (entry->base == shot->base &&
                    entry->sequence == shot->sequence)
                    return entry;
            }
        }
        shot->expires = Clock::now() + std::chrono::seconds(60);
        pages_.push_back(shot);
        while (pages_.size() > kMaxCursors || CachedBytes() > kCacheBytes)
            pages_.pop_front();
        return shot;
    }

    KvRecoveryPage Publish(std::shared_ptr<Snapshot> shot) {
        auto first = Page(*shot, 0);
        if (shot->full || first.next_offset != 0) Retain(std::move(shot));
        return first;
    }

    KvRecoveryPage Page(const Snapshot& shot, size_t offset) const {
        KvRecoveryPage page;
        page.snapshot = shot.full;
        page.epoch = epoch_;
        page.sequence = shot.sequence;
        page.snapshot_id = shot.id;
        size_t bytes = 0;
        while (offset < shot.Size() && bytes < 512 * 1024) {
            const auto& event = shot.At(offset++);
            bytes += event.Bytes();
            page.events.push_back(event);
        }
        if (offset < shot.Size()) page.next_offset = offset;
        return page;
    }

    bool ReadSince(uint64_t after, uint64_t fence, uint64_t& through,
                   Tail& tail) {
        std::unique_lock lock(mutex_);
        if (!ready_.wait_for(lock, std::chrono::seconds(2),
                             [&] { return completed_ >= fence; }))
            return false;
        through = sequence_;
        if (after > through || through - after > history_.size()) return false;
        for (size_t i = history_.size() - (through - after);
             i < history_.size(); ++i)
            tail.push_back(history_[i].events);
        return true;
    }

    static constexpr size_t kMaxCursors = 16;
    // Reuse a cut for the first half of its pagination lifetime.
    static constexpr auto kReuseMargin = std::chrono::seconds(30);
    static constexpr size_t kHistoryBatches = 8192;
    static constexpr size_t kHistoryBytes = 32 * 1024 * 1024;
    static constexpr size_t kSnapshotBytes = 384 * 1024 * 1024;
    static constexpr size_t kCacheBytes = 512 * 1024 * 1024;
    const uint64_t epoch_ = randomUniform<uint64_t>(1, UINT64_MAX);
    std::mutex mutex_;  // journal, sequence and publisher fence
    std::condition_variable ready_;
    std::deque<Batch> history_;
    uint64_t sequence_{0}, completed_{0};
    size_t bytes_{0};
    std::timed_mutex scan_mutex_;  // at most one metadata scan per master
    std::mutex pages_mutex_;       // retained pagination sessions
    std::deque<std::shared_ptr<const Snapshot>> pages_;
};
}  // namespace mooncake
