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

#ifndef RDMA_REGISTRATION_LEASES_H_
#define RDMA_REGISTRATION_LEASES_H_

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <utility>
#include <vector>

#include "error.h"

namespace mooncake {

// Classic RDMA analogue of TENT TCP's registration lease (#5253) and classic
// TCP's TcpRegistrationLeases (#6006). Submit holds one lease per Slice across
// the WR lifetime so unregisterLocalMemory can mark the MR draining and wait
// for inflight == 0 before ibv_dereg_mr (#5481).
//
// Hot path (one call per Slice, from submitTransferTask):
//   - shared_lock on the table, one upper_bound() plus a walk bounded by the
//     longest live registration, so no allocation and no per-entry mutex;
//   - inflight/drain-active/draining/retired live in one atomic word, so
//     acquire and release are CAS-only;
//   - entry->mu is taken only to notify a drain waiter when the last lease of
//     a draining entry goes away.
//
// Cold path (unregisterLocalMemory): drain() claims the gate per entry, waits
// for inflight == 0, and forget() drops the entries after verbs teardown.
// Gate ownership is explicit:
//   - drain() sets draining|active and fails fast while another drainer owns
//     the active bit, so a second unregister never clears a flag it did not
//     set;
//   - abandon() (exclusive table lock) hands the gate back when unregister
//     could not finish, so submits resume and a retry can re-drain;
//   - closeGate() closes draining without waiting (MRs already gone) and a
//     later drain() takes over a closed-but-unowned gate.
class RdmaRegistrationLeases {
   public:
    struct Entry {
        uint64_t base = 0;
        uint64_t length = 0;
        // Packed state:
        //   bits [0, 61) inflight leases
        //   bit 61       a drain owns the gate right now
        //   bit 62       gate closed: no new lease may be taken
        //   bit 63       retired: MR is gone, entry kept only for its leases
        // base/length are immutable once the entry is published.
        std::atomic<uint64_t> state{0};
        // Serializes drain waiters with the notify in release(). Never taken
        // by tryAcquire().
        std::mutex mu;
        std::condition_variable cv;
    };

    static constexpr uint64_t kInflightMask = (uint64_t{1} << 61) - 1;
    static constexpr uint64_t kDrainActiveBit = uint64_t{1} << 61;
    static constexpr uint64_t kDrainingBit = uint64_t{1} << 62;
    static constexpr uint64_t kRetiredBit = uint64_t{1} << 63;

    RdmaRegistrationLeases() = default;

    // A Slice may still hold a raw Entry* when the transport is torn down with
    // transfers in flight. Those entries are kept alive for the life of the
    // process instead of freed, so the late release() cannot touch freed
    // memory. Teardown with leases out is already abnormal, and a bounded leak
    // (one small Entry per stuck slice) is the safer trade.
    ~RdmaRegistrationLeases() {
        std::unique_lock<std::shared_mutex> lock(mu_);
        for (auto &kv : entries_) {
            if (inflightOf(kv.second->state.load(std::memory_order_acquire)) >
                0) {
                std::lock_guard<std::mutex> sink_lock(leakedMutex());
                leakedEntries().push_back(std::move(kv.second));
            }
        }
        entries_.clear();
    }

    RdmaRegistrationLeases(const RdmaRegistrationLeases &) = delete;
    RdmaRegistrationLeases &operator=(const RdmaRegistrationLeases &) = delete;

    void add(uint64_t base, uint64_t length) {
        if (length == 0 || base + length < base) return;
        auto entry = std::make_shared<Entry>();
        entry->base = base;
        entry->length = length;
        std::unique_lock<std::shared_mutex> lock(mu_);
        // Drop only idle same-base leftovers that do not belong to an
        // unregister in progress (plain duplicates, a retired entry whose last
        // lease is gone, or a closed gate left by an abandoned
        // pending-republish cleanup that this re-register supersedes). Never
        // erase an entry with inflight > 0 (Slice::cleanup_arg holds a raw
        // Entry*), and never erase an entry whose drain is actively owned:
        // that gate is about to ibv_dereg_mr and must keep rejecting submits
        // until forget() retires it.
        auto range = entries_.equal_range(base);
        for (auto it = range.first; it != range.second;) {
            if (supersededIdle(it->second.get())) {
                it = entries_.erase(it);
            } else {
                ++it;
            }
        }
        entries_.emplace(base, std::move(entry));
        max_length_ = std::max(max_length_, length);
    }

    // Acquire a lease for [addr, addr+length). Returns false only when a
    // covering registration is draining. When nothing is tracked (tests, or a
    // registration that never entered the table), returns true with
    // *out_entry == nullptr so submit can proceed without a lease.
    bool tryAcquire(uint64_t addr, uint64_t length, Entry **out_entry) {
        if (out_entry == nullptr) return false;
        *out_entry = nullptr;
        if (length == 0 || addr + length < addr) return true;

        Entry *candidate = nullptr;
        bool saw_draining_cover = false;
        std::shared_lock<std::shared_mutex> lock(mu_);
        // A covering entry starts at or before addr and cannot start further
        // back than the longest live registration, so the walk stops there
        // instead of scanning every registration.
        for (auto it = entries_.upper_bound(addr); it != entries_.begin();) {
            --it;
            const uint64_t entry_base = it->first;
            if (addr >= max_length_ && entry_base <= addr - max_length_) break;
            Entry *entry = it->second.get();
            const uint64_t entry_end = entry->base + entry->length;
            if (entry_end < entry->base) continue;
            if (!(entry_base <= addr && addr + length <= entry_end)) continue;

            const uint64_t state = entry->state.load(std::memory_order_acquire);
            if (state & kRetiredBit) continue;  // MR is gone: never lease it
            // Any draining registration covering the range rejects the submit,
            // even when an overlapping registration is still live: submit
            // resolves source_lkey from the MR table and may pick either.
            if (state & kDrainingBit) {
                saw_draining_cover = true;
                break;
            }
            if (candidate == nullptr) candidate = entry;
        }
        if (saw_draining_cover || candidate == nullptr) {
            return !saw_draining_cover;
        }

        uint64_t cur = candidate->state.load(std::memory_order_acquire);
        for (;;) {
            // drain()/forget() can claim the entry between the scan and here;
            // the CAS re-checks instead of trusting the scan.
            if (cur & (kRetiredBit | kDrainingBit)) return false;
            if (candidate->state.compare_exchange_weak(
                    cur, cur + 1, std::memory_order_acq_rel,
                    std::memory_order_acquire)) {
                *out_entry = candidate;
                return true;
            }
        }
    }

    static void release(Entry *entry) {
        if (!entry) return;
        uint64_t cur = entry->state.load(std::memory_order_acquire);
        for (;;) {
            if (inflightOf(cur) == 0) return;  // defensive: never underflow
            // Fast path: no drain waiter can be woken, so entry->mu is not
            // needed (and the entry cannot go away while inflight > 0).
            if (cur & kDrainingBit) break;
            if (entry->state.compare_exchange_weak(cur, cur - 1,
                                                   std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
                return;
            }
        }
        // Slow path: a drain waiter may be woken. Take entry->mu - the same
        // lock add()/forget() hold before dropping an entry - and decrement +
        // notify under it, so the Entry cannot be freed mid-notify.
        std::lock_guard<std::mutex> lock(entry->mu);
        cur = entry->state.load(std::memory_order_acquire);
        for (;;) {
            if (inflightOf(cur) == 0) return;
            const uint64_t next = cur - 1;
            if (entry->state.compare_exchange_weak(cur, next,
                                                   std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
                if (inflightOf(next) == 0) entry->cv.notify_all();
                return;
            }
        }
    }

    // Close the gate for base without waiting for leases and without claiming
    // drain ownership. Used when the MRs are already gone (pending-republish
    // cleanup): nothing to wait for, but submits must keep being rejected
    // until the metadata cleanup finishes. Idempotent.
    void closeGate(uint64_t base) {
        std::shared_lock<std::shared_mutex> lock(mu_);
        auto range = entries_.equal_range(base);
        for (auto it = range.first; it != range.second; ++it) {
            Entry *entry = it->second.get();
            uint64_t cur = entry->state.load(std::memory_order_acquire);
            for (;;) {
                if (cur & (kRetiredBit | kDrainingBit)) break;
                if (entry->state.compare_exchange_weak(
                        cur, cur | kDrainingBit, std::memory_order_acq_rel,
                        std::memory_order_acquire)) {
                    break;
                }
            }
        }
    }

    // Mark matching registrations draining and wait until inflight == 0.
    // Leaves the entries in the table with the gate closed so a submit that
    // already resolved source_lkey cannot post against a dead MR. Caller must
    // forget(base) after ibv_dereg_mr / metadata teardown, or abandon(base) if
    // it cannot finish. On timeout the gate this call claimed is released and
    // ERR_BATCH_BUSY is returned.
    //
    // A second concurrent unregister of the same base fails fast while this
    // call owns the active bit, instead of joining and clearing another
    // caller's draining flag on its own timeout. A gate that was only closed
    // (closeGate, or left over from an abandoned call) has no active owner and
    // is taken over.
    int drain(uint64_t base, int64_t timeout_ms) {
        std::vector<std::shared_ptr<Entry>> targets;
        {
            std::shared_lock<std::shared_mutex> lock(mu_);
            auto range = entries_.equal_range(base);
            for (auto it = range.first; it != range.second; ++it) {
                // A retired entry no longer gates anything: its MR is gone and
                // no new lease can land on it.
                if (it->second->state.load(std::memory_order_acquire) &
                    kRetiredBit) {
                    continue;
                }
                if (!claimDraining(it->second.get())) {
                    for (auto &claimed : targets) {
                        clearDraining(claimed.get());
                    }
                    return ERR_BATCH_BUSY;
                }
                targets.push_back(it->second);
            }
        }
        if (targets.empty()) return 0;

        const auto deadline =
            std::chrono::steady_clock::now() +
            std::chrono::milliseconds(timeout_ms < 0 ? 0 : timeout_ms);
        for (size_t i = 0; i < targets.size(); ++i) {
            Entry *entry = targets[i].get();
            std::unique_lock<std::mutex> lock(entry->mu);
            if (!entry->cv.wait_until(lock, deadline, [&] {
                    return inflightOf(entry->state.load(
                               std::memory_order_acquire)) == 0;
                })) {
                clearDraining(entry);
                lock.unlock();
                for (size_t j = 0; j < targets.size(); ++j) {
                    if (j != i) clearDraining(targets[j].get());
                }
                return ERR_BATCH_BUSY;
            }
        }
        return 0;
    }

    // Drop entries whose gate this unregister closed (drain/closeGate) for
    // base, after verbs/metadata teardown. An entry that still has leases out
    // is retired instead of erased, so the raw Entry* in Slice::cleanup_arg
    // stays valid until its last release(). A plain entry added by a
    // concurrent re-register after the drain snapshot has no gate bit and is
    // left untouched: it belongs to the newer registration, not this teardown.
    void forget(uint64_t base) {
        std::unique_lock<std::shared_mutex> lock(mu_);
        auto range = entries_.equal_range(base);
        bool erased = false;
        for (auto it = range.first; it != range.second;) {
            Entry *entry = it->second.get();
            bool gated = false;
            bool idle = false;
            {
                std::lock_guard<std::mutex> lock(entry->mu);
                uint64_t cur = entry->state.load(std::memory_order_acquire);
                gated = (cur & (kDrainingBit | kRetiredBit)) != 0;
                if (gated) {
                    for (;;) {
                        if (inflightOf(cur) == 0) {
                            idle = true;
                            break;
                        }
                        if (cur & kRetiredBit) break;
                        if (entry->state.compare_exchange_weak(
                                cur, cur | kRetiredBit,
                                std::memory_order_acq_rel,
                                std::memory_order_acquire)) {
                            break;
                        }
                    }
                }
            }
            if (!gated) {
                ++it;
            } else if (idle) {
                it = entries_.erase(it);
                erased = true;
            } else {
                ++it;
            }
        }
        if (erased) recomputeMaxLengthLocked();
    }

    // Hand the draining gate back when unregister could not finish after a
    // successful drain (metadata removal failed, ibv_dereg_mr failed, ...).
    // The MRs may still be live, so submits must work again and a retry has
    // to be able to re-drain: without this the base stays permanently
    // un-submittable and drain()'s fail-fast wedges every retry. Entries stay
    // in the table; only the gate is cleared. Takes the table exclusively so a
    // concurrent drain() cannot claim between the scan and the clear.
    void abandon(uint64_t base) {
        std::unique_lock<std::shared_mutex> lock(mu_);
        auto range = entries_.equal_range(base);
        for (auto it = range.first; it != range.second; ++it) {
            clearDraining(it->second.get());
        }
    }

    // Test-only: sum of inflight across same-base entries, or -1 if absent.
    int inflightForTest(uint64_t base) const {
        std::shared_lock<std::shared_mutex> lock(mu_);
        auto range = entries_.equal_range(base);
        if (range.first == range.second) return -1;
        int total = 0;
        for (auto it = range.first; it != range.second; ++it) {
            total += static_cast<int>(
                inflightOf(it->second->state.load(std::memory_order_acquire)));
        }
        return total;
    }

    bool drainingForTest(uint64_t base) const {
        std::shared_lock<std::shared_mutex> lock(mu_);
        auto range = entries_.equal_range(base);
        for (auto it = range.first; it != range.second; ++it) {
            if (it->second->state.load(std::memory_order_acquire) &
                kDrainingBit) {
                return true;
            }
        }
        return false;
    }

    // Test-only: a retired entry is still in the table because leases are out.
    bool retiredForTest(uint64_t base) const {
        std::shared_lock<std::shared_mutex> lock(mu_);
        auto range = entries_.equal_range(base);
        for (auto it = range.first; it != range.second; ++it) {
            if (it->second->state.load(std::memory_order_acquire) &
                kRetiredBit) {
                return true;
            }
        }
        return false;
    }

   private:
    static uint64_t inflightOf(uint64_t state) { return state & kInflightMask; }

    // Caller holds the table lock exclusively. Takes entry->mu so a release()
    // slow path that is decrementing/notifying cannot still be using the
    // entry when the caller erases it. Safe to erase afterwards: inflight == 0
    // means no lease holder exists and tryAcquire() is excluded by the table
    // lock. An entry whose drain owns the active bit is kept: the MR is about
    // to be deregistered and submits must stay rejected until forget().
    static bool supersededIdle(Entry *entry) {
        std::lock_guard<std::mutex> lock(entry->mu);
        const uint64_t state = entry->state.load(std::memory_order_acquire);
        return inflightOf(state) == 0 && !(state & kDrainActiveBit);
    }

    // Claim the gate for this caller. Fails when another drain owns it (active
    // bit set) or the entry is retired; a closed gate without an active owner
    // is taken over. Caller must hold the table lock.
    static bool claimDraining(Entry *entry) {
        uint64_t cur = entry->state.load(std::memory_order_acquire);
        for (;;) {
            if (cur & kRetiredBit) return false;
            if ((cur & kDrainingBit) && (cur & kDrainActiveBit)) return false;
            const uint64_t next = cur | kDrainingBit | kDrainActiveBit;
            if (entry->state.compare_exchange_weak(cur, next,
                                                   std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
                return true;
            }
        }
    }

    static void clearDraining(Entry *entry) {
        uint64_t cur = entry->state.load(std::memory_order_acquire);
        for (;;) {
            const uint64_t next = cur & ~(kDrainingBit | kDrainActiveBit);
            if (next == cur) return;
            if (entry->state.compare_exchange_weak(cur, next,
                                                   std::memory_order_acq_rel,
                                                   std::memory_order_acquire)) {
                return;
            }
        }
    }

    void recomputeMaxLengthLocked() {
        uint64_t max_length = 0;
        for (const auto &kv : entries_) {
            max_length = std::max(max_length, kv.second->length);
        }
        max_length_ = max_length;
    }

    static std::vector<std::shared_ptr<Entry>> &leakedEntries() {
        static auto *sink = new std::vector<std::shared_ptr<Entry>>();
        return *sink;
    }

    static std::mutex &leakedMutex() {
        static auto *mutex = new std::mutex();
        return *mutex;
    }

    mutable std::shared_mutex mu_;
    // base-ordered; a base can carry more than one entry while an older
    // registration still has leases out.
    std::multimap<uint64_t, std::shared_ptr<Entry>> entries_;
    // Longest live registration. Only widens the candidate window in
    // tryAcquire(); guarded by mu_.
    uint64_t max_length_ = 0;
};

}  // namespace mooncake

#endif  // RDMA_REGISTRATION_LEASES_H_
