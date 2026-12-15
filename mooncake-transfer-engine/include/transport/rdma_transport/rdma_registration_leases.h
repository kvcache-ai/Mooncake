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

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <vector>

#include "error.h"

namespace mooncake {

// Classic RDMA analogue of TENT TCP's registration lease (#5253) and classic
// TCP's TcpRegistrationLeases (#6006). Submit holds one lease per Slice across
// the WR lifetime so unregisterLocalMemory can mark the MR draining and wait
// for inflight == 0 before ibv_dereg_mr (#5481).
class RdmaRegistrationLeases {
   public:
    struct Entry {
        uint64_t base = 0;
        uint64_t length = 0;
        int inflight = 0;
        bool draining = false;
        std::mutex mu;
        std::condition_variable cv;
    };

    void add(uint64_t base, uint64_t length) {
        if (length == 0 || base + length < base) return;
        auto entry = std::make_shared<Entry>();
        entry->base = base;
        entry->length = length;
        std::lock_guard<std::mutex> lock(mu_);
        // Drop only idle same-base leftovers (e.g. a successful drain that
        // forgot to forget, or a drained entry with inflight==0). Never erase
        // an entry with inflight>0: Slice::cleanup_arg holds a raw Entry* and
        // a timed-out drain leaves such an entry for the live WRs.
        for (auto it = entries_.begin(); it != entries_.end();) {
            if ((*it)->base != base) {
                ++it;
                continue;
            }
            bool busy = false;
            {
                std::lock_guard<std::mutex> entry_lock((*it)->mu);
                busy = (*it)->inflight > 0;
            }
            if (busy) {
                ++it;
                continue;
            }
            it = entries_.erase(it);
        }
        entries_.push_back(std::move(entry));
    }

    // Acquire a lease for [addr, addr+length). Returns false only when a
    // covering registration is draining. When nothing is tracked (tests, or a
    // registration that never entered the table), returns true with
    // *out_entry == nullptr so submit can proceed without a lease.
    bool tryAcquire(uint64_t addr, uint64_t length, Entry **out_entry) {
        if (out_entry == nullptr) return false;
        *out_entry = nullptr;
        if (length == 0 || addr + length < addr) return true;
        std::vector<std::shared_ptr<Entry>> candidates;
        {
            std::lock_guard<std::mutex> lock(mu_);
            candidates.reserve(entries_.size());
            for (const auto &entry : entries_) candidates.push_back(entry);
        }
        bool saw_draining_cover = false;
        for (const auto &entry : candidates) {
            std::lock_guard<std::mutex> lock(entry->mu);
            if (entry->base + entry->length < entry->base) continue;
            if (!(entry->base <= addr &&
                  addr + length <= entry->base + entry->length)) {
                continue;
            }
            if (entry->draining) {
                saw_draining_cover = true;
                continue;
            }
            ++entry->inflight;
            *out_entry = entry.get();
            return true;
        }
        return !saw_draining_cover;
    }

    static void release(Entry *entry) {
        if (!entry) return;
        // Notify under the lock so a woken drain() cannot destroy Entry
        // (via forget) before notify_all runs on this thread.
        std::lock_guard<std::mutex> lock(entry->mu);
        if (entry->inflight > 0) --entry->inflight;
        entry->cv.notify_all();
    }

    // Mark matching registrations draining and wait until inflight == 0.
    // Leaves the entries in the table with draining == true so a submit that
    // already resolved source_lkey cannot take the missing-lease allow path
    // and post against a dead MR. Caller must forget(base) after
    // ibv_dereg_mr / metadata teardown. On timeout clear draining and return
    // ERR_BATCH_BUSY.
    int drain(uint64_t base, int64_t timeout_ms) {
        std::vector<std::shared_ptr<Entry>> targets;
        {
            std::lock_guard<std::mutex> lock(mu_);
            for (const auto &entry : entries_) {
                if (entry->base == base) targets.push_back(entry);
            }
        }
        if (targets.empty()) return 0;

        const auto deadline =
            std::chrono::steady_clock::now() +
            std::chrono::milliseconds(timeout_ms < 0 ? 0 : timeout_ms);
        for (size_t i = 0; i < targets.size(); ++i) {
            const auto &entry = targets[i];
            std::unique_lock<std::mutex> lock(entry->mu);
            entry->draining = true;
            if (!entry->cv.wait_until(lock, deadline,
                                      [&] { return entry->inflight == 0; })) {
                entry->draining = false;
                entry->cv.notify_all();
                lock.unlock();
                for (size_t j = 0; j < i; ++j) {
                    std::lock_guard<std::mutex> earlier(targets[j]->mu);
                    targets[j]->draining = false;
                    targets[j]->cv.notify_all();
                }
                return ERR_BATCH_BUSY;
            }
        }
        return 0;
    }

    // Drop drained entries for base after verbs/metadata teardown.
    void forget(uint64_t base) {
        std::lock_guard<std::mutex> lock(mu_);
        for (auto it = entries_.begin(); it != entries_.end();) {
            if ((*it)->base == base) {
                it = entries_.erase(it);
            } else {
                ++it;
            }
        }
    }

    // Test-only: sum of inflight across same-base entries, or -1 if absent.
    int inflightForTest(uint64_t base) const {
        std::vector<std::shared_ptr<Entry>> candidates;
        {
            std::lock_guard<std::mutex> lock(mu_);
            for (const auto &entry : entries_) {
                if (entry->base == base) candidates.push_back(entry);
            }
        }
        if (candidates.empty()) return -1;
        int total = 0;
        for (const auto &entry : candidates) {
            std::lock_guard<std::mutex> lock(entry->mu);
            total += entry->inflight;
        }
        return total;
    }

    bool drainingForTest(uint64_t base) const {
        std::vector<std::shared_ptr<Entry>> candidates;
        {
            std::lock_guard<std::mutex> lock(mu_);
            for (const auto &entry : entries_) {
                if (entry->base == base) candidates.push_back(entry);
            }
        }
        for (const auto &entry : candidates) {
            std::lock_guard<std::mutex> lock(entry->mu);
            if (entry->draining) return true;
        }
        return false;
    }

   private:
    mutable std::mutex mu_;
    std::vector<std::shared_ptr<Entry>> entries_;
};

}  // namespace mooncake

#endif  // RDMA_REGISTRATION_LEASES_H_
