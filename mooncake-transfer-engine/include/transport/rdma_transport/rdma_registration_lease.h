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

#ifndef RDMA_REGISTRATION_LEASE_H_
#define RDMA_REGISTRATION_LEASE_H_

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <utility>

#include "error.h"

namespace mooncake {

// Per-registration inflight lease for RdmaTransport.
// Managed by shared_ptr; if owners drop their references while slices are still
// inflight, self_pin_ keeps the lease alive until the last release().
class RdmaRegistrationLease {
    struct PrivateTag {};

   public:
    static constexpr uint64_t kInflightMask = (uint64_t{1} << 61) - 1;
    static constexpr uint64_t kDrainActiveBit = uint64_t{1} << 61;
    static constexpr uint64_t kDrainingBit = uint64_t{1} << 62;
    static constexpr uint64_t kOwnerReleasedBit = uint64_t{1} << 63;

    explicit RdmaRegistrationLease(PrivateTag) {}

    static std::shared_ptr<RdmaRegistrationLease> create() {
        auto impl = std::make_shared<RdmaRegistrationLease>(PrivateTag{});
        auto *raw = impl.get();
        return std::shared_ptr<RdmaRegistrationLease>(
            raw, [keep = std::move(impl)](RdmaRegistrationLease *p) mutable {
                p->releaseOwner(std::move(keep));
            });
    }

    RdmaRegistrationLease(const RdmaRegistrationLease &) = delete;
    RdmaRegistrationLease &operator=(const RdmaRegistrationLease &) = delete;

    bool tryAcquire() {
        uint64_t cur = state_.load(std::memory_order_acquire);
        for (;;) {
            if (cur & kDrainingBit) return false;
            if (state_.compare_exchange_weak(cur, cur + 1,
                                             std::memory_order_acq_rel,
                                             std::memory_order_acquire)) {
                return true;
            }
        }
    }

    void release() {
        uint64_t cur = state_.load(std::memory_order_acquire);
        for (;;) {
            if ((cur & kInflightMask) == 0) return;
            if (cur & (kDrainingBit | kOwnerReleasedBit)) break;
            if (state_.compare_exchange_weak(cur, cur - 1,
                                             std::memory_order_acq_rel,
                                             std::memory_order_acquire)) {
                return;
            }
        }
        std::shared_ptr<RdmaRegistrationLease> drop;
        {
            std::lock_guard<std::mutex> lock(mu_);
            cur = state_.load(std::memory_order_acquire);
            for (;;) {
                if ((cur & kInflightMask) == 0) return;
                const uint64_t next = cur - 1;
                if (state_.compare_exchange_weak(cur, next,
                                                 std::memory_order_acq_rel,
                                                 std::memory_order_acquire)) {
                    if ((next & kInflightMask) == 0) {
                        if (next & kDrainingBit) cv_.notify_all();
                        if (next & kOwnerReleasedBit) {
                            drop = std::move(self_pin_);
                        }
                    }
                    break;
                }
            }
        }
    }

    int drain(int64_t timeout_ms, bool *was_already_draining = nullptr) {
        bool preexisting_draining = false;
        uint64_t cur = state_.load(std::memory_order_acquire);
        for (;;) {
            if (cur & kDrainActiveBit) return ERR_BATCH_BUSY;
            preexisting_draining = (cur & kDrainingBit) != 0;
            const uint64_t next = cur | kDrainingBit | kDrainActiveBit;
            if (state_.compare_exchange_weak(cur, next,
                                             std::memory_order_acq_rel,
                                             std::memory_order_acquire)) {
                break;
            }
        }
        if (was_already_draining) *was_already_draining = preexisting_draining;

        const auto deadline =
            std::chrono::steady_clock::now() +
            std::chrono::milliseconds(timeout_ms < 0 ? 0 : timeout_ms);
        std::unique_lock<std::mutex> lock(mu_);
        if (!cv_.wait_until(lock, deadline, [&] {
                return (state_.load(std::memory_order_acquire) &
                        kInflightMask) == 0;
            })) {
            abandonDrain(preexisting_draining);
            return ERR_BATCH_BUSY;
        }
        return 0;
    }

    void abandonDrain(bool was_already_draining = false) {
        const uint64_t clear_mask = was_already_draining
                                        ? kDrainActiveBit
                                        : (kDrainingBit | kDrainActiveBit);
        state_.fetch_and(~clear_mask, std::memory_order_acq_rel);
    }

    // Keep kDrainingBit closed after partial ibv_dereg_mr failure while
    // allowing a retry to re-enter drain().
    void releaseDrainOwnership() {
        state_.fetch_and(~kDrainActiveBit, std::memory_order_acq_rel);
    }

    uint64_t inflight() const {
        return state_.load(std::memory_order_acquire) & kInflightMask;
    }

    bool isDraining() const {
        return (state_.load(std::memory_order_acquire) & kDrainingBit) != 0;
    }

   private:
    void releaseOwner(std::shared_ptr<RdmaRegistrationLease> keep) {
        std::lock_guard<std::mutex> lock(mu_);
        const uint64_t prev = state_.fetch_or(kOwnerReleasedBit | kDrainingBit,
                                              std::memory_order_acq_rel);
        if ((prev & kInflightMask) > 0) {
            self_pin_ = std::move(keep);
        }
    }

    std::atomic<uint64_t> state_{0};
    std::mutex mu_;
    std::condition_variable cv_;
    std::shared_ptr<RdmaRegistrationLease> self_pin_;
};

}  // namespace mooncake

#endif  // RDMA_REGISTRATION_LEASE_H_
