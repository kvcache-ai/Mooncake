// Copyright 2024 KVCache.AI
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

#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include "client_liveness.h"
#include "types.h"

namespace mooncake {

// Per-mount incarnation state shared between LocalSsdManager and every
// LOCAL_DISK Replica admitted under that mount. Mirrors SegmentPool's
// SegmentLifetime + owner_session model:
// - `valid` flips atomically to false on UnmountLocalDiskSegment or session
//   replacement, permanently invalidating pre-unmount reservations.
// - `owner_session` is immutable for this incarnation so lock-free readers
//   never race with concurrent remounts.
// - `used_bytes` is scoped to this incarnation so late teardown after a fast
//   unmount+remount never underflows the replacement mount's usage.
struct LocalDiskMountState {
    std::atomic<bool> valid{true};
    const ClientSessionSharedPtr owner_session;
    std::atomic<int64_t> used_bytes{0};

    explicit LocalDiskMountState(
        ClientSessionSharedPtr session = nullptr) noexcept
        : owner_session(std::move(session)) {}

    [[nodiscard]] bool IsActive() const noexcept {
        return valid.load(std::memory_order_acquire) &&
               (!owner_session || owner_session->ShouldRetainResources());
    }
};

enum class LocalDiskCapacityPolicy : uint8_t {
    kStrictFree,     // require free capacity (e.g. non-evictable cold weights)
    kAllowEviction,  // allow logical overcommit when object <= total capacity
};

enum class LocalDiskOwnerScope : uint8_t {
    kAnyEligible,  // pick across eligible mounted writers (writer preferred)
    kWriterOnly,   // restrict to the writer's own local disk mount
};

// Move-only RAII reservation returned by LocalSsdManager::Reserve().
// Releases reserved bytes back to the exact mount incarnation if discarded
// before transferring mount ownership to a Replica.
class LocalDiskReservation {
   public:
    LocalDiskReservation() = default;
    LocalDiskReservation(UUID owner, std::string write_endpoint,
                         std::shared_ptr<LocalDiskMountState> mount,
                         uint64_t reserved_bytes) noexcept
        : owner_(owner),
          write_endpoint_(std::move(write_endpoint)),
          mount_(std::move(mount)),
          reserved_bytes_(reserved_bytes) {}

    ~LocalDiskReservation() {
        if (reserved_bytes_ > 0 && mount_) {
            mount_->used_bytes.fetch_sub(static_cast<int64_t>(reserved_bytes_),
                                         std::memory_order_relaxed);
        }
    }

    LocalDiskReservation(const LocalDiskReservation&) = delete;
    LocalDiskReservation& operator=(const LocalDiskReservation&) = delete;

    LocalDiskReservation(LocalDiskReservation&& other) noexcept
        : owner_(other.owner_),
          write_endpoint_(std::move(other.write_endpoint_)),
          mount_(std::move(other.mount_)),
          reserved_bytes_(other.reserved_bytes_) {
        other.reserved_bytes_ = 0;
    }

    LocalDiskReservation& operator=(LocalDiskReservation&& other) noexcept {
        if (this != &other) {
            if (reserved_bytes_ > 0 && mount_) {
                mount_->used_bytes.fetch_sub(
                    static_cast<int64_t>(reserved_bytes_),
                    std::memory_order_relaxed);
            }
            owner_ = other.owner_;
            write_endpoint_ = std::move(other.write_endpoint_);
            mount_ = std::move(other.mount_);
            reserved_bytes_ = other.reserved_bytes_;
            other.reserved_bytes_ = 0;
        }
        return *this;
    }

    [[nodiscard]] const UUID& owner() const noexcept { return owner_; }
    [[nodiscard]] const std::string& write_endpoint() const noexcept {
        return write_endpoint_;
    }
    [[nodiscard]] std::string TakeWriteEndpoint() noexcept {
        return std::move(write_endpoint_);
    }
    // Transfers accounted mount ownership to a Replica.
    [[nodiscard]] std::shared_ptr<LocalDiskMountState> TakeMount() noexcept {
        reserved_bytes_ = 0;
        return std::move(mount_);
    }

   private:
    UUID owner_{};
    std::string write_endpoint_;
    std::shared_ptr<LocalDiskMountState> mount_;
    uint64_t reserved_bytes_{0};
};

}  // namespace mooncake
