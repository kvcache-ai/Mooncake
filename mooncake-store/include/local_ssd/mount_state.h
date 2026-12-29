#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include "client_liveness.h"
#include "types.h"

namespace mooncake {

struct LocalDiskMountState {
    std::atomic<bool> valid{true};
    const ClientSessionSharedPtr owner_session;
    alignas(64) std::atomic<int64_t> used_bytes{0};

    explicit LocalDiskMountState(
        ClientSessionSharedPtr session = nullptr) noexcept
        : owner_session(std::move(session)) {}

    [[nodiscard]] bool IsServing() const noexcept {
        return valid.load(std::memory_order_acquire) &&
               (!owner_session || owner_session->IsServing());
    }
    void ReleaseBytes(uint64_t bytes) noexcept {
        if (bytes > 0) {
            used_bytes.fetch_sub(static_cast<int64_t>(bytes),
                                 std::memory_order_relaxed);
        }
    }
};

enum class LocalDiskCapacityPolicy : uint8_t { kStrictFree, kAllowEviction };
enum class LocalDiskOwnerScope : uint8_t { kAnyEligible, kWriterOnly };

struct LocalDiskReservation {
    UUID owner{};
    std::string write_endpoint;
    std::shared_ptr<LocalDiskMountState> mount;

    LocalDiskReservation(UUID owner_id, std::string endpoint,
                         std::shared_ptr<LocalDiskMountState> mount_state,
                         uint64_t bytes) noexcept
        : owner(owner_id),
          write_endpoint(std::move(endpoint)),
          mount(std::move(mount_state)),
          bytes_(bytes) {}
    ~LocalDiskReservation() {
        if (mount) {
            mount->ReleaseBytes(bytes_);
        }
    }
    LocalDiskReservation(const LocalDiskReservation&) = delete;
    LocalDiskReservation& operator=(const LocalDiskReservation&) = delete;
    LocalDiskReservation(LocalDiskReservation&& other) noexcept
        : owner(other.owner),
          write_endpoint(std::move(other.write_endpoint)),
          mount(std::move(other.mount)),
          bytes_(std::exchange(other.bytes_, 0)) {}
    LocalDiskReservation& operator=(LocalDiskReservation&&) = delete;
    void Disarm() noexcept {
        bytes_ = 0;
        mount.reset();
    }

   private:
    uint64_t bytes_{0};
};

}  // namespace mooncake
