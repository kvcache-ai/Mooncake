#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include "client_liveness.h"
#include "types.h"

namespace mooncake {

// Per-mount incarnation shared by LocalSsdManager and LOCAL_DISK Replicas.
struct LocalDiskMountState {
    std::atomic<bool> valid{true};
    const ClientSessionSharedPtr owner_session;
    alignas(64) std::atomic<int64_t> used_bytes{0};

    explicit LocalDiskMountState(ClientSessionSharedPtr s = nullptr) noexcept
        : owner_session(std::move(s)) {}

    [[nodiscard]] bool IsServing() const noexcept {
        return valid.load(std::memory_order_acquire) &&
               (!owner_session || owner_session->IsServing());
    }
    void ReleaseBytes(uint64_t bytes) noexcept {
        if (bytes > 0)
            used_bytes.fetch_sub(static_cast<int64_t>(bytes),
                                 std::memory_order_relaxed);
    }
};

enum class LocalDiskCapacityPolicy : uint8_t { kStrictFree, kAllowEviction };
enum class LocalDiskOwnerScope : uint8_t { kAnyEligible, kWriterOnly };

// Move-only RAII byte reservation returned by LocalSsdManager::Reserve().
struct LocalDiskReservation {
    UUID owner{};
    std::string write_endpoint;
    std::shared_ptr<LocalDiskMountState> mount;

    LocalDiskReservation(UUID o, std::string ep,
                         std::shared_ptr<LocalDiskMountState> m,
                         uint64_t bytes) noexcept
        : owner(o),
          write_endpoint(std::move(ep)),
          mount(std::move(m)),
          bytes_(bytes) {}
    ~LocalDiskReservation() {
        if (mount) mount->ReleaseBytes(bytes_);
    }
    LocalDiskReservation(const LocalDiskReservation&) = delete;
    LocalDiskReservation& operator=(const LocalDiskReservation&) = delete;
    LocalDiskReservation(LocalDiskReservation&& o) noexcept
        : owner(o.owner),
          write_endpoint(std::move(o.write_endpoint)),
          mount(std::move(o.mount)),
          bytes_(std::exchange(o.bytes_, 0)) {}
    LocalDiskReservation& operator=(LocalDiskReservation&&) = delete;
    void Disarm() noexcept {
        bytes_ = 0;
        mount.reset();
    }

   private:
    uint64_t bytes_{0};
};

}  // namespace mooncake
