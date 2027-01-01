#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "common/types.h"

namespace mooncake {

struct P2PKvcsDriverConfig {
    std::string efc_socket;
    uint32_t mountpoint_index = 0;
};

struct P2PKvcsIo {
    // Already encoded. Multipart keys append .part_N to this root.
    std::string root_key;
    uint64_t object_size;
    uint64_t chunk_size;
    // Put requires exactly object_size bytes; Get requires at least that much.
    std::vector<Slice> slices;
};

class P2PKvcsDriver {
   public:
    using Deadline = std::chrono::steady_clock::time_point;
    enum class DriverOp { QUERY, GET, PUT };
    enum class DriverPhase { SLOT_WAIT, FIFO_WAIT, SDK_CALL, SLOT_REUSE_WAIT };

    // May be called concurrently by submitting threads and executor workers.
    class LatencyObserver {
       public:
        virtual ~LatencyObserver() = default;
        virtual void observe_driver_latency(
            DriverOp op, DriverPhase phase,
            std::chrono::steady_clock::duration elapsed) noexcept = 0;
    };

    virtual ~P2PKvcsDriver() = default;

    static tl::expected<std::unique_ptr<P2PKvcsDriver>, ErrorCode> create(
        const P2PKvcsDriverConfig& config,
        std::shared_ptr<LatencyObserver> latency = {});

    void stop_admission() noexcept { accepting_.store(false); }

    // Results are in input order. Only OBJECT_NOT_FOUND is a definitive miss.
    // Calls may run concurrently. The caller keeps inputs and CPU-accessible
    // slice storage alive until return, including after the deadline while
    // submitted I/O drains. Get destinations must not alias concurrent writes
    // or one another; their contents are unspecified on failure. A completed
    // SDK timeout is TRANSFER_FAIL; expiry before SDK admission is RPC_FAIL.
    virtual std::vector<ErrorCode> get(const std::vector<P2PKvcsIo>& requests,
                                       Deadline deadline) = 0;
    virtual std::vector<ErrorCode> put(const std::vector<P2PKvcsIo>& requests,
                                       Deadline deadline) = 0;
    // The sink runs on read workers; data is valid only within the callback.
    using ValueSink =
        std::function<ErrorCode(size_t, std::span<const std::byte>)>;
    virtual std::vector<ErrorCode> read_values(
        const std::vector<std::string>& keys, Deadline deadline,
        const ValueSink& sink) = 0;
    // Query reports presence of physical keys, not their sizes.
    virtual std::vector<ErrorCode> query(const std::vector<std::string>& keys,
                                         Deadline deadline) = 0;

   protected:
    bool is_accepting_() const noexcept { return accepting_.load(); }

   private:
    std::atomic<bool> accepting_{true};
};

}  // namespace mooncake
