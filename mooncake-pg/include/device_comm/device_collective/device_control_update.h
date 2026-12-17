#ifndef MOONCAKE_PG_DEVICE_COMM_DEVICE_COLLECTIVE_DEVICE_CONTROL_UPDATE_H
#define MOONCAKE_PG_DEVICE_COMM_DEVICE_COLLECTIVE_DEVICE_CONTROL_UPDATE_H

#include <cstddef>
#include <cstdint>
#include <type_traits>

#include "device_comm/device_collective/device_collective_types.cuh"
#include "error_types.h"

namespace mooncake {

// Device control updates carry control-plane changes, such as a collective Plan
// and algorithm reset or a same-device active-ranks mirror copy, without
// launching CUDA work from a control or recovery thread.
//
// The host builds one complete update in ordinary memory and publishes it to a
// mapped single-slot mailbox using only CPU stores. A collective kernel claims
// and executes a Published update at startup. After a failure, the last channel
// CTA remains resident and claims the corresponding Pinned update before it
// exits.
//
// This indirection avoids a recovery deadlock. A failed collective leaves its
// last channel CTA resident while it waits for the host recovery worker to
// complete the recovery handshake. If that host worker enqueues Plan resets or
// mirror copies through the CUDA runtime and synchronizes the update stream,
// those operations may be unable to complete before that CTA exits and lets the
// failed kernel complete. The host worker then waits for the CUDA update, while
// the CTA waits for the worker: neither can make progress.
//
// CPU publication followed by execution in the last channel CTA breaks that
// cycle. Ordinary Plan and algorithm updates use the same mechanism at the next
// collective boundary. Caller-owned active-ranks mirrors use it only while a
// failed collective is parked; normal updates synchronize those mirrors
// directly so non-collective completion retains its existing semantics.

// Builds one complete update in ordinary host-local storage. Construction does
// not touch the mapped slot.
class ControlUpdateBuilder {
   public:
    ControlUpdateBuilder() = default;
    explicit ControlUpdateBuilder(const ControlUpdate& update)
        : update_(update) {}

    PGResult<void> copyBytes(void* destination, const void* source,
                             size_t size);

    // Fill count elements with value, storing one copy of value in the update.
    template <typename T>
    PGResult<void> fill(T* destination, const T& value, size_t count) {
        static_assert(std::is_trivially_copyable_v<T>);
        return fillPattern(destination, &value, sizeof(T), count);
    }

    [[nodiscard]] bool empty() const noexcept {
        return update_.operation_count == 0;
    }

    [[nodiscard]] const ControlUpdate& controlUpdate() const noexcept {
        return update_;
    }

   private:
    PGResult<void> fillPattern(void* destination, const void* value,
                               size_t element_size, size_t count);
    PGResult<void> append(ControlUpdateOp operation);

    ControlUpdate update_;
};

}  // namespace mooncake

#endif  // MOONCAKE_PG_DEVICE_COMM_DEVICE_COLLECTIVE_DEVICE_CONTROL_UPDATE_H
