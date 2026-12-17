#ifndef MOONCAKE_PG_DEVICE_CUH_
#define MOONCAKE_PG_DEVICE_CUH_

// Thin thread-level CUDA device API facade over Mooncake PG's DTS
// (`DeviceTransferHandle`, `TransferLane`, `TransferTicket`).
// All transport implementations live in `device_comm/device_transfer/`.

#include <cstdint>
#include <cstring>
#include <type_traits>

#include "device_comm/device_transfer/transfer_lane.cuh"

namespace mooncake {
namespace device_api {

inline constexpr uint32_t kTicketBytes = 64;
using Ticket = TransferTicket;

static_assert(sizeof(Ticket) <= kTicketBytes,
              "mooncake::TransferTicket exceeds kTicketBytes");
static_assert(std::is_trivially_copyable_v<Ticket>,
              "mooncake::TransferTicket must be trivially copyable");

// Construct a SignalAction from integer ABI values:
//   kind: 0 = None, 1 = Add (delta=value), 2 = Set (set.value=value)
__host__ __device__ __forceinline__ SignalAction
makeSignalAction(int32_t kind, uint64_t remote_offset, uint64_t value) {
    SignalAction action;
    action.remote_offset = remote_offset;
    if (kind == 1) {
        action.kind = SignalAction::Kind::Add;
        action.add.delta = value;
    } else if (kind == 2) {
        action.kind = SignalAction::Kind::Set;
        action.set.value = value;
    } else {
        action.kind = SignalAction::Kind::None;
    }
    return action;
}

__device__ __forceinline__ void* localPtr(const DeviceTransferHandle* handle,
                                          uint64_t offset) {
    PG_ASSERT(handle);
    return handle->localPtr(offset);
}

__device__ __forceinline__ void* remotePtr(const DeviceTransferHandle* handle,
                                           GlobalRank peer,
                                           uint64_t remote_offset) {
    PG_ASSERT(handle && peer >= 0 &&
              static_cast<uint32_t>(peer) < handle->max_world_size);
    return handle->remotePtr(peer, remote_offset);
}

__device__ __forceinline__ int32_t routeType(const DeviceTransferHandle* handle,
                                             GlobalRank peer) {
    PG_ASSERT(handle && peer >= 0 &&
              static_cast<uint32_t>(peer) < handle->max_world_size);
    return static_cast<int32_t>(handle->routeType(peer));
}

__device__ __forceinline__ int32_t isDirect(const DeviceTransferHandle* handle,
                                            GlobalRank peer) {
    PG_ASSERT(handle && peer >= 0 &&
              static_cast<uint32_t>(peer) < handle->max_world_size);
    return handle->isDirect(peer) ? 1 : 0;
}

__device__ __forceinline__ Ticket
put(const DeviceTransferHandle* handle, GlobalRank peer, const void* local_ptr,
    uint64_t remote_offset, uint64_t size, uint32_t transfer_lane,
    const SignalAction& signal = SignalAction{}, uint64_t timeout_ticks = 0) {
    PG_ASSERT(handle);
    PutRequest req;
    req.local_ptr = local_ptr;
    req.remote_offset = remote_offset;
    req.size = size;
    req.signal = signal;
    req.timeout_ticks = timeout_ticks;
    return handle->lane(transfer_lane).put(peer, req);
}

__device__ __forceinline__ Ticket signal(const DeviceTransferHandle* handle,
                                         GlobalRank peer,
                                         const SignalAction& action,
                                         uint32_t transfer_lane = 0,
                                         uint64_t timeout_ticks = 0) {
    PG_ASSERT(handle);
    SignalRequest req;
    req.signal = action;
    req.timeout_ticks = timeout_ticks;
    return handle->lane(transfer_lane).signal(peer, req);
}

__device__ __forceinline__ void storeTicket(void* ticket_buf,
                                            const Ticket& ticket) {
    std::memcpy(ticket_buf, &ticket, sizeof(ticket));
}

__device__ __forceinline__ TransferResult waitTicket(const void* ticket_buf) {
    Ticket ticket;
    std::memcpy(&ticket, ticket_buf, sizeof(ticket));
    return ticket.wait();
}

__device__ __forceinline__ uint64_t readSignal(const uint64_t* local_ptr) {
    return device::mc_ld_acquire_u64(local_ptr);
}

__device__ __forceinline__ SignalWaitResult waitSignal(
    const uint64_t* local_ptr, uint64_t least, uint64_t timeout_ticks = 0) {
    SignalWaitRequest req;
    req.local_ptr = local_ptr;
    req.least = least;
    req.timeout_ticks = timeout_ticks;
    return mooncake::waitSignal(req);
}

}  // namespace device_api
}  // namespace mooncake

#endif  // MOONCAKE_PG_DEVICE_CUH_
