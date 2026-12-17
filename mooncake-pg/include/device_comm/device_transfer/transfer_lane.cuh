#ifndef MOONCAKE_PG_DEVICE_COMM_DEVICE_TRANSFER_TRANSFER_LANE_CUH
#define MOONCAKE_PG_DEVICE_COMM_DEVICE_TRANSFER_TRANSFER_LANE_CUH

#include <cstdint>

#include <cooperative_groups.h>
#include <transport/device/device_ops.cuh>

#include "common_types.h"
#include "pg_assert.h"
#include "device_comm/device_utils/d2h_request_slot.cuh"
#include "device_comm/device_utils/h2d_request_slot.cuh"
#include "device_comm/device_utils/device_timeout.cuh"
#include "device_comm/device_transfer/transfer_types.cuh"
#include "device_comm/device_transfer/routes/p2p_route/p2p_route.cuh"
#include "device_comm/device_transfer/routes/rdma_route/rdma_route.cuh"
#include "device_comm/device_transfer/routes/nccl_device_route/nccl_device_route.cuh"
#include "device_comm/device_transfer/routes/host_proxy_route/host_proxy_route.cuh"

namespace mooncake {

// Rolling comparison keeps "reached" meaningful across uint64_t overflow as
// long as producer and consumer remain less than half the range apart.
__device__ __forceinline__ bool signalReached(uint64_t observed,
                                              uint64_t least) {
    return observed - least < (uint64_t{1} << 63);
}

__device__ __forceinline__ void validateRemoteSignal(
    const SignalAction& signal, uint64_t remote_region_size) {
    PG_ASSERT(signal.kind == SignalAction::Kind::None ||
              signal.kind == SignalAction::Kind::Add ||
              signal.kind == SignalAction::Kind::Set);
    if (signal.kind == SignalAction::Kind::None) return;

    PG_ASSERT(signal.remote_offset % alignof(uint64_t) == 0);
    PG_ASSERT(signal.remote_offset <= remote_region_size &&
              sizeof(uint64_t) <= remote_region_size - signal.remote_offset);
    if (signal.kind == SignalAction::Kind::Add) {
        PG_ASSERT(signal.add.delta != 0 &&
                  signal.add.delta < (uint64_t{1} << 63));
    }
}

__device__ __forceinline__ SignalWaitResult
waitSignal(const SignalWaitRequest& request) {
    const uint64_t start_ticks = clock64();
    uint64_t observed = 0;
    while (true) {
        observed = device::mc_ld_volatile_u64(request.local_ptr);
        if (signalReached(observed, request.least)) {
            // Poll cheaply, then acquire once before consuming the payload
            // published by the matching release signal.
            observed = device::mc_ld_acquire_u64(request.local_ptr);
            if (signalReached(observed, request.least)) {
                break;
            }
        }
        if (deviceTimedOut(start_ticks, request.timeout_ticks)) {
            break;
        }
    }
    return SignalWaitResult{
        .status = signalReached(observed, request.least)
                      ? SignalWaitStatus::Reached
                      : SignalWaitStatus::TimedOut,
        .observed = observed,
    };
}

inline __device__ __noinline__ void DeviceTransferHandle::drain(
    const GlobalRank* peers, uint32_t peer_count) const {
    // One thread drains after all producers stop submitting. P2P has no
    // outstanding asynchronous transport work to drain.
    drainRdmaTransfers(*this, peers, peer_count);
    drainNcclDeviceTransfers(*this, peers, peer_count);
    drainHostProxyTransfers(*this);
}

__device__ __forceinline__ void DeviceTransferHandle::pauseIfRequested() const {
    PauseMailbox::PauseSlot::ReceivedRequest received;
    while (pause_mailbox->pause.tryReceive(received)) {
        PG_ASSERT(received.pinned);
        received.handle.reply({});
        auto resume_request = pause_mailbox->resume.submit({});
        resume_request.wait();
    }
}

class TransferTicket {
   public:
    __host__ __device__ __forceinline__ TransferTicket() : p2p_{} {}

    // Non-blocking submission status without polling for remote completion.
    __device__ __forceinline__ TransferResult submitResult() const {
        switch (route_) {
            case DeviceRouteType::P2p:
                return p2p_.submitResult();
            case DeviceRouteType::Rdma:
                return rdma_.submitResult();
            case DeviceRouteType::NcclDevice:
                return nccl_.submitResult();
            case DeviceRouteType::HostProxy:
                return host_proxy_.submitResult();
            case DeviceRouteType::Unreachable:
                return TransferResult::RouteUnavailable;
        }
        PG_UNREACHABLE();
        return TransferResult::Failed;
    }

    // Thread-level local completion wait.
    __device__ __forceinline__ TransferResult wait() const {
        switch (route_) {
            case DeviceRouteType::P2p:
                return p2p_.wait();
            case DeviceRouteType::Rdma:
                return rdma_.wait();
            case DeviceRouteType::NcclDevice:
                return nccl_.wait();
            case DeviceRouteType::HostProxy:
                return host_proxy_.wait();
            case DeviceRouteType::Unreachable:
                return TransferResult::RouteUnavailable;
        }
        PG_UNREACHABLE();
        return TransferResult::Failed;
    }

    // Submission already started the operation; dropping this lightweight
    // ticket does not cancel it. wait(block) only proves local completion,
    // using the route-specific mechanism behind this common API.
    __device__ __forceinline__ TransferResult
    wait(cooperative_groups::thread_block block) const {
        switch (route_) {
            case DeviceRouteType::P2p:
                return p2p_.wait(block);
            case DeviceRouteType::Rdma:
                return rdma_.wait(block);
            case DeviceRouteType::NcclDevice:
                return nccl_.wait(block);
            case DeviceRouteType::HostProxy:
                return host_proxy_.wait(block);
            case DeviceRouteType::Unreachable:
                return TransferResult::RouteUnavailable;
        }
        PG_UNREACHABLE();
        return TransferResult::Failed;
    }

   private:
    friend class TransferLane;

    __device__ __forceinline__ explicit TransferTicket(P2pTransferTicket ticket)
        : route_(DeviceRouteType::P2p), p2p_(ticket) {}

    __device__ __forceinline__ explicit TransferTicket(
        RdmaTransferTicket ticket)
        : route_(DeviceRouteType::Rdma), rdma_(ticket) {}

    __device__ __forceinline__ explicit TransferTicket(
        NcclDeviceTransferTicket ticket)
        : route_(DeviceRouteType::NcclDevice), nccl_(ticket) {}

    __device__ __forceinline__ explicit TransferTicket(
        HostProxyTransferTicket ticket)
        : route_(DeviceRouteType::HostProxy), host_proxy_(ticket) {}

    DeviceRouteType route_ = DeviceRouteType::Unreachable;
    union {
        P2pTransferTicket p2p_;
        RdmaTransferTicket rdma_;
        NcclDeviceTransferTicket nccl_;
        HostProxyTransferTicket host_proxy_;
    };
};

class TransferLane {
   public:
    // Thread-level one-sided put.
    __device__ __forceinline__ TransferTicket
    put(GlobalRank rank, const PutRequest& request) const {
        PG_ASSERT(rank >= 0 &&
                  static_cast<uint32_t>(rank) < service_->max_world_size);
        const auto& route = service_->routes[rank];
        if (request.size != 0) {
            PG_ASSERT(service_->peer_accessible_region.contains(
                          request.local_ptr, request.size) ||
                      service_->local_staging_region.contains(request.local_ptr,
                                                              request.size));
        }
        if (route.type != DeviceRouteType::Unreachable) {
            PG_ASSERT(request.remote_offset <= route.region_size &&
                      request.size <=
                          route.region_size - request.remote_offset);
            validateRemoteSignal(request.signal, route.region_size);
        }

        switch (route.type) {
            case DeviceRouteType::P2p:
                return TransferTicket(p2pPut(route.p2p, request.local_ptr,
                                             request.remote_offset,
                                             request.size, request.signal));

            case DeviceRouteType::Rdma:
                return TransferTicket(rdmaPut(
                    route.rdma, service_->route_context.rdma, request.local_ptr,
                    request.remote_offset, request.size, request.signal,
                    request.timeout_ticks, lane_index_));

            case DeviceRouteType::NcclDevice:
                return TransferTicket(ncclDevicePut(
                    route.nccl, service_->route_context.nccl, request.local_ptr,
                    request.remote_offset, request.size, request.signal,
                    request.timeout_ticks, lane_index_));

            case DeviceRouteType::HostProxy:
                return TransferTicket(hostProxyPut(
                    route.host_proxy, service_->route_context.host_proxy, rank,
                    request.local_ptr, request.remote_offset, request.size,
                    request.signal, request.timeout_ticks, lane_index_));

            case DeviceRouteType::Unreachable:
                return TransferTicket();
        }
        PG_UNREACHABLE();
        return TransferTicket();
    }

    __device__ __forceinline__ TransferTicket
    put(GlobalRank rank, const PutRequest& request,
        cooperative_groups::thread_block block) const {
        PG_ASSERT(rank >= 0 &&
                  static_cast<uint32_t>(rank) < service_->max_world_size);
        const auto& route = service_->routes[rank];
        if (request.size != 0) {
            PG_ASSERT(service_->peer_accessible_region.contains(
                          request.local_ptr, request.size) ||
                      service_->local_staging_region.contains(request.local_ptr,
                                                              request.size));
        }
        if (route.type != DeviceRouteType::Unreachable) {
            PG_ASSERT(request.remote_offset <= route.region_size &&
                      request.size <=
                          route.region_size - request.remote_offset);
            validateRemoteSignal(request.signal, route.region_size);
        }

        switch (route.type) {
            case DeviceRouteType::P2p:
                return TransferTicket(
                    p2pPut(route.p2p, request.local_ptr, request.remote_offset,
                           request.size, request.signal, block));

            case DeviceRouteType::Rdma:
                return TransferTicket(rdmaPut(
                    route.rdma, service_->route_context.rdma, request.local_ptr,
                    request.remote_offset, request.size, request.signal,
                    request.timeout_ticks, lane_index_, block));

            case DeviceRouteType::NcclDevice:
                return TransferTicket(ncclDevicePut(
                    route.nccl, service_->route_context.nccl, request.local_ptr,
                    request.remote_offset, request.size, request.signal,
                    request.timeout_ticks, lane_index_, block));

            case DeviceRouteType::HostProxy:
                return TransferTicket(hostProxyPut(
                    route.host_proxy, service_->route_context.host_proxy, rank,
                    request.local_ptr, request.remote_offset, request.size,
                    request.signal, request.timeout_ticks, lane_index_, block));

            case DeviceRouteType::Unreachable:
                return TransferTicket();
        }
        PG_UNREACHABLE();
        return TransferTicket();
    }

    // Thread-level remote signal.
    __device__ __forceinline__ TransferTicket
    signal(GlobalRank rank, const SignalRequest& request) const {
        PG_ASSERT(rank >= 0 &&
                  static_cast<uint32_t>(rank) < service_->max_world_size);
        const auto& route = service_->routes[rank];
        if (route.type != DeviceRouteType::Unreachable) {
            validateRemoteSignal(request.signal, route.region_size);
        }
        switch (route.type) {
            case DeviceRouteType::P2p:
                return TransferTicket(p2pSignal(route.p2p, request.signal));

            case DeviceRouteType::Rdma:
                return TransferTicket(rdmaSignal(
                    route.rdma, service_->route_context.rdma, request.signal,
                    request.timeout_ticks, lane_index_));

            case DeviceRouteType::NcclDevice:
                return TransferTicket(ncclDeviceSignal(
                    route.nccl, service_->route_context.nccl, request.signal,
                    request.timeout_ticks, lane_index_));

            case DeviceRouteType::HostProxy:
                return TransferTicket(hostProxySignal(
                    route.host_proxy, service_->route_context.host_proxy, rank,
                    request.signal, request.timeout_ticks, lane_index_));

            case DeviceRouteType::Unreachable:
                return TransferTicket();
        }
        PG_UNREACHABLE();
        return TransferTicket();
    }

    __device__ __forceinline__ TransferTicket
    signal(GlobalRank rank, const SignalRequest& request,
           cooperative_groups::thread_block block) const {
        PG_ASSERT(rank >= 0 &&
                  static_cast<uint32_t>(rank) < service_->max_world_size);
        const auto& route = service_->routes[rank];
        if (route.type != DeviceRouteType::Unreachable) {
            validateRemoteSignal(request.signal, route.region_size);
        }
        switch (route.type) {
            case DeviceRouteType::P2p:
                return TransferTicket(
                    p2pSignal(route.p2p, request.signal, block));

            case DeviceRouteType::Rdma:
                return TransferTicket(rdmaSignal(
                    route.rdma, service_->route_context.rdma, request.signal,
                    request.timeout_ticks, lane_index_, block));

            case DeviceRouteType::NcclDevice:
                return TransferTicket(ncclDeviceSignal(
                    route.nccl, service_->route_context.nccl, request.signal,
                    request.timeout_ticks, lane_index_, block));

            case DeviceRouteType::HostProxy:
                return TransferTicket(hostProxySignal(
                    route.host_proxy, service_->route_context.host_proxy, rank,
                    request.signal, request.timeout_ticks, lane_index_, block));

            case DeviceRouteType::Unreachable:
                return TransferTicket();
        }
        PG_UNREACHABLE();
        return TransferTicket();
    }

    __device__ __forceinline__ SignalWaitResult
    waitSignal(const SignalWaitRequest& request) const {
        return mooncake::waitSignal(request);
    }

    __device__ __forceinline__ SignalWaitResult
    waitSignal(const SignalWaitRequest& request,
               cooperative_groups::thread_block block) const {
        __shared__ uint64_t block_wait_result;
        if (block.thread_rank() == 0) {
            block_wait_result = mooncake::waitSignal(request).observed;
        }
        block.sync();
        const uint64_t observed = block_wait_result;
        block.sync();
        return SignalWaitResult{
            .status = signalReached(observed, request.least)
                          ? SignalWaitStatus::Reached
                          : SignalWaitStatus::TimedOut,
            .observed = observed,
        };
    }

   private:
    friend struct DeviceTransferHandle;

    __device__ __forceinline__ TransferLane(const DeviceTransferHandle* service,
                                            uint32_t lane_index)
        : service_(service), lane_index_(lane_index) {
        PG_ASSERT(service_ && lane_index_ < kTransferLaneCount);
    }

    const DeviceTransferHandle* service_ = nullptr;
    uint32_t lane_index_ = 0;
};

__device__ __forceinline__ TransferLane
DeviceTransferHandle::lane(uint32_t lane_index) const {
    return TransferLane(this, lane_index);
}

}  // namespace mooncake

#endif  // MOONCAKE_PG_DEVICE_COMM_DEVICE_TRANSFER_TRANSFER_LANE_CUH
