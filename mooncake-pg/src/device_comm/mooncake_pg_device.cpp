#include "device_comm/mooncake_pg_device.h"

#include <cstring>
#include <utility>
#include <vector>

#include <cuda_runtime.h>

#include "../mooncake_pg_internal.h"
#include "control_plane/agent_host.h"
#include "device_comm/device_collective/device_collective_feature.h"
#include "device_comm/device_transfer/transfer_region.h"
#include "device_comm/device_transfer/transfer_service.h"

struct mooncakePgDeviceSlice {
    explicit mooncakePgDeviceSlice(mooncake::RegionSlice s)
        : slice(std::move(s)) {}
    mooncake::RegionSlice slice;
};

namespace {

using namespace mooncake;
using mooncake::pg_internal::asCApiResult;

PGResult<DeviceTransferService*> requireDts(
    mooncakePgContext_t context, MooncakePGContext** out_ctx = nullptr) {
    PG_VALIDATE_ARG(context && context->impl, "invalid Mooncake PG context");
    auto* ctx = context->impl.get();
    if (out_ctx) *out_ctx = ctx;
#if MOONCAKE_PG_HAS_COLLECTIVE_V2
    PG_VALIDATE_STATE(ctx->device_transfer_service,
                      "device transfer service is unavailable");
    return ctx->device_transfer_service.get();
#else
    return makePGError(PGErrorCode::NotSupported,
                       "device transfer service requires CUDA");
#endif
}

}  // namespace

extern "C" {

mooncakePgResult_t mooncakePgDeviceGetHandle(mooncakePgContext_t context,
                                             const void** outHandle) {
    return asCApiResult([&]() -> PGResult<void> {
        PG_VALIDATE_ARG(outHandle, "outHandle is null");
        *outHandle = nullptr;
        PG_TRY(auto* dts, requireDts(context));
        const void* handle = dts->deviceHandle();
        PG_VALIDATE_STATE(handle, "DTS device handle is not initialized");
        *outHandle = handle;
        return {};
    });
}

mooncakePgResult_t mooncakePgDeviceGetInfo(mooncakePgContext_t context,
                                           mooncakePgDeviceInfo_t* outInfo) {
    return asCApiResult([&]() -> PGResult<void> {
        PG_VALIDATE_ARG(outInfo, "outInfo is null");
        PG_VALIDATE_ARG(
            outInfo->structSize == 0 ||
                outInfo->structSize >= sizeof(mooncakePgDeviceInfo_t),
            "mooncakePgDeviceInfo_t structSize is too small");
        std::memset(outInfo, 0, sizeof(*outInfo));
        MooncakePGContext* ctx = nullptr;
        PG_TRY(auto* dts, requireDts(context, &ctx));
        const auto ep = dts->localEndpoint();
        const int dev_idx = dts->deviceIndex();
        int clock_khz = 0;
        if (dev_idx >= 0) {
            (void)cudaDeviceGetAttribute(&clock_khz, cudaDevAttrClockRate,
                                         dev_idx);
        }
        outInfo->structSize = sizeof(mooncakePgDeviceInfo_t);
        outInfo->version = MOONCAKE_PG_DEVICE_API_VERSION;
        outInfo->rank = static_cast<int32_t>(ctx->global_rank);
        outInfo->maxWorldSize = static_cast<int32_t>(ctx->max_world_size);
        outInfo->deviceIndex = static_cast<int32_t>(dev_idx);
        outInfo->maxTransferLanes = kTransferLaneCount;
        outInfo->clockRateKhz = static_cast<int32_t>(clock_khz);
        outInfo->peerAccessibleBase = ep.region_address;
        outInfo->peerAccessibleSize = ep.region_size;
        return {};
    });
}

mooncakePgResult_t mooncakePgDeviceGetRouteInfo(
    mooncakePgContext_t context, int32_t peer,
    mooncakePgDeviceRouteInfo_t* outInfo) {
    return asCApiResult([&]() -> PGResult<void> {
        PG_VALIDATE_ARG(outInfo, "outInfo is null");
        PG_VALIDATE_ARG(
            outInfo->structSize == 0 ||
                outInfo->structSize >= sizeof(mooncakePgDeviceRouteInfo_t),
            "mooncakePgDeviceRouteInfo_t structSize is too small");
        std::memset(outInfo, 0, sizeof(*outInfo));
        PG_TRY(auto* dts, requireDts(context));
        PG_TRY(auto info, dts->routeInfo(static_cast<GlobalRank>(peer)));
        outInfo->structSize = sizeof(mooncakePgDeviceRouteInfo_t);
        outInfo->reachable = info.reachable ? 1 : 0;
        outInfo->directlyAddressable = info.directly_addressable ? 1 : 0;
        outInfo->nativeAtomics = info.native_atomics ? 1 : 0;
        return {};
    });
}

mooncakePgResult_t mooncakePgDeviceAllocRegion(
    mooncakePgContext_t context, size_t size, size_t alignment,
    int isLocalStaging, mooncakePgDeviceSlice_t* outSlice) {
    return asCApiResult([&]() -> PGResult<void> {
        PG_VALIDATE_ARG(outSlice, "outSlice is null");
        *outSlice = nullptr;
        PG_VALIDATE_ARG(size > 0, "size must be positive");
        PG_TRY(auto* dts, requireDts(context));
        const size_t align = alignment == 0 ? 256 : alignment;
        if (isLocalStaging != 0) {
            PG_TRY(auto slice, dts->allocateLocalStaging(size, align));
            *outSlice = new mooncakePgDeviceSlice(std::move(slice));
        } else {
            PG_TRY(auto slice, dts->allocatePeerAccessible(size, align));
            *outSlice = new mooncakePgDeviceSlice(std::move(slice));
        }
        return {};
    });
}

mooncakePgResult_t mooncakePgDeviceSliceInfo(mooncakePgDeviceSlice_t slice,
                                             void** outAddr,
                                             uint64_t* outOffset,
                                             uint64_t* outSize) {
    return asCApiResult([&]() -> PGResult<void> {
        PG_VALIDATE_ARG(slice, "slice is null");
        if (outAddr) *outAddr = slice->slice.addr();
        if (outOffset) *outOffset = slice->slice.offset();
        if (outSize) *outSize = slice->slice.size();
        return {};
    });
}

mooncakePgResult_t mooncakePgDeviceFreeRegion(mooncakePgDeviceSlice_t slice) {
    return asCApiResult([&]() -> PGResult<void> {
        delete slice;
        return {};
    });
}

mooncakePgResult_t mooncakePgDevicePushLinkEvents(mooncakePgContext_t context,
                                                  const int32_t* peers,
                                                  const int32_t* events,
                                                  size_t count) {
    return asCApiResult([&]() -> PGResult<void> {
        PG_VALIDATE_ARG(context && context->impl,
                        "invalid Mooncake PG context");
        auto* ctx = context->impl.get();
        PG_VALIDATE_STATE(ctx->agent_host,
                          "control plane agent is not connected");
        if (count == 0) return {};
        PG_VALIDATE_ARG(peers && events, "peers and events must be non-null");
        std::vector<GlobalRank> peer_ranks;
        std::vector<LinkEvent::EventType> link_events;
        peer_ranks.reserve(count);
        link_events.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            peer_ranks.push_back(static_cast<GlobalRank>(peers[i]));
            switch (events[i]) {
                case mooncakePgLinkNone:
                    link_events.push_back(LinkEvent::EventType::None);
                    break;
                case mooncakePgLinkSuccess:
                    link_events.push_back(LinkEvent::EventType::Success);
                    break;
                case mooncakePgLinkFailure:
                    link_events.push_back(LinkEvent::EventType::Failure);
                    break;
                default:
                    return makePGError(PGErrorCode::InvalidArgument,
                                       "invalid mooncakePgLinkEvent_t value");
            }
        }
        return ctx->agent_host->pushLinkEvents(peer_ranks, link_events);
    });
}

}  // extern "C"
