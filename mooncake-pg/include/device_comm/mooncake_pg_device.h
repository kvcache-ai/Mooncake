#ifndef MOONCAKE_PG_DEVICE_H_
#define MOONCAKE_PG_DEVICE_H_

#include <stddef.h>
#include <stdint.h>

#include "mooncake_pg.h"

#ifdef __cplusplus
extern "C" {
#endif

#define MOONCAKE_PG_DEVICE_API_VERSION 1u

typedef struct mooncakePgDeviceSlice* mooncakePgDeviceSlice_t;

typedef struct mooncakePgDeviceInfo {
    size_t structSize;
    uint32_t version;
    int32_t rank;
    int32_t maxWorldSize;
    int32_t deviceIndex;
    uint32_t maxTransferLanes;
    int32_t clockRateKhz;
    uint64_t peerAccessibleBase;
    uint64_t peerAccessibleSize;
} mooncakePgDeviceInfo_t;

typedef enum mooncakePgLinkEvent {
    mooncakePgLinkNone = 0,
    mooncakePgLinkSuccess = 1,
    mooncakePgLinkFailure = 2,
} mooncakePgLinkEvent_t;

typedef struct mooncakePgDeviceRouteInfo {
    size_t structSize;
    int32_t reachable;
    int32_t directlyAddressable;
    int32_t nativeAtomics;
} mooncakePgDeviceRouteInfo_t;

/* Return the GPU-resident `const mooncake::DeviceTransferHandle*` owned by
 * `context`'s `DeviceTransferService`. Valid until `context` is destroyed. */
MOONCAKE_PG_EXPORT mooncakePgResult_t
mooncakePgDeviceGetHandle(mooncakePgContext_t context, const void** outHandle);

/* Query rank, world capacity, CUDA device index, transfer lane count, GPU clock
 * rate, and backing peer-accessible region bounds for `context`. Callers should
 * set `outInfo->structSize = sizeof(*outInfo)` (or zero-init). */
MOONCAKE_PG_EXPORT mooncakePgResult_t mooncakePgDeviceGetInfo(
    mooncakePgContext_t context, mooncakePgDeviceInfo_t* outInfo);

/* Query the currently published DTS route capabilities to `peer` (GlobalRank).
 */
MOONCAKE_PG_EXPORT mooncakePgResult_t
mooncakePgDeviceGetRouteInfo(mooncakePgContext_t context, int32_t peer,
                             mooncakePgDeviceRouteInfo_t* outInfo);

/* Sub-allocate a device-memory slice from DTS's peer-accessible region
 * (`isLocalStaging == 0`) or local staging region (`isLocalStaging != 0`). */
MOONCAKE_PG_EXPORT mooncakePgResult_t mooncakePgDeviceAllocRegion(
    mooncakePgContext_t context, size_t size, size_t alignment,
    int isLocalStaging, mooncakePgDeviceSlice_t* outSlice);

/* Query the GPU address, byte offset within the DTS region, and size of
 * `slice`. Any output pointer may be NULL. */
MOONCAKE_PG_EXPORT mooncakePgResult_t
mooncakePgDeviceSliceInfo(mooncakePgDeviceSlice_t slice, void** outAddr,
                          uint64_t* outOffset, uint64_t* outSize);

/* Return `slice` to its owning `DeviceTransferService`. Must be called before
 * destroying `context`. */
MOONCAKE_PG_EXPORT mooncakePgResult_t
mooncakePgDeviceFreeRegion(mooncakePgDeviceSlice_t slice);

/* Push data-plane link observations (positive and/or negative evidence) to
 * the control plane. `peers` are GlobalRanks and `events` are
 * `mooncakePgLinkEvent_t` values of length `count`. */
MOONCAKE_PG_EXPORT mooncakePgResult_t mooncakePgDevicePushLinkEvents(
    mooncakePgContext_t context, const int32_t* peers, const int32_t* events,
    size_t count);

#ifdef __cplusplus
}
#endif

#endif  // MOONCAKE_PG_DEVICE_H_
