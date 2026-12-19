// CPU-only stand-in for the few HIP runtime calls hylink_transport.cpp uses.
// Only so the file compiles and runs without ROCm/DTK. Copies are done
// synchronously with memcpy; events always succeed. Not part of Mooncake.
#pragma once
#include <cstddef>
#include <cstdint>
typedef int hipError_t;
enum {
    hipSuccess = 0,
    hipErrorUnknown = 1,
    hipErrorPeerAccessAlreadyEnabled = 704
};
typedef struct ihipStream_t* hipStream_t;
typedef struct ihipEvent_t* hipEvent_t;
typedef void* hipDeviceptr_t;
typedef void* hipMemGenericAllocationHandle_t;
enum hipMemoryType { hipMemoryTypeHost = 0, hipMemoryTypeDevice = 1 };
struct hipPointerAttribute_t {
    hipMemoryType type;
    int device;
};
enum hipMemAllocationType { hipMemAllocationTypePinned = 1 };
enum hipMemLocationType { hipMemLocationTypeDevice = 1 };
enum hipMemAllocationHandleType { hipMemHandleTypeNone = 0 };
enum hipMemAllocationGranularity_flags {
    hipMemAllocationGranularityMinimum = 0
};
enum hipMemAccessFlags { hipMemAccessFlagsProtReadWrite = 3 };
enum hipMemcpyKind { hipMemcpyDefault = 4 };
enum { hipEventDisableTiming = 2 };
enum hipDeviceAttribute_t {
    hipDeviceAttributeVirtualMemoryManagementSupported = 1
};
struct hipMemLocation {
    hipMemLocationType type;
    int id;
};
struct hipMemAllocationProp {
    hipMemAllocationType type;
    hipMemAllocationHandleType requestedHandleType;
    hipMemLocation location;
};
struct hipMemAccessDesc {
    hipMemLocation location;
    hipMemAccessFlags flags;
};
hipError_t hipGetLastError();
const char* hipGetErrorString(hipError_t);
hipError_t hipSetDevice(int);
hipError_t hipGetDevice(int*);
hipError_t hipGetDeviceCount(int*);
hipError_t hipDeviceCanAccessPeer(int*, int, int);
hipError_t hipDeviceEnablePeerAccess(int, unsigned);
hipError_t hipDeviceGetAttribute(int*, hipDeviceAttribute_t, int);
hipError_t hipPointerGetAttributes(hipPointerAttribute_t*, const void*);
hipError_t hipStreamCreate(hipStream_t*);
hipError_t hipStreamDestroy(hipStream_t);
hipError_t hipStreamSynchronize(hipStream_t);
hipError_t hipEventCreateWithFlags(hipEvent_t*, unsigned);
hipError_t hipEventRecord(hipEvent_t, hipStream_t);
hipError_t hipEventSynchronize(hipEvent_t);
hipError_t hipEventDestroy(hipEvent_t);
hipError_t hipMemcpyAsync(void*, const void*, size_t, hipMemcpyKind,
                          hipStream_t);
hipError_t hipMemGetAllocationGranularity(size_t*, const hipMemAllocationProp*,
                                          int);
hipError_t hipMemCreate(hipMemGenericAllocationHandle_t*, size_t,
                        const hipMemAllocationProp*, unsigned long long);
hipError_t hipMemRelease(hipMemGenericAllocationHandle_t);
hipError_t hipMemAddressReserve(hipDeviceptr_t*, size_t, size_t, hipDeviceptr_t,
                                unsigned long long);
hipError_t hipMemAddressFree(hipDeviceptr_t, size_t);
hipError_t hipMemMap(hipDeviceptr_t, size_t, size_t,
                     hipMemGenericAllocationHandle_t, unsigned long long);
hipError_t hipMemUnmap(hipDeviceptr_t, size_t);
hipError_t hipMemSetAccess(hipDeviceptr_t, size_t, const hipMemAccessDesc*,
                           size_t);
hipError_t hipMemRetainAllocationHandle(hipMemGenericAllocationHandle_t*,
                                        void*);
hipError_t hipMemGetAddressRange(hipDeviceptr_t*, size_t*, hipDeviceptr_t);
hipError_t hipMemExportToShareableHandle(void*, hipMemGenericAllocationHandle_t,
                                         hipMemAllocationHandleType,
                                         unsigned long long);
hipError_t hipMemImportFromShareableHandle(hipMemGenericAllocationHandle_t*,
                                           void*, hipMemAllocationHandleType);
