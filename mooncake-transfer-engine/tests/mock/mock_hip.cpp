#include <hip/hip_runtime.h>
#include <cstdlib>
#include <cstring>
#include <cstdio>
// Fault injection for the test only: MOCK_HIP_FAIL_MEMCPY_AT=n makes the n-th
// hipMemcpyAsync (1-based) fail.
static int g_memcpy_calls = 0;
static int g_event_destroyed = 0;
extern "C" int mock_hip_events_destroyed() { return g_event_destroyed; }
extern "C" int mock_hip_memcpy_calls() { return g_memcpy_calls; }
hipError_t hipGetLastError() { return hipSuccess; }
const char* hipGetErrorString(hipError_t e) {
    return e ? "mock hip error" : "hipSuccess";
}
hipError_t hipSetDevice(int) { return hipSuccess; }
hipError_t hipGetDevice(int* d) {
    *d = 0;
    return hipSuccess;
}
hipError_t hipGetDeviceCount(int* c) {
    *c = 1;
    return hipSuccess;
}
hipError_t hipDeviceCanAccessPeer(int* c, int, int) {
    *c = 0;
    return hipSuccess;
}
hipError_t hipDeviceEnablePeerAccess(int, unsigned) { return hipSuccess; }
hipError_t hipDeviceGetAttribute(int* v, hipDeviceAttribute_t, int) {
    *v = 1;
    return hipSuccess;
}
hipError_t hipPointerGetAttributes(hipPointerAttribute_t* a, const void*) {
    a->type = hipMemoryTypeHost;
    a->device = 0;
    return hipSuccess;
}
hipError_t hipStreamCreate(hipStream_t* s) {
    *s = (hipStream_t)malloc(1);
    return hipSuccess;
}
hipError_t hipStreamDestroy(hipStream_t s) {
    free(s);
    return hipSuccess;
}
hipError_t hipStreamSynchronize(hipStream_t) { return hipSuccess; }
hipError_t hipEventCreateWithFlags(hipEvent_t* e, unsigned) {
    *e = (hipEvent_t)malloc(1);
    return hipSuccess;
}
hipError_t hipEventRecord(hipEvent_t, hipStream_t) { return hipSuccess; }
hipError_t hipEventSynchronize(hipEvent_t) { return hipSuccess; }
hipError_t hipEventDestroy(hipEvent_t e) {
    ++g_event_destroyed;
    free(e);
    return hipSuccess;
}
hipError_t hipMemcpyAsync(void* d, const void* s, size_t n, hipMemcpyKind,
                          hipStream_t) {
    ++g_memcpy_calls;
    const char* f = getenv("MOCK_HIP_FAIL_MEMCPY_AT");
    if (f && atoi(f) == g_memcpy_calls) return hipErrorUnknown;
    memcpy(d, s, n);
    return hipSuccess;
}
hipError_t hipMemGetAllocationGranularity(size_t* g,
                                          const hipMemAllocationProp*, int) {
    *g = 4096;
    return hipSuccess;
}
hipError_t hipMemCreate(hipMemGenericAllocationHandle_t* h, size_t,
                        const hipMemAllocationProp*, unsigned long long) {
    *h = (void*)1;
    return hipSuccess;
}
hipError_t hipMemRelease(hipMemGenericAllocationHandle_t) { return hipSuccess; }
hipError_t hipMemAddressReserve(hipDeviceptr_t* p, size_t n, size_t,
                                hipDeviceptr_t, unsigned long long) {
    *p = malloc(n);
    return hipSuccess;
}
hipError_t hipMemAddressFree(hipDeviceptr_t p, size_t) {
    free(p);
    return hipSuccess;
}
hipError_t hipMemMap(hipDeviceptr_t, size_t, size_t,
                     hipMemGenericAllocationHandle_t, unsigned long long) {
    return hipSuccess;
}
hipError_t hipMemUnmap(hipDeviceptr_t, size_t) { return hipSuccess; }
hipError_t hipMemSetAccess(hipDeviceptr_t, size_t, const hipMemAccessDesc*,
                           size_t) {
    return hipSuccess;
}
hipError_t hipMemRetainAllocationHandle(hipMemGenericAllocationHandle_t* h,
                                        void*) {
    *h = (void*)1;
    return hipSuccess;
}
hipError_t hipMemGetAddressRange(hipDeviceptr_t* b, size_t* s,
                                 hipDeviceptr_t p) {
    *b = p;
    *s = 4096;
    return hipSuccess;
}
hipError_t hipMemExportToShareableHandle(void* out,
                                         hipMemGenericAllocationHandle_t,
                                         hipMemAllocationHandleType,
                                         unsigned long long) {
    memset(out, 0, 512);
    return hipSuccess;
}
hipError_t hipMemImportFromShareableHandle(hipMemGenericAllocationHandle_t* h,
                                           void*, hipMemAllocationHandleType) {
    *h = (void*)1;
    return hipSuccess;
}
