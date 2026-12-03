#include <cassert>
#include <iostream>

#include "cuda_alike.h"
#include "transfer_engine.h"

namespace {
int range_calls = 0;
int ipc_calls = 0;
bool device_pointer = true;
bool ipc_supported = false;

}  // namespace

// Link with --wrap for these CUDA entry points; no GPU allocation is needed.
extern "C" cudaError_t __wrap_cudaPointerGetAttributes(
    cudaPointerAttributes* attributes, const void*) {
    *attributes = {};
    attributes->type =
        device_pointer ? cudaMemoryTypeDevice : cudaMemoryTypeHost;
    return cudaSuccess;
}

extern "C" CUresult __wrap_cuMemGetAddressRange_v2(CUdeviceptr* base,
                                                   size_t* size,
                                                   CUdeviceptr address) {
    ++range_calls;
    *base = address == 0x101000 ? 0x100000 : address;
    *size = 8192;
    return CUDA_SUCCESS;
}

extern "C" cudaError_t __wrap_cudaIpcGetMemHandle(cudaIpcMemHandle_t* handle,
                                                  void*) {
    ++ipc_calls;
    *handle = {};
    return ipc_supported ? cudaSuccess : cudaErrorInvalidValue;
}

extern "C" CUresult __wrap_cuMemRetainAllocationHandle(
    CUmemGenericAllocationHandle*, void*) {
    return CUDA_ERROR_INVALID_VALUE;
}

int main() {
    using namespace mooncake;
    TransferEngine transport(false);
    assert(transport.init(P2PHANDSHAKE, "127.0.0.1:0") == 0);
    assert(transport.installTransport("nvlink_intra", nullptr));
    auto metadata = transport.getMetadata();
    void* address = reinterpret_cast<void*>(0x100000);
    assert(transport.registerLocalMemory(address, 4096, "cuda:0", false,
                                         false) == 0);
    auto segment = metadata->getSegmentDescByID(LOCAL_SEGMENT_ID);
    assert(segment->buffers.empty());
    assert(range_calls == 0 && ipc_calls == 0);
    assert(transport.unregisterLocalMemory(address, false) == 0);
    assert(metadata->getSegmentDescByID(LOCAL_SEGMENT_ID)->buffers.empty());
    assert(range_calls == 0 && ipc_calls == 0);

    // Remote sources still require a valid IPC handle.
    assert(transport.registerLocalMemory(address, 4096, "cuda:0", true,
                                         false) != 0);
    assert(range_calls >= 1 && ipc_calls == 1);
    assert(metadata->getSegmentDescByID(LOCAL_SEGMENT_ID)->buffers.empty());

    // Mixed local and remote registrations retain independent lifetimes.
    ipc_supported = true;
    void* remote_address = reinterpret_cast<void*>(0x101000);
    assert(transport.registerLocalMemory(remote_address, 4096, "cuda:0", true,
                                         false) == 0);
    assert(transport.registerLocalMemory(address, 4096, "cuda:0", false,
                                         false) == 0);
    assert(metadata->getSegmentDescByID(LOCAL_SEGMENT_ID)->buffers.size() == 1);
    assert(transport.registerLocalMemory(address, 4096, "cuda:0", true,
                                         false) != 0);
    int previous_range_calls = range_calls;
    assert(transport.unregisterLocalMemory(address, false) == 0);
    assert(range_calls == previous_range_calls);
    segment = metadata->getSegmentDescByID(LOCAL_SEGMENT_ID);
    assert(segment->buffers.size() == 1);
    assert(segment->buffers[0].addr == reinterpret_cast<uint64_t>(address));
    assert(!segment->buffers[0].shm_name.empty());
    assert(transport.unregisterLocalMemory(remote_address, false) == 0);
    assert(range_calls == previous_range_calls + 1);
    assert(metadata->getSegmentDescByID(LOCAL_SEGMENT_ID)->buffers.empty());

    device_pointer = false;
    assert(transport.registerLocalMemory(address, 4096, "cpu:0", false,
                                         false) != 0);
    assert(metadata->getSegmentDescByID(LOCAL_SEGMENT_ID)->buffers.empty());
    std::cout << "local registration lifecycle passed\n";
}
