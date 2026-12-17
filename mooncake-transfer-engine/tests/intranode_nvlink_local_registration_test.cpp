#include <cassert>
#include <iostream>
#include <string>

#include "cuda_alike.h"
#include "transfer_engine.h"

namespace {
int range_calls = 0;
int ipc_calls = 0;
bool device_pointer = true;
bool ipc_supported = false;

}  // namespace

// Interpose CUDA entry points for static and shared engine builds.
extern "C" cudaError_t cudaPointerGetAttributes(
    cudaPointerAttributes* attributes, const void*) {
    *attributes = {};
    attributes->type =
        device_pointer ? cudaMemoryTypeDevice : cudaMemoryTypeHost;
    return cudaSuccess;
}

extern "C" CUresult cuMemGetAddressRange_v2(CUdeviceptr* base, size_t* size,
                                            CUdeviceptr address) {
    ++range_calls;
    *base = address == 0x101000 ? 0x100000 : address;
    *size = 8192;
    return CUDA_SUCCESS;
}

extern "C" cudaError_t cudaIpcGetMemHandle(cudaIpcMemHandle_t* handle, void*) {
    ++ipc_calls;
    *handle = {};
    return ipc_supported ? cudaSuccess : cudaErrorInvalidValue;
}

extern "C" CUresult cuMemRetainAllocationHandle(CUmemGenericAllocationHandle*,
                                                void*) {
    return CUDA_ERROR_INVALID_VALUE;
}

int main(int argc, char** argv) {
    using namespace mooncake;
    const std::string metadata_server = argc > 1 ? argv[1] : P2PHANDSHAKE;
    TransferEngine transport(false);
    assert(transport.init(metadata_server, "127.0.0.1:0") == 0);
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

    // Use a separate engine and an actual metadata fetch, not the local map.
    TransferEngine peer(false);
    assert(peer.init(metadata_server, "localhost:0") == 0);
    assert(peer.installTransport("nvlink_intra", nullptr));
    // Publish the initial empty descriptor for storage-backed metadata.
    assert(metadata->updateLocalSegmentDesc() == 0);
    const auto source_name =
        metadata->getSegmentDescByID(LOCAL_SEGMENT_ID)->name;
    auto check_remote = [&](size_t expected) {
        auto remote =
            peer.getMetadata()->getSegmentDescByName(source_name, true);
        assert(remote && remote->buffers.size() == expected);
        assert(remote != metadata->getSegmentDescByID(LOCAL_SEGMENT_ID));
        if (expected) {
            assert(remote->buffers[0].addr ==
                   reinterpret_cast<uint64_t>(address));
            assert(remote->buffers[0].length == 8192);
            assert(!remote->buffers[0].shm_name.empty());
        }
    };
    check_remote(0);
    ipc_supported = true;
    void* remote_address = reinterpret_cast<void*>(0x101000);
    for (bool update_metadata : {false, true}) {
        for (bool local_first : {false, true}) {
            for (bool retire_local_first : {false, true}) {
                // Repeat on the same addresses to check cleanup and
                // re-registration.
                for (int repeat = 0; repeat < 2; ++repeat) {
                    auto register_local = [&] {
                        int previous_ranges = range_calls;
                        int previous_ipc = ipc_calls;
                        assert(transport.registerLocalMemory(
                                   address, 4096, "cuda:0", false,
                                   update_metadata) == 0);
                        assert(range_calls == previous_ranges);
                        assert(ipc_calls == previous_ipc);
                    };
                    auto register_remote = [&] {
                        assert(transport.registerLocalMemory(
                                   remote_address, 4096, "cuda:0", true,
                                   update_metadata) == 0);
                    };
                    if (local_first) {
                        register_local();
                        check_remote(0);
                        register_remote();
                    } else {
                        register_remote();
                        register_local();
                    }
                    // Export registration publishes even when its flag is
                    // false.
                    check_remote(1);
                    assert(transport.registerLocalMemory(
                               address, 4096, "cuda:0", true, true) != 0);
                    void* first = retire_local_first ? address : remote_address;
                    void* last = retire_local_first ? remote_address : address;
                    int previous_ranges = range_calls;
                    assert(transport.unregisterLocalMemory(
                               first, update_metadata) == 0);
                    // Neither local-only nor alias-tracked remote unregister
                    // calls cuMemGetAddressRange.
                    assert(range_calls == previous_ranges);
                    assert(metadata->getSegmentDescByID(LOCAL_SEGMENT_ID)
                               ->buffers.size() ==
                           (retire_local_first ? 1U : 0U));
                    bool deferred =
                        metadata_server != P2PHANDSHAKE && !update_metadata;
                    check_remote(retire_local_first || deferred ? 1 : 0);
                    // Retiring one range must not release the other
                    // reservation.
                    assert(transport.registerLocalMemory(last, 4096, "cuda:0",
                                                         true, true) != 0);
                    assert(transport.unregisterLocalMemory(
                               last, update_metadata) == 0);
                    assert(metadata->getSegmentDescByID(LOCAL_SEGMENT_ID)
                               ->buffers.empty());
                    check_remote(deferred ? 1 : 0);
                    if (deferred) {
                        // Batched metadata changes require explicit
                        // publication.
                        assert(metadata->updateLocalSegmentDesc() == 0);
                        check_remote(0);
                    }
                }
            }
        }
    }

    device_pointer = false;
    assert(transport.registerLocalMemory(address, 4096, "cpu:0", false,
                                         false) != 0);
    assert(metadata->getSegmentDescByID(LOCAL_SEGMENT_ID)->buffers.empty());
    std::cout << "local registration lifecycle passed\n";
}
