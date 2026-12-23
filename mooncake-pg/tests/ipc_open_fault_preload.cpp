// Test-only shim: while enabled, cudaIpcOpenMemHandle fails in this process,
// so it cannot map the memory that same-host peers export as CUDA IPC handles.

#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <dlfcn.h>
#include <link.h>

namespace {

// cudaIpcMemHandle_t and cudaErrorMapBufferObjectFailed of the CUDA runtime
// API, whose headers this shim is built without.
struct IpcMemHandle {
    char reserved[64];
};
constexpr int kMapBufferObjectFailed = 205;

using OpenMemHandle = int (*)(void**, IpcMemHandle, unsigned int);

std::atomic<bool> fail_opens{false};
std::atomic<uint64_t> failed_open_count{0};

int findCudaRuntime(struct dl_phdr_info* info, size_t, void* path) {
    if (std::strstr(info->dlpi_name, "/libcudart.so") == nullptr) return 0;
    *static_cast<const char**>(path) = info->dlpi_name;
    return 1;
}

OpenMemHandle findRealOpenMemHandle() {
    if (auto symbol = dlsym(RTLD_NEXT, "cudaIpcOpenMemHandle")) {
        return reinterpret_cast<OpenMemHandle>(symbol);
    }
    // Python loads extension dependencies in a local ELF scope, where
    // RTLD_NEXT cannot see the CUDA runtime. Look the definition up in the
    // runtime that is already loaded.
    const char* path = nullptr;
    dl_iterate_phdr(findCudaRuntime, &path);
    void* handle = path ? dlopen(path, RTLD_LAZY | RTLD_NOLOAD) : nullptr;
    return handle ? reinterpret_cast<OpenMemHandle>(
                        dlsym(handle, "cudaIpcOpenMemHandle"))
                  : nullptr;
}

}  // namespace

extern "C" int cudaIpcOpenMemHandle(void** dev_ptr, IpcMemHandle handle,
                                    unsigned int flags) {
    if (fail_opens.load(std::memory_order_acquire)) {
        failed_open_count.fetch_add(1, std::memory_order_relaxed);
        return kMapBufferObjectFailed;
    }
    static const auto real = findRealOpenMemHandle();
    if (!real) std::abort();
    return real(dev_ptr, handle, flags);
}

extern "C" void mooncakePgTestFailIpcOpens(int enabled) {
    fail_opens.store(enabled != 0, std::memory_order_release);
}

extern "C" uint64_t mooncakePgTestGetFailedIpcOpenCount() {
    return failed_open_count.load(std::memory_order_acquire);
}
