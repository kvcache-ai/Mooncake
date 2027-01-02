// Copyright 2026 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#ifndef MOONCAKE_CUDA_DRIVER_H_
#define MOONCAKE_CUDA_DRIVER_H_

#include <cuda.h>
#include <dlfcn.h>

#include <cstdio>
#include <cstdlib>
#include <string>

namespace mooncake {
namespace cuda_driver_detail {

struct DriverLibrary {
    void* handle;
    char error[512];
};

// Cached functions and diagnostics can be used during static destruction.
// Keep the handle open and save dlerror() before the next loader call.
inline const DriverLibrary& driverLibrary() noexcept {
    static const DriverLibrary library = []() noexcept {
        DriverLibrary driver{};
        driver.handle = dlopen("libcuda.so.1", RTLD_NOW | RTLD_LOCAL);
#ifdef USE_HYGON
        // Standard /opt/dtk/env.sh exports /opt/dtk/lib and /opt/hyhal/lib,
        // leaving the CUDA-compatible driver library under
        // <DTK_ROOT>/cuda/cuda/lib64 outside LD_LIBRARY_PATH unless
        // /opt/dtk/cuda/env.sh was also sourced.
        auto try_open = [&](const std::string& path) {
            if (!driver.handle && !path.empty()) {
                driver.handle = dlopen(path.c_str(), RTLD_NOW | RTLD_LOCAL);
            }
        };
#ifdef MOONCAKE_DTK_LIB_DIR
        try_open(std::string(MOONCAKE_DTK_LIB_DIR) + "/libcuda.so.1");
#endif
        if (!driver.handle) {
            const char* dtk_root = std::getenv("DTK_HOME");
            if (!dtk_root || !*dtk_root) dtk_root = std::getenv("DTKROOT");
            if (!dtk_root || !*dtk_root) dtk_root = "/opt/dtk";
            try_open(std::string(dtk_root) + "/cuda/cuda/lib64/libcuda.so.1");
            try_open(std::string(dtk_root) + "/cuda/cuda/lib/libcuda.so.1");
        }
#endif
        if (!driver.handle) {
            const char* error = dlerror();
            std::snprintf(driver.error, sizeof(driver.error), "%s",
                          error ? error : "could not load libcuda.so.1");
        }
        return driver;
    }();
    return library;
}

}  // namespace cuda_driver_detail

// Loading the driver does not initialize it or require a visible device.
inline bool isCudaDriverAvailable() noexcept {
    return cuda_driver_detail::driverLibrary().handle != nullptr;
}

// Returns a stable diagnostic on load failure, or nullptr on success.
inline const char* cudaDriverLoadError() noexcept {
    const auto& driver = cuda_driver_detail::driverLibrary();
    return driver.handle ? nullptr : driver.error;
}

namespace cuda_driver_detail {

template <typename Function, CUresult Error>
struct UnavailableFunction;

template <CUresult Error, typename... Args>
struct UnavailableFunction<CUresult (*)(Args...), Error> {
    static CUresult call(Args...) { return Error; }
};

// cuGetErrorName and cuGetErrorString have this signature. Existing callers
// often print their output without checking the return code, including while
// reporting a driver-load failure. Always give them a usable diagnostic.
template <CUresult Error>
struct UnavailableFunction<CUresult (*)(CUresult, const char**), Error> {
    static CUresult call(CUresult, const char** message) {
        if (message) {
            *message = Error == CUDA_ERROR_SHARED_OBJECT_INIT_FAILED
                           ? cudaDriverLoadError()
                           : "CUDA driver symbol could not be loaded";
        }
        return Error;
    }
};

template <typename Function>
inline Function resolve(const char* symbol) noexcept {
    void* library = driverLibrary().handle;
    if (!library) {
        return &UnavailableFunction<Function,
                                    CUDA_ERROR_SHARED_OBJECT_INIT_FAILED>::call;
    }
    dlerror();
    void* address = dlsym(library, symbol);
    const char* error = dlerror();
    if (!address || error) {
        std::fprintf(stderr,
                     "Mooncake: cannot load CUDA driver symbol %s: %s\n",
                     symbol, error ? error : "null symbol address");
        return &UnavailableFunction<
            Function, CUDA_ERROR_SHARED_OBJECT_SYMBOL_NOT_FOUND>::call;
    }
    return reinterpret_cast<Function>(address);
}

}  // namespace cuda_driver_detail
}  // namespace mooncake

#define MOONCAKE_CUDA_STRINGIFY_IMPL(symbol) #symbol
#define MOONCAKE_CUDA_STRINGIFY(symbol) MOONCAKE_CUDA_STRINGIFY_IMPL(symbol)

// Expand CUDA's ABI aliases before stringifying (for example,
// cuMemGetAddressRange -> cuMemGetAddressRange_v2). Never fall back to an older
// symbol: it may have a different signature. Each call site caches its exact
// function-pointer type, with thread-safe initialization since C++11.
// Usage: MOONCAKE_CUDA_SYMBOL(cuInit)(0), or assign the result to an API table.
#define MOONCAKE_CUDA_SYMBOL(symbol)                                      \
    ([]() noexcept -> decltype(&::symbol) {                               \
        static const auto function =                                      \
            ::mooncake::cuda_driver_detail::resolve<decltype(&::symbol)>( \
                MOONCAKE_CUDA_STRINGIFY(symbol));                         \
        return function;                                                  \
    }())

#endif  // MOONCAKE_CUDA_DRIVER_H_
