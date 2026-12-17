// Copyright 2024 KVCache.AI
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

#ifndef CUDA_H
#define CUDA_H

#include "tent/runtime/platform.h"
#include "tent/common/config.h"
#include "tent/common/concurrent/rw_spinlock.h"

#include <cuda.h>
#include <cuda_runtime.h>
#include "tent/common/cuda_fabric_compat.h"

#include <atomic>
#include <memory>
#include <cstdint>
#include <vector>

namespace mooncake {
namespace tent {

class CUDAStreamPool;
struct CudaPointerInfo;

// RAII Wrapper for cudaStream_t.
// When this handle destructs, the stream is automatically returned to the pool.
class CUDAStreamHandle {
   public:
    CUDAStreamHandle() = default;

    CUDAStreamHandle(cudaStream_t stream, int deviceId, CUDAStreamPool* pool)
        : stream_(stream), deviceId_(deviceId), pool_(pool) {}

    // exclusive ownership
    CUDAStreamHandle(const CUDAStreamHandle&) = delete;
    CUDAStreamHandle& operator=(const CUDAStreamHandle&) = delete;

    CUDAStreamHandle(CUDAStreamHandle&& other) noexcept
        : stream_(other.stream_),
          deviceId_(other.deviceId_),
          pool_(other.pool_) {
        other.stream_ = nullptr;
        other.pool_ = nullptr;
    }

    CUDAStreamHandle& operator=(CUDAStreamHandle&& other) noexcept;
    ~CUDAStreamHandle();

    // Get the underlying CUDA stream
    [[nodiscard]] cudaStream_t get() const { return stream_; }

   private:
    void releaseToPool();

    cudaStream_t stream_ = nullptr;
    int deviceId_ = -1;
    CUDAStreamPool* pool_ = nullptr;
};

// CUDA Stream Pool managing all devices.
class CUDAStreamPool {
    friend class CUDAStreamHandle;

   public:
    CUDAStreamPool() = default;
    ~CUDAStreamPool() = default;

    // Non-copyable
    CUDAStreamPool(const CUDAStreamPool&) = delete;
    CUDAStreamPool& operator=(const CUDAStreamPool&) = delete;

    // Acquires a stream for the specified device.
    static constexpr int kCurrentDevice = -1;
    Status acquire(CUDAStreamHandle& outHandle, int deviceId = kCurrentDevice);

   private:
    class DevicePool {
       public:
        explicit DevicePool(int deviceId);
        ~DevicePool();

        Status acquire(cudaStream_t& outStream);
        void release(cudaStream_t stream);

       private:
        int deviceId_;
        RWSpinlock dev_lock_;
        std::vector<cudaStream_t> availableStreams_;
    };

    // called by CUDAStreamHandle::releaseToPool
    void release(int deviceId, cudaStream_t stream);
    DevicePool* getDevicePool(int deviceId);

    RWSpinlock pools_lock_;
    std::vector<std::unique_ptr<DevicePool>> devicePools_;
};

// VMM allocation and mapping resources. CUDA IPC remains transport-owned.
class CudaSharedMemory {
   public:
    static Status create(const CUmemAllocationProp& properties, size_t size,
                         std::unique_ptr<CudaSharedMemory>* out);
    static Status importHandle(const std::string& handle,
                               CUmemAllocationHandleType type, size_t size,
                               std::unique_ptr<CudaSharedMemory>* out);
    ~CudaSharedMemory();
    CudaSharedMemory(const CudaSharedMemory&) = delete;
    CudaSharedMemory& operator=(const CudaSharedMemory&) = delete;

    Status exportHandle(CUmemAllocationHandleType type, std::string* out);
    Status map(const std::vector<CUmemAccessDesc>& access,
               uint64_t requested_address = 0);
    Status setAccess(const std::vector<CUmemAccessDesc>& access);
    Status release();
    uint64_t address() const { return (uint64_t)address_; }
    size_t size() const { return size_; }
    size_t mappedSize() const { return mapped_size_; }
    bool mapped() const { return mapped_; }

    static CUmemAccessDesc deviceAccess(int device);
    static Status allDeviceAccess(std::vector<CUmemAccessDesc>* access);

   private:
    CudaSharedMemory() = default;
    Status setSize(size_t size, const CUmemAllocationProp& properties);
    Status unmap();
    CUmemGenericAllocationHandle handle_ = 0;
    CUdeviceptr address_ = 0;
    size_t size_ = 0;
    size_t mapped_size_ = 0;
    size_t granularity_ = 0;
    int export_fd_ = -1;
    bool reserved_ = false;
    std::atomic<bool> mapped_{false};
};

class CudaPlatform : public Platform {
   public:
    CudaPlatform(std::shared_ptr<Config> config) : conf(std::move(config)) {}

    virtual ~CudaPlatform() {}

    virtual Status probe(std::vector<Topology::NicEntry>& nic_list,
                         std::vector<Topology::MemEntry>& mem_list);

    virtual Status allocate(void** pptr, size_t size, MemoryOptions& options);

    virtual Status free(void* ptr, size_t size);

    virtual Status copy(void* dst, void* src, size_t length);

    virtual MemoryType getMemoryType(void* addr);

    virtual const std::vector<RangeLocation> getLocation(
        void* start, size_t len, bool skip_prefault = false);

    virtual const std::string type() const { return "cuda"; }

    Status validateMemoryRegistration(void* addr, CudaPointerInfo& info);
    // Use the pointer information validated before transport warm-up.
    std::vector<RangeLocation> getLocation(void* start, size_t len,
                                           bool skip_prefault,
                                           const CudaPointerInfo& info);
    Status synchronizeDevices(const Topology* topology) override;

    Status exportDmabuf(void* addr, size_t length, DmabufExport& out) override;

    // cudaHostAlloc(cudaHostAllocPortable): pinned for every CUDA context.
    Status allocatePinnedHost(void** pptr, size_t size) override;

    Status freePinnedHost(void* ptr, size_t size) override;

    Status getStreamFromPool(CUDAStreamHandle& outHandle,
                             int deviceId = CUDAStreamPool::kCurrentDevice);

   private:
    // Returns the owning device for device or managed memory and
    // kCurrentDevice for host memory.
    Status getPointerDeviceId(void* addr, int& device);

    std::shared_ptr<Config> conf;
    CUDAStreamPool stream_pool;
};

// Validate that `stream` is a non-default, non-capturing CUDA stream with a
// valid CUDA context (pure read-only preflight; does not enqueue GPU work).
Status validateCudaStreamForWait(cudaStream_t stream);

// Enqueue device-side waits on a non-default, non-capturing CUDA stream in
// that stream's CUDA context, restoring the caller's CUDA context on return.
Status enqueueStreamWaitOnEvents(cudaStream_t stream, const cudaEvent_t* events,
                                 size_t count);

}  // namespace tent
}  // namespace mooncake

#endif  // CUDA_H
