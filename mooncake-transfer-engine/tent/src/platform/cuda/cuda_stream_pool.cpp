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

#include "tent/platform/cuda.h"
#include "cuda_driver.h"

namespace mooncake {
namespace tent {

CUDAStreamHandle& CUDAStreamHandle::operator=(
    CUDAStreamHandle&& other) noexcept {
    if (this != &other) {
        // Release current resource if any
        releaseToPool();
        stream_ = other.stream_;
        deviceId_ = other.deviceId_;
        pool_ = other.pool_;

        other.stream_ = nullptr;
        other.pool_ = nullptr;
    }
    return *this;
}

CUDAStreamHandle::~CUDAStreamHandle() { releaseToPool(); }

void CUDAStreamHandle::releaseToPool() {
    if (stream_ != nullptr && pool_ != nullptr) {
        pool_->release(deviceId_, stream_);
        stream_ = nullptr;
        pool_ = nullptr;
    }
}

CUDAStreamPool::DevicePool::DevicePool(int deviceId) : deviceId_(deviceId) {}

CUDAStreamPool::DevicePool::~DevicePool() {
    int currentDevice;
    if (cudaGetDevice(&currentDevice) == cudaSuccess) {
        cudaSetDevice(deviceId_);
        for (cudaStream_t stream : availableStreams_) {
            cudaStreamDestroy(stream);
        }
        cudaSetDevice(currentDevice);
    }
}

Status CUDAStreamPool::DevicePool::acquire(cudaStream_t& outStream) {
    {
        RWSpinlock::WriteGuard guard(dev_lock_);
        if (!availableStreams_.empty()) {
            outStream = availableStreams_.back();
            availableStreams_.pop_back();
            return Status::OK();
        }
    }

    // Lazy creation: avoid holding the lock so we don't block other threads
    // checking out streams.
    int currentDevice;
    CHECK_CUDA(cudaGetDevice(&currentDevice));

    if (currentDevice != deviceId_) {
        CHECK_CUDA(cudaSetDevice(deviceId_));
    }

    cudaStream_t stream = nullptr;
    const auto createError =
        cudaStreamCreateWithFlags(&stream, cudaStreamNonBlocking);

    cudaError_t restoreError = cudaSuccess;
    if (currentDevice != deviceId_) {
        restoreError = cudaSetDevice(currentDevice);
    }

    if (createError != cudaSuccess) {
        if (restoreError != cudaSuccess) {
            LOG(ERROR) << "CUDA error: cudaSetDevice(currentDevice): "
                       << cudaGetErrorString(restoreError) << LOC_MARK;
        }
        auto message = std::string("cudaStreamCreateWithFlags: ") +
                       cudaGetErrorString(createError) + LOC_MARK;
        LOG(ERROR) << "CUDA error: " << message;
        return Status::InternalError(std::move(message));
    }

    if (restoreError != cudaSuccess) {
        if (stream != nullptr) {
            const auto destroyError = cudaStreamDestroy(stream);
            if (destroyError != cudaSuccess) {
                LOG(ERROR) << "CUDA error: cudaStreamDestroy(stream): "
                           << cudaGetErrorString(destroyError) << LOC_MARK;
            }
        }
        auto message = std::string("cudaSetDevice(currentDevice): ") +
                       cudaGetErrorString(restoreError) + LOC_MARK;
        LOG(ERROR) << "CUDA error: " << message;
        return Status::InternalError(std::move(message));
    }

    outStream = stream;
    return Status::OK();
}

void CUDAStreamPool::DevicePool::release(cudaStream_t stream) {
    RWSpinlock::WriteGuard guard(dev_lock_);
    availableStreams_.push_back(stream);
}

Status CUDAStreamPool::acquire(CUDAStreamHandle& outHandle, int deviceId) {
    if (deviceId == kCurrentDevice) {
        if (cudaGetDevice(&deviceId) != cudaSuccess) {
            return Status::InternalError("Failed to get current device ID");
        }
    } else if (deviceId < 0) {
        return Status::InternalError("Invalid device ID");
    }

    DevicePool* devicePool = getDevicePool(deviceId);

    if (!devicePool) {
        return Status::InternalError("Failed to get device pool");
    }

    cudaStream_t rawStream;
    CHECK_STATUS(devicePool->acquire(rawStream));

    outHandle = CUDAStreamHandle(rawStream, deviceId, this);
    return Status::OK();
}

void CUDAStreamPool::release(int deviceId, cudaStream_t stream) {
    DevicePool* devicePool = getDevicePool(deviceId);
    if (devicePool) devicePool->release(stream);
}

CUDAStreamPool::DevicePool* CUDAStreamPool::getDevicePool(int deviceId) {
    // check if the device pool already exists
    {
        RWSpinlock::ReadGuard readGuard(pools_lock_);
        if (static_cast<size_t>(deviceId) < devicePools_.size() &&
            devicePools_[deviceId]) {
            return devicePools_[deviceId].get();
        }
    }

    // write lock to resize vector and create DevicePool
    RWSpinlock::WriteGuard writeGuard(pools_lock_);

    // Double-check devicePools_[deviceId] after acquiring the lock,
    // since another thread may have created it in the meantime.
    if (static_cast<size_t>(deviceId) < devicePools_.size() &&
        devicePools_[deviceId]) {
        return devicePools_[deviceId].get();
    }

    // consistency check on deviceId
    int actualDeviceCount = 0;
    if (cudaGetDeviceCount(&actualDeviceCount) != cudaSuccess ||
        deviceId >= actualDeviceCount) {
        LOG(ERROR) << "Invalid cuda device id " << deviceId;
        return nullptr;
    }

    if (static_cast<size_t>(deviceId) >= devicePools_.size()) {
        devicePools_.resize(deviceId + 1);
    }

    devicePools_[deviceId] = std::make_unique<DevicePool>(deviceId);
    return devicePools_[deviceId].get();
}

Status CudaPlatform::getStreamFromPool(CUDAStreamHandle& outHandle,
                                       int deviceId) {
    return stream_pool.acquire(outHandle, deviceId);
}

namespace {

Status validateCudaStreamContext(cudaStream_t stream, CUcontext* out_ctx) {
    if (!stream || stream == cudaStreamLegacy ||
        stream == cudaStreamPerThread) {
        return Status::InvalidArgument(
            "waitBatchOnStream requires a non-default CUDA stream" LOC_MARK);
    }
    // Query capture state before cuStreamGetCtx: driver stream-attribute
    // queries can fail and invalidate an active capture.
    cudaStreamCaptureStatus capture_status = cudaStreamCaptureStatusNone;
    const cudaError_t cap_err = cudaStreamIsCapturing(stream, &capture_status);
    if (cap_err != cudaSuccess) {
        return Status::InvalidArgument(
            std::string("Invalid CUDA stream for waitBatchOnStream: ") +
            cudaGetErrorString(cap_err) + LOC_MARK);
    }
    if (capture_status != cudaStreamCaptureStatusNone) {
        return Status::NotImplemented(
            "waitBatchOnStream is not supported during CUDA stream "
            "capture" LOC_MARK);
    }

    CUcontext stream_ctx = nullptr;
    const CUresult ctx_err =
        MOONCAKE_CUDA_SYMBOL(cuStreamGetCtx)(stream, &stream_ctx);
    if (ctx_err != CUDA_SUCCESS || !stream_ctx) {
        return Status::InvalidArgument(
            "Invalid CUDA stream for waitBatchOnStream" LOC_MARK);
    }
    if (out_ctx) *out_ctx = stream_ctx;
    return Status::OK();
}

}  // namespace

Status validateCudaStreamForWait(cudaStream_t stream) {
    return validateCudaStreamContext(stream, nullptr);
}

Status enqueueStreamWaitOnEvents(cudaStream_t stream, const cudaEvent_t* events,
                                 size_t count) {
    if (count > 0 && !events) {
        return Status::InvalidArgument("Null CUDA event array" LOC_MARK);
    }
    for (size_t i = 0; i < count; ++i) {
        if (!events[i]) {
            return Status::InternalError(
                "Null CUDA completion event in sub-batch" LOC_MARK);
        }
    }

    CUcontext stream_ctx = nullptr;
    CHECK_STATUS(validateCudaStreamContext(stream, &stream_ctx));
    if (count == 0) {
        return Status::OK();
    }

    CUcontext saved_ctx = nullptr;
    const CUresult saved_err =
        MOONCAKE_CUDA_SYMBOL(cuCtxGetCurrent)(&saved_ctx);
    if (saved_err != CUDA_SUCCESS) {
        return Status::InternalError(
            "Failed to query caller CUDA context" LOC_MARK);
    }

    struct ScopedCudaContext {
        CUcontext saved{nullptr};
        bool switched{false};
        ~ScopedCudaContext() {
            if (switched) {
                const CUresult restore =
                    MOONCAKE_CUDA_SYMBOL(cuCtxSetCurrent)(saved);
                if (restore != CUDA_SUCCESS) {
                    LOG(WARNING) << "Failed to restore caller CUDA context: "
                                 << static_cast<int>(restore);
                }
            }
        }
    } ctx_guard{saved_ctx, false};

    if (saved_ctx != stream_ctx) {
        const CUresult set_err =
            MOONCAKE_CUDA_SYMBOL(cuCtxSetCurrent)(stream_ctx);
        if (set_err != CUDA_SUCCESS) {
            return Status::InvalidArgument(
                "Failed to activate CUDA stream context" LOC_MARK);
        }
        ctx_guard.switched = true;
    }

    for (size_t i = 0; i < count; ++i) {
        const cudaError_t err = cudaStreamWaitEvent(stream, events[i], 0);
        if (err != cudaSuccess) {
            return Status::InternalError(
                std::string("cudaStreamWaitEvent failed: ") +
                cudaGetErrorString(err) + LOC_MARK);
        }
    }
    return Status::OK();
}

}  // namespace tent
}  // namespace mooncake
