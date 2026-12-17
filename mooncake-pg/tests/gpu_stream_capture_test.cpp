#include <cuda_runtime.h>
#include <gtest/gtest.h>

#include <thread>

#include "gpu_runtime.h"

TEST(GpuStreamCaptureTest, IndependentUpdateDuringGlobalCapture) {
    int count = 0;
    if (cudaGetDeviceCount(&count) != cudaSuccess || count == 0) {
        GTEST_SKIP() << "CUDA device unavailable";
    }
    ASSERT_EQ(cudaSetDevice(0), cudaSuccess);
    auto capture_result = mooncake::GpuStream::createNonBlocking(0);
    auto update_result = mooncake::GpuStream::createNonBlocking(0);
    ASSERT_TRUE(capture_result.has_value());
    ASSERT_TRUE(update_result.has_value());
    auto capture = std::move(capture_result).value();
    auto update = std::move(update_result).value();
    int *host = nullptr, *device = nullptr;
    ASSERT_EQ(cudaMallocHost(&host, sizeof(int)), cudaSuccess);
    ASSERT_EQ(cudaMalloc(&device, sizeof(int)), cudaSuccess);
    *host = 17;
    ASSERT_EQ(
        cudaStreamBeginCapture(capture.get(), cudaStreamCaptureModeGlobal),
        cudaSuccess);
    bool synchronized = false;
    cudaError_t copy_error = cudaSuccess;
    cudaStreamCaptureMode restored = cudaStreamCaptureModeRelaxed;
    std::thread worker([&] {
        cudaSetDevice(0);
        copy_error = cudaMemcpyAsync(device, host, sizeof(int),
                                     cudaMemcpyHostToDevice, update.get());
        synchronized = update.synchronizeIndependent().has_value();
        cudaThreadExchangeStreamCaptureMode(&restored);
        auto saved = restored;
        cudaThreadExchangeStreamCaptureMode(&saved);
    });
    worker.join();
    // Refusing to synchronize the captured stream must not invalidate it.
    EXPECT_FALSE(capture.synchronizeIndependent().has_value());
    cudaGraph_t graph = nullptr;
    EXPECT_EQ(cudaStreamEndCapture(capture.get(), &graph), cudaSuccess);
    EXPECT_EQ(copy_error, cudaSuccess);
    EXPECT_TRUE(synchronized);
    EXPECT_EQ(restored, cudaStreamCaptureModeGlobal);
    int result = 0;
    EXPECT_EQ(cudaMemcpy(&result, device, sizeof(int), cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_EQ(result, 17);
    if (graph) cudaGraphDestroy(graph);
    cudaFree(device);
    cudaFreeHost(host);
}
