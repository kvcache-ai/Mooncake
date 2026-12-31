// transfer_task_test.cpp
#include "transfer_task.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <memory>
#include <numeric>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "client_service.h"
#include "gather_read.h"
#include "types.h"
#include "pinned_buffer_pool.h"
#if defined(USE_CUDA) || defined(MOONCAKE_TEST_CUDA_H2D)
#include <cuda_runtime_api.h>
#endif

namespace mooncake {

// Test fixture for TransferTask tests
// TODO: Currently, this test does not cover TransferSubmitter and
// TransferEngine integration. Will add more tests in the future.
class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const char* value) : name_(name) {
        if (const char* old_value = std::getenv(name)) {
            had_old_value_ = true;
            old_value_ = old_value;
        }
        if (value) {
            setenv(name_.c_str(), value, 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

    ~ScopedEnvVar() {
        if (had_old_value_) {
            setenv(name_.c_str(), old_value_.c_str(), 1);
        } else {
            unsetenv(name_.c_str());
        }
    }

   private:
    std::string name_;
    bool had_old_value_ = false;
    std::string old_value_;
};

class ScopedGatherConfigReset {
   public:
    ScopedGatherConfigReset() { store::ResetGatherReadConfigForTest(); }
    ~ScopedGatherConfigReset() { store::ResetGatherReadConfigForTest(); }
};

class OffloadRangeGuardTestClient : public Client {
   public:
    OffloadRangeGuardTestClient()
        : Client("127.0.0.1:0", "P2PHANDSHAKE", "tcp") {}
};

class TransferTaskTest : public ::testing::Test {
   protected:
    void SetUp() override {
        // Initialize glog for logging
        google::InitGoogleLogging("TransferTaskTest");
        FLAGS_logtostderr = 1;  // Output logs to stderr
        unsetenv("MC_STORE_MEMCPY");
    }

    void TearDown() override {
        unsetenv("MC_STORE_MEMCPY");
        // Cleanup glog
        google::ShutdownGoogleLogging();
    }
};

TEST(TransferIntentTest, UsesStableNamedValues) {
    EXPECT_EQ(static_cast<int>(TransferIntent::kUnspecified),
              transfer_intent_values::kUnspecified);
    EXPECT_EQ(static_cast<int>(TransferIntent::kForegroundGet),
              transfer_intent_values::kForegroundGet);
    EXPECT_EQ(static_cast<int>(TransferIntent::kBackgroundPrefetch),
              transfer_intent_values::kBackgroundPrefetch);
    EXPECT_EQ(static_cast<int>(TransferIntent::kMigration),
              transfer_intent_values::kMigration);
}

TEST(TransferIntentTest, ParsesLegacyIntegerValues) {
    EXPECT_EQ(TransferIntentFromInt(0), TransferIntent::kUnspecified);
    EXPECT_EQ(TransferIntentFromInt(1), TransferIntent::kForegroundGet);
    EXPECT_EQ(TransferIntentFromInt(2), TransferIntent::kBackgroundPrefetch);
    EXPECT_EQ(TransferIntentFromInt(3), TransferIntent::kMigration);
    EXPECT_FALSE(TransferIntentFromInt(-1).has_value());
    EXPECT_FALSE(TransferIntentFromInt(4).has_value());
}

TEST(TransferScatterApiTest, SubmitterOwnsScatterOperation) {
    using ScatterRanges = std::vector<TransferEngine::ScatterTransferRange>;
    static_assert(std::is_same_v<
                  decltype(std::declval<TransferSubmitter&>().submitScatter(
                      std::declval<const ScatterRanges&>())),
                  TransferEngine::ScatterTransferOperation>);
    static_assert(
        std::is_same_v<
            decltype(std::declval<TransferSubmitter&>().submitNativeScatter(
                std::declval<const ScatterRanges&>(),
                TransferIntent::kForegroundGet)),
            StoreScatterTransferOperation>);
}

// Test MemcpyOperationState functionality
TEST_F(TransferTaskTest, MemcpyOperationState) {
    auto state = std::make_shared<MemcpyOperationState>();

    // Initially not completed
    EXPECT_FALSE(state->is_completed());
    EXPECT_EQ(state->get_strategy(), TransferStrategy::LOCAL_MEMCPY);

    // Set completed with success
    state->set_completed(ErrorCode::OK);
    EXPECT_TRUE(state->is_completed());
    EXPECT_EQ(state->get_result(), ErrorCode::OK);
}

// Test MemcpyWorkerPool basic functionality
TEST_F(TransferTaskTest, MemcpyWorkerPoolBasic) {
    MemcpyWorkerPool pool;

    const size_t data_size = 512;
    std::vector<char> src_data(data_size, 'X');
    std::vector<char> dest_data(data_size, 'Y');

    auto state = std::make_shared<MemcpyOperationState>();

    // Create memcpy operations
    std::vector<MemcpyOperation> operations;
    operations.emplace_back(dest_data.data(), src_data.data(), data_size);

    // Create and submit task
    MemcpyTask task(std::move(operations), state);
    pool.submitTask(std::move(task));

    // Wait for completion
    state->wait_for_completion();

    // Verify completion and result
    EXPECT_TRUE(state->is_completed());
    EXPECT_EQ(state->get_result(), ErrorCode::OK);

    // Verify data was copied correctly
    for (size_t i = 0; i < data_size; ++i) {
        EXPECT_EQ(dest_data[i], 'X');
    }
}

// Test multiple memcpy operations in one task
TEST_F(TransferTaskTest, MemcpyWorkerPoolMultipleOperations) {
    MemcpyWorkerPool pool;

    const size_t num_ops = 3;
    const size_t data_size = 256;

    std::vector<std::vector<char>> src_buffers(num_ops);
    std::vector<std::vector<char>> dest_buffers(num_ops);

    // Initialize source buffers with different patterns
    for (size_t i = 0; i < num_ops; ++i) {
        src_buffers[i].resize(data_size, 'A' + i);
        dest_buffers[i].resize(data_size, 'Z');
    }

    auto state = std::make_shared<MemcpyOperationState>();

    // Create multiple memcpy operations
    std::vector<MemcpyOperation> operations;
    for (size_t i = 0; i < num_ops; ++i) {
        operations.emplace_back(dest_buffers[i].data(), src_buffers[i].data(),
                                data_size);
    }

    // Create and submit task
    MemcpyTask task(std::move(operations), state);
    pool.submitTask(std::move(task));

    // Wait for completion
    state->wait_for_completion();

    // Verify completion and result
    EXPECT_TRUE(state->is_completed());
    EXPECT_EQ(state->get_result(), ErrorCode::OK);

    // Verify all data was copied correctly
    for (size_t i = 0; i < num_ops; ++i) {
        for (size_t j = 0; j < data_size; ++j) {
            EXPECT_EQ(dest_buffers[i][j], 'A' + i);
        }
    }
}

TEST_F(TransferTaskTest, TransferScatterHandlesFragmentedCpuBuffers) {
    constexpr size_t kBufferSize = 512;
    constexpr size_t kFragmentCount = 128;
    std::vector<char> source(kBufferSize), destination(kBufferSize, 0);
    std::iota(source.begin(), source.end(), 0);
    std::vector<size_t> completions(kFragmentCount, 0);
    std::vector<size_t> destination_offsets, source_offsets,
        lengths(kFragmentCount, 1);
    for (size_t i = 0; i < kFragmentCount; ++i) {
        destination_offsets.push_back(i * 2);
        source_offsets.push_back(i * 3);
    }

    TransferEngine engine(false);
    ASSERT_EQ(engine.init("P2PHANDSHAKE", "localhost:17931"), 0);
    if (!engine.isUsingTent()) {
        ASSERT_NE(engine.installTransport("tcp", nullptr), nullptr);
    }
    ASSERT_EQ(engine.registerLocalMemory(source.data(), source.size(), "cpu:0"),
              0);
    ASSERT_EQ(engine.registerLocalMemory(destination.data(), destination.size(),
                                         "cpu:0"),
              0);

    ASSERT_TRUE(engine
                    .transferScatter({{
                        .opcode = TransferRequest::READ,
                        .remote_segment = engine.getLocalIpAndPort(),
                        .remote_base_offset =
                            reinterpret_cast<uintptr_t>(source.data()),
                        .remote_size = source.size(),
                        .local_buffer = destination.data(),
                        .local_capacity = destination.size(),
                        .local_offsets = destination_offsets,
                        .remote_offsets = source_offsets,
                        .lengths = lengths,
                        .on_fragment_complete =
                            [&](size_t i, const Status& status) {
                                EXPECT_TRUE(status.ok());
                                ++completions[i];
                            },
                    }})
                    .ok());
    for (size_t i = 0; i < kFragmentCount; ++i) {
        EXPECT_EQ(destination[destination_offsets[i]],
                  source[source_offsets[i]]);
        EXPECT_EQ(completions[i], 1u);
    }
}

#ifdef USE_TENT
TEST_F(TransferTaskTest, NativeScatterPreservesSharedRemoteSegment) {
    ScopedEnvVar use_tent("MC_USE_TENT", "1");
    ScopedEnvVar force_tcp("MC_FORCE_TCP", "1");
    ScopedEnvVar ipv6("MC_USE_IPV6", nullptr);
    ScopedEnvVar tcp_bind("MC_TCP_BIND_ADDRESS", "127.0.0.1");
    TransferEngine client(false), server(false);
    ASSERT_EQ(client.init("P2PHANDSHAKE", "127.0.0.1:0", "", 0, "tcp"), 0);
    ASSERT_EQ(server.init("P2PHANDSHAKE", "127.0.0.1:0", "", 0, "tcp"), 0);
    ASSERT_TRUE(client.isUsingTent());
    constexpr size_t kSize = 128;
    std::vector<char> source(kSize, 'T'), destination(kSize, 0);
    ASSERT_EQ(server.registerLocalMemory(source.data(), kSize, "cpu:0"), 0);
    ASSERT_EQ(client.registerLocalMemory(destination.data(), kSize, "cpu:0"),
              0);

    const auto peer = server.getLocalIpAndPort();
    const auto shared_handle = client.openSegment(peer);
    ASSERT_NE(shared_handle, static_cast<uint64_t>(ERR_INVALID_ARGUMENT));
    std::vector<SegmentBufferInfo> buffers;
    ASSERT_EQ(client.getSegmentBuffers(shared_handle, buffers), 0);
    std::vector<size_t> offsets{0};
    std::vector<size_t> lengths{kSize};
    std::shared_ptr<StorageBackend> backend;
    {
        TransferSubmitter submitter(client, backend,
                                    client.getLocalIpAndPort());
        for (bool invalid_range : {false, true}) {
            lengths[0] = invalid_range ? kSize + 1 : kSize;
            {
                auto operation = submitter.submitNativeScatter(
                    {{.opcode = TransferRequest::READ,
                      .remote_segment = peer,
                      .remote_base_offset =
                          reinterpret_cast<uintptr_t>(source.data()),
                      .remote_size = kSize,
                      .local_buffer = destination.data(),
                      .local_capacity = kSize,
                      .local_offsets = offsets,
                      .remote_offsets = offsets,
                      .lengths = lengths}},
                    TransferIntent::kForegroundGet);
                EXPECT_EQ(operation.wait().ok(), !invalid_range);
                // Another caller may still use the same idempotently opened
                // handle after this operation finishes or is destroyed.
                EXPECT_EQ(client.getSegmentBuffers(shared_handle, buffers), 0);
            }
            EXPECT_EQ(client.getSegmentBuffers(shared_handle, buffers), 0);
            EXPECT_EQ(client.openSegment(peer), shared_handle);
        }
    }
    EXPECT_EQ(destination, source);
    EXPECT_EQ(client.closeSegment(shared_handle), 0);
    EXPECT_EQ(client.unregisterLocalMemory(destination.data()), 0);
    EXPECT_EQ(server.unregisterLocalMemory(source.data()), 0);
}

TEST_F(TransferTaskTest, TransferSubmitterScatterUsesTentDataPath) {
    TransferEngine engine(false);
    ASSERT_EQ(engine.init("P2PHANDSHAKE", "localhost:17934"), 0);
    if (!engine.isUsingTent()) GTEST_SKIP() << "TENT is unavailable";

    constexpr size_t kSize = 128;
    std::vector<char> source(kSize, 'T'), destination(kSize, 0);
    std::vector<size_t> offsets{0};
    std::vector<size_t> lengths{kSize};
    ASSERT_EQ(engine.registerLocalMemory(source.data(), kSize, "cpu:0"), 0);
    ASSERT_EQ(engine.registerLocalMemory(destination.data(), kSize, "cpu:0"),
              0);

    std::shared_ptr<StorageBackend> backend;
    TransferSubmitter submitter(engine, backend, engine.getLocalIpAndPort());
    auto operation = submitter.submitNativeScatter(
        {{.opcode = TransferRequest::READ,
          .remote_segment = engine.getLocalIpAndPort(),
          .remote_base_offset = reinterpret_cast<uintptr_t>(source.data()),
          .remote_size = kSize,
          .local_buffer = destination.data(),
          .local_capacity = kSize,
          .local_offsets = offsets,
          .remote_offsets = offsets,
          .lengths = lengths}},
        TransferIntent::kForegroundGet);
    ASSERT_TRUE(operation.wait().ok());
    EXPECT_EQ(destination, source);
    EXPECT_EQ(engine.freeEngine(), 0);
}

TEST_F(TransferTaskTest, TransferSubmitterScatterContainsCallbackFailure) {
    TransferEngine engine(false);
    ASSERT_EQ(engine.init("P2PHANDSHAKE", "localhost:17935"), 0);
    if (!engine.isUsingTent()) GTEST_SKIP() << "TENT is unavailable";

    std::vector<char> source(8, 'T'), destination(8, 0);
    std::vector<size_t> offsets{0};
    std::vector<size_t> lengths{8};
    ASSERT_EQ(engine.registerLocalMemory(source.data(), source.size(), "cpu:0"),
              0);
    ASSERT_EQ(engine.registerLocalMemory(destination.data(), destination.size(),
                                         "cpu:0"),
              0);

    std::shared_ptr<StorageBackend> backend;
    TransferSubmitter submitter(engine, backend, engine.getLocalIpAndPort());
    auto operation = submitter.submitNativeScatter(
        {{.opcode = TransferRequest::READ,
          .remote_segment = engine.getLocalIpAndPort(),
          .remote_base_offset = reinterpret_cast<uintptr_t>(source.data()),
          .remote_size = source.size(),
          .local_buffer = destination.data(),
          .local_capacity = destination.size(),
          .local_offsets = offsets,
          .remote_offsets = {},
          .lengths = lengths,
          .on_fragment_complete =
              [](size_t, const Status&) {
                  throw std::runtime_error("callback failure");
              }}},
        TransferIntent::kForegroundGet);
    EXPECT_FALSE(operation.wait().ok());
    EXPECT_EQ(engine.freeEngine(), 0);
}

TEST_F(TransferTaskTest, TransferSubmitterScatterRejectsInvalidRangeIntent) {
    TransferEngine engine(false);
    ASSERT_EQ(engine.init("P2PHANDSHAKE", "localhost:17936"), 0);
    if (!engine.isUsingTent()) GTEST_SKIP() << "TENT is unavailable";

    std::vector<char> source(8, 'T'), destination(8, 0);
    std::vector<size_t> offsets{0};
    std::vector<size_t> lengths{8};
    ASSERT_EQ(engine.registerLocalMemory(source.data(), source.size(), "cpu:0"),
              0);
    ASSERT_EQ(engine.registerLocalMemory(destination.data(), destination.size(),
                                         "cpu:0"),
              0);

    std::shared_ptr<StorageBackend> backend;
    TransferSubmitter submitter(engine, backend, engine.getLocalIpAndPort());
    auto operation = submitter.submitNativeScatter(
        {{.opcode = TransferRequest::READ,
          .remote_segment = engine.getLocalIpAndPort(),
          .remote_base_offset = reinterpret_cast<uintptr_t>(source.data()),
          .remote_size = source.size(),
          .local_buffer = destination.data(),
          .local_capacity = destination.size(),
          .local_offsets = offsets,
          .remote_offsets = offsets,
          .lengths = lengths,
          .intent_type = 4}},
        TransferIntent::kForegroundGet);

    const auto status = operation.wait();
    EXPECT_TRUE(status.IsInvalidArgument()) << status.ToString();
    EXPECT_EQ(destination, std::vector<char>(destination.size(), 0));
    EXPECT_EQ(engine.unregisterLocalMemory(source.data()), 0);
    EXPECT_EQ(engine.unregisterLocalMemory(destination.data()), 0);
    EXPECT_EQ(engine.freeEngine(), 0);
}
#endif

#ifdef USE_CUDA
// Device slices of one task go out as one CopyBatch: every slice must have
// landed when the task completes, for pageable and pinned host memory, and
// two writes to the same device range keep their task order.
TEST_F(TransferTaskTest, MemcpyWorkerPoolBatchesCudaCopies) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count == 0) {
        GTEST_SKIP() << "CUDA device is unavailable";
    }

    constexpr size_t kSlices = 64;
    constexpr size_t kSliceSize = 32 * 1024;
    constexpr size_t kTotal = kSlices * kSliceSize;
    MemcpyWorkerPool pool;
    char* gpu = nullptr;
    ASSERT_EQ(cudaMalloc(reinterpret_cast<void**>(&gpu), kTotal), cudaSuccess);
    auto run = [&pool](std::vector<MemcpyOperation> operations) {
        auto state = std::make_shared<MemcpyOperationState>();
        pool.submitTask(MemcpyTask(std::move(operations), state));
        state->wait_for_completion();
        return state->get_result();
    };

    for (bool pinned : {false, true}) {
        SCOPED_TRACE(pinned ? "pinned host memory" : "pageable host memory");
        std::vector<char> pageable(pinned ? 0 : 3 * kTotal);
        char* host = pageable.data();
        if (pinned) {
            ASSERT_EQ(
                cudaMallocHost(reinterpret_cast<void**>(&host), 3 * kTotal),
                cudaSuccess);
        }
        char* source = host;
        char* destination = host + kTotal;
        char* stale = host + 2 * kTotal;
        // Include the slice index so a misplaced 32 KiB slice is detectable.
        for (size_t i = 0; i < kTotal; ++i) {
            source[i] = static_cast<char>(i * 31 + 7 + i / kSliceSize);
        }
        std::memset(destination, 0, kTotal);
        std::memset(stale, 0x5a, kTotal);
        ASSERT_EQ(cudaMemset(gpu, 0, kTotal), cudaSuccess);

        // Host slice i goes to device slice kSlices - 1 - i, after a stale
        // write to the same slice, and comes back.
        std::vector<MemcpyOperation> to_device, to_host;
        for (size_t i = 0; i < kSlices; ++i) {
            char* device_slice = gpu + (kSlices - 1 - i) * kSliceSize;
            to_device.emplace_back(device_slice, stale + i * kSliceSize,
                                   kSliceSize);
            to_device.emplace_back(device_slice, source + i * kSliceSize,
                                   kSliceSize);
            to_host.emplace_back(destination + i * kSliceSize, device_slice,
                                 kSliceSize);
        }
        EXPECT_EQ(run(std::move(to_device)), ErrorCode::OK);
        EXPECT_EQ(run(std::move(to_host)), ErrorCode::OK);
        EXPECT_EQ(std::memcmp(source, destination, kTotal), 0);
        if (pinned) cudaFreeHost(host);
    }
    cudaFree(gpu);
}

TEST_F(TransferTaskTest, TransferScatterHandlesFragmentedGpuBuffers) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count == 0) {
        GTEST_SKIP() << "CUDA device is unavailable";
    }

    constexpr size_t kBufferSize = 512;
    constexpr size_t kFragmentCount = 128;
    std::vector<char> source(kBufferSize), cpu_destination(kBufferSize, 0);
    std::iota(source.begin(), source.end(), 0);
    void *gpu_source = nullptr, *gpu_destination = nullptr;
    ASSERT_EQ(cudaMalloc(&gpu_source, kBufferSize), cudaSuccess);
    ASSERT_EQ(cudaMalloc(&gpu_destination, kBufferSize), cudaSuccess);
    ASSERT_EQ(cudaMemcpy(gpu_source, source.data(), kBufferSize,
                         cudaMemcpyHostToDevice),
              cudaSuccess);

    TransferEngine engine(false);
    ASSERT_EQ(engine.init("P2PHANDSHAKE", "localhost:17932"), 0);
    if (!engine.isUsingTent()) {
        ASSERT_NE(engine.installTransport("tcp", nullptr), nullptr);
    }
    ASSERT_EQ(engine.registerLocalMemory(source.data(), source.size(), "cpu:0"),
              0);
    ASSERT_EQ(engine.registerLocalMemory(cpu_destination.data(),
                                         cpu_destination.size(), "cpu:0"),
              0);
    ASSERT_EQ(engine.registerLocalMemory(gpu_source, kBufferSize, "cuda:0"), 0);
    ASSERT_EQ(
        engine.registerLocalMemory(gpu_destination, kBufferSize, "cuda:0"), 0);

    std::vector<size_t> destination_offsets, source_offsets,
        lengths(kFragmentCount, 1);
    std::vector<char> expected(kBufferSize, 0), actual(kBufferSize);
    for (size_t i = 0; i < kFragmentCount; ++i) {
        destination_offsets.push_back(i * 2);
        source_offsets.push_back(i * 3);
        expected[i * 2] = source[i * 3];
    }
    auto make_transfer = [&](void* remote_source, void* local_destination) {
        return TransferEngine::ScatterTransferRange{
            .opcode = TransferRequest::READ,
            .remote_segment = engine.getLocalIpAndPort(),
            .remote_base_offset = reinterpret_cast<uintptr_t>(remote_source),
            .remote_size = kBufferSize,
            .local_buffer = local_destination,
            .local_capacity = kBufferSize,
            .local_offsets = destination_offsets,
            .remote_offsets = source_offsets,
            .lengths = lengths,
            .on_fragment_complete = {},
        };
    };

    auto invalid_transfer = make_transfer(source.data(), gpu_destination);
    invalid_transfer.remote_offsets = {};
    EXPECT_TRUE(engine.transferScatter({invalid_transfer}).IsInvalidArgument());

    ASSERT_EQ(cudaMemset(gpu_destination, 0, kBufferSize), cudaSuccess);
    ASSERT_TRUE(
        engine.transferScatter({make_transfer(source.data(), gpu_destination)})
            .ok());
    ASSERT_EQ(cudaMemcpy(actual.data(), gpu_destination, kBufferSize,
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_EQ(actual, expected);

    ASSERT_TRUE(engine
                    .transferScatter(
                        {make_transfer(gpu_source, cpu_destination.data())})
                    .ok());
    EXPECT_EQ(cpu_destination, expected);

    ASSERT_EQ(cudaMemset(gpu_destination, 0, kBufferSize), cudaSuccess);
    auto operation =
        engine.submitScatter({make_transfer(gpu_source, gpu_destination)});
    ASSERT_EQ(engine.freeEngine(), 0);
    ASSERT_TRUE(operation.wait().ok());
    ASSERT_EQ(cudaMemcpy(actual.data(), gpu_destination, kBufferSize,
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_EQ(actual, expected);

    EXPECT_EQ(cudaFree(gpu_source), cudaSuccess);
    EXPECT_EQ(cudaFree(gpu_destination), cudaSuccess);
}
#endif

// Same-host endpoints from different processes are not locally addressable.
TEST_F(TransferTaskTest, IsSameProcessEndpoint) {
    // Empty inputs -> not same-process (cannot prove locality).
    EXPECT_FALSE(TransferSubmitter::isSameProcessEndpoint("", ""));
    EXPECT_FALSE(
        TransferSubmitter::isSameProcessEndpoint("", "192.168.1.10:12345"));
    EXPECT_FALSE(
        TransferSubmitter::isSameProcessEndpoint("192.168.1.10:12345", ""));

    // Identical ip:port -> same process.
    EXPECT_TRUE(TransferSubmitter::isSameProcessEndpoint("192.168.1.10:12345",
                                                         "192.168.1.10:12345"));

    // Same host, different port -> different process, NOT local.
    // This is the regression case fixed by this change.
    EXPECT_FALSE(TransferSubmitter::isSameProcessEndpoint(
        "192.168.1.10:12345", "192.168.1.10:12346"));

    // Different hosts -> not local.
    EXPECT_FALSE(TransferSubmitter::isSameProcessEndpoint(
        "192.168.1.10:12345", "192.168.1.11:12345"));

    // Hostname endpoints (non-P2P metadata mode) compare as full strings.
    EXPECT_TRUE(TransferSubmitter::isSameProcessEndpoint("host-a", "host-a"));
    EXPECT_FALSE(TransferSubmitter::isSameProcessEndpoint("host-a", "host-b"));
}

TEST_F(TransferTaskTest, BatchGetOffloadObjectHonorsLocalMemcpySetting) {
    setenv("MC_STORE_MEMCPY", "1", 1);
    TransferEngine engine(false);
    ASSERT_EQ(engine.init("P2PHANDSHAKE", "localhost:17933"), 0);
    const std::string endpoint = engine.getLocalIpAndPort();

    std::vector<char> source(512, 'A');
    std::vector<char> destination(512, 0);
    const std::vector<std::string> keys{"key"};
    const std::vector<uint64_t> pointers{
        reinterpret_cast<uintptr_t>(source.data())};
    const std::unordered_map<std::string, std::vector<Slice>> slices{
        {"key", {{nullptr, 0}, {destination.data(), destination.size()}}}};

    for (const auto access : {OffloadBufferAccess::kLocalAddress,
                              OffloadBufferAccess::kTransferEngine}) {
        std::shared_ptr<StorageBackend> backend;
        TransferSubmitter submitter(engine, backend, endpoint);
        std::fill(destination.begin(), destination.end(), 0);
        auto future = submitter.submit_batch_get_offload_object(
            endpoint, keys, pointers, slices, access,
            TransferIntent::kBackgroundPrefetch);
        ASSERT_TRUE(future);
        EXPECT_EQ(future->strategy(), TransferStrategy::LOCAL_MEMCPY);
        EXPECT_EQ(future->get(), ErrorCode::OK);
        EXPECT_EQ(destination, source);
        EXPECT_FALSE(submitter.submit_batch_get_offload_object(
            endpoint, keys, {std::numeric_limits<uint64_t>::max() - 7},
            {{"key", {{destination.data(), 16}}}},
            OffloadBufferAccess::kLocalAddress,
            TransferIntent::kBackgroundPrefetch));
    }
    EXPECT_EQ(destination, source);

    setenv("MC_STORE_MEMCPY", "0", 1);
    std::shared_ptr<StorageBackend> backend;
    TransferSubmitter submitter(engine, backend, endpoint);
    EXPECT_FALSE(submitter.submit_batch_get_offload_object(
        endpoint, keys, pointers, slices, OffloadBufferAccess::kLocalAddress,
        TransferIntent::kBackgroundPrefetch));
    EXPECT_EQ(engine.freeEngine(), 0);
}

#ifdef MOONCAKE_TEST_CUDA_H2D
TEST_F(TransferTaskTest, BatchGetOffloadObjectCopiesPinnedHostToGpu) {
    int device_count = 0;
    if (cudaGetDeviceCount(&device_count) != cudaSuccess || device_count == 0) {
        GTEST_SKIP() << "CUDA device is unavailable";
    }

    setenv("MC_STORE_MEMCPY", "1", 1);
    constexpr size_t kSourceOffset = 128;
    constexpr size_t kSize = 4096;
    auto pinned_buffer =
        PinnedBufferPool::AllocatePinned(kSourceOffset + kSize);
    ASSERT_NE(pinned_buffer.pinned_host.addr, nullptr);
    void* pinned_source = pinned_buffer.data;
    void* gpu_destination = nullptr;
    ASSERT_EQ(cudaMalloc(&gpu_destination, kSize), cudaSuccess);
    std::memset(static_cast<char*>(pinned_source) + kSourceOffset, 0x5a, kSize);

    TransferEngine engine(false);
    ASSERT_EQ(engine.init("P2PHANDSHAKE", "localhost:17934"), 0);
    const std::string endpoint = engine.getLocalIpAndPort();
    {
        std::shared_ptr<StorageBackend> backend;
        TransferSubmitter submitter(engine, backend, endpoint);
        auto future = submitter.submit_batch_get_offload_object(
            endpoint, {"gpu"},
            {reinterpret_cast<uintptr_t>(static_cast<char*>(pinned_source) +
                                         kSourceOffset)},
            {{"gpu", {{gpu_destination, kSize}}}},
            OffloadBufferAccess::kLocalAddress,
            TransferIntent::kBackgroundPrefetch);
        ASSERT_TRUE(future);
        EXPECT_EQ(future->get(), ErrorCode::OK);
    }

    std::vector<unsigned char> actual(kSize);
    EXPECT_EQ(cudaMemcpy(actual.data(), gpu_destination, kSize,
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_EQ(actual, std::vector<unsigned char>(kSize, 0x5a));
    EXPECT_EQ(engine.freeEngine(), 0);
    EXPECT_EQ(cudaFree(gpu_destination), cudaSuccess);
}
#endif
TEST_F(TransferTaskTest, CanUseLocalMemcpyRequiresSameProcessEndpoint) {
    ScopedEnvVar memcpy_enabled("MC_STORE_MEMCPY", "1");

    TransferEngine engine(false);
    ASSERT_EQ(
        engine.init("P2PHANDSHAKE", "127.0.0.1:30991", "127.0.0.1", 30991), 0);
    ASSERT_NE(engine.installTransport("tcp", nullptr), nullptr);

    std::shared_ptr<StorageBackend> storage_backend;
    TransferSubmitter submitter(engine, storage_backend, "127.0.0.1:30991");

    const auto local_endpoint = engine.getLocalIpAndPort();
    ASSERT_FALSE(local_endpoint.empty());
    EXPECT_TRUE(submitter.canUseLocalMemcpy(local_endpoint));

    EXPECT_FALSE(submitter.canUseLocalMemcpy("127.0.0.1:30992"));
    EXPECT_FALSE(submitter.canUseLocalMemcpy(""));
}

TEST_F(TransferTaskTest, CanUseLocalMemcpyHonorsMemcpyEnv) {
    ScopedEnvVar memcpy_disabled("MC_STORE_MEMCPY", "0");

    TransferEngine engine(false);
    ASSERT_EQ(
        engine.init("P2PHANDSHAKE", "127.0.0.1:30993", "127.0.0.1", 30993), 0);
    ASSERT_NE(engine.installTransport("tcp", nullptr), nullptr);

    std::shared_ptr<StorageBackend> storage_backend;
    TransferSubmitter submitter(engine, storage_backend, "127.0.0.1:30993");

    EXPECT_FALSE(submitter.canUseLocalMemcpy(engine.getLocalIpAndPort()));
}

TEST_F(TransferTaskTest, BatchWriteHonorsLocalMemcpySetting) {
    ScopedEnvVar memcpy_enabled("MC_STORE_MEMCPY", "1");

    TransferEngine engine(false);
    ASSERT_EQ(
        engine.init("P2PHANDSHAKE", "127.0.0.1:30995", "127.0.0.1", 30995), 0);

    std::vector<char> source(512, 'A');
    std::vector<char> destination(source.size(), 0);
    MemoryDescriptor memory;
    memory.buffer_descriptor.buffer_address_ =
        reinterpret_cast<uintptr_t>(destination.data());
    memory.buffer_descriptor.size_ = destination.size();
    memory.buffer_descriptor.transport_endpoint_ = engine.getLocalIpAndPort();
    memory.buffer_descriptor.protocol_ = "tcp";
    Replica::Descriptor replica;
    replica.descriptor_variant = memory;
    replica.status = ReplicaStatus::PROCESSING;

    std::shared_ptr<StorageBackend> storage_backend;
    {
        TransferSubmitter submitter(engine, storage_backend,
                                    engine.getLocalIpAndPort());
        std::vector<std::vector<Slice>> slices{
            {{source.data(), source.size()}}};
        auto future =
            submitter.submit_batch({replica}, slices, TransferRequest::WRITE,
                                   TransferIntent::kUnspecified);

        ASSERT_TRUE(future);
        EXPECT_EQ(future->strategy(), TransferStrategy::LOCAL_MEMCPY);
        EXPECT_EQ(future->get(), ErrorCode::OK);
    }
    EXPECT_EQ(destination, source);
    EXPECT_EQ(engine.freeEngine(), 0);
}

TEST_F(TransferTaskTest, WriteReadHookRoutesOffsetsAndBoundsBatches) {
    ScopedEnvVar enabled("MC_STORE_READ_VIA_WRITE", "1");
    ScopedEnvVar memcpy_disabled("MC_STORE_MEMCPY", "0");
    TransferEngine engine(false);
    ASSERT_EQ(engine.init("P2PHANDSHAKE", "127.0.0.1:0", "", 0, "tcp"), 0);
    std::shared_ptr<StorageBackend> backend;
    for (bool strict : {false, true}) {
        ScopedEnvVar mode("MC_STORE_READ_VIA_WRITE_STRICT", strict ? "1" : "0");
        ScopedGatherConfigReset reset;
        TransferSubmitter submitter(engine, backend,
                                    engine.getLocalIpAndPort());
        std::vector<size_t> counts;
        std::vector<uint64_t> offsets;
        submitter.setWriteReadBatchSubmitter([&](const auto& endpoint,
                                                 const auto& targets,
                                                 const auto& fallback) {
            EXPECT_EQ(endpoint, "owner");
            EXPECT_EQ(static_cast<bool>(fallback), !strict);
            counts.push_back(targets.size());
            offsets.push_back(targets.front().source_offset);
            return store::MakeFailedReadFuture(
                counts.size() == 3 ? ErrorCode::TRANSFER_FAIL : ErrorCode::OK);
        });

        Replica::Descriptor replica;
        replica.status = ReplicaStatus::COMPLETE;
        auto& handle = replica.get_memory_descriptor().buffer_descriptor;
        handle.transport_endpoint_ = "owner";
        handle.protocol_ = "rdma";
        handle.buffer_address_ = 4096;
        handle.size_ = store::kOwnerPushTargetsPerRpc + 1;
        std::vector<char> buffer(handle.size_);
        std::vector<Slice> slices{{buffer.data(), 1},
                                  {buffer.data() + 1, buffer.size() - 1}};
        auto single = submitter.submit(replica, slices, TransferRequest::READ);
        ASSERT_TRUE(single);
        EXPECT_EQ(single->get(), ErrorCode::OK);
        slices.resize(1);
        auto range = submitter.submitRangeRead(replica, slices, 7);
        ASSERT_TRUE(range);
        EXPECT_EQ(range->get(), ErrorCode::OK);

        std::vector<std::vector<Slice>> batch(1);
        for (auto& byte : buffer) batch[0].push_back({&byte, 1});
        auto future =
            submitter.submit_batch({replica}, batch, TransferRequest::READ);
        ASSERT_TRUE(future);
        EXPECT_EQ(future->get(), ErrorCode::TRANSFER_FAIL);
        if (!strict) {
            EXPECT_EQ(counts, (std::vector<size_t>{1, 1, 1024, 1}));
            EXPECT_EQ(offsets, (std::vector<uint64_t>{4096, 4103, 4096, 5120}));
            continue;
        }
        EXPECT_EQ(counts, (std::vector<size_t>{1, 1, 1024}));
        EXPECT_EQ(offsets, (std::vector<uint64_t>{4096, 4103, 4096}));

        std::vector<Slice> fragmented{{buffer.data(), 1},
                                      {buffer.data() + 2, 1}};
        auto invalid = submitter.submitRangeRead(replica, fragmented, 0);
        ASSERT_TRUE(invalid);
        EXPECT_EQ(invalid->get(), ErrorCode::TRANSFER_FAIL);
        std::vector<Slice> zero{{buffer.data(), 0}};
        auto empty = submitter.submitRangeRead(replica, zero, 0);
        ASSERT_TRUE(empty);
        EXPECT_EQ(empty->get(), ErrorCode::TRANSFER_FAIL);
        auto other = replica;
        other.get_memory_descriptor().buffer_descriptor.transport_endpoint_ =
            "other";
        auto mixed = batch;
        mixed.push_back(batch.front());
        auto multi = submitter.submit_batch({replica, other}, mixed,
                                            TransferRequest::READ);
        ASSERT_TRUE(multi);
        EXPECT_EQ(multi->get(), ErrorCode::TRANSFER_FAIL);
        handle.protocol_ = "unsupported";
        auto unsupported =
            submitter.submit_batch({replica}, batch, TransferRequest::READ);
        ASSERT_TRUE(unsupported);
        EXPECT_EQ(unsupported->get(), ErrorCode::TRANSFER_FAIL);
        EXPECT_EQ(counts.size(), 3);
    }
    EXPECT_EQ(engine.freeEngine(), 0);
}

TEST_F(TransferTaskTest, StrictRangeValidationPrecedesRouting) {
    ScopedEnvVar enabled("MC_STORE_READ_VIA_WRITE", "1");
    ScopedEnvVar mode("MC_STORE_READ_VIA_WRITE_STRICT", "1");
    ScopedGatherConfigReset reset;
    OffloadRangeGuardTestClient client;
    Replica::Descriptor memory{}, disk{};
    disk.descriptor_variant = DiskDescriptor{};
    char out = 0;
    auto results = client.BatchTransferReadRanges(
        {memory, disk}, {{{&out, 1}}, {{&out, 1}}}, {{}, {0}});
    ASSERT_EQ(results.size(), 2);
    for (auto& result : results) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    auto offload =
        client.BatchTransferReadOffloadRanges("owner", {1}, {}, {}, {});
    ASSERT_EQ(offload.size(), 1);
    ASSERT_FALSE(offload[0]);
    EXPECT_EQ(offload[0].error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(TransferTaskTest, NoFallbackReadNeverSubmitsReaderInitiatedRead) {
    ScopedEnvVar read_via_write("MC_STORE_READ_VIA_WRITE", "1");
    ScopedEnvVar no_fallback("MC_STORE_READ_VIA_WRITE_STRICT", "1");
    ScopedEnvVar memcpy_disabled("MC_STORE_MEMCPY", "0");
    ScopedGatherConfigReset reset_config;

    TransferEngine engine(false);
    ASSERT_EQ(engine.init("P2PHANDSHAKE", "127.0.0.1:0", "", 0, "tcp"), 0);

    std::vector<char> destination(512, 0);
    MemoryDescriptor memory;
    memory.buffer_descriptor.buffer_address_ =
        reinterpret_cast<uintptr_t>(destination.data());
    memory.buffer_descriptor.size_ = destination.size();
    memory.buffer_descriptor.transport_endpoint_ = "127.0.0.1:30998";
    memory.buffer_descriptor.protocol_ = "tcp";
    Replica::Descriptor replica;
    replica.descriptor_variant = memory;
    replica.status = ReplicaStatus::COMPLETE;

    std::shared_ptr<StorageBackend> storage_backend;
    {
        TransferSubmitter submitter(engine, storage_backend,
                                    engine.getLocalIpAndPort());
        std::vector<Slice> slices{{destination.data(), destination.size()}};

        auto single = submitter.submit(replica, slices, TransferRequest::READ,
                                       TransferIntent::kForegroundGet);
        ASSERT_TRUE(single);
        EXPECT_EQ(single->get(), ErrorCode::TRANSFER_FAIL);

        std::vector<std::vector<Slice>> batch_slices{slices};
        auto batch = submitter.submit_batch({replica}, batch_slices,
                                            TransferRequest::READ,
                                            TransferIntent::kForegroundGet);
        ASSERT_TRUE(batch);
        EXPECT_EQ(batch->get(), ErrorCode::TRANSFER_FAIL);
    }
    EXPECT_EQ(engine.freeEngine(), 0);
}

TEST_F(TransferTaskTest, NoFallbackRejectsOffloadReadObject) {
    ScopedEnvVar read_via_write("MC_STORE_READ_VIA_WRITE", "1");
    ScopedEnvVar no_fallback("MC_STORE_READ_VIA_WRITE_STRICT", "1");
    ScopedGatherConfigReset reset_config;

    TransferEngine engine(false);
    ASSERT_EQ(engine.init("P2PHANDSHAKE", "127.0.0.1:0", "", 0, "tcp"), 0);

    std::vector<char> destination(64, 0);
    const std::unordered_map<std::string, std::vector<Slice>> slices{
        {"offload_key", {{destination.data(), destination.size()}}}};
    std::shared_ptr<StorageBackend> storage_backend;
    TransferSubmitter submitter(engine, storage_backend, "127.0.0.1:31001");

    auto future = submitter.submit_batch_get_offload_object(
        "127.0.0.1:31002", {"offload_key"}, {0x1000}, slices,
        OffloadBufferAccess::kTransferEngine, TransferIntent::kForegroundGet);
    ASSERT_TRUE(future);
    EXPECT_EQ(future->get(), ErrorCode::TRANSFER_FAIL);
    EXPECT_EQ(engine.freeEngine(), 0);
}

TEST_F(TransferTaskTest, NoFallbackRejectsOffloadRangeRead) {
    ScopedEnvVar read_via_write("MC_STORE_READ_VIA_WRITE", "1");
    ScopedEnvVar no_fallback("MC_STORE_READ_VIA_WRITE_STRICT", "1");
    ScopedGatherConfigReset reset_config;

    OffloadRangeGuardTestClient client;
    const std::vector<uint64_t> remote_bases{0x1000, 0x2000};
    const std::vector<size_t> remote_sizes{64, 64};
    const std::vector<std::vector<Slice>> slices{
        {{reinterpret_cast<void*>(0x3000), 64}},
        {{reinterpret_cast<void*>(0x4000), 64}}};
    const std::vector<std::vector<uint64_t>> src_offsets{{0}, {0}};

    auto results = client.BatchTransferReadOffloadRanges(
        "127.0.0.1:31003", remote_bases, remote_sizes, slices, src_offsets);
    ASSERT_EQ(results.size(), remote_bases.size());
    for (const auto& result : results) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::TRANSFER_FAIL);
    }
}

TEST_F(TransferTaskTest, RemoteTransferWaitCompletesCorrectly) {
    ScopedEnvVar memcpy_disabled("MC_STORE_MEMCPY", "0");
    ScopedEnvVar tent_config("MC_TENT_CONF", nullptr);
    constexpr size_t kSize = 16 * 1024 * 1024;
    std::vector<char> local(kSize, 0), remote(kSize, 'A');
    TransferEngine client(false), server(false);
    ASSERT_EQ(client.init("P2PHANDSHAKE", "127.0.0.1:0", "", 0, "tcp"), 0);
    ASSERT_EQ(server.init("P2PHANDSHAKE", "127.0.0.1:0", "", 0, "tcp"), 0);
    if (!client.isUsingTent()) {
        ASSERT_NE(client.installTransport("tcp", nullptr), nullptr);
        ASSERT_NE(server.installTransport("tcp", nullptr), nullptr);
    }
    ASSERT_EQ(client.registerLocalMemory(local.data(), local.size(), "cpu:0"),
              0);
    ASSERT_EQ(server.registerLocalMemory(remote.data(), remote.size(), "cpu:0"),
              0);

    MemoryDescriptor memory;
    memory.buffer_descriptor.buffer_address_ =
        reinterpret_cast<uintptr_t>(remote.data());
    memory.buffer_descriptor.size_ = remote.size();
    memory.buffer_descriptor.transport_endpoint_ = server.getLocalIpAndPort();
    memory.buffer_descriptor.protocol_ = "tcp";
    Replica::Descriptor replica;
    replica.descriptor_variant = memory;
    replica.status = ReplicaStatus::COMPLETE;
    std::shared_ptr<StorageBackend> backend;
    TransferSubmitter submitter(client, backend, client.getLocalIpAndPort());
    std::vector<Slice> slices{{local.data(), local.size()}};

    for (auto opcode : {TransferRequest::READ, TransferRequest::WRITE}) {
        if (opcode == TransferRequest::WRITE) {
            std::fill(local.begin(), local.end(), 'B');
        }
        auto future = submitter.submit(replica, slices, opcode);
        ASSERT_TRUE(future);
        EXPECT_EQ(future->strategy(), TransferStrategy::TRANSFER_ENGINE);
        ASSERT_EQ(future->get(), ErrorCode::OK);
        EXPECT_EQ(local, remote);
    }
    EXPECT_EQ(client.unregisterLocalMemory(local.data()), 0);
    EXPECT_EQ(server.unregisterLocalMemory(remote.data()), 0);
}

TEST_F(TransferTaskTest, NativeScatterLocalMemcpyReadWriteAndMixedRemote) {
    ScopedEnvVar memcpy_enabled("MC_STORE_MEMCPY", "1");
    ScopedEnvVar tent_config("MC_TENT_CONF", nullptr);

    constexpr size_t kSize = 4096;
    std::vector<char> local_dst(kSize, 0), local_src(kSize, 0);
    std::vector<char> remote_dst(kSize, 0), remote_src(kSize, 0);
    for (size_t i = 0; i < kSize; ++i) {
        local_src[i] = static_cast<char>((i * 17 + 3) & 0xFF);
        remote_src[i] = static_cast<char>((i * 29 + 11) & 0xFF);
    }

    TransferEngine client(false), server(false);
    ASSERT_EQ(client.init("P2PHANDSHAKE", "127.0.0.1:0", "", 0, "tcp"), 0);
    ASSERT_EQ(server.init("P2PHANDSHAKE", "127.0.0.1:0", "", 0, "tcp"), 0);
    if (!client.isUsingTent()) {
        ASSERT_NE(client.installTransport("tcp", nullptr), nullptr);
        ASSERT_NE(server.installTransport("tcp", nullptr), nullptr);
    }
    ASSERT_EQ(client.registerLocalMemory(remote_dst.data(), kSize, "cpu:0"), 0);
    ASSERT_EQ(server.registerLocalMemory(remote_src.data(), kSize, "cpu:0"), 0);

    std::shared_ptr<StorageBackend> backend;
    TransferSubmitter submitter(client, backend, client.getLocalIpAndPort());
    ASSERT_TRUE(submitter.canUseLocalMemcpy(client.getLocalIpAndPort()));
    ASSERT_FALSE(submitter.canUseLocalMemcpy(server.getLocalIpAndPort()));

    // Mixed local (same-process memcpy, unregistered) + remote (TCP) READ.
    const std::vector<size_t> local_offsets{0, 1024, 3072};
    const std::vector<size_t> remote_offsets{512, 1536, 3072};
    const std::vector<size_t> lengths{256, 0, 512};
    std::vector<size_t> local_cb_counts(3, 0);
    std::vector<size_t> remote_cb_counts(3, 0);

    auto op = submitter.submitNativeScatter(
        {{.opcode = TransferRequest::READ,
          .remote_segment = client.getLocalIpAndPort(),
          .remote_base_offset = reinterpret_cast<uintptr_t>(local_src.data()),
          .remote_size = kSize,
          .local_buffer = local_dst.data(),
          .local_capacity = kSize,
          .local_offsets = local_offsets,
          .remote_offsets = remote_offsets,
          .lengths = lengths,
          .on_fragment_complete =
              [&](size_t idx, const Status& s) {
                  EXPECT_TRUE(s.ok());
                  ++local_cb_counts[idx];
              }},
         {.opcode = TransferRequest::READ,
          .remote_segment = server.getLocalIpAndPort(),
          .remote_base_offset = reinterpret_cast<uintptr_t>(remote_src.data()),
          .remote_size = kSize,
          .local_buffer = remote_dst.data(),
          .local_capacity = kSize,
          .local_offsets = local_offsets,
          .remote_offsets = remote_offsets,
          .lengths = lengths,
          .on_fragment_complete =
              [&](size_t idx, const Status& s) {
                  EXPECT_TRUE(s.ok());
                  ++remote_cb_counts[idx];
              }}},
        TransferIntent::kForegroundGet);
    ASSERT_TRUE(op.waitFor(std::chrono::seconds(5)).ok());
    EXPECT_EQ(local_cb_counts, (std::vector<size_t>{1, 1, 1}));
    EXPECT_EQ(remote_cb_counts, (std::vector<size_t>{1, 1, 1}));
    for (size_t i : {0u, 2u}) {
        EXPECT_EQ(memcmp(local_dst.data() + local_offsets[i],
                         local_src.data() + remote_offsets[i], lengths[i]),
                  0);
        EXPECT_EQ(memcmp(remote_dst.data() + local_offsets[i],
                         remote_src.data() + remote_offsets[i], lengths[i]),
                  0);
    }

    // Local WRITE via submitNativeScatter.
    std::vector<char> write_target(kSize, 0);
    std::vector<size_t> write_cb_counts(3, 0);
    auto write_op = submitter.submitNativeScatter(
        {{.opcode = TransferRequest::WRITE,
          .remote_segment = client.getLocalIpAndPort(),
          .remote_base_offset =
              reinterpret_cast<uintptr_t>(write_target.data()),
          .remote_size = kSize,
          .local_buffer = local_src.data(),
          .local_capacity = kSize,
          .local_offsets = local_offsets,
          .remote_offsets = remote_offsets,
          .lengths = lengths,
          .on_fragment_complete =
              [&](size_t idx, const Status& s) {
                  EXPECT_TRUE(s.ok());
                  ++write_cb_counts[idx];
              }}},
        TransferIntent::kUnspecified);
    ASSERT_TRUE(write_op.wait().ok());
    EXPECT_EQ(write_cb_counts, (std::vector<size_t>{1, 1, 1}));
    for (size_t i : {0u, 2u}) {
        EXPECT_EQ(memcmp(write_target.data() + remote_offsets[i],
                         local_src.data() + local_offsets[i], lengths[i]),
                  0);
    }

    // Invalid intent on local path must fail without copying.
    std::vector<char> untouched(64, 0);
    const std::vector<size_t> one_off{0}, one_len{64};
    auto bad_intent_op = submitter.submitNativeScatter(
        {{.opcode = TransferRequest::READ,
          .remote_segment = client.getLocalIpAndPort(),
          .remote_base_offset = reinterpret_cast<uintptr_t>(local_src.data()),
          .remote_size = 64,
          .local_buffer = untouched.data(),
          .local_capacity = 64,
          .local_offsets = one_off,
          .remote_offsets = one_off,
          .lengths = one_len,
          .on_fragment_complete = {},
          .intent_type = 4}},
        TransferIntent::kForegroundGet);
    EXPECT_TRUE(bad_intent_op.wait().IsInvalidArgument());
    EXPECT_EQ(untouched, std::vector<char>(64, 0));

    EXPECT_EQ(client.unregisterLocalMemory(remote_dst.data()), 0);
    EXPECT_EQ(server.unregisterLocalMemory(remote_src.data()), 0);
}

TEST_F(TransferTaskTest, SubmitBatchRejectsEmptyTransportEndpoint) {
    ScopedEnvVar memcpy_disabled("MC_STORE_MEMCPY", "0");
    ScopedEnvVar tent_config("MC_TENT_CONF", nullptr);

    TransferEngine client(false);
    ASSERT_EQ(client.init("P2PHANDSHAKE", "127.0.0.1:0", "", 0, "tcp"), 0);
    if (!client.isUsingTent()) {
        ASSERT_NE(client.installTransport("tcp", nullptr), nullptr);
    }

    std::shared_ptr<StorageBackend> backend;
    TransferSubmitter submitter(client, backend, client.getLocalIpAndPort());

    std::array<char, 64> buf{};
    MemoryDescriptor mem;
    mem.buffer_descriptor.buffer_address_ =
        reinterpret_cast<uintptr_t>(buf.data());
    mem.buffer_descriptor.size_ = buf.size();
    mem.buffer_descriptor.transport_endpoint_ = "";
    mem.buffer_descriptor.protocol_ = "tcp";
    Replica::Descriptor replica;
    replica.descriptor_variant = mem;
    replica.status = ReplicaStatus::COMPLETE;
    std::vector<std::vector<Slice>> slices{{{buf.data(), buf.size()}}};
    EXPECT_FALSE(
        submitter.submit_batch({replica}, slices, TransferRequest::READ)
            .has_value());
}

TEST_F(TransferTaskTest, OperationStateWaitForCompletionRespectsDeadline) {
    MemcpyOperationState state;
    const auto short_deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(5);
    EXPECT_FALSE(state.wait_for_completion(short_deadline));
    EXPECT_FALSE(state.is_completed());

    state.set_completed(ErrorCode::OK);
    EXPECT_TRUE(state.wait_for_completion(short_deadline));
    EXPECT_TRUE(state.wait_for_completion());
    EXPECT_EQ(state.get_result(), ErrorCode::OK);

    EmptyOperationState empty;
    EXPECT_TRUE(empty.wait_for_completion(short_deadline));
}

// Test TransferStrategy enum and stream operator
TEST_F(TransferTaskTest, TransferStrategyEnum) {
    // Test enum values
    EXPECT_EQ(static_cast<int>(TransferStrategy::LOCAL_MEMCPY), 0);
    EXPECT_EQ(static_cast<int>(TransferStrategy::TRANSFER_ENGINE), 1);
    EXPECT_EQ(static_cast<int>(TransferStrategy::FILE_READ), 2);
    EXPECT_EQ(static_cast<int>(TransferStrategy::EMPTY), 3);
    EXPECT_EQ(static_cast<int>(TransferStrategy::SPDK_NVMF), 4);

    // Test stream operator
    std::ostringstream oss;
    oss << TransferStrategy::LOCAL_MEMCPY;
    EXPECT_EQ(oss.str(), "LOCAL_MEMCPY");

    oss.str("");
    oss << TransferStrategy::TRANSFER_ENGINE;
    EXPECT_EQ(oss.str(), "TRANSFER_ENGINE");

    oss.str("");
    oss << TransferStrategy::SPDK_NVMF;
    EXPECT_EQ(oss.str(), "SPDK_NVMF");

    oss.str("");
    oss << TransferStrategy::FILE_READ;
    EXPECT_EQ(oss.str(), "FILE_READ");

    oss.str("");
    oss << TransferStrategy::EMPTY;
    EXPECT_EQ(oss.str(), "EMPTY");
}

}  // namespace mooncake

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
