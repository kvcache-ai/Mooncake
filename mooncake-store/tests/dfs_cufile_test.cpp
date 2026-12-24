#include <cuda_runtime.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "storage/distributed/cufile_fs_adapter.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/shard_allocator.h"
#include "storage_backend.h"

namespace mooncake::test {

namespace {

// O_DIRECT does not work on every filesystem (e.g. tmpfs), so the directory
// can be pointed at a real disk with MOONCAKE_CUFILE_TEST_DIR.
std::filesystem::path TestRoot() {
    const char* dir = std::getenv("MOONCAKE_CUFILE_TEST_DIR");
    return dir && *dir ? std::filesystem::path(dir)
                       : std::filesystem::temp_directory_path();
}

class TempDir {
   public:
    TempDir() {
        static std::atomic<int64_t> counter{0};
        path_ = TestRoot() / ("dfs_cufile_" + std::to_string(::getpid()) + "_" +
                              std::to_string(++counter));
        std::filesystem::create_directories(path_);
    }
    ~TempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
    }
    std::string path() const { return path_.string(); }
    std::string file(const std::string& name) const {
        return (path_ / name).string();
    }

   private:
    std::filesystem::path path_;
};

// cudaMalloc'ed buffer, freed by the destructor.
class DeviceBuffer {
   public:
    explicit DeviceBuffer(size_t size) : size_(size) {
        if (cudaMalloc(&ptr_, size) != cudaSuccess) ptr_ = nullptr;
    }
    ~DeviceBuffer() {
        if (ptr_) cudaFree(ptr_);
    }
    DeviceBuffer(const DeviceBuffer&) = delete;
    DeviceBuffer& operator=(const DeviceBuffer&) = delete;

    char* data() const { return static_cast<char*>(ptr_); }
    std::string Read(size_t offset, size_t size) const {
        std::string out(size, '\0');
        EXPECT_EQ(cudaMemcpy(out.data(), data() + offset, size,
                             cudaMemcpyDeviceToHost),
                  cudaSuccess);
        return out;
    }

   private:
    void* ptr_ = nullptr;
    size_t size_ = 0;
};

std::string Pattern(size_t size, uint32_t seed) {
    std::string data(size, '\0');
    uint32_t state = seed;
    for (auto& byte : data) {
        state = state * 1664525U + 1013904223U;
        byte = static_cast<char>(state >> 24);
    }
    return data;
}

bool HasCudaDevice() {
    int count = 0;
    if (cudaGetDeviceCount(&count) != cudaSuccess) {
        cudaGetLastError();
        return false;
    }
    return count > 0;
}

}  // namespace

class CufileFsAdapterTest : public ::testing::Test {
   protected:
    CufileFsAdapterTest() = default;
    explicit CufileFsAdapterTest(
        int io_threads,
        size_t gather_bytes = CufileFsAdapter::kDefaultGatherBytes)
        : adapter_(io_threads, gather_bytes) {}

    void SetUp() override {
        if (!HasCudaDevice()) GTEST_SKIP() << "No CUDA device";
        tmp_ = std::make_unique<TempDir>();
        auto init = adapter_.Init(tmp_->path());
        if (!init) GTEST_SKIP() << "cuFile driver unavailable";
        content_ = Pattern(kFileSize, 7);
        fd_ = CreateFile("data", content_);
        ASSERT_GE(fd_, 0);
    }

    void TearDown() override {
        if (fd_ >= 0) EXPECT_TRUE(adapter_.CloseFile(fd_));
        adapter_.Shutdown();
        tmp_.reset();
    }

    int CreateFile(const std::string& name, const std::string& data) {
        auto fd = adapter_.OpenFile(tmp_->file(name));
        if (!fd) return -1;
        iovec iov{const_cast<char*>(data.data()), data.size()};
        auto written = adapter_.WriteAt(*fd, &iov, 1, 0);
        if (!written || *written != data.size()) return -1;
        return *fd;
    }

    static constexpr size_t kFileSize = 1 << 20;
    CufileFsAdapter adapter_;
    std::unique_ptr<TempDir> tmp_;
    std::string content_;
    int fd_ = -1;
};

TEST_F(CufileFsAdapterTest, ClassifiesDeviceBuffers) {
    DeviceBuffer device(4096);
    ASSERT_NE(device.data(), nullptr);
    std::vector<char> host(4096);
    void* pinned = nullptr;
    ASSERT_EQ(cudaMallocHost(&pinned, 4096), cudaSuccess);

    EXPECT_TRUE(adapter_.SupportsDeviceReadBuffers());
    EXPECT_TRUE(adapter_.SupportsArbitraryHostReadBuffers());
    EXPECT_TRUE(adapter_.IsDeviceReadBuffer(device.data()));
    EXPECT_TRUE(adapter_.IsDeviceReadBuffer(device.data() + 100));
    EXPECT_FALSE(adapter_.IsDeviceReadBuffer(host.data()));
    EXPECT_FALSE(adapter_.IsDeviceReadBuffer(pinned));
    EXPECT_FALSE(adapter_.IsDeviceReadBuffer(nullptr));
    cudaFreeHost(pinned);
}

TEST_F(CufileFsAdapterTest, ReadsAlignedAndUnalignedRangesIntoDevice) {
    DeviceBuffer device(kFileSize);
    ASSERT_NE(device.data(), nullptr);

    iovec aligned{device.data(), 256 * 1024};
    auto read = adapter_.ReadAt(fd_, &aligned, 1, 4096);
    ASSERT_TRUE(read);
    EXPECT_EQ(*read, aligned.iov_len);
    EXPECT_EQ(device.Read(0, aligned.iov_len),
              content_.substr(4096, aligned.iov_len));

    // Neither the file offset, the length nor the destination is aligned.
    iovec unaligned{device.data() + 3, 12345};
    read = adapter_.ReadAt(fd_, &unaligned, 1, 4097);
    ASSERT_TRUE(read);
    EXPECT_EQ(*read, unaligned.iov_len);
    EXPECT_EQ(device.Read(3, unaligned.iov_len),
              content_.substr(4097, unaligned.iov_len));
}

TEST_F(CufileFsAdapterTest, ReadsMixedHostAndDeviceIovecsInOrder) {
    DeviceBuffer device(16384);
    ASSERT_NE(device.data(), nullptr);
    std::vector<char> host(8192);
    std::vector<iovec> iovs{
        {host.data(), 1000},       {device.data(), 5000},
        {host.data() + 1000, 0},   {host.data() + 1000, 3000},
        {device.data() + 8192, 7}, {device.data() + 8199, 4096}};
    const int64_t offset = 100;
    auto read = adapter_.ReadAt(fd_, iovs.data(), iovs.size(), offset);
    ASSERT_TRUE(read);
    EXPECT_EQ(*read, 1000U + 5000 + 3000 + 7 + 4096);

    EXPECT_EQ(std::string(host.data(), 1000), content_.substr(offset, 1000));
    EXPECT_EQ(device.Read(0, 5000), content_.substr(offset + 1000, 5000));
    EXPECT_EQ(std::string(host.data() + 1000, 3000),
              content_.substr(offset + 6000, 3000));
    EXPECT_EQ(device.Read(8192, 4103), content_.substr(offset + 9000, 4103));
}

TEST_F(CufileFsAdapterTest, StopsAtEndOfFile) {
    DeviceBuffer device(8192);
    ASSERT_NE(device.data(), nullptr);
    std::vector<char> host(4096);
    std::vector<iovec> iovs{{device.data(), 8192}, {host.data(), 4096}};
    const int64_t offset = kFileSize - 5000;
    auto read = adapter_.ReadAt(fd_, iovs.data(), iovs.size(), offset);
    ASSERT_TRUE(read);
    EXPECT_EQ(*read, 5000U);
    EXPECT_EQ(device.Read(0, 5000), content_.substr(offset));
}

TEST_F(CufileFsAdapterTest, ReusedFdNumberDoesNotReuseDeviceHandle) {
    DeviceBuffer device(4096);
    ASSERT_NE(device.data(), nullptr);
    iovec iov{device.data(), 4096};
    ASSERT_TRUE(adapter_.ReadAt(fd_, &iov, 1, 0));

    const int old_fd = fd_;
    ASSERT_TRUE(adapter_.CloseFile(fd_));
    const auto other = Pattern(8192, 11);
    fd_ = CreateFile("other", other);
    ASSERT_GE(fd_, 0);
    if (fd_ != old_fd) GTEST_SKIP() << "The kernel did not reuse fd number";

    auto read = adapter_.ReadAt(fd_, &iov, 1, 0);
    ASSERT_TRUE(read);
    EXPECT_EQ(*read, 4096U);
    EXPECT_EQ(device.Read(0, 4096), other.substr(0, 4096));
}

// Many small device iovecs (one object scattered over per-layer buffers) are
// read through a staging buffer. A staging buffer of 4096 bytes forces chunks
// that end inside an iovec; 0 disables gathering. Every setting must place the
// same bytes, including around host iovecs and gaps between destinations.
class CufileGatherReadTest : public CufileFsAdapterTest,
                             public ::testing::WithParamInterface<size_t> {
   protected:
    CufileGatherReadTest()
        : CufileFsAdapterTest(CufileFsAdapter::kDefaultIoThreads, GetParam()) {}
};

TEST_P(CufileGatherReadTest, ScattersConsecutiveFileBytesIntoDeviceIovecs) {
    constexpr size_t kSlice = 5000;
    constexpr size_t kGap = 100;
    constexpr int kSlices = 40;
    DeviceBuffer device(kSlices * (kSlice + kGap));
    ASSERT_NE(device.data(), nullptr);
    ASSERT_EQ(cudaMemset(device.data(), 0x5a, kSlices * (kSlice + kGap)),
              cudaSuccess);
    std::vector<char> host(3000);
    std::vector<iovec> iovs;
    for (int i = 0; i < kSlices; ++i) {
        iovs.push_back({device.data() + i * (kSlice + kGap), kSlice});
        // A host iovec and an empty one split the device runs.
        if (i == 20) iovs.push_back({host.data(), host.size()});
        if (i == 30) iovs.push_back({host.data(), 0});
    }
    const int64_t offset = 123;
    auto read = adapter_.ReadAt(fd_, iovs.data(), iovs.size(), offset);
    ASSERT_TRUE(read);
    ASSERT_EQ(*read, kSlices * kSlice + host.size());

    size_t file_pos = offset;
    for (int i = 0; i < kSlices; ++i) {
        ASSERT_EQ(device.Read(i * (kSlice + kGap), kSlice),
                  content_.substr(file_pos, kSlice))
            << "slice " << i;
        // Gaps between destinations stay untouched.
        EXPECT_EQ(device.Read(i * (kSlice + kGap) + kSlice, kGap),
                  std::string(kGap, '\x5a'))
            << "gap after slice " << i;
        file_pos += kSlice;
        if (i == 20) {
            EXPECT_EQ(std::string(host.data(), host.size()),
                      content_.substr(file_pos, host.size()));
            file_pos += host.size();
        }
    }
}

TEST_P(CufileGatherReadTest, StopsGatheredReadAtEndOfFile) {
    DeviceBuffer device(3 * 4096);
    ASSERT_NE(device.data(), nullptr);
    std::vector<iovec> iovs{{device.data(), 4096},
                            {device.data() + 4096, 4096},
                            {device.data() + 8192, 4096}};
    const int64_t offset = kFileSize - 6000;
    auto read = adapter_.ReadAt(fd_, iovs.data(), iovs.size(), offset);
    ASSERT_TRUE(read);
    EXPECT_EQ(*read, 6000U);
    EXPECT_EQ(device.Read(0, 6000), content_.substr(offset));
}

INSTANTIATE_TEST_SUITE_P(
    GatherBytes, CufileGatherReadTest,
    ::testing::Values(size_t{0}, size_t{4096},
                      CufileFsAdapter::kDefaultGatherBytes),
    [](const auto& info) { return "Gather" + std::to_string(info.param); });

// A batch larger than the pool, over two files, with device, host and mixed
// destinations and one failing request: every result lands at its own index.
class CufileBatchReadTest : public CufileFsAdapterTest,
                            public ::testing::WithParamInterface<int> {
   protected:
    CufileBatchReadTest() : CufileFsAdapterTest(GetParam()) {}
};

TEST_P(CufileBatchReadTest, ReturnsEachResultInRequestOrder) {
    const auto other = Pattern(kFileSize, 13);
    const int other_fd = CreateFile("other", other);
    ASSERT_GE(other_fd, 0);
    EXPECT_TRUE(adapter_.SupportsBatchIo());

    constexpr size_t kRequests = 40;
    constexpr size_t kSize = 20000;
    DeviceBuffer device(kRequests * kSize);
    ASSERT_NE(device.data(), nullptr);
    std::vector<char> host(kRequests * kSize);
    std::vector<std::vector<iovec>> iovs(kRequests);
    std::vector<FdIoRequest> requests;
    for (size_t i = 0; i < kRequests; ++i) {
        char* dev = device.data() + i * kSize;
        char* cpu = host.data() + i * kSize;
        switch (i % 3) {
            case 0:
                iovs[i] = {{dev, kSize}};
                break;
            case 1:
                iovs[i] = {{cpu, kSize}};
                break;
            default:
                iovs[i] = {{cpu, 777}, {dev + 777, kSize - 777}};
        }
        const int fd = i % 2 ? other_fd : fd_;
        requests.push_back({fd, iovs[i].data(),
                            static_cast<int>(iovs[i].size()),
                            static_cast<int64_t>(i * 4099)});
    }
    requests[17].fd = -1;

    auto results = adapter_.BatchReadAt(requests);
    ASSERT_EQ(results.size(), kRequests);
    for (size_t i = 0; i < kRequests; ++i) {
        SCOPED_TRACE(i);
        if (i == 17) {
            EXPECT_FALSE(results[i]);
            continue;
        }
        ASSERT_TRUE(results[i]);
        EXPECT_EQ(*results[i], kSize);
        const auto& source = i % 2 ? other : content_;
        const auto expected = source.substr(i * 4099, kSize);
        std::string got;
        switch (i % 3) {
            case 0:
                got = device.Read(i * kSize, kSize);
                break;
            case 1:
                got.assign(host.data() + i * kSize, kSize);
                break;
            default:
                got.assign(host.data() + i * kSize, 777);
                got += device.Read(i * kSize + 777, kSize - 777);
        }
        EXPECT_EQ(got, expected);
    }
    EXPECT_TRUE(adapter_.CloseFile(other_fd));
}

INSTANTIATE_TEST_SUITE_P(IoThreads, CufileBatchReadTest,
                         ::testing::Values(0, 4), [](const auto& info) {
                             return "Threads" + std::to_string(info.param);
                         });

// Holds every read of one fd until Release(), so a test can occupy pool
// threads deterministically.
class GatedCufileFsAdapter : public CufileFsAdapter {
   public:
    using CufileFsAdapter::CufileFsAdapter;

    tl::expected<size_t, ErrorCode> ReadAt(int fd, iovec* iov, int iovcnt,
                                           int64_t offset) override {
        if (fd == gated_fd_.load()) {
            std::unique_lock lock(gate_mutex_);
            ++blocked_;
            gate_changed_.notify_all();
            gate_changed_.wait(lock, [&] { return released_; });
        }
        return CufileFsAdapter::ReadAt(fd, iov, iovcnt, offset);
    }

    void Gate(int fd) { gated_fd_ = fd; }

    bool WaitForBlocked(int count, std::chrono::seconds timeout) {
        std::unique_lock lock(gate_mutex_);
        return gate_changed_.wait_for(lock, timeout,
                                      [&] { return blocked_ >= count; });
    }

    void Release() {
        std::lock_guard lock(gate_mutex_);
        released_ = true;
        gate_changed_.notify_all();
    }

   private:
    std::atomic<int> gated_fd_{-1};
    std::mutex gate_mutex_;
    std::condition_variable gate_changed_;
    int blocked_ = 0;        // Protected by gate_mutex_.
    bool released_ = false;  // Protected by gate_mutex_.
};

// A batch whose caller reads every request itself returns at once, even though
// its helper is still queued behind another batch that holds the only pool
// thread.
TEST(CufileBatchReadPoolTest, ReturnsWithoutWaitingForQueuedHelpers) {
    if (!HasCudaDevice()) GTEST_SKIP() << "No CUDA device";
    TempDir tmp;
    GatedCufileFsAdapter adapter(/*io_threads=*/1);
    if (!adapter.Init(tmp.path())) GTEST_SKIP() << "cuFile driver unavailable";

    constexpr size_t kSize = 4096;
    const auto content = Pattern(2 * kSize, 5);
    auto create = [&](const std::string& name) {
        auto fd = adapter.OpenFile(tmp.file(name));
        if (!fd) return -1;
        iovec iov{const_cast<char*>(content.data()), content.size()};
        auto written = adapter.WriteAt(*fd, &iov, 1, 0);
        return written && *written == content.size() ? *fd : -1;
    };
    const int held_fd = create("held");
    const int free_fd = create("free");
    ASSERT_GE(held_fd, 0);
    ASSERT_GE(free_fd, 0);
    adapter.Gate(held_fd);

    // Two requests per batch: one for the caller, one for its single helper.
    std::vector<char> held_buf(2 * kSize), free_buf(2 * kSize);
    std::vector<iovec> held_iov{{held_buf.data(), kSize},
                                {held_buf.data() + kSize, kSize}};
    std::vector<iovec> free_iov{{free_buf.data(), kSize},
                                {free_buf.data() + kSize, kSize}};
    const std::vector<FdIoRequest> held_requests{
        {held_fd, &held_iov[0], 1, 0}, {held_fd, &held_iov[1], 1, kSize}};
    const std::vector<FdIoRequest> free_requests{
        {free_fd, &free_iov[0], 1, 0}, {free_fd, &free_iov[1], 1, kSize}};

    // The first batch blocks in both its caller and its helper, so the only
    // pool thread stays busy until Release().
    std::vector<tl::expected<size_t, ErrorCode>> held_results;
    std::thread holder(
        [&] { held_results = adapter.BatchReadAt(held_requests); });
    struct ReleaseOnExit {
        GatedCufileFsAdapter& adapter;
        std::thread& holder;
        ~ReleaseOnExit() {
            adapter.Release();
            if (holder.joinable()) holder.join();
        }
    } release_on_exit{adapter, holder};
    ASSERT_TRUE(adapter.WaitForBlocked(2, std::chrono::seconds(30)));

    // The second batch's helper queues behind the first batch, so its caller
    // reads both requests itself and must not wait for that helper.
    auto second = std::async(
        std::launch::async, [&] { return adapter.BatchReadAt(free_requests); });
    const bool returned =
        second.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
    adapter.Release();
    holder.join();
    EXPECT_TRUE(returned)
        << "BatchReadAt waited for a helper queued behind another batch";

    const auto results = second.get();
    ASSERT_EQ(results.size(), 2U);
    for (const auto& result : results) {
        ASSERT_TRUE(result);
        EXPECT_EQ(*result, kSize);
    }
    EXPECT_EQ(std::string(free_buf.data(), free_buf.size()), content);
    ASSERT_EQ(held_results.size(), 2U);
    for (const auto& result : held_results) EXPECT_TRUE(result);
    EXPECT_EQ(std::string(held_buf.data(), held_buf.size()), content);

    EXPECT_TRUE(adapter.CloseFile(held_fd));
    EXPECT_TRUE(adapter.CloseFile(free_fd));
    adapter.Shutdown();
}

TEST(CufileDfsBackendTest, ReadsDuplicateDeviceDestinationsSeparately) {
    if (!HasCudaDevice()) GTEST_SKIP() << "No CUDA device";
    TempDir tmp;
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = tmp.path();
    DistributedStorageConfig config;
    config.fsdir = tmp.path();
    config.fs_adapter_type = "cufile";
    config.shard_count = 1;
    config.shard_capacity = 16 * 1024 * 1024;
    config.alignment = 4096;
    const auto shard_path =
        tmp.file("dfs_shard_" + ShardAllocator::FormatShardIdx(0, 1) + ".data");
    {
        PosixFsAdapter preparer;
        ASSERT_TRUE(preparer.Init(tmp.path()));
        ASSERT_TRUE(
            preparer.PreallocateFile(shard_path, config.shard_capacity));
    }
    DistributedStorageBackend backend(file_config, config,
                                      std::make_unique<CufileFsAdapter>());
    if (!backend.Init()) GTEST_SKIP() << "cuFile driver unavailable";
    ASSERT_TRUE(backend.SupportsDeviceReadBuffers());

    const auto value = Pattern(64 * 1024, 3);
    const DistributedFSDescriptor descriptor{.file_path = shard_path,
                                             .offset = 8192,
                                             .object_size = value.size(),
                                             .aligned_size = value.size(),
                                             .shard_idx = 0};
    auto write = backend.BatchWrite(
        {{"key",
          descriptor,
          {{const_cast<char*>(value.data()), value.size()}}}});
    ASSERT_TRUE(write[0]);

    DeviceBuffer first(value.size()), second(value.size());
    ASSERT_NE(first.data(), nullptr);
    ASSERT_NE(second.data(), nullptr);
    std::vector<char> host(value.size());
    auto request = [&](void* dst) {
        return DfsReadRequest{.key = "key",
                              .descriptor = descriptor,
                              .slices = {{dst, value.size()}},
                              .source_replica_id = 7};
    };
    auto reads = backend.BatchRead(
        {request(first.data()), request(host.data()), request(second.data())});
    ASSERT_EQ(reads.size(), 3U);
    for (const auto& read : reads) EXPECT_TRUE(read);
    EXPECT_EQ(first.Read(0, value.size()), value);
    EXPECT_EQ(std::string(host.data(), host.size()), value);
    EXPECT_EQ(second.Read(0, value.size()), value);
}

}  // namespace mooncake::test
