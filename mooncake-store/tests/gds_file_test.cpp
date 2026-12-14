#include <gtest/gtest.h>

#include <atomic>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "storage_backend.h"

#ifdef STORE_USE_GDS
#include <cuda_runtime.h>
#include <fcntl.h>
#include <unistd.h>

#include "gds_file.h"
#endif

namespace mooncake {
namespace {

class ScopedEnv {
   public:
    ScopedEnv(const char* name, const char* value) : name_(name) {
        const char* prev = std::getenv(name);
        if (prev != nullptr) {
            had_prev_ = true;
            prev_ = prev;
        }
        if (value != nullptr) {
            ::setenv(name, value, 1);
        } else {
            ::unsetenv(name);
        }
    }
    ~ScopedEnv() {
        if (had_prev_) {
            ::setenv(name_.c_str(), prev_.c_str(), 1);
        } else {
            ::unsetenv(name_.c_str());
        }
    }

   private:
    std::string name_;
    bool had_prev_ = false;
    std::string prev_;
};

TEST(GdsConfigTest, DefaultAndEnvParsing) {
    {
        ScopedEnv env("MOONCAKE_OFFLOAD_ENABLE_GDS", nullptr);
        auto cfg = FileStorageConfig::FromEnvironment();
        EXPECT_FALSE(cfg.enable_gds);
    }
    {
        ScopedEnv env("MOONCAKE_OFFLOAD_ENABLE_GDS", "true");
        auto cfg = FileStorageConfig::FromEnvironment();
        EXPECT_TRUE(cfg.enable_gds);
    }
    {
        ScopedEnv env("MOONCAKE_OFFLOAD_ENABLE_GDS", "false");
        auto cfg = FileStorageConfig::FromEnvironment();
        EXPECT_FALSE(cfg.enable_gds);
    }
    {
        ScopedEnv env("MOONCAKE_OFFLOAD_ENABLE_GDS", "not-a-bool");
        auto cfg = FileStorageConfig::FromEnvironment();
        EXPECT_FALSE(cfg.enable_gds);
    }
}

#ifdef STORE_USE_GDS

struct CudaBuffer {
    void* ptr = nullptr;
    size_t size = 0;

    explicit CudaBuffer(size_t bytes) : size(bytes) {
        if (bytes > 0) {
            EXPECT_EQ(cudaMalloc(&ptr, bytes), cudaSuccess);
        }
    }
    ~CudaBuffer() {
        if (ptr != nullptr) {
            cudaFree(ptr);
        }
    }
    CudaBuffer(const CudaBuffer&) = delete;
    CudaBuffer& operator=(const CudaBuffer&) = delete;
};

class GdsFileTest : public ::testing::Test {
   protected:
    void SetUp() override {
        int device_count = 0;
        if (cudaGetDeviceCount(&device_count) != cudaSuccess ||
            device_count <= 0) {
            GTEST_SKIP() << "No CUDA device available for GDS tests";
        }
        ASSERT_EQ(cudaSetDevice(0), cudaSuccess);

        const char* base_env = std::getenv("MOONCAKE_GDS_TEST_DIR");
        std::filesystem::path base =
            (base_env != nullptr && base_env[0] != '\0')
                ? std::filesystem::path(base_env)
                : std::filesystem::temp_directory_path();
        test_dir_ = base / ("mooncake_gds_test_" + std::to_string(::getpid()));
        std::filesystem::create_directories(test_dir_);
    }

    void TearDown() override {
        if (!test_dir_.empty()) {
            std::error_code ec;
            std::filesystem::remove_all(test_dir_, ec);
        }
    }

    std::shared_ptr<GdsFile> OpenTestGdsFile(const std::string& name,
                                             size_t prealloc_bytes) {
        auto path = (test_dir_ / name).string();
        int fd =
            ::open(path.c_str(),
                   O_CLOEXEC | O_RDWR | O_CREAT | O_TRUNC | O_DIRECT, 0644);
        if (fd < 0) {
            return nullptr;
        }
        if (::ftruncate(fd, static_cast<off_t>(prealloc_bytes)) != 0) {
            ::close(fd);
            return nullptr;
        }
        auto res = GdsFile::Open(path, fd);
        if (!res) {
            return nullptr;
        }
        return *res;
    }

    std::filesystem::path test_dir_;
};

TEST_F(GdsFileTest, IsDevicePointerDistinguishesHostAndDevice) {
    EXPECT_FALSE(GdsFile::IsDevicePointer(nullptr));
    std::vector<uint8_t> host_buf(4096, 0xAB);
    EXPECT_FALSE(GdsFile::IsDevicePointer(host_buf.data()));

    CudaBuffer dev_buf(4096);
    ASSERT_NE(dev_buf.ptr, nullptr);
    EXPECT_TRUE(GdsFile::IsDevicePointer(dev_buf.ptr));
}

TEST_F(GdsFileTest, RejectsInvalidAndUnalignedDescriptors) {
    auto gds = OpenTestGdsFile("validate.bin", 1ULL << 20);
    if (!gds) {
        GTEST_SKIP() << "cuFileHandleRegister unavailable on " << test_dir_;
    }

    CudaBuffer dev_buf(8192);
    ASSERT_NE(dev_buf.ptr, nullptr);
    std::vector<uint8_t> host_buf(4096, 0);

    // Host pointer rejected.
    GdsFile::IoDesc host_desc{host_buf.data(), 4096, 0};
    auto r1 = gds->BatchWrite(std::span<GdsFile::IoDesc>(&host_desc, 1));
    ASSERT_FALSE(r1.has_value());
    EXPECT_EQ(r1.error(), ErrorCode::INVALID_PARAMS);

    // Unaligned file offset rejected.
    GdsFile::IoDesc bad_off{dev_buf.ptr, 4096, 512};
    auto r2 = gds->BatchWrite(std::span<GdsFile::IoDesc>(&bad_off, 1));
    ASSERT_FALSE(r2.has_value());
    EXPECT_EQ(r2.error(), ErrorCode::INVALID_PARAMS);

    // Unaligned length rejected.
    GdsFile::IoDesc bad_len{dev_buf.ptr, 3000, 0};
    auto r3 = gds->BatchRead(std::span<GdsFile::IoDesc>(&bad_len, 1));
    ASSERT_FALSE(r3.has_value());
    EXPECT_EQ(r3.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(GdsFileTest, BatchedAndMultiRegionRoundTrip) {
    constexpr size_t kFileBytes = 64ULL << 20;
    auto gds = OpenTestGdsFile("roundtrip.bin", kFileBytes);
    if (!gds) {
        GTEST_SKIP() << "cuFileHandleRegister unavailable on " << test_dir_;
    }

    // 20 MiB > 16 MiB exercises automatic multi-region registration & chunking.
    constexpr size_t kTotalBytes = 20ULL << 20;
    CudaBuffer src_dev(kTotalBytes);
    CudaBuffer dst_dev(kTotalBytes);
    ASSERT_NE(src_dev.ptr, nullptr);
    ASSERT_NE(dst_dev.ptr, nullptr);

    std::vector<uint8_t> h_src(kTotalBytes);
    for (size_t i = 0; i < kTotalBytes; ++i) {
        h_src[i] = static_cast<uint8_t>((i * 131 + 17) & 0xFF);
    }
    ASSERT_EQ(cudaMemcpy(src_dev.ptr, h_src.data(), kTotalBytes,
                         cudaMemcpyHostToDevice),
              cudaSuccess);
    ASSERT_EQ(cudaMemset(dst_dev.ptr, 0, kTotalBytes), cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);

    ASSERT_TRUE(gds->RegisterGpuBuffer(src_dev.ptr, kTotalBytes).has_value());
    ASSERT_TRUE(gds->RegisterGpuBuffer(dst_dev.ptr, kTotalBytes).has_value());

    // Submit out-of-order descriptors to verify offset sorting + batching.
    std::vector<GdsFile::IoDesc> writes = {
        {static_cast<uint8_t*>(src_dev.ptr) + (16ULL << 20), 4ULL << 20,
         static_cast<off_t>(16ULL << 20)},
        {src_dev.ptr, 16ULL << 20, 0},
    };
    auto w_res = gds->BatchWrite(writes);
    ASSERT_TRUE(w_res.has_value()) << "BatchWrite error=" << w_res.error();
    ASSERT_TRUE(gds->DataSync().has_value());

    // Read whole 20 MiB as a single multi-region op.
    GdsFile::IoDesc read_desc{dst_dev.ptr, kTotalBytes, 0};
    auto r_res = gds->BatchRead(std::span<GdsFile::IoDesc>(&read_desc, 1));
    ASSERT_TRUE(r_res.has_value()) << "BatchRead error=" << r_res.error();
    EXPECT_EQ(read_desc.bytes_done, kTotalBytes);

    std::vector<uint8_t> h_dst(kTotalBytes, 0);
    ASSERT_EQ(cudaMemcpy(h_dst.data(), dst_dev.ptr, kTotalBytes,
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_EQ(h_dst, h_src);

    EXPECT_TRUE(gds->DeregisterGpuBuffer(dst_dev.ptr).has_value());
    EXPECT_TRUE(gds->DeregisterGpuBuffer(src_dev.ptr).has_value());
}

TEST_F(GdsFileTest, OffsetAllocatorBackendGpuAndCrossMediumRoundTrip) {
    FileStorageConfig cfg;
    cfg.storage_backend_type = StorageBackendType::kOffsetAllocator;
    cfg.storage_filepath = (test_dir_ / "offset_store").string();
    cfg.total_size_limit = 64ULL << 20;
    cfg.enable_gds = true;

    OffsetAllocatorBackendConfig offset_cfg;
    offset_cfg.eviction_policy = OffsetEvictionPolicy::NONE;

    OffsetAllocatorStorageBackend backend(cfg, offset_cfg);
    ASSERT_TRUE(backend.Init().has_value());
    if (!backend.IsGdsEnabled()) {
        GTEST_SKIP() << "cuFile GDS unavailable on " << cfg.storage_filepath;
    }

    constexpr size_t kBlockSize = 1ULL << 20;  // 1 MiB
    CudaBuffer gpu_w1(kBlockSize);
    CudaBuffer gpu_w2(kBlockSize);
    CudaBuffer gpu_r1(kBlockSize);
    CudaBuffer gpu_r2(kBlockSize);
    ASSERT_TRUE(backend.RegisterGdsBuffer(gpu_w1.ptr, kBlockSize).has_value());
    ASSERT_TRUE(backend.RegisterGdsBuffer(gpu_r1.ptr, kBlockSize).has_value());

    std::vector<uint8_t> h_w1(kBlockSize);
    std::vector<uint8_t> h_w2(kBlockSize);
    for (size_t i = 0; i < kBlockSize; ++i) {
        h_w1[i] = static_cast<uint8_t>((i * 37 + 3) & 0xFF);
        h_w2[i] = static_cast<uint8_t>((i * 73 + 9) & 0xFF);
    }
    ASSERT_EQ(
        cudaMemcpy(gpu_w1.ptr, h_w1.data(), kBlockSize, cudaMemcpyHostToDevice),
        cudaSuccess);
    ASSERT_EQ(
        cudaMemcpy(gpu_w2.ptr, h_w2.data(), kBlockSize, cudaMemcpyHostToDevice),
        cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);

    // 1. Batched GPU HBM -> NVMe offload via GDS.
    std::unordered_map<std::string, std::vector<Slice>> gpu_batch = {
        {"gds_k1", {Slice{gpu_w1.ptr, kBlockSize}}},
        {"gds_k2", {Slice{gpu_w2.ptr, kBlockSize}}},
    };
    size_t completed_keys = 0;
    auto offload_res = backend.BatchOffload(
        gpu_batch, [&](const std::vector<std::string>& keys,
                       std::vector<StorageObjectMetadata>&) {
            completed_keys = keys.size();
            return ErrorCode::OK;
        });
    ASSERT_TRUE(offload_res.has_value());
    EXPECT_EQ(completed_keys, 2u);

    // 2. Batched NVMe -> GPU HBM load via GDS.
    std::unordered_map<std::string, Slice> gpu_load = {
        {"gds_k1", Slice{gpu_r1.ptr, kBlockSize}},
        {"gds_k2", Slice{gpu_r2.ptr, kBlockSize}},
    };
    ASSERT_TRUE(backend.BatchLoad(gpu_load).has_value());

    std::vector<uint8_t> h_r1(kBlockSize, 0);
    std::vector<uint8_t> h_r2(kBlockSize, 0);
    ASSERT_EQ(
        cudaMemcpy(h_r1.data(), gpu_r1.ptr, kBlockSize, cudaMemcpyDeviceToHost),
        cudaSuccess);
    ASSERT_EQ(
        cudaMemcpy(h_r2.data(), gpu_r2.ptr, kBlockSize, cudaMemcpyDeviceToHost),
        cudaSuccess);
    EXPECT_EQ(h_r1, h_w1);
    EXPECT_EQ(h_r2, h_w2);

    // 3. Cross-medium: GPU-written key read back into host DRAM buffer.
    std::vector<uint8_t> host_readback(kBlockSize, 0);
    std::unordered_map<std::string, Slice> host_load = {
        {"gds_k1", Slice{host_readback.data(), kBlockSize}},
    };
    ASSERT_TRUE(backend.BatchLoad(host_load).has_value());
    EXPECT_EQ(host_readback, h_w1);

    // 4. Cross-medium: Host-written key read directly into GPU HBM via span.
    std::vector<uint8_t> host_written(kBlockSize);
    for (size_t i = 0; i < kBlockSize; ++i) {
        host_written[i] = static_cast<uint8_t>((i * 19 + 5) & 0xFF);
    }
    std::unordered_map<std::string, std::vector<Slice>> host_batch = {
        {"host_k1", {Slice{host_written.data(), kBlockSize}}},
    };
    auto host_offload = backend.BatchOffload(
        host_batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_TRUE(host_offload.has_value());

    constexpr size_t kSpanOffset = 256 * 1024;
    constexpr size_t kSpanLen = 512 * 1024;
    CudaBuffer gpu_span(kSpanLen);
    std::unordered_map<std::string, StorageValueSpan> span_req = {
        {"host_k1", StorageValueSpan{kSpanOffset, kBlockSize,
                                     Slice{gpu_span.ptr, kSpanLen}}},
    };
    ASSERT_TRUE(backend.BatchLoadSpans(span_req).has_value());

    std::vector<uint8_t> h_span(kSpanLen, 0);
    ASSERT_EQ(cudaMemcpy(h_span.data(), gpu_span.ptr, kSpanLen,
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_EQ(
        std::memcmp(h_span.data(), host_written.data() + kSpanOffset, kSpanLen),
        0);

    EXPECT_TRUE(backend.DeregisterGdsBuffer(gpu_r1.ptr).has_value());
    EXPECT_TRUE(backend.DeregisterGdsBuffer(gpu_w1.ptr).has_value());
}

TEST_F(GdsFileTest, InteriorRegisteredPointerCrossingRegionBoundary) {
    constexpr size_t kPoolBytes = 32ULL << 20;  // Split into two 16 MiB regions
    auto gds = OpenTestGdsFile("interior.bin", kPoolBytes);
    if (!gds) {
        GTEST_SKIP() << "cuFileHandleRegister unavailable on " << test_dir_;
    }

    CudaBuffer src_pool(kPoolBytes);
    CudaBuffer dst_pool(kPoolBytes);
    ASSERT_TRUE(gds->RegisterGpuBuffer(src_pool.ptr, kPoolBytes).has_value());
    ASSERT_TRUE(gds->RegisterGpuBuffer(dst_pool.ptr, kPoolBytes).has_value());

    // Write/read 16 MiB starting at +4 MiB inside the 32 MiB pool so the op
    // uses an interior pointer AND crosses the 16 MiB registration boundary.
    constexpr size_t kInteriorOff = 4ULL << 20;
    constexpr size_t kIoBytes = 16ULL << 20;
    std::vector<uint8_t> h_src(kIoBytes);
    for (size_t i = 0; i < kIoBytes; ++i) {
        h_src[i] = static_cast<uint8_t>((i * 59 + 11) & 0xFF);
    }
    auto* src_interior = static_cast<uint8_t*>(src_pool.ptr) + kInteriorOff;
    auto* dst_interior = static_cast<uint8_t*>(dst_pool.ptr) + kInteriorOff;
    ASSERT_EQ(cudaMemcpy(src_interior, h_src.data(), kIoBytes,
                         cudaMemcpyHostToDevice),
              cudaSuccess);
    ASSERT_EQ(cudaMemset(dst_pool.ptr, 0, kPoolBytes), cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);

    GdsFile::IoDesc w_desc{src_interior, kIoBytes, 0};
    ASSERT_TRUE(
        gds->BatchWrite(std::span<GdsFile::IoDesc>(&w_desc, 1)).has_value());
    EXPECT_EQ(w_desc.bytes_done, kIoBytes);

    GdsFile::IoDesc r_desc{dst_interior, kIoBytes, 0};
    ASSERT_TRUE(
        gds->BatchRead(std::span<GdsFile::IoDesc>(&r_desc, 1)).has_value());
    EXPECT_EQ(r_desc.bytes_done, kIoBytes);

    std::vector<uint8_t> h_dst(kIoBytes, 0);
    ASSERT_EQ(cudaMemcpy(h_dst.data(), dst_interior, kIoBytes,
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_EQ(h_dst, h_src);

    EXPECT_TRUE(gds->DeregisterGpuBuffer(dst_pool.ptr).has_value());
    EXPECT_TRUE(gds->DeregisterGpuBuffer(src_pool.ptr).has_value());
}

TEST_F(GdsFileTest, MixedTinyHostAndGpuOffloadAndDisabledGdsSafety) {
    // 1. Mixed 1-byte host write followed by GPU GDS write must stay 4 KiB
    // aligned and never stall.
    {
        FileStorageConfig cfg;
        cfg.storage_backend_type = StorageBackendType::kOffsetAllocator;
        cfg.storage_filepath = (test_dir_ / "mixed_align").string();
        cfg.total_size_limit = 64ULL << 20;
        cfg.enable_gds = true;

        OffsetAllocatorStorageBackend backend(cfg);
        ASSERT_TRUE(backend.Init().has_value());
        if (!backend.IsGdsEnabled()) {
            GTEST_SKIP() << "cuFile GDS unavailable on "
                         << cfg.storage_filepath;
        }

        uint8_t tiny = 0x5A;
        std::unordered_map<std::string, std::vector<Slice>> tiny_batch = {
            {"tiny_host", {Slice{&tiny, 1}}},
        };
        auto r_tiny = backend.BatchOffload(
            tiny_batch,
            [](const std::vector<std::string>&,
               std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
        ASSERT_TRUE(r_tiny.has_value());
        // The tiny record is accounted with its 4 KiB-rounded extent.
        EXPECT_EQ(backend.GetTotalSizeForTest() %
                      static_cast<int64_t>(GdsFile::kAlignment),
                  0);

        constexpr size_t kGpuLen = 64 * 1024;
        CudaBuffer gpu_w(kGpuLen);
        CudaBuffer gpu_r(kGpuLen);
        EXPECT_TRUE(backend.CanOffloadDeviceSlice(Slice{gpu_w.ptr, kGpuLen}));
        EXPECT_FALSE(backend.CanOffloadDeviceSlice(Slice{&tiny, 1}));

        std::vector<uint8_t> h_in(kGpuLen, 0xC3);
        ASSERT_EQ(
            cudaMemcpy(gpu_w.ptr, h_in.data(), kGpuLen, cudaMemcpyHostToDevice),
            cudaSuccess);
        ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
        std::unordered_map<std::string, std::vector<Slice>> gpu_batch = {
            {"gpu_after_tiny", {Slice{gpu_w.ptr, kGpuLen}}},
        };
        size_t published = 0;
        auto r_gpu = backend.BatchOffload(
            gpu_batch, [&](const std::vector<std::string>& keys,
                           std::vector<StorageObjectMetadata>&) {
                published = keys.size();
                return ErrorCode::OK;
            });
        ASSERT_TRUE(r_gpu.has_value());
        EXPECT_EQ(published, 1u);
        // An unaligned offset would silently take the host-staged path.
        auto gpu_off = backend.GetObjectOffsetForTest("gpu_after_tiny");
        ASSERT_TRUE(gpu_off.has_value());
        EXPECT_EQ(*gpu_off % GdsFile::kAlignment, 0u);

        std::unordered_map<std::string, Slice> load_map = {
            {"gpu_after_tiny", Slice{gpu_r.ptr, kGpuLen}},
        };
        ASSERT_TRUE(backend.BatchLoad(load_map).has_value());
        std::vector<uint8_t> h_out(kGpuLen, 0);
        ASSERT_EQ(cudaMemcpy(h_out.data(), gpu_r.ptr, kGpuLen,
                             cudaMemcpyDeviceToHost),
                  cudaSuccess);
        EXPECT_EQ(h_out, h_in);
    }

    // 2. When GDS is disabled (enable_gds=false, CRC enabled), passing a device
    // slice must be safely rejected instead of dereferencing GPU memory on CPU.
    {
        FileStorageConfig cfg;
        cfg.storage_backend_type = StorageBackendType::kOffsetAllocator;
        cfg.storage_filepath = (test_dir_ / "gds_disabled").string();
        cfg.total_size_limit = 64ULL << 20;
        cfg.enable_gds = false;

        OffsetAllocatorStorageBackend backend(cfg);
        ASSERT_TRUE(backend.Init().has_value());
        EXPECT_FALSE(backend.IsGdsEnabled());

        CudaBuffer gpu_w(4096);
        EXPECT_FALSE(backend.CanOffloadDeviceSlice(Slice{gpu_w.ptr, 4096}));
        std::unordered_map<std::string, std::vector<Slice>> dev_batch = {
            {"should_reject", {Slice{gpu_w.ptr, 4096}}},
        };
        size_t published = 0;
        auto res = backend.BatchOffload(
            dev_batch, [&](const std::vector<std::string>& keys,
                           std::vector<StorageObjectMetadata>&) {
                published = keys.size();
                return ErrorCode::OK;
            });
        EXPECT_TRUE(res.has_value());
        EXPECT_EQ(published, 0u);

        // Offload a host key, then attempt BatchLoad into a GPU device pointer
        // with GDS disabled: must return UNAVAILABLE_IN_CURRENT_MODE instead of
        // attempting host pread/memcpy into device memory.
        std::vector<uint8_t> h_val(4096, 0x3C);
        std::unordered_map<std::string, std::vector<Slice>> host_batch = {
            {"host_only_key", {Slice{h_val.data(), h_val.size()}}},
        };
        ASSERT_TRUE(backend
                        .BatchOffload(host_batch,
                                      [](const std::vector<std::string>&,
                                         std::vector<StorageObjectMetadata>&) {
                                          return ErrorCode::OK;
                                      })
                        .has_value());
        std::unordered_map<std::string, Slice> gpu_load = {
            {"host_only_key", Slice{gpu_w.ptr, 4096}},
        };
        auto load_res = backend.BatchLoad(gpu_load);
        ASSERT_FALSE(load_res.has_value());
        EXPECT_EQ(load_res.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    }

    // 3. Unaligned recovered free extent (e.g., pre-GDS 1-byte host write
    // consuming a 4,608-byte bin): subsequent GPU writes & reads on the
    // recovered pool must succeed via host-staged fallback instead of stalling.
    {
        const std::string rec_path =
            (test_dir_ / "recovered_unaligned").string();
        FileStorageConfig cfg_pre;
        cfg_pre.storage_backend_type = StorageBackendType::kOffsetAllocator;
        cfg_pre.storage_filepath = rec_path;
        cfg_pre.total_size_limit = 64ULL << 20;
        cfg_pre.enable_gds = false;

        OffsetAllocatorBackendConfig ocfg;
        ocfg.persist_mode = OffsetPersistMode::kStrict;

        {
            OffsetAllocatorStorageBackend pre_backend(cfg_pre, ocfg);
            ASSERT_TRUE(pre_backend.Init().has_value());
            uint8_t one_byte = 0x7E;
            std::unordered_map<std::string, std::vector<Slice>> b = {
                {"pre_gds_1b", {Slice{&one_byte, 1}}},
            };
            ASSERT_TRUE(
                pre_backend
                    .BatchOffload(b,
                                  [](const std::vector<std::string>&,
                                     std::vector<StorageObjectMetadata>&) {
                                      return ErrorCode::OK;
                                  })
                    .has_value());
        }

        FileStorageConfig cfg_gds = cfg_pre;
        cfg_gds.enable_gds = true;
        OffsetAllocatorStorageBackend gds_backend(cfg_gds, ocfg);
        ASSERT_TRUE(gds_backend.Init().has_value());
        if (!gds_backend.IsGdsEnabled()) {
            GTEST_SKIP() << "cuFile GDS unavailable on " << rec_path;
        }

        constexpr size_t kGpuLen = 64 * 1024;
        CudaBuffer gpu_w(kGpuLen);
        CudaBuffer gpu_r(kGpuLen);
        std::vector<uint8_t> h_in(kGpuLen, 0xA5);
        ASSERT_EQ(
            cudaMemcpy(gpu_w.ptr, h_in.data(), kGpuLen, cudaMemcpyHostToDevice),
            cudaSuccess);
        ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
        std::unordered_map<std::string, std::vector<Slice>> gpu_batch = {
            {"gpu_after_recovered_unaligned", {Slice{gpu_w.ptr, kGpuLen}}},
        };
        size_t published = 0;
        ASSERT_TRUE(gds_backend
                        .BatchOffload(gpu_batch,
                                      [&](const std::vector<std::string>& keys,
                                          std::vector<StorageObjectMetadata>&) {
                                          published = keys.size();
                                          return ErrorCode::OK;
                                      })
                        .has_value());
        EXPECT_EQ(published, 1u);

        std::unordered_map<std::string, Slice> load_map = {
            {"gpu_after_recovered_unaligned", Slice{gpu_r.ptr, kGpuLen}},
        };
        ASSERT_TRUE(gds_backend.BatchLoad(load_map).has_value());
        std::vector<uint8_t> h_out(kGpuLen, 0);
        ASSERT_EQ(cudaMemcpy(h_out.data(), gpu_r.ptr, kGpuLen,
                             cudaMemcpyDeviceToHost),
                  cudaSuccess);
        EXPECT_EQ(h_out, h_in);
    }
}

TEST_F(GdsFileTest, GpuRoundTripStagesThroughHostWithoutGdsHandle) {
    // enable_gds stays set but the handle is gone: GPU writes are staged
    // through host memory, so GPU reads must be staged the same way, for
    // both whole-value loads and span loads.
    FileStorageConfig cfg;
    cfg.storage_backend_type = StorageBackendType::kOffsetAllocator;
    cfg.storage_filepath = (test_dir_ / "no_gds_handle").string();
    cfg.total_size_limit = 64ULL << 20;
    cfg.enable_gds = true;

    OffsetAllocatorStorageBackend backend(cfg);
    ASSERT_TRUE(backend.Init().has_value());
    if (!backend.IsGdsEnabled()) {
        GTEST_SKIP() << "cuFile GDS unavailable on " << cfg.storage_filepath;
    }
    backend.DropGdsHandleForTest();

    constexpr size_t kGpuLen = 64 * 1024;
    CudaBuffer gpu_w(kGpuLen);
    CudaBuffer gpu_r(kGpuLen);
    std::vector<uint8_t> h_in(kGpuLen);
    for (size_t i = 0; i < kGpuLen; ++i) {
        h_in[i] = static_cast<uint8_t>((i * 29 + 3) & 0xFF);
    }
    ASSERT_EQ(
        cudaMemcpy(gpu_w.ptr, h_in.data(), kGpuLen, cudaMemcpyHostToDevice),
        cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);

    std::unordered_map<std::string, std::vector<Slice>> batch = {
        {"staged_key", {Slice{gpu_w.ptr, kGpuLen}}},
    };
    size_t published = 0;
    ASSERT_TRUE(backend
                    .BatchOffload(batch,
                                  [&](const std::vector<std::string>& keys,
                                      std::vector<StorageObjectMetadata>&) {
                                      published = keys.size();
                                      return ErrorCode::OK;
                                  })
                    .has_value());
    ASSERT_EQ(published, 1u);

    std::unordered_map<std::string, Slice> load = {
        {"staged_key", Slice{gpu_r.ptr, kGpuLen}},
    };
    auto loaded = backend.BatchLoad(load);
    ASSERT_TRUE(loaded.has_value()) << static_cast<int>(loaded.error());
    std::vector<uint8_t> h_out(kGpuLen, 0);
    ASSERT_EQ(
        cudaMemcpy(h_out.data(), gpu_r.ptr, kGpuLen, cudaMemcpyDeviceToHost),
        cudaSuccess);
    EXPECT_EQ(h_out, h_in);

    // A span inside the value, at an offset that is not 4 KiB aligned.
    constexpr size_t kSpanOff = 1000;
    constexpr size_t kSpanLen = 8192;
    ASSERT_EQ(cudaMemset(gpu_r.ptr, 0, kGpuLen), cudaSuccess);
    std::unordered_map<std::string, StorageValueSpan> spans = {
        {"staged_key", StorageValueSpan{.offset = kSpanOff,
                                        .object_size = kGpuLen,
                                        .slice = Slice{gpu_r.ptr, kSpanLen}}},
    };
    auto span_loaded = backend.BatchLoadSpans(spans);
    ASSERT_TRUE(span_loaded.has_value())
        << static_cast<int>(span_loaded.error());
    std::vector<uint8_t> span_out(kSpanLen, 0);
    ASSERT_EQ(cudaMemcpy(span_out.data(), gpu_r.ptr, kSpanLen,
                         cudaMemcpyDeviceToHost),
              cudaSuccess);
    EXPECT_TRUE(
        std::equal(span_out.begin(), span_out.end(), h_in.begin() + kSpanOff));
}

TEST_F(GdsFileTest, BufferRegistrationRefcountAndSurvivalAcrossRemoveAll) {
    FileStorageConfig cfg;
    cfg.storage_backend_type = StorageBackendType::kOffsetAllocator;
    cfg.storage_filepath = (test_dir_ / "remove_all_gds").string();
    cfg.total_size_limit = 64ULL << 20;
    cfg.enable_gds = true;

    OffsetAllocatorStorageBackend backend(cfg);
    ASSERT_TRUE(backend.Init().has_value());
    if (!backend.IsGdsEnabled()) {
        GTEST_SKIP() << "cuFile GDS unavailable on " << cfg.storage_filepath;
    }

    constexpr size_t kBufSize = 64 * 1024;
    CudaBuffer gpu_w(kBufSize);
    CudaBuffer gpu_r(kBufSize);

    // Same-size double registration increments refcount; mismatched size fails.
    ASSERT_TRUE(backend.RegisterGdsBuffer(gpu_w.ptr, kBufSize).has_value());
    ASSERT_TRUE(backend.RegisterGdsBuffer(gpu_w.ptr, kBufSize).has_value());
    auto mismatch = backend.RegisterGdsBuffer(gpu_w.ptr, kBufSize / 2);
    ASSERT_FALSE(mismatch.has_value());
    EXPECT_EQ(mismatch.error(), ErrorCode::INVALID_PARAMS);

    // RemoveAll() replaces the underlying GdsFile handle; existing caller GPU
    // buffer registrations must survive and remain usable and deregisterable.
    backend.RemoveAll();
    EXPECT_TRUE(backend.IsGdsEnabled());

    std::vector<uint8_t> h_in(kBufSize, 0x5E);
    ASSERT_EQ(
        cudaMemcpy(gpu_w.ptr, h_in.data(), kBufSize, cudaMemcpyHostToDevice),
        cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
    std::unordered_map<std::string, std::vector<Slice>> batch = {
        {"post_remove_all", {Slice{gpu_w.ptr, kBufSize}}},
    };
    ASSERT_TRUE(backend
                    .BatchOffload(batch,
                                  [](const std::vector<std::string>&,
                                     std::vector<StorageObjectMetadata>&) {
                                      return ErrorCode::OK;
                                  })
                    .has_value());

    std::unordered_map<std::string, Slice> load_map = {
        {"post_remove_all", Slice{gpu_r.ptr, kBufSize}},
    };
    ASSERT_TRUE(backend.BatchLoad(load_map).has_value());
    std::vector<uint8_t> h_out(kBufSize, 0);
    ASSERT_EQ(
        cudaMemcpy(h_out.data(), gpu_r.ptr, kBufSize, cudaMemcpyDeviceToHost),
        cudaSuccess);
    EXPECT_EQ(h_out, h_in);

    // Two matching deregistrations balance the two registrations; a third
    // fails.
    EXPECT_TRUE(backend.DeregisterGdsBuffer(gpu_w.ptr).has_value());
    EXPECT_TRUE(backend.DeregisterGdsBuffer(gpu_w.ptr).has_value());
    auto extra = backend.DeregisterGdsBuffer(gpu_w.ptr);
    ASSERT_FALSE(extra.has_value());
    EXPECT_EQ(extra.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(GdsFileTest, RegistrationConcurrentWithBatchIo) {
    // Registration and deregistration of a buffer must not change cuFile
    // mappings under a batch that is using it.
    FileStorageConfig cfg;
    cfg.storage_backend_type = StorageBackendType::kOffsetAllocator;
    cfg.storage_filepath = (test_dir_ / "register_vs_io").string();
    cfg.total_size_limit = 64ULL << 20;
    cfg.enable_gds = true;

    OffsetAllocatorBackendConfig offset_cfg;
    offset_cfg.eviction_policy = OffsetEvictionPolicy::NONE;
    OffsetAllocatorStorageBackend backend(cfg, offset_cfg);
    ASSERT_TRUE(backend.Init().has_value());
    if (!backend.IsGdsEnabled()) {
        GTEST_SKIP() << "cuFile GDS unavailable on " << cfg.storage_filepath;
    }

    constexpr size_t kIoLen = 256 * 1024;
    // Larger than one 16 MiB region, so registration spans two regions.
    constexpr size_t kReadBufLen = 20ULL << 20;
    constexpr int kIterations = 64;
    CudaBuffer gpu_w(kIoLen);
    CudaBuffer gpu_r(kReadBufLen);
    std::vector<uint8_t> h_in(kIoLen);
    for (size_t i = 0; i < kIoLen; ++i) {
        h_in[i] = static_cast<uint8_t>((i * 41 + 11) & 0xFF);
    }
    ASSERT_EQ(
        cudaMemcpy(gpu_w.ptr, h_in.data(), kIoLen, cudaMemcpyHostToDevice),
        cudaSuccess);
    ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);

    std::atomic<int> reg_cycles{0};
    std::atomic<int> reg_errors{0};
    // jthread stops and joins on every exit path, including a failed ASSERT,
    // before the buffers above are destroyed.
    std::jthread registrar([&](std::stop_token stop) {
        if (cudaSetDevice(0) != cudaSuccess) {
            reg_errors.fetch_add(1);
            return;
        }
        while (!stop.stop_requested()) {
            if (!backend.RegisterGdsBuffer(gpu_r.ptr, kReadBufLen) ||
                !backend.DeregisterGdsBuffer(gpu_r.ptr)) {
                reg_errors.fetch_add(1);
            }
            reg_cycles.fetch_add(1);
        }
    });

    auto ok_cb = [](const std::vector<std::string>&,
                    std::vector<StorageObjectMetadata>&) {
        return ErrorCode::OK;
    };
    std::vector<uint8_t> h_out(kIoLen);
    for (int it = 0; it < kIterations; ++it) {
        const std::string key = "reg_io_" + std::to_string(it);
        std::unordered_map<std::string, std::vector<Slice>> batch = {
            {key, {Slice{gpu_w.ptr, kIoLen}}},
        };
        ASSERT_TRUE(backend.BatchOffload(batch, ok_cb).has_value());
        ASSERT_EQ(cudaMemset(gpu_r.ptr, 0, kIoLen), cudaSuccess);
        ASSERT_EQ(cudaDeviceSynchronize(), cudaSuccess);
        std::unordered_map<std::string, Slice> load = {
            {key, Slice{gpu_r.ptr, kIoLen}},
        };
        ASSERT_TRUE(backend.BatchLoad(load).has_value());
        ASSERT_EQ(
            cudaMemcpy(h_out.data(), gpu_r.ptr, kIoLen, cudaMemcpyDeviceToHost),
            cudaSuccess);
        ASSERT_EQ(h_out, h_in) << "iteration " << it;
    }
    registrar.request_stop();
    registrar.join();

    EXPECT_EQ(reg_errors.load(), 0);
    EXPECT_GT(reg_cycles.load(), 0);
}

#endif  // STORE_USE_GDS

}  // namespace
}  // namespace mooncake
