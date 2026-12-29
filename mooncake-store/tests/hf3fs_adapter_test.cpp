#include <fcntl.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "hf3fs/hf3fs.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/hf3fs_adapter.h"

namespace mooncake::test {
namespace {

class TempDir {
   public:
    explicit TempDir(const std::string& prefix) {
        static std::atomic<int64_t> counter{0};
        path_ = std::filesystem::temp_directory_path() /
                (prefix + "_" + std::to_string(::getpid()) + "_" +
                 std::to_string(++counter));
        path_str_ = path_.string();
        std::filesystem::create_directories(path_);
    }

    ~TempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
    }

    const std::string& path() const { return path_str_; }

    std::string file(const std::string& name) const {
        return (path_ / name).string();
    }

   private:
    std::filesystem::path path_;
    std::string path_str_;
};

class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const char* value) : name_(name) {
        if (const char* old = std::getenv(name)) {
            old_value_ = old;
        }
        ::setenv(name, value, 1);
    }

    ~ScopedEnvVar() {
        if (old_value_.has_value()) {
            ::setenv(name_.c_str(), old_value_->c_str(), 1);
        } else {
            ::unsetenv(name_.c_str());
        }
    }

   private:
    std::string name_;
    std::optional<std::string> old_value_;
};

bool WaitUntil(const std::function<bool()>& pred,
               std::chrono::milliseconds timeout) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
        if (pred()) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return pred();
}

class Hf3fsAdapterStubTest : public ::testing::Test {
   protected:
    void SetUp() override {
        hf3fs_test::ResetAdapterStubState();
        tmp_ = std::make_unique<TempDir>("hf3fs_adapter_stub");
    }

    void TearDown() override {
        hf3fs_test::block_destroy = false;
        hf3fs_test::hang_wait = false;
        hf3fs_test::mount_healthy = true;
        tmp_.reset();
        EXPECT_EQ(hf3fs_test::live_iovs.load(), 0);
        EXPECT_EQ(hf3fs_test::live_rings.load(), 0);
    }

    std::unique_ptr<TempDir> tmp_;
};

TEST_F(Hf3fsAdapterStubTest, WaitTimeoutReturnsPromptlyAndOpensCircuit) {
    Hf3fsAdapter adapter(/*io_wait_timeout_ms=*/60,
                         /*recovery_probe_interval_ms=*/20);
    ASSERT_TRUE(adapter.Init(tmp_->path()).has_value());

    const std::string path = tmp_->file("timeout_test.data");
    ASSERT_TRUE(adapter.PreallocateFile(path, 4096).has_value());
    auto fd = adapter.OpenFile(path);
    ASSERT_TRUE(fd.has_value());

    // Simulate a SIGSTOP'd 3FS FUSE daemon: hf3fs_wait_for_ios never completes
    // and hf3fs_iordestroy/hf3fs_iovdestroy would block on FUSE unlink().
    hf3fs_test::hang_wait = true;
    hf3fs_test::mount_healthy = false;
    hf3fs_test::block_destroy = true;

    std::string payload(4096, 'T');
    iovec wiov{payload.data(), payload.size()};
    const auto t0 = std::chrono::steady_clock::now();
    auto write_res = adapter.WriteAt(*fd, &wiov, 1, 0);
    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - t0)
            .count();

    ASSERT_FALSE(write_res.has_value());
    EXPECT_EQ(write_res.error(), ErrorCode::FILE_WRITE_FAIL);
    EXPECT_GE(hf3fs_test::wait_had_timeout.load(), 1);
    EXPECT_LT(elapsed_ms, 1000);
    EXPECT_FALSE(adapter.IsHealthy());
    // Request thread must not have invoked blocking hf3fs_iordestroy().
    EXPECT_EQ(hf3fs_test::destroy_calls.load(), 0);

    // Subsequent calls fail fast without touching FUSE or waiting for timeout.
    const auto t1 = std::chrono::steady_clock::now();
    auto fast_read = adapter.ReadAt(*fd, &wiov, 1, 0);
    auto fast_stat = adapter.GetFileSize(path);
    auto fast_open = adapter.OpenExistingFile(path);
    const auto fast_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - t1)
                             .count();
    ASSERT_FALSE(fast_read.has_value());
    EXPECT_EQ(fast_read.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    ASSERT_FALSE(fast_stat.has_value());
    EXPECT_EQ(fast_stat.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    ASSERT_FALSE(fast_open.has_value());
    EXPECT_EQ(fast_open.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    EXPECT_LT(fast_ms, 50);

    // Unblock FUSE and verify automatic recovery + deferred cleanup.
    hf3fs_test::block_destroy = false;
    hf3fs_test::hang_wait = false;
    hf3fs_test::mount_healthy = true;

    ASSERT_TRUE(WaitUntil([&] { return adapter.IsHealthy(); },
                          std::chrono::milliseconds(2000)));
    EXPECT_GE(adapter.RecoveryEpoch(), 1u);
    EXPECT_GT(hf3fs_test::destroy_calls.load(), 0);

    // I/O succeeds after recovery with freshly rebuilt thread resources.
    auto retry_write = adapter.WriteAt(*fd, &wiov, 1, 0);
    ASSERT_TRUE(retry_write.has_value());
    EXPECT_EQ(*retry_write, payload.size());

    std::string read_back(payload.size(), '\0');
    iovec riov{read_back.data(), read_back.size()};
    auto retry_read = adapter.ReadAt(*fd, &riov, 1, 0);
    ASSERT_TRUE(retry_read.has_value());
    EXPECT_EQ(read_back, payload);

    EXPECT_TRUE(adapter.CloseFile(*fd).has_value());
    EXPECT_TRUE(adapter.Shutdown().has_value());
}

TEST_F(Hf3fsAdapterStubTest, StaleRegFdEinvalIsDeregisteredAndRetried) {
    Hf3fsAdapter adapter(/*io_wait_timeout_ms=*/100,
                         /*recovery_probe_interval_ms=*/20);
    ASSERT_TRUE(adapter.Init(tmp_->path()).has_value());

    const std::string path = tmp_->file("stale_regfd.data");
    ASSERT_TRUE(adapter.PreallocateFile(path, 4096).has_value());

    // Simulate a kernel-recycled fd whose number still has a stale entry in
    // 3FS's process-local regfds table (e.g., after a remount).
    int probe_fd = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
    ASSERT_GE(probe_fd, 0);
    ::close(probe_fd);
    hf3fs_test::SeedStaleRegisteredFd(probe_fd);

    const int deregs_before = hf3fs_test::dereg_fd_calls.load();
    auto opened = adapter.OpenFile(path);
    ASSERT_TRUE(opened.has_value());
    if (*opened == probe_fd) {
        EXPECT_GT(hf3fs_test::dereg_fd_calls.load(), deregs_before);
    }
    EXPECT_TRUE(hf3fs_test::IsFdRegistered(*opened));

    std::string payload(128, 'R');
    iovec wiov{payload.data(), payload.size()};
    ASSERT_TRUE(adapter.WriteAt(*opened, &wiov, 1, 0).has_value());
    EXPECT_TRUE(adapter.CloseFile(*opened).has_value());

    // Repeat for OpenExistingFile.
    int probe_fd2 = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
    ASSERT_GE(probe_fd2, 0);
    ::close(probe_fd2);
    hf3fs_test::SeedStaleRegisteredFd(probe_fd2);

    auto existing = adapter.OpenExistingFile(path);
    ASSERT_TRUE(existing.has_value());
    std::string read_buf(payload.size(), '\0');
    iovec riov{read_buf.data(), read_buf.size()};
    ASSERT_TRUE(adapter.ReadAt(*existing, &riov, 1, 0).has_value());
    EXPECT_EQ(read_buf, payload);

    EXPECT_TRUE(adapter.CloseFile(*existing).has_value());
    EXPECT_TRUE(adapter.Shutdown().has_value());
}

TEST_F(Hf3fsAdapterStubTest, NonMountCqeErrorDoesNotTripCircuitBreaker) {
    Hf3fsAdapter adapter(/*io_wait_timeout_ms=*/100,
                         /*recovery_probe_interval_ms=*/20);
    ASSERT_TRUE(adapter.Init(tmp_->path()).has_value());

    const std::string path = tmp_->file("enospc.data");
    ASSERT_TRUE(adapter.PreallocateFile(path, 4096).has_value());
    auto fd = adapter.OpenFile(path);
    ASSERT_TRUE(fd.has_value());

    hf3fs_test::inject_cqe_result = -ENOSPC;
    std::string payload(4096, 'E');
    iovec wiov{payload.data(), payload.size()};
    auto res = adapter.WriteAt(*fd, &wiov, 1, 0);
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(res.error(), ErrorCode::FILE_WRITE_FAIL);
    EXPECT_TRUE(adapter.IsHealthy());
    EXPECT_EQ(adapter.RecoveryEpoch(), 0u);

    hf3fs_test::inject_cqe_result = 0;
    EXPECT_TRUE(adapter.CloseFile(*fd).has_value());
    EXPECT_TRUE(adapter.Shutdown().has_value());
}

TEST_F(Hf3fsAdapterStubTest, EnvVarConfiguresIoWaitTimeout) {
    ScopedEnvVar env("MOONCAKE_DFS_HF3FS_IO_TIMEOUT_MS", "50");
    Hf3fsAdapter adapter;
    ASSERT_TRUE(adapter.Init(tmp_->path()).has_value());

    const std::string path = tmp_->file("env_timeout.data");
    ASSERT_TRUE(adapter.PreallocateFile(path, 4096).has_value());
    auto fd = adapter.OpenFile(path);
    ASSERT_TRUE(fd.has_value());

    hf3fs_test::hang_wait = true;
    hf3fs_test::mount_healthy = false;
    std::string payload(4096, 'V');
    iovec riov{payload.data(), payload.size()};
    const auto t0 = std::chrono::steady_clock::now();
    auto res = adapter.ReadAt(*fd, &riov, 1, 0);
    const auto elapsed_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - t0)
            .count();
    ASSERT_FALSE(res.has_value());
    EXPECT_EQ(res.error(), ErrorCode::FILE_READ_FAIL);
    EXPECT_LT(elapsed_ms, 1000);

    hf3fs_test::hang_wait = false;
    hf3fs_test::mount_healthy = true;
    EXPECT_TRUE(adapter.CloseFile(*fd).has_value());
    EXPECT_TRUE(adapter.Shutdown().has_value());
}

TEST_F(Hf3fsAdapterStubTest, DistributedBackendReopensCachedShardAfterRemount) {
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = tmp_->path();

    DistributedStorageConfig dist_config;
    dist_config.fsdir = tmp_->path();
    dist_config.fs_adapter_type = "hf3fs";
    dist_config.shard_count = 1;
    dist_config.shard_capacity = 1024 * 1024;
    dist_config.alignment = 4096;
    dist_config.single_tenant = true;

    // Pre-create shard file as master's ShardAllocator does.
    const std::string shard_path = tmp_->file("dfs_shard_00.data");
    {
        Hf3fsAdapter prealloc_adapter(100, 20);
        ASSERT_TRUE(prealloc_adapter.Init(tmp_->path()).has_value());
        ASSERT_TRUE(prealloc_adapter
                        .PreallocateFile(shard_path, dist_config.shard_capacity)
                        .has_value());
    }

    auto adapter =
        std::make_unique<Hf3fsAdapter>(/*io_wait_timeout_ms=*/60,
                                       /*recovery_probe_interval_ms=*/20);
    auto* raw_adapter = adapter.get();
    DistributedStorageBackend backend(file_config, dist_config,
                                      std::move(adapter));
    ASSERT_TRUE(backend.Init().has_value());

    const DistributedFSDescriptor desc1{shard_path, 0, 4096, 4096, 0};
    std::string val1(4096, 'A');
    auto w1 = backend.BatchWrite({{"k1", desc1, {{val1.data(), val1.size()}}}});
    ASSERT_EQ(w1.size(), 1u);
    ASSERT_TRUE(w1[0].has_value());
    const int regs_after_first = hf3fs_test::reg_fd_calls.load();
    const int deregs_after_first = hf3fs_test::dereg_fd_calls.load();
    EXPECT_EQ(regs_after_first, 1);

    // Simulate 3FS hang + remount.
    hf3fs_test::hang_wait = true;
    hf3fs_test::mount_healthy = false;
    const DistributedFSDescriptor desc2{shard_path, 4096, 4096, 4096, 0};
    std::string val2(4096, 'B');
    auto w_fail =
        backend.BatchWrite({{"k2", desc2, {{val2.data(), val2.size()}}}});
    ASSERT_EQ(w_fail.size(), 1u);
    ASSERT_FALSE(w_fail[0].has_value());
    EXPECT_FALSE(raw_adapter->IsHealthy());

    // Remount completes.
    hf3fs_test::hang_wait = false;
    hf3fs_test::mount_healthy = true;
    ASSERT_TRUE(WaitUntil([&] { return raw_adapter->IsHealthy(); },
                          std::chrono::milliseconds(2000)));
    EXPECT_GE(raw_adapter->RecoveryEpoch(), 1u);

    // Next BatchWrite must close/deregister the stale shard fd, reopen on the
    // remounted 3FS, and succeed.
    auto w2 = backend.BatchWrite({{"k2", desc2, {{val2.data(), val2.size()}}}});
    ASSERT_EQ(w2.size(), 1u);
    ASSERT_TRUE(w2[0].has_value());
    EXPECT_GT(hf3fs_test::dereg_fd_calls.load(), deregs_after_first);
    EXPECT_GT(hf3fs_test::reg_fd_calls.load(), regs_after_first);

    std::string out2(4096, '\0');
    auto r2 = backend.BatchRead({{"k2", desc2, {{out2.data(), out2.size()}}}});
    ASSERT_EQ(r2.size(), 1u);
    ASSERT_TRUE(r2[0].has_value());
    EXPECT_EQ(out2, val2);
}

TEST_F(Hf3fsAdapterStubTest, ConcurrentWorkersRecoverCleanlyAfterRemount) {
    Hf3fsAdapter adapter(/*io_wait_timeout_ms=*/50,
                         /*recovery_probe_interval_ms=*/15);
    ASSERT_TRUE(adapter.Init(tmp_->path()).has_value());
    const std::string path = tmp_->file("concurrent.data");
    ASSERT_TRUE(adapter.PreallocateFile(path, 65536).has_value());
    auto fd = adapter.OpenFile(path);
    ASSERT_TRUE(fd.has_value());

    auto run_workers = [&](char ch) {
        std::vector<std::thread> threads;
        std::atomic<int> ok{0};
        for (int i = 0; i < 4; ++i) {
            threads.emplace_back([&, i] {
                std::string data(4096, static_cast<char>(ch + i));
                iovec wiov{data.data(), data.size()};
                auto w = adapter.WriteAt(*fd, &wiov, 1, i * 4096);
                if (w.has_value()) {
                    std::string rd(4096, '\0');
                    iovec riov{rd.data(), rd.size()};
                    auto r = adapter.ReadAt(*fd, &riov, 1, i * 4096);
                    if (r.has_value() && rd == data) ++ok;
                }
            });
        }
        for (auto& t : threads) t.join();
        return ok.load();
    };
    EXPECT_EQ(run_workers('A'), 4);

    hf3fs_test::hang_wait = true;
    hf3fs_test::mount_healthy = false;
    EXPECT_EQ(run_workers('B'), 0);
    EXPECT_FALSE(adapter.IsHealthy());

    hf3fs_test::hang_wait = false;
    hf3fs_test::mount_healthy = true;
    ASSERT_TRUE(WaitUntil([&] { return adapter.IsHealthy(); },
                          std::chrono::milliseconds(2000)));
    EXPECT_EQ(run_workers('C'), 4);

    EXPECT_TRUE(adapter.CloseFile(*fd).has_value());
    EXPECT_TRUE(adapter.Shutdown().has_value());
}

}  // namespace
}  // namespace mooncake::test
