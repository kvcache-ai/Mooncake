#include <fcntl.h>
#include <gtest/gtest.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <barrier>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <functional>
#include <future>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "replica.h"
#include "storage/distributed/shard_allocator.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/posix_fs_adapter.h"
#include "storage_backend.h"

namespace mooncake::test {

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

class EnvGuard {
   public:
    EnvGuard() {
        Save("MOONCAKE_DFS_FS_ADAPTER");
        Save("MOONCAKE_DISTRIBUTED_FS_TYPE");
        Save("MOONCAKE_DFS_EVICTION_ENABLED");
        Save("MOONCAKE_DFS_EVICTION_HIGH_WATERMARK");
        Save("MOONCAKE_DFS_EVICTION_LOW_WATERMARK");
        Save("MOONCAKE_DFS_DEFERRED_FREE_SECONDS");
        Save("MOONCAKE_DFS_EVICTION_CHECK_INTERVAL");
        Save("MOONCAKE_DFS_ROOT_DIR");
        Save("MOONCAKE_DFS_SHARD_COUNT");
        Save("MOONCAKE_DFS_SHARD_CAPACITY");
        Save("MOONCAKE_DFS_ALIGNMENT");
        Save("MOONCAKE_DFS_SINGLE_TENANT");
        Save("MOONCAKE_DFS_READ_THREADS");
        Save("MOONCAKE_DFS_POSIX_O_DIRECT");
    }

    ~EnvGuard() {
        for (const auto& [key, value] : saved_) {
            if (value.has_value()) {
                ::setenv(key.c_str(), value->c_str(), 1);
            } else {
                ::unsetenv(key.c_str());
            }
        }
    }

    void Set(const char* key, const char* value) { ::setenv(key, value, 1); }

   private:
    void Save(const std::string& key) {
        const char* value = ::getenv(key.c_str());
        if (value) {
            saved_.push_back({key, std::string(value)});
        } else {
            saved_.push_back({key, std::nullopt});
        }
    }

    std::vector<std::pair<std::string, std::optional<std::string>>> saved_;
};

class AlignedBuffer {
   public:
    explicit AlignedBuffer(size_t size, size_t alignment = 4096) : size_(size) {
        void* ptr = nullptr;
        if (::posix_memalign(&ptr, alignment, size) != 0) ptr = nullptr;
        ptr_ = static_cast<char*>(ptr);
    }

    ~AlignedBuffer() { std::free(ptr_); }

    AlignedBuffer(const AlignedBuffer&) = delete;
    AlignedBuffer& operator=(const AlignedBuffer&) = delete;

    char* data() { return ptr_; }
    const char* data() const { return ptr_; }
    size_t size() const { return size_; }

    void Fill(char value) { std::memset(ptr_, value, size_); }

   private:
    char* ptr_ = nullptr;
    size_t size_ = 0;
};

void ConfigurePosixDfs(EnvGuard& env) {
    env.Set("MOONCAKE_DFS_FS_ADAPTER", "posix");
    env.Set("MOONCAKE_DFS_SINGLE_TENANT", "1");
    env.Set("MOONCAKE_DFS_EVICTION_ENABLED", "0");
    env.Set("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
}

// Small-shard tests use objects that reserve two 4 KiB pages, so a few of
// them fill a shard and cross the eviction watermarks.
constexpr uint64_t kTwoPageObject = 8 * 1024;

DistributedStorageConfig MakeAllocatorConfig(const std::string& mount_path,
                                             int shard_count,
                                             uint64_t shard_capacity,
                                             uint64_t alignment) {
    auto config = DistributedStorageConfig::FromEnvironment();
    config.fsdir = mount_path;
    config.shard_count = shard_count;
    config.shard_capacity = shard_capacity;
    config.alignment = alignment;
    return config;
}

std::vector<ShardAllocator::EvictionCandidate> PrepareAndCommitPreparedEviction(
    ShardAllocator& allocator) {
    auto pending = allocator.PrepareEviction();
    auto candidates = pending.Candidates();
    allocator.CommitPreparedEviction(std::move(pending));
    return candidates;
}

class FsAdapterFdTest : public ::testing::Test {
   protected:
    void SetUp() override {
        tmp_ = std::make_unique<TempDir>("dfs_fd_test");
        adapter_ = std::make_unique<PosixFsAdapter>();
        ASSERT_TRUE(adapter_->Init(tmp_->path()).has_value());
    }

    void TearDown() override {
        adapter_.reset();
        tmp_.reset();
    }

    std::unique_ptr<TempDir> tmp_;
    std::unique_ptr<PosixFsAdapter> adapter_;
};

TEST_F(FsAdapterFdTest, OpenClose) {
    auto pre = adapter_->PreallocateFile(tmp_->file("shard0.data"), 4096);
    ASSERT_TRUE(pre.has_value());

    auto fd = adapter_->OpenFile(tmp_->file("shard0.data"));
    ASSERT_TRUE(fd.has_value());
    EXPECT_GE(*fd, 0);

    auto close = adapter_->CloseFile(*fd);
    EXPECT_TRUE(close.has_value());
}

TEST_F(FsAdapterFdTest, WriteAtReadAt) {
    ASSERT_TRUE(
        adapter_->PreallocateFile(tmp_->file("shard0.data"), 4096).has_value());
    auto fd = adapter_->OpenFile(tmp_->file("shard0.data"));
    ASSERT_TRUE(fd.has_value());

    char write_buf[128];
    std::memset(write_buf, 'A', sizeof(write_buf));
    iovec wiov{write_buf, sizeof(write_buf)};
    auto written = adapter_->WriteAt(*fd, &wiov, 1, 100);
    ASSERT_TRUE(written.has_value());
    EXPECT_EQ(*written, sizeof(write_buf));

    char read_buf[128] = {};
    iovec riov{read_buf, sizeof(read_buf)};
    auto read = adapter_->ReadAt(*fd, &riov, 1, 100);
    ASSERT_TRUE(read.has_value());
    EXPECT_EQ(*read, sizeof(read_buf));
    EXPECT_EQ(std::memcmp(write_buf, read_buf, sizeof(write_buf)), 0);

    adapter_->CloseFile(*fd);
}

TEST_F(FsAdapterFdTest, MultiIovWriteRead) {
    constexpr size_t total = 8192;
    ASSERT_TRUE(adapter_->PreallocateFile(tmp_->file("shard_multi.data"), total)
                    .has_value());
    auto fd = adapter_->OpenFile(tmp_->file("shard_multi.data"));
    ASSERT_TRUE(fd.has_value());

    char w0[2048], w1[3072], w2[3072];
    std::memset(w0, 'A', sizeof(w0));
    std::memset(w1, 'B', sizeof(w1));
    std::memset(w2, 'C', sizeof(w2));
    iovec wiovs[3] = {
        {w0, sizeof(w0)},
        {w1, sizeof(w1)},
        {w2, sizeof(w2)},
    };
    auto written = adapter_->WriteAt(*fd, wiovs, 3, 0);
    ASSERT_TRUE(written.has_value());
    EXPECT_EQ(*written, total);

    char r0[2048] = {}, r1[3072] = {}, r2[3072] = {};
    iovec riovs[3] = {
        {r0, sizeof(r0)},
        {r1, sizeof(r1)},
        {r2, sizeof(r2)},
    };
    auto read = adapter_->ReadAt(*fd, riovs, 3, 0);
    ASSERT_TRUE(read.has_value());
    EXPECT_EQ(*read, total);
    EXPECT_EQ(std::memcmp(w0, r0, sizeof(w0)), 0);
    EXPECT_EQ(std::memcmp(w1, r1, sizeof(w1)), 0);
    EXPECT_EQ(std::memcmp(w2, r2, sizeof(w2)), 0);

    adapter_->CloseFile(*fd);
}

TEST_F(FsAdapterFdTest, MultiIovPartialReadAndUnalignedAccess) {
    constexpr size_t total = 8192;
    ASSERT_TRUE(
        adapter_->PreallocateFile(tmp_->file("shard_partial.data"), total)
            .has_value());
    auto fd = adapter_->OpenFile(tmp_->file("shard_partial.data"));
    ASSERT_TRUE(fd.has_value());

    std::string write_data(total, 'X');
    iovec wiov{write_data.data(), write_data.size()};
    ASSERT_TRUE(adapter_->WriteAt(*fd, &wiov, 1, 0).has_value());

    char read_buf[3072] = {};
    iovec riov{read_buf, sizeof(read_buf)};
    auto read = adapter_->ReadAt(*fd, &riov, 1, 2048);
    ASSERT_TRUE(read.has_value());
    EXPECT_EQ(*read, sizeof(read_buf));
    EXPECT_EQ(std::memcmp(read_buf, write_data.data() + 2048, sizeof(read_buf)),
              0);

    char wbuf[63];
    std::memset(wbuf, 'Y', sizeof(wbuf));
    iovec unaligned_wiov{wbuf, sizeof(wbuf)};
    auto written = adapter_->WriteAt(*fd, &unaligned_wiov, 1, 101);
    ASSERT_TRUE(written.has_value());
    EXPECT_EQ(*written, sizeof(wbuf));

    char rbuf[63] = {};
    iovec unaligned_riov{rbuf, sizeof(rbuf)};
    read = adapter_->ReadAt(*fd, &unaligned_riov, 1, 101);
    ASSERT_TRUE(read.has_value());
    EXPECT_EQ(*read, sizeof(rbuf));
    EXPECT_EQ(std::memcmp(wbuf, rbuf, sizeof(wbuf)), 0);

    char beyond[64] = {};
    iovec beyond_iov{beyond, sizeof(beyond)};
    auto beyond_read = adapter_->ReadAt(*fd, &beyond_iov, 1, 1ULL << 30);
    ASSERT_TRUE(beyond_read.has_value());
    EXPECT_EQ(*beyond_read, 0);

    adapter_->CloseFile(*fd);
}

TEST_F(FsAdapterFdTest, PreallocateLargeSparseFile) {
    constexpr uint64_t size = 4ULL * 1024 * 1024 * 1024;
    ASSERT_TRUE(adapter_->PreallocateFile(tmp_->file("shard_large.data"), size)
                    .has_value());

    struct stat st;
    ASSERT_EQ(::stat(tmp_->file("shard_large.data").c_str(), &st), 0);
    EXPECT_EQ(static_cast<uint64_t>(st.st_size), size);
    EXPECT_LT(static_cast<uint64_t>(st.st_blocks) * 512, size / 1000);

    auto fd = adapter_->OpenFile(tmp_->file("shard_large.data"));
    ASSERT_TRUE(fd.has_value());
    char wbuf[4096];
    std::memset(wbuf, 'L', sizeof(wbuf));
    iovec wiov{wbuf, sizeof(wbuf)};
    auto written = adapter_->WriteAt(*fd, &wiov, 1, 3ULL * 1024 * 1024 * 1024);
    ASSERT_TRUE(written.has_value());
    EXPECT_EQ(*written, sizeof(wbuf));

    char rbuf[4096] = {};
    iovec riov{rbuf, sizeof(rbuf)};
    auto read = adapter_->ReadAt(*fd, &riov, 1, 3ULL * 1024 * 1024 * 1024);
    ASSERT_TRUE(read.has_value());
    EXPECT_EQ(*read, sizeof(rbuf));
    EXPECT_EQ(std::memcmp(wbuf, rbuf, sizeof(wbuf)), 0);

    adapter_->CloseFile(*fd);
}

TEST(ShardAllocatorTest, AllocateFreeAndFormatShardIdx) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    TempDir tmp("dfs_alloc");

    ShardAllocator alloc;
    ASSERT_TRUE(
        alloc.Init(MakeAllocatorConfig(tmp.path(), 4, 1024 * 1024, 4096)));

    auto desc = alloc.Allocate("key1", 100);
    ASSERT_TRUE(desc.has_value());
    EXPECT_EQ(desc->aligned_size, 4096);
    EXPECT_GE(desc->shard_idx, 0);
    EXPECT_LT(desc->shard_idx, 4);
    EXPECT_EQ(desc->offset % 4096, 0);

    alloc.Free(desc->offset, desc->aligned_size, desc->shard_idx, "key1");
    auto desc2 = alloc.Allocate("key2", 100);
    EXPECT_TRUE(desc2.has_value());

    EXPECT_EQ(ShardAllocator::FormatShardIdx(0, 64), "00");
    EXPECT_EQ(ShardAllocator::FormatShardIdx(9, 64), "09");
    EXPECT_EQ(ShardAllocator::FormatShardIdx(10, 64), "10");
    EXPECT_EQ(ShardAllocator::FormatShardIdx(63, 64), "63");
    EXPECT_EQ(ShardAllocator::FormatShardIdx(100, 1000), "100");
}

TEST(ShardAllocatorTest, InitReturnsSpecificErrors) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    TempDir tmp("dfs_init_error");

    DistributedStorageConfig invalid_config =
        MakeAllocatorConfig(tmp.path(), 1, 1024 * 1024, 3);
    ShardAllocator invalid_allocator;
    auto invalid_result = invalid_allocator.Init(invalid_config);
    ASSERT_FALSE(invalid_result);
    EXPECT_EQ(invalid_result.error(), ErrorCode::INVALID_PARAMS);

    const std::string file_path = tmp.file("not_a_directory");
    const int fd = ::open(file_path.c_str(), O_CREAT | O_WRONLY, 0600);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(::close(fd), 0);

    DistributedStorageConfig file_error_config =
        MakeAllocatorConfig(file_path, 1, 1024 * 1024, 4096);
    ShardAllocator file_error_allocator;
    auto file_error_result = file_error_allocator.Init(file_error_config);
    ASSERT_FALSE(file_error_result);
    EXPECT_EQ(file_error_result.error(), ErrorCode::FILE_WRITE_FAIL);
}

TEST(ShardAllocatorTest, AllocateReservesOnlyAlignedSize) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    TempDir tmp("dfs_alloc_exact_fit");

    ShardAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeAllocatorConfig(tmp.path(), 1, 8 * 1024, 4096)));

    auto first = alloc.Allocate("key1", 100);
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(first->aligned_size, 4096);
    EXPECT_EQ(first->offset, 0);
    auto second = alloc.Allocate("key2", 100);
    ASSERT_TRUE(second.has_value());
    EXPECT_EQ(second->offset, 4096);
    EXPECT_EQ(alloc.GetUsedBytes(), 8 * 1024);

    auto exhausted = alloc.Allocate("key3", 100);
    EXPECT_FALSE(exhausted.has_value());
    EXPECT_EQ(exhausted.error(), ErrorCode::NO_AVAILABLE_HANDLE);

    alloc.Free(first->offset, first->aligned_size, first->shard_idx, "key1");
    auto after_free = alloc.Allocate("key4", 100);
    ASSERT_TRUE(after_free.has_value());
    EXPECT_EQ(after_free->offset, 0);

    // A payload whose aligned size equals the whole shard fits exactly.
    TempDir whole_tmp("dfs_alloc_whole_shard");
    ShardAllocator whole;
    ASSERT_TRUE(
        whole.Init(MakeAllocatorConfig(whole_tmp.path(), 1, 8 * 1024, 4096)));
    auto full = whole.Allocate("full", 8 * 1024 - 1);
    ASSERT_TRUE(full.has_value());
    EXPECT_EQ(full->offset, 0);
    EXPECT_EQ(full->aligned_size, 8 * 1024);
    auto too_large = whole.Allocate("too_large", 8 * 1024 + 1);
    EXPECT_FALSE(too_large.has_value());
}

TEST(ShardAllocatorTest, MegabytePayloadsPackWithoutAlignmentHeadroom) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    constexpr uint64_t kMiB = 1024 * 1024;
    constexpr uint64_t kShardCapacity = 32 * kMiB;

    struct Case {
        uint64_t size;
        uint64_t reserved;
        size_t count;
    };
    // Reservations follow the allocator's size classes (eight per power of
    // two), so only payloads off a class boundary reserve extra bytes.
    const std::vector<Case> cases{
        {kMiB, kMiB, 32},
        {kMiB + 1, kMiB + kMiB / 8, 28},
        {kMiB + kMiB / 2, kMiB + kMiB / 2, 21},
        {2 * kMiB, 2 * kMiB, 16},
        {3 * kMiB - 123, 3 * kMiB, 10},
        {4 * kMiB, 4 * kMiB, 8},
        {8 * kMiB, 8 * kMiB, 4},
    };

    for (const auto& c : cases) {
        SCOPED_TRACE("size=" + std::to_string(c.size));
        TempDir tmp("dfs_alloc_mib");
        ShardAllocator alloc;
        ASSERT_TRUE(alloc.Init(
            MakeAllocatorConfig(tmp.path(), 1, kShardCapacity, 4096)));
        FileStorageConfig file_config;
        file_config.storage_backend_type = StorageBackendType::kDistributed;
        file_config.storage_filepath = tmp.path();
        DistributedStorageBackend client(
            file_config,
            MakeAllocatorConfig(tmp.path(), 1, kShardCapacity, 4096),
            std::make_unique<PosixFsAdapter>());
        ASSERT_TRUE(client.Init());

        std::vector<DistributedFSDescriptor> descs;
        while (true) {
            auto desc =
                alloc.Allocate("k" + std::to_string(descs.size()), c.size);
            if (!desc) {
                EXPECT_EQ(desc.error(), ErrorCode::NO_AVAILABLE_HANDLE);
                break;
            }
            EXPECT_EQ(desc->offset % 4096, 0);
            EXPECT_EQ(desc->offset, descs.size() * c.reserved);
            descs.push_back(*desc);
        }
        ASSERT_EQ(descs.size(), c.count);
        EXPECT_EQ(alloc.GetUsedBytes(), c.count * c.reserved);

        // Write a distinct pattern into every object, then read all of them
        // back: overlapping extents would clobber a neighbour's bytes.
        std::vector<std::string> values;
        for (size_t i = 0; i < descs.size(); ++i) {
            values.emplace_back(c.size, static_cast<char>('a' + i % 26));
            values.back().back() = static_cast<char>('A' + i % 26);
            auto writes =
                client.BatchWrite({{"k" + std::to_string(i),
                                    descs[i],
                                    {{values[i].data(), values[i].size()}}}});
            ASSERT_EQ(writes.size(), 1);
            ASSERT_TRUE(writes[0]) << "write " << i;
        }
        for (size_t i = 0; i < descs.size(); ++i) {
            std::string output(c.size, '\0');
            auto reads = client.BatchRead({{"k" + std::to_string(i),
                                            descs[i],
                                            {{output.data(), output.size()}}}});
            ASSERT_EQ(reads.size(), 1);
            ASSERT_TRUE(reads[0]) << "read " << i;
            EXPECT_TRUE(output == values[i]) << "readback mismatch " << i;
        }
    }
}

TEST(ShardAllocatorTest, MixedMegabytePayloadsStayAlignedAcrossReuse) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    constexpr uint64_t kMiB = 1024 * 1024;
    const std::vector<uint64_t> sizes{kMiB,         kMiB + 1, kMiB + kMiB / 3,
                                      2 * kMiB - 7, 3 * kMiB, 5 * kMiB + 4097,
                                      7 * kMiB / 2};

    for (uint64_t alignment : {uint64_t{4096}, uint64_t{64 * 1024}, kMiB}) {
        SCOPED_TRACE("alignment=" + std::to_string(alignment));
        TempDir tmp("dfs_alloc_mixed_mib");
        ShardAllocator alloc;
        ASSERT_TRUE(alloc.Init(
            MakeAllocatorConfig(tmp.path(), 1, 256 * kMiB, alignment)));

        std::map<uint64_t, std::pair<std::string, DistributedFSDescriptor>>
            live;
        auto check_live = [&]() {
            uint64_t previous_end = 0;
            for (const auto& [offset, entry] : live) {
                const auto& desc = entry.second;
                EXPECT_EQ(offset % alignment, 0);
                EXPECT_GE(offset, previous_end);
                previous_end = offset + desc.aligned_size;
                EXPECT_LE(previous_end, 256 * kMiB);
            }
        };

        for (int round = 0; round < 4; ++round) {
            size_t allocated = 0;
            for (size_t i = 0;; ++i) {
                const std::string key =
                    "r" + std::to_string(round) + "_" + std::to_string(i);
                auto desc = alloc.Allocate(key, sizes[i % sizes.size()]);
                if (!desc) break;
                ASSERT_TRUE(
                    live.emplace(desc->offset, std::make_pair(key, *desc))
                        .second);
                ++allocated;
            }
            EXPECT_GT(allocated, round == 0 ? 50u : 10u);
            check_live();
            // Free every other live object to create aligned holes of mixed
            // sizes, which the next round refills.
            bool drop = true;
            for (auto it = live.begin(); it != live.end();) {
                if (drop) {
                    const auto& [key, desc] = it->second;
                    alloc.Free(key, desc);
                    it = live.erase(it);
                } else {
                    ++it;
                }
                drop = !drop;
            }
        }
        check_live();
    }
}

TEST(ShardAllocatorTest, ExhaustionAndEviction) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    env.Set("MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", "0.5");
    env.Set("MOONCAKE_DFS_EVICTION_LOW_WATERMARK", "0.25");
    TempDir tmp("dfs_exhaust");

    ShardAllocator alloc;
    ASSERT_TRUE(
        alloc.Init(MakeAllocatorConfig(tmp.path(), 1, 32 * 1024, 4096)));

    std::vector<DistributedFSDescriptor> descs;
    for (int i = 0; i < 4; ++i) {
        auto desc = alloc.Allocate("k" + std::to_string(i), kTwoPageObject);
        ASSERT_TRUE(desc.has_value()) << "allocation " << i;
        alloc.UpdateAccess("k" + std::to_string(i), desc->shard_idx,
                           desc->offset);
        descs.push_back(*desc);
    }

    auto exhausted = alloc.Allocate("k_exhausted", kTwoPageObject);
    EXPECT_FALSE(exhausted.has_value());
    EXPECT_EQ(exhausted.error(), ErrorCode::NO_AVAILABLE_HANDLE);

    auto pending = alloc.PrepareEviction();
    auto evicted = pending.Candidates();
    ASSERT_FALSE(evicted.empty());
    EXPECT_EQ(evicted.front().key, "k0");

    // Prepare only reserves candidates; their extents are not reusable until
    // the master accepts and commits the transaction.
    auto before_commit = alloc.Allocate("k_before_commit", kTwoPageObject);
    EXPECT_FALSE(before_commit.has_value());

    alloc.CommitPreparedEviction(std::move(pending));

    auto after_evict = alloc.Allocate("k_after_evict", kTwoPageObject);
    EXPECT_TRUE(after_evict.has_value());
}

TEST(ShardAllocatorTest, RestorePreparedEvictionPreservesCandidateOrder) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    env.Set("MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", "0.9");
    env.Set("MOONCAKE_DFS_EVICTION_LOW_WATERMARK", "0.7");
    TempDir tmp("dfs_abort_eviction");

    ShardAllocator alloc;
    ASSERT_TRUE(
        alloc.Init(MakeAllocatorConfig(tmp.path(), 1, 32 * 1024, 4096)));

    for (int i = 0; i < 4; ++i) {
        const std::string key = "k" + std::to_string(i);
        auto desc = alloc.Allocate(key, kTwoPageObject);
        ASSERT_TRUE(desc.has_value()) << "allocation " << i;
        alloc.UpdateAccess(key, desc->shard_idx, desc->offset);
    }

    auto pending = alloc.PrepareEviction();
    ASSERT_EQ(pending.Candidates().size(), 2);
    EXPECT_EQ(pending.Candidates()[0].key, "k0");
    EXPECT_EQ(pending.Candidates()[1].key, "k1");
    alloc.RestorePreparedEviction(std::move(pending));

    auto retry = alloc.PrepareEviction();
    ASSERT_EQ(retry.Candidates().size(), 2);
    EXPECT_EQ(retry.Candidates()[0].key, "k0");
    EXPECT_EQ(retry.Candidates()[1].key, "k1");
    alloc.RestorePreparedEviction(std::move(retry));
}

TEST(ShardAllocatorTest, PartialResolutionContinuesToLowWatermark) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    env.Set("MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", "0.9");
    env.Set("MOONCAKE_DFS_EVICTION_LOW_WATERMARK", "0.7");
    TempDir tmp("dfs_partial_eviction");

    ShardAllocator alloc;
    ASSERT_TRUE(
        alloc.Init(MakeAllocatorConfig(tmp.path(), 1, 32 * 1024, 4096)));

    std::vector<DistributedFSDescriptor> descs;
    for (int i = 0; i < 4; ++i) {
        const std::string key = "k" + std::to_string(i);
        auto desc = alloc.Allocate(key, kTwoPageObject);
        ASSERT_TRUE(desc.has_value()) << "allocation " << i;
        alloc.UpdateAccess(key, desc->shard_idx, desc->offset);
        descs.push_back(*desc);
    }

    auto pending = alloc.PrepareEviction();
    ASSERT_EQ(pending.Candidates().size(), 2);
    EXPECT_EQ(pending.Candidates()[0].key, "k0");
    EXPECT_EQ(pending.Candidates()[1].key, "k1");

    alloc.ResolvePreparedEviction(std::move(pending), {true, false});
    alloc.UpdateAccess("k1", descs[1].shard_idx, descs[1].offset);

    // Accepting only k0 drops usage below the high watermark but not the low
    // watermark. The same active eviction cycle must therefore continue and
    // reach k2 behind the restored, protected k1.
    auto continuation = alloc.PrepareEviction();
    ASSERT_EQ(continuation.Candidates().size(), 1);
    EXPECT_EQ(continuation.Candidates().front().key, "k2");
    alloc.CommitPreparedEviction(std::move(continuation));

    auto complete = alloc.PrepareEviction();
    EXPECT_TRUE(complete.Empty());
}

TEST(ShardAllocatorTest, EvictionCountsPendingFreeTowardWatermarks) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    env.Set("MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", "0.9");
    env.Set("MOONCAKE_DFS_EVICTION_LOW_WATERMARK", "0.7");
    env.Set("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "30");
    TempDir tmp("dfs_pending_watermark");

    ShardAllocator alloc;
    ASSERT_TRUE(
        alloc.Init(MakeAllocatorConfig(tmp.path(), 1, 32 * 1024, 4096)));

    for (int i = 0; i < 4; ++i) {
        const std::string key = "k" + std::to_string(i);
        auto desc = alloc.Allocate(key, kTwoPageObject);
        ASSERT_TRUE(desc.has_value()) << "allocation " << i;
        alloc.UpdateAccess(key, desc->shard_idx, desc->offset);
    }

    auto evicted = PrepareAndCommitPreparedEviction(alloc);
    ASSERT_EQ(evicted.size(), 2);
    EXPECT_EQ(evicted[0].key, "k0");
    EXPECT_EQ(evicted[1].key, "k1");

    auto repeated = PrepareAndCommitPreparedEviction(alloc);
    EXPECT_TRUE(repeated.empty());

    auto before_release = alloc.Allocate("k_before_release", kTwoPageObject);
    EXPECT_FALSE(before_release.has_value());
    EXPECT_EQ(before_release.error(), ErrorCode::NO_AVAILABLE_HANDLE);
}

TEST(ShardAllocatorTest, FreeRemovesLruEntryBeforeOffsetReuse) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    TempDir tmp("dfs_free_lru_reuse");

    ShardAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeAllocatorConfig(tmp.path(), 1, 8 * 1024, 4096)));

    auto desc_a = alloc.Allocate("A", kTwoPageObject);
    ASSERT_TRUE(desc_a.has_value());
    alloc.UpdateAccess("A", desc_a->shard_idx, desc_a->offset);

    alloc.Free(desc_a->offset, desc_a->aligned_size, desc_a->shard_idx, "A");

    auto desc_b = alloc.Allocate("B", kTwoPageObject);
    ASSERT_TRUE(desc_b.has_value());
    ASSERT_EQ(desc_b->offset, desc_a->offset);
    alloc.UpdateAccess("B", desc_b->shard_idx, desc_b->offset);

    auto evicted = PrepareAndCommitPreparedEviction(alloc);
    ASSERT_EQ(evicted.size(), 1);
    EXPECT_EQ(evicted.front().key, "B");
}

TEST(ShardAllocatorTest, LruIndexOutlivesCallerKeys) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    env.Set("MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", "0.9");
    env.Set("MOONCAKE_DFS_EVICTION_LOW_WATERMARK", "0.7");
    TempDir tmp("dfs_lru_long_keys");

    ShardAllocator alloc;
    ASSERT_TRUE(
        alloc.Init(MakeAllocatorConfig(tmp.path(), 1, 32 * 1024, 4096)));

    // Keys longer than the small-string buffer live on the heap, so a view
    // into a destroyed caller string would be caught by ASan.
    auto long_key = [](int i) {
        return std::string(64, 'k') + std::to_string(i);
    };
    std::vector<DistributedFSDescriptor> descs;
    for (int i = 0; i < 4; ++i) {
        auto desc = alloc.Allocate(long_key(i), 8192);
        ASSERT_TRUE(desc.has_value()) << "allocation " << i;
        alloc.UpdateAccess(long_key(i), desc->shard_idx, desc->offset);
        descs.push_back(*desc);
    }

    // Restore explicitly, by PendingEviction destruction, and by rejecting
    // every candidate; each path re-inserts the keys into the index.
    auto initial = alloc.PrepareEviction();
    ASSERT_EQ(initial.Candidates().size(), 2u);
    alloc.RestorePreparedEviction(std::move(initial));
    {
        auto dropped = alloc.PrepareEviction();
    }
    alloc.ResolvePreparedEviction(alloc.PrepareEviction(), {false, false});

    alloc.Free(descs[0].offset, descs[0].aligned_size, descs[0].shard_idx,
               long_key(0));

    auto pending = alloc.PrepareEviction();
    ASSERT_FALSE(pending.Empty());
    EXPECT_EQ(pending.Candidates().front().key, long_key(1));
    alloc.CommitPreparedEviction(std::move(pending));
}

TEST(ShardAllocatorTest, StaleFreeDoesNotReleaseReusedOffset) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    TempDir tmp("dfs_stale_free");

    ShardAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeAllocatorConfig(tmp.path(), 1, 8 * 1024, 4096)));

    auto desc_a = alloc.Allocate("A", kTwoPageObject);
    ASSERT_TRUE(desc_a.has_value());
    alloc.UpdateAccess("A", desc_a->shard_idx, desc_a->offset);

    alloc.Free(desc_a->offset, desc_a->aligned_size, desc_a->shard_idx, "A");

    auto desc_b = alloc.Allocate("B", kTwoPageObject);
    ASSERT_TRUE(desc_b.has_value());
    ASSERT_EQ(desc_b->offset, desc_a->offset);
    alloc.UpdateAccess("B", desc_b->shard_idx, desc_b->offset);

    alloc.Free(desc_a->offset, desc_a->aligned_size, desc_a->shard_idx, "A");

    auto evicted = PrepareAndCommitPreparedEviction(alloc);
    ASSERT_EQ(evicted.size(), 1);
    EXPECT_EQ(evicted.front().key, "B");
}

TEST(ShardAllocatorTest, ConcurrentAllocate) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    TempDir tmp("dfs_concurrent");

    ShardAllocator alloc;
    ASSERT_TRUE(
        alloc.Init(MakeAllocatorConfig(tmp.path(), 4, 128 * 1024, 4096)));

    constexpr int kThreadCount = 32;
    std::vector<std::thread> threads;
    std::atomic<int> success_count{0};
    std::atomic<int> fail_count{0};
    for (int i = 0; i < kThreadCount; ++i) {
        threads.emplace_back([&alloc, &success_count, &fail_count, i]() {
            std::string key = "key_" + std::to_string(i);
            auto desc = alloc.Allocate(key, 100);
            if (desc.has_value()) {
                success_count++;
                alloc.UpdateAccess(key, desc->shard_idx, desc->offset);
                alloc.Free(desc->offset, desc->aligned_size, desc->shard_idx,
                           key);
            } else {
                fail_count++;
            }
        });
    }
    for (auto& thread : threads) thread.join();

    EXPECT_EQ(success_count.load(), kThreadCount);
    EXPECT_EQ(fail_count.load(), 0);
}

TEST(ShardAllocatorTest, ExpansionValidatesCountAndUsesEmptyShards) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    TempDir tmp("dfs_expand_capacity");
    ShardAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeAllocatorConfig(tmp.path(), 1, 8192, 4096)));
    auto old = alloc.Allocate("old", kTwoPageObject);
    ASSERT_TRUE(old);
    ASSERT_FALSE(alloc.Allocate("full", kTwoPageObject));

    for (int count : {-1, 0}) {
        auto result = alloc.ExpandShards(count);
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    auto unchanged = alloc.ExpandShards(1);
    ASSERT_TRUE(unchanged);
    EXPECT_EQ(*unchanged, 1);
    auto expanded = alloc.ExpandShards(2);
    ASSERT_TRUE(expanded);
    EXPECT_EQ(*expanded, 2);
    EXPECT_EQ(alloc.GetShardCount(), 2);
    // GetFileCount reports the shard file count in shard mode.
    EXPECT_EQ(alloc.GetFileCount(), 2u);
    ASSERT_TRUE(alloc.ExpandShards(2));
    auto shrink = alloc.ExpandShards(1);
    ASSERT_FALSE(shrink);
    EXPECT_EQ(shrink.error(), ErrorCode::INVALID_PARAMS);

    // This key still prefers the full original shard. Expansion must provide
    // usable capacity even when hashing does not select the new shard.
    std::string key;
    for (int i = 0; i < 1000; ++i) {
        key = "fallback_" + std::to_string(i);
        if (std::hash<std::string>{}(key) % 2 == 0) break;
    }
    ASSERT_EQ(std::hash<std::string>{}(key) % 2, 0);
    auto added = alloc.Allocate(key, kTwoPageObject);
    ASSERT_TRUE(added);
    EXPECT_EQ(added->shard_idx, 1);
    alloc.Free(old->offset, old->aligned_size, old->shard_idx, "old");
    alloc.Free(added->offset, added->aligned_size, added->shard_idx, key);
}

TEST(ShardAllocatorTest, ExpansionPreservesLegacyPathsAndRestartsLayout) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    TempDir tmp("dfs_expand_legacy");
    // Seed the legacy padded layout rather than relying on how new roots are
    // named after this change. Crossing 100 must never rename these files.
    PosixFsAdapter adapter;
    ASSERT_TRUE(adapter.Init(tmp.path()));
    for (int i = 0; i < 100; ++i) {
        const auto path = tmp.file(
            "dfs_shard_" + ShardAllocator::FormatShardIdx(i, 100) + ".data");
        ASSERT_TRUE(adapter.PreallocateFile(path, 8192));
    }
    std::string old_path;
    {
        ShardAllocator alloc;
        ASSERT_TRUE(
            alloc.Init(MakeAllocatorConfig(tmp.path(), 100, 8192, 4096)));
        auto old = alloc.Allocate("preserved", 100);
        ASSERT_TRUE(old);
        old_path = old->file_path;
        const int fd = ::open(old_path.c_str(), O_WRONLY);
        ASSERT_GE(fd, 0);
        const char marker = 'P';
        EXPECT_EQ(::pwrite(fd, &marker, 1, old->offset), 1);
        EXPECT_EQ(::close(fd), 0);
        ASSERT_TRUE(alloc.ExpandShards(101));
        EXPECT_EQ(alloc.GetShardCount(), 101);
        EXPECT_TRUE(std::filesystem::exists(old_path));
        char readback = 0;
        const int read_fd = ::open(old_path.c_str(), O_RDONLY);
        ASSERT_GE(read_fd, 0);
        EXPECT_EQ(::pread(read_fd, &readback, 1, old->offset), 1);
        EXPECT_EQ(::close(read_fd), 0);
        EXPECT_EQ(readback, marker);
    }
    // Only the shard layout is recovered. This deliberately makes no claim
    // about recovering the previous object's allocation or Master metadata.
    ShardAllocator restarted;
    ASSERT_TRUE(restarted.Init(MakeAllocatorConfig(tmp.path(), 2, 8192, 4096)));
    EXPECT_EQ(restarted.GetShardCount(), 101);
    EXPECT_TRUE(std::filesystem::exists(old_path));
}

TEST(ShardAllocatorTest, ExpansionRetainsPaddedLegacyShardDescriptors) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    TempDir tmp("dfs_expand_padded");
    PosixFsAdapter adapter;
    ASSERT_TRUE(adapter.Init(tmp.path()));
    ASSERT_TRUE(adapter.PreallocateFile(tmp.file("dfs_shard_000.data"), 8192));
    ASSERT_TRUE(adapter.PreallocateFile(tmp.file("dfs_shard_001.data"), 8192));
    ShardAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeAllocatorConfig(tmp.path(), 2, 8192, 4096)));
    auto old = alloc.Allocate("old", 100);
    ASSERT_TRUE(old);
    EXPECT_EQ(old->file_path,
              tmp.file(old->shard_idx == 0 ? "dfs_shard_000.data"
                                           : "dfs_shard_001.data"));
    ASSERT_TRUE(alloc.ExpandShards(3));
    EXPECT_TRUE(std::filesystem::exists(old->file_path));
    EXPECT_FALSE(std::filesystem::exists(tmp.file("dfs_shard_00.data")));
    EXPECT_FALSE(std::filesystem::exists(tmp.file("dfs_shard_01.data")));
}

TEST(ShardAllocatorTest, InitRejectsMalformedShardNames) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    for (const std::string& name :
         {"dfs_shard_0.data", "dfs_shard_.data", "dfs_shard_+0.data",
          "dfs_shard_-1.data", "dfs_shard_00x.data",
          "dfs_shard_2147483647.data", "dfs_shard_2147483648.data"}) {
        SCOPED_TRACE(name);
        TempDir tmp("dfs_invalid_shard_name");
        PosixFsAdapter adapter;
        ASSERT_TRUE(adapter.Init(tmp.path()));
        ASSERT_TRUE(adapter.PreallocateFile(tmp.file(name), 8192));
        ShardAllocator alloc;
        auto result =
            alloc.Init(MakeAllocatorConfig(tmp.path(), 1, 8192, 4096));
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
        EXPECT_FALSE(alloc.IsInitialized());
        EXPECT_EQ(alloc.GetShardCount(), 0);
        EXPECT_EQ(std::filesystem::file_size(tmp.file(name)), 8192);
        EXPECT_FALSE(std::filesystem::exists(tmp.file("dfs_shard_00.data")));
    }
}

TEST(ShardAllocatorTest, InitRejectsAmbiguousOrNoncontiguousLayout) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    for (const std::string& second_name :
         {"dfs_shard_000.data", "dfs_shard_02.data"}) {
        SCOPED_TRACE(second_name);
        TempDir tmp("dfs_invalid_shard_layout");
        PosixFsAdapter adapter;
        ASSERT_TRUE(adapter.Init(tmp.path()));
        ASSERT_TRUE(
            adapter.PreallocateFile(tmp.file("dfs_shard_00.data"), 8192));
        ASSERT_TRUE(adapter.PreallocateFile(tmp.file(second_name), 8192));
        ShardAllocator alloc;
        auto result =
            alloc.Init(MakeAllocatorConfig(tmp.path(), 1, 8192, 4096));
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(alloc.GetShardCount(), 0);
        EXPECT_EQ(std::filesystem::file_size(tmp.file("dfs_shard_00.data")),
                  8192);
        EXPECT_EQ(std::filesystem::file_size(tmp.file(second_name)), 8192);
        EXPECT_FALSE(std::filesystem::exists(tmp.file("dfs_shard_01.data")));
    }
}

TEST(ShardAllocatorTest, InitRejectsExistingCapacityWithoutTruncation) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    TempDir tmp("dfs_invalid_shard_capacity");
    const auto path = tmp.file("dfs_shard_00.data");
    PosixFsAdapter adapter;
    ASSERT_TRUE(adapter.Init(tmp.path()));
    ASSERT_TRUE(adapter.PreallocateFile(path, 4096));
    ShardAllocator alloc;
    auto result = alloc.Init(MakeAllocatorConfig(tmp.path(), 2, 8192, 4096));
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(alloc.IsInitialized());
    EXPECT_EQ(alloc.GetShardCount(), 0);
    EXPECT_EQ(std::filesystem::file_size(path), 4096);
    EXPECT_FALSE(std::filesystem::exists(tmp.file("dfs_shard_01.data")));
}

TEST(ShardAllocatorTest, FailedExpansionPreservesExistingUnpublishedShard) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    TempDir tmp("dfs_expand_existing_failure");
    ShardAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeAllocatorConfig(tmp.path(), 1, 8192, 4096)));
    // A previous interrupted expansion may have left a complete shard. Failed
    // retries must only clean files created by the current operation.
    const auto existing = tmp.file("dfs_shard_01.data");
    PosixFsAdapter adapter;
    ASSERT_TRUE(adapter.Init(tmp.path()));
    ASSERT_TRUE(adapter.PreallocateFile(existing, 8192));
    const auto blocked = tmp.file("dfs_shard_03.data");
    ASSERT_TRUE(std::filesystem::create_directory(blocked));
    auto result = alloc.ExpandShards(4);
    ASSERT_FALSE(result);
    EXPECT_EQ(alloc.GetShardCount(), 1);
    EXPECT_EQ(std::filesystem::file_size(existing), 8192);
    EXPECT_FALSE(std::filesystem::exists(tmp.file("dfs_shard_02.data")));
    ASSERT_TRUE(std::filesystem::remove(blocked));
    ASSERT_TRUE(alloc.ExpandShards(4));
    EXPECT_EQ(alloc.GetShardCount(), 4);
}

TEST(ShardAllocatorTest, FailedExpansionDoesNotPublishPartialCapacity) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    TempDir tmp("dfs_expand_failure");
    ShardAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeAllocatorConfig(tmp.path(), 1, 8192, 4096)));
    // The second new shard cannot be prepared. The first must not become
    // visible to allocators when the whole expansion request fails.
    const auto blocked = tmp.file("dfs_shard_02.data");
    ASSERT_TRUE(std::filesystem::create_directory(blocked));
    auto result = alloc.ExpandShards(3);
    ASSERT_FALSE(result);
    EXPECT_EQ(alloc.GetShardCount(), 1);
    EXPECT_FALSE(std::filesystem::exists(tmp.file("dfs_shard_01.data")));
    auto old = alloc.Allocate("still_usable", kTwoPageObject);
    ASSERT_TRUE(old);
    EXPECT_EQ(old->shard_idx, 0);
    EXPECT_FALSE(alloc.Allocate("not_published", kTwoPageObject));
    ASSERT_TRUE(std::filesystem::remove(blocked));
    ASSERT_TRUE(alloc.ExpandShards(3));
    EXPECT_EQ(alloc.GetShardCount(), 3);
}

TEST(ShardAllocatorTest, PreparedEvictionRemainsValidAcrossExpansion) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    TempDir tmp("dfs_expand_eviction");
    ShardAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeAllocatorConfig(tmp.path(), 1, 8192, 4096)));
    auto old = alloc.Allocate("old", kTwoPageObject);
    ASSERT_TRUE(old);
    alloc.UpdateAccess("old", old->shard_idx, old->offset);
    auto pending = alloc.PrepareEviction();
    ASSERT_EQ(pending.Candidates().size(), 1);
    ASSERT_TRUE(alloc.ExpandShards(2));
    alloc.CommitPreparedEviction(std::move(pending));
    auto after = alloc.Allocate("after", kTwoPageObject);
    ASSERT_TRUE(after);
    alloc.Free(after->offset, after->aligned_size, after->shard_idx, "after");
    EXPECT_TRUE(alloc.PrepareEviction().Empty());
}

TEST(ShardAllocatorTest, ConcurrentExpansionAllocationAndEvictionRestore) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    TempDir tmp("dfs_expand_concurrent");
    ShardAllocator alloc;
    ASSERT_TRUE(alloc.Init(MakeAllocatorConfig(tmp.path(), 1, 1 << 20, 4096)));
    std::atomic<bool> start{false};
    std::atomic<int> failures{0};
    std::vector<std::thread> workers;
    for (int worker = 0; worker < 4; ++worker) {
        workers.emplace_back([&, worker] {
            while (!start.load()) std::this_thread::yield();
            for (int i = 0; i < 200; ++i) {
                const auto key = "worker_" + std::to_string(worker) + "_" +
                                 std::to_string(i);
                auto desc = alloc.Allocate(key, 100);
                if (!desc) {
                    ++failures;
                    continue;
                }
                alloc.UpdateAccess(key, desc->shard_idx, desc->offset);
                alloc.Free(desc->offset, desc->aligned_size, desc->shard_idx,
                           key);
            }
        });
    }
    workers.emplace_back([&] {
        while (!start.load()) std::this_thread::yield();
        for (int i = 0; i < 200; ++i) {
            auto pending = alloc.PrepareEviction();
            alloc.RestorePreparedEviction(std::move(pending));
        }
    });
    workers.emplace_back([&] {
        while (!start.load()) std::this_thread::yield();
        for (int count = 2; count <= 8; ++count) {
            if (!alloc.ExpandShards(count)) ++failures;
        }
    });
    start.store(true);
    for (auto& worker : workers) worker.join();
    EXPECT_EQ(failures.load(), 0);
    EXPECT_EQ(alloc.GetShardCount(), 8);
    EXPECT_TRUE(alloc.PrepareEviction().Empty());
}

TEST(ReplicaDfsTest, HelpersAndDescriptor) {
    DistributedFSDescriptor desc{"/mnt/3fs/shard0.data", 4096, 100, 4096, 0};
    Replica replica(desc, ReplicaStatus::PROCESSING);

    EXPECT_TRUE(replica.is_dfs_replica());
    EXPECT_FALSE(replica.is_memory_replica());
    EXPECT_FALSE(replica.is_disk_replica());
    EXPECT_FALSE(replica.is_nof_replica());
    EXPECT_EQ(replica.type(), ReplicaType::DFS);
    EXPECT_EQ(replica.get_dfs_descriptor().offset, 4096);

    auto descriptor = replica.get_descriptor();
    EXPECT_TRUE(descriptor.is_dfs_replica());
    EXPECT_FALSE(descriptor.is_memory_replica());
    EXPECT_EQ(descriptor.status, ReplicaStatus::PROCESSING);
    EXPECT_EQ(descriptor.get_dfs_descriptor().object_size, 100);

    EXPECT_TRUE(replica.is_processing());
    replica.mark_complete();
    EXPECT_TRUE(replica.is_completed());
    replica.mark_processing();
    EXPECT_TRUE(replica.is_processing());

    EXPECT_EQ(replica.get_refcnt(), 0u);
    {
        auto pin = replica.Pin();
        EXPECT_TRUE(pin.Active());
        EXPECT_EQ(pin.replica_id(), replica.id());
        EXPECT_EQ(replica.get_refcnt(), 1u);
        EXPECT_TRUE(replica.is_busy());
        pin.Reset();
        EXPECT_FALSE(pin.Active());
        EXPECT_EQ(replica.get_refcnt(), 0u);
        EXPECT_FALSE(replica.is_busy());
    }

    ReplicateConfig config;
    config.replica_num = 1;
    config.nof_replica_num = 0;
    config.dfs_replica_num = 1;
    EXPECT_EQ(DetermineReplicaWriteMode(config),
              ReplicaWriteMode::RELIABLE_MULTI_REPLICA);
}

class DfsBackendTest : public ::testing::Test {
   protected:
    void SetUp() override {
        tmp_ = std::make_unique<TempDir>("dfs_backend");
        FileStorageConfig file_config;
        file_config.storage_backend_type = StorageBackendType::kDistributed;
        file_config.storage_filepath = tmp_->path();

        DistributedStorageConfig distributed_config;
        distributed_config.fsdir = tmp_->path();
        distributed_config.fs_adapter_type = "posix";
        distributed_config.shard_count = 4;
        distributed_config.shard_capacity = 64 * 1024 * 1024;
        distributed_config.alignment = 4096;

        // The master prepares shard files; client initialization only sets up
        // the adapter and must not create or open files before descriptors.
        PosixFsAdapter adapter;
        ASSERT_TRUE(adapter.Init(tmp_->path()));
        for (int i = 0; i < distributed_config.shard_count; ++i) {
            ASSERT_TRUE(adapter.PreallocateFile(
                ShardPath(i), distributed_config.shard_capacity));
        }

        backend_ = std::make_unique<DistributedStorageBackend>(
            file_config, distributed_config,
            std::make_unique<PosixFsAdapter>());
        ASSERT_TRUE(backend_->Init().has_value());
    }

    void TearDown() override {
        backend_.reset();
        tmp_.reset();
    }

    std::string ShardPath(int shard_idx) const {
        return tmp_->file("dfs_shard_" +
                          ShardAllocator::FormatShardIdx(shard_idx, 4) +
                          ".data");
    }

    std::unique_ptr<TempDir> tmp_;
    std::unique_ptr<DistributedStorageBackend> backend_;
};

class ControlledPosixFsAdapter : public PosixFsAdapter {
   public:
    void FailOpenCall(int call) { fail_open_call_ = call; }
    int OpenCallCount() const { return open_calls_.load(); }

    tl::expected<int, ErrorCode> OpenFile(const std::string& path) override {
        if (++open_calls_ == fail_open_call_) {
            return tl::make_unexpected(ErrorCode::FILE_OPEN_FAIL);
        }
        return PosixFsAdapter::OpenFile(path);
    }

    void FailWriteCall(int call) { fail_write_call_ = call; }
    void ShortWriteCall(int call) { short_write_call_ = call; }
    void FailReadCall(int call) { fail_read_call_ = call; }
    void ShortReadCall(int call) { short_read_call_ = call; }
    // Offset-based injection persists across the backend's reopen-and-retry, so
    // it models a permanently bad object rather than a single transient call.
    void FailWriteAtOffset(int64_t offset) { fail_write_offset_ = offset; }
    void ShortWriteAtOffset(int64_t offset) { short_write_offset_ = offset; }
    void FailReadAtOffset(int64_t offset) { fail_read_offset_ = offset; }
    void ShortReadAtOffset(int64_t offset) { short_read_offset_ = offset; }
    // Fails the first write at this offset, then clears itself. Models a
    // transient stale-descriptor hiccup that a single reopen recovers from.
    void FailWriteAtOffsetOnce(int64_t offset) {
        fail_write_offset_once_.store(offset);
    }
    int WriteCallCount() const { return write_calls_.load(); }
    int ReadCallCount() const { return read_calls_.load(); }
    int LastIovCount() const { return last_iovcnt_.load(); }

    // Toggles the backend's fd-reopen gating. Defaults to true so the adapter
    // behaves like a real PosixFsAdapter; set false to model an adapter whose
    // I/O faults are not fd-recoverable (e.g. 3FS).
    void SetSupportsFdReopen(bool v) { supports_reopen_ = v; }
    bool SupportsFdReopen() const override { return supports_reopen_; }

    void SetSupportsConcurrentReadAt(bool v) { concurrent_reads_ = v; }
    bool SupportsConcurrentReadAt() const override { return concurrent_reads_; }

    // Models an adapter that keeps the "posix" name but constrains read
    // buffers (e.g. an O_DIRECT mode).
    void SetSupportsArbitraryHostReadBuffers(bool v) {
        arbitrary_host_read_buffers_ = v;
    }
    bool SupportsArbitraryHostReadBuffers() const override {
        return arbitrary_host_read_buffers_;
    }

    std::vector<tl::expected<size_t, ErrorCode>> BatchWriteAt(
        std::span<const FdIoRequest> requests) override {
        ADD_FAILURE() << "POSIX shard writes must retain per-request I/O";
        return PosixFsAdapter::BatchWriteAt(requests);
    }

    std::vector<tl::expected<size_t, ErrorCode>> BatchReadAt(
        std::span<const FdIoRequest> requests) override {
        ADD_FAILURE() << "POSIX shard reads must retain per-request I/O";
        return PosixFsAdapter::BatchReadAt(requests);
    }

    tl::expected<size_t, ErrorCode> WriteAt(int fd, const iovec* iov,
                                            int iovcnt,
                                            int64_t offset) override {
        last_iovcnt_ = iovcnt;
        const int call = ++write_calls_;
        int64_t once = fail_write_offset_once_.load();
        if (once >= 0 && once == offset &&
            fail_write_offset_once_.compare_exchange_strong(once, -1)) {
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        if (call == fail_write_call_ || offset == fail_write_offset_) {
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        if (call == short_write_call_ || offset == short_write_offset_) {
            size_t total_size = 0;
            for (int i = 0; i < iovcnt; ++i) {
                total_size += iov[i].iov_len;
            }
            return total_size == 0 ? 0 : total_size - 1;
        }
        return PosixFsAdapter::WriteAt(fd, iov, iovcnt, offset);
    }

    tl::expected<size_t, ErrorCode> ReadAt(int fd, iovec* iov, int iovcnt,
                                           int64_t offset) override {
        last_iovcnt_ = iovcnt;
        const int call = ++read_calls_;
        if (call == fail_read_call_ || offset == fail_read_offset_) {
            return tl::make_unexpected(ErrorCode::FILE_READ_FAIL);
        }
        if (call == short_read_call_ || offset == short_read_offset_) {
            size_t total_size = 0;
            for (int i = 0; i < iovcnt; ++i) {
                total_size += iov[i].iov_len;
            }
            return total_size == 0 ? 0 : total_size - 1;
        }
        return PosixFsAdapter::ReadAt(fd, iov, iovcnt, offset);
    }

   private:
    std::atomic<int> open_calls_{0};
    int fail_open_call_ = -1;
    std::atomic<int> write_calls_{0};
    std::atomic<int> read_calls_{0};
    std::atomic<int> last_iovcnt_{0};
    int fail_write_call_ = -1;
    int short_write_call_ = -1;
    int fail_read_call_ = -1;
    int short_read_call_ = -1;
    int64_t fail_write_offset_ = -1;
    int64_t short_write_offset_ = -1;
    int64_t fail_read_offset_ = -1;
    int64_t short_read_offset_ = -1;
    std::atomic<int64_t> fail_write_offset_once_{-1};
    bool supports_reopen_ = true;
    bool concurrent_reads_ = true;
    bool arbitrary_host_read_buffers_ = true;
};

class BlockingReadFsAdapter : public ControlledPosixFsAdapter {
   public:
    explicit BlockingReadFsAdapter(bool block_all = true)
        : block_all_(block_all) {}

    bool WaitForReads(size_t count, std::chrono::milliseconds timeout =
                                        std::chrono::seconds(5)) {
        std::unique_lock lock(mutex_);
        return cv_.wait_for(lock, timeout,
                            [&] { return reads_started_ >= count; });
    }

    bool WaitForReadFailure() {
        std::unique_lock lock(mutex_);
        return cv_.wait_for(lock, std::chrono::seconds(5),
                            [&] { return read_failed_; });
    }

    void ReleaseReads() {
        std::lock_guard lock(mutex_);
        released_ = true;
        cv_.notify_all();
    }

    bool ClosedWhileReading() const { return closed_while_reading_.load(); }
    int CloseCallCount() const { return close_calls_.load(); }

    tl::expected<size_t, ErrorCode> ReadAt(int fd, iovec* iov, int iovcnt,
                                           int64_t offset) override {
        {
            std::unique_lock lock(mutex_);
            ++reads_started_;
            ++active_reads_;
            cv_.notify_all();
            if (block_all_ || offset == 0) {
                cv_.wait(lock, [&] { return released_; });
            }
        }
        auto result = ControlledPosixFsAdapter::ReadAt(fd, iov, iovcnt, offset);
        {
            std::lock_guard lock(mutex_);
            --active_reads_;
            read_failed_ |= !result;
            cv_.notify_all();
        }
        return result;
    }

    tl::expected<void, ErrorCode> CloseFile(int fd) override {
        {
            std::lock_guard lock(mutex_);
            if (active_reads_ != 0) closed_while_reading_ = true;
        }
        ++close_calls_;
        return PosixFsAdapter::CloseFile(fd);
    }

   private:
    const bool block_all_;
    std::mutex mutex_;
    std::condition_variable cv_;
    size_t reads_started_ = 0;
    size_t active_reads_ = 0;
    bool released_ = false;
    bool read_failed_ = false;
    std::atomic<bool> closed_while_reading_{false};
    std::atomic<int> close_calls_{0};
};

// Builds a backend backed by a ControlledPosixFsAdapter pointed at an existing
// shard directory (shards must already be preallocated, as
// DfsBackendTest::SetUp does). Returns the un-Init'd backend and hands back the
// adapter pointer so the caller can program fault injection. The caller owns
// Init() so it can ASSERT.
std::unique_ptr<DistributedStorageBackend> MakeControlledBackend(
    const std::string& dir, ControlledPosixFsAdapter** out_adapter,
    std::unique_ptr<ControlledPosixFsAdapter> adapter =
        std::make_unique<ControlledPosixFsAdapter>()) {
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = dir;

    DistributedStorageConfig distributed_config;
    distributed_config.fsdir = dir;
    distributed_config.fs_adapter_type = "posix";
    distributed_config.shard_count = 4;
    distributed_config.shard_capacity = 64 * 1024 * 1024;
    distributed_config.alignment = 4096;

    if (out_adapter) *out_adapter = adapter.get();
    return std::make_unique<DistributedStorageBackend>(
        file_config, distributed_config, std::move(adapter));
}

// Opt into native batches while retaining real positional file I/O. The
// first read snapshots its bytes before it blocks, allowing mutation tests
// to distinguish the old source from a later allocation.
class SharedReadFsAdapter : public ControlledPosixFsAdapter {
   public:
    ~SharedReadFsAdapter() override { Release(); }
    bool SupportsBatchIo() const override { return true; }
    bool SupportsFdReopen() const override { return false; }
    bool fail_first = false;

    bool WaitUntilBlocked() {
        return blocked_.wait_for(std::chrono::seconds(5)) ==
               std::future_status::ready;
    }
    bool WaitForReadCount(size_t count) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (std::chrono::steady_clock::now() < deadline) {
            if (read_calls.load() >= count) return true;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return false;
    }
    void Release() {
        if (!released_once_.exchange(true)) release_signal_.set_value();
    }
    std::vector<size_t> BatchSizes() {
        std::lock_guard lock(records_mutex_);
        return batch_sizes_;
    }
    void* FirstReadBuffer() {
        std::lock_guard lock(records_mutex_);
        return read_buffers_.empty() ? nullptr : read_buffers_.front();
    }
    std::vector<tl::expected<size_t, ErrorCode>> BatchReadAt(
        std::span<const FdIoRequest> requests) override {
        {
            std::lock_guard lock(records_mutex_);
            batch_sizes_.push_back(requests.size());
        }
        return FileSystemAdapter::BatchReadAt(requests);
    }
    std::vector<tl::expected<size_t, ErrorCode>> BatchWriteAt(
        std::span<const FdIoRequest> requests) override {
        return FileSystemAdapter::BatchWriteAt(requests);
    }
    tl::expected<size_t, ErrorCode> ReadAt(int fd, iovec* iov, int count,
                                           int64_t offset) override {
        const size_t call = ++read_calls;
        {
            std::lock_guard lock(records_mutex_);
            read_buffers_.push_back(count ? iov[0].iov_base : nullptr);
        }
        auto result = call == 1 && fail_first
                          ? tl::expected<size_t, ErrorCode>(
                                tl::make_unexpected(ErrorCode::FILE_READ_FAIL))
                          : PosixFsAdapter::ReadAt(fd, iov, count, offset);
        if (call == 1) {
            blocked_signal_.set_value();
            released_.wait();
        }
        return result;
    }
    std::atomic<size_t> read_calls{0};

   private:
    std::mutex records_mutex_;
    std::vector<size_t> batch_sizes_;
    std::vector<void*> read_buffers_;
    std::atomic<bool> released_once_{false};
    std::promise<void> blocked_signal_;
    std::future<void> blocked_{blocked_signal_.get_future()};
    std::promise<void> release_signal_;
    std::shared_future<void> released_{release_signal_.get_future().share()};
};

struct ReleaseSharedRead {
    SharedReadFsAdapter* adapter;
    ~ReleaseSharedRead() { adapter->Release(); }
};

class DfsSharedReadTest : public DfsBackendTest {
   protected:
    void SetUp() override {
        DfsBackendTest::SetUp();
        auto adapter = std::make_unique<SharedReadFsAdapter>();
        controlled_ = adapter.get();
        ControlledPosixFsAdapter* unused = nullptr;
        backend_ =
            MakeControlledBackend(tmp_->path(), &unused, std::move(adapter));
        ASSERT_TRUE(backend_->Init());
        const std::array<std::string, 3> values{
            "abcdefghijklmnop", "ABCDEFGHIJKLMNOP", "0123456789abcdef"};
        for (size_t i = 0; i < values.size(); ++i) {
            auto write = backend_->BatchWrite(
                {{std::string(1, 'a' + i),
                  Describe(i * 4096),
                  {{const_cast<char*>(values[i].data()), values[i].size()}}}});
            ASSERT_TRUE(write[0]);
        }
    }
    DistributedFSDescriptor Describe(uint64_t offset = 0) const {
        return {.file_path = ShardPath(0),
                .offset = offset,
                .object_size = 16,
                .aligned_size = 4096,
                .shard_idx = 0};
    }
    DfsReadRequest Request(std::string key, uint64_t offset,
                           std::vector<Slice> slices,
                           ReplicaID replica_id = 41) const {
        return {.key = std::move(key),
                .descriptor = Describe(offset),
                .slices = std::move(slices),
                .source_replica_id = replica_id};
    }
    SharedReadFsAdapter* controlled_ = nullptr;
};

TEST_F(DfsSharedReadTest, UncontendedReadKeepsCallerDestination) {
    controlled_->Release();
    std::array<char, 16> output{};
    ASSERT_TRUE(
        backend_->BatchRead({Request("a", 0, {{output.data(), 16}})})[0]);
    EXPECT_EQ(controlled_->FirstReadBuffer(), output.data());
    EXPECT_EQ(controlled_->read_calls, 1U);
}

TEST_F(DfsSharedReadTest, OverlappingScatterDoesNotPublishOverwrittenBytes) {
    std::array<char, 8> aliased{};
    std::array<char, 16> follower{};
    std::vector<std::future<std::vector<tl::expected<void, ErrorCode>>>> reads;
    ReleaseSharedRead release{controlled_};
    reads.push_back(std::async(std::launch::async, [&] {
        return backend_->BatchRead(
            {Request("a", 0, {{aliased.data(), 8}, {aliased.data(), 8}})});
    }));
    ASSERT_TRUE(controlled_->WaitUntilBlocked());
    reads.push_back(std::async(std::launch::async, [&] {
        return backend_->BatchRead({Request("a", 0, {{follower.data(), 16}})});
    }));
    const auto ready = reads.back().wait_for(std::chrono::seconds(5));
    controlled_->Release();
    ASSERT_EQ(ready, std::future_status::ready);
    for (auto& read : reads) ASSERT_TRUE(read.get()[0]);
    EXPECT_EQ(std::string(aliased.data(), 8), "ijklmnop");
    EXPECT_EQ(std::string(follower.data(), 16), "abcdefghijklmnop");
    EXPECT_EQ(controlled_->read_calls, 2U);
}

TEST_F(DfsSharedReadTest, CrossRequestAliasesKeepOriginalBatchWrites) {
    std::array<char, 16> shared{}, follower{};
    std::vector<std::future<std::vector<tl::expected<void, ErrorCode>>>> reads;
    ReleaseSharedRead release{controlled_};
    reads.push_back(std::async(std::launch::async, [&] {
        return backend_->BatchRead(
            {Request("a", 0, {{shared.data(), 16}}, 41),
             Request("b", 4096, {{shared.data(), 16}}, 42)});
    }));
    ASSERT_TRUE(controlled_->WaitUntilBlocked());
    reads.push_back(std::async(std::launch::async, [&] {
        return backend_->BatchRead({Request("a", 0, {{follower.data(), 16}})});
    }));
    const auto ready = reads.back().wait_for(std::chrono::seconds(5));
    controlled_->Release();
    ASSERT_EQ(ready, std::future_status::ready);
    for (auto& read : reads)
        for (const auto& result : read.get()) EXPECT_TRUE(result);
    EXPECT_EQ(std::string(shared.data(), 16), "ABCDEFGHIJKLMNOP");
    EXPECT_EQ(std::string(follower.data(), 16), "abcdefghijklmnop");
    EXPECT_EQ(controlled_->read_calls, 3U);
}

TEST_F(DfsSharedReadTest, EightConsumersShareOneReadAcrossScatterLayouts) {
    std::array<std::array<char, 16>, 8> output{};
    std::barrier start(9);
    std::vector<std::future<std::vector<tl::expected<void, ErrorCode>>>> reads;
    ReleaseSharedRead release{controlled_};
    for (size_t i = 0; i < output.size(); ++i) {
        reads.push_back(std::async(std::launch::async, [&, i] {
            const size_t split = i + 1;
            auto request = Request("a", 0,
                                   {{output[i].data(), split},
                                    {output[i].data() + split, 16 - split}});
            request.range_read = (i % 2) != 0;
            start.arrive_and_wait();
            return backend_->BatchRead({request});
        }));
    }
    start.arrive_and_wait();
    ASSERT_TRUE(controlled_->WaitUntilBlocked());
    for (auto& read : reads)
        EXPECT_EQ(read.wait_for(std::chrono::milliseconds(20)),
                  std::future_status::timeout);
    controlled_->Release();
    for (auto& read : reads) ASSERT_TRUE(read.get()[0]);
    EXPECT_EQ(controlled_->read_calls, 1U);
    for (const auto& value : output)
        EXPECT_EQ(std::string(value.data(), value.size()), "abcdefghijklmnop");

    std::array<char, 16> later{};
    ASSERT_TRUE(
        backend_->BatchRead({Request("a", 0, {{later.data(), 16}})})[0]);
    EXPECT_EQ(controlled_->read_calls, 2U);  // no completed-result cache
}

TEST_F(DfsSharedReadTest, PartialBatchOverlapSubmitsLeadersBeforeWaiting) {
    std::array<char, 16> a{}, first_b{}, second_b{}, c{};
    std::vector<std::future<std::vector<tl::expected<void, ErrorCode>>>> reads;
    ReleaseSharedRead release{controlled_};
    reads.push_back(std::async(std::launch::async, [&] {
        return backend_->BatchRead(
            {Request("a", 0, {{a.data(), 16}}, 41),
             Request("b", 4096, {{first_b.data(), 16}}, 42)});
    }));
    ASSERT_TRUE(controlled_->WaitUntilBlocked());
    reads.push_back(std::async(std::launch::async, [&] {
        return backend_->BatchRead(
            {Request("b", 4096, {{second_b.data(), 16}}, 42),
             Request("c", 8192, {{c.data(), 16}}, 43)});
    }));
    EXPECT_TRUE(controlled_->WaitForReadCount(2));  // C can run while A blocks
    controlled_->Release();
    for (auto& read : reads)
        for (const auto& result : read.get()) EXPECT_TRUE(result);
    EXPECT_EQ(controlled_->read_calls, 3U);
    auto batches = controlled_->BatchSizes();
    std::sort(batches.begin(), batches.end());
    EXPECT_EQ(batches, (std::vector<size_t>{1, 2}));
    EXPECT_EQ(a,
              (std::array<char, 16>{'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i',
                                    'j', 'k', 'l', 'm', 'n', 'o', 'p'}));
    EXPECT_EQ(first_b, second_b);
    EXPECT_EQ(std::string(c.data(), c.size()), "0123456789abcdef");
}

TEST_F(DfsSharedReadTest, InvalidConsumerDoesNotWaitForOrReuseAValidRead) {
    std::array<char, 16> good{};
    std::array<char, 15> small{};
    std::vector<std::future<std::vector<tl::expected<void, ErrorCode>>>> reads;
    ReleaseSharedRead release{controlled_};
    reads.push_back(std::async(std::launch::async, [&] {
        return backend_->BatchRead({Request("a", 0, {{good.data(), 16}})});
    }));
    ASSERT_TRUE(controlled_->WaitUntilBlocked());
    reads.push_back(std::async(std::launch::async, [&] {
        return backend_->BatchRead({Request("a", 0, {{small.data(), 15}})});
    }));
    const auto ready = reads.back().wait_for(std::chrono::seconds(5));
    controlled_->Release();
    ASSERT_EQ(ready, std::future_status::ready);
    auto invalid = reads.back().get();
    ASSERT_FALSE(invalid[0]);
    EXPECT_EQ(invalid[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(reads.front().get()[0]);
    EXPECT_EQ(controlled_->read_calls, 1U);
}

TEST_F(DfsSharedReadTest, SourceIdAndWindowSeparateConcurrentReads) {
    std::array<char, 16> first{}, other{};
    std::vector<std::future<std::vector<tl::expected<void, ErrorCode>>>> reads;
    ReleaseSharedRead release{controlled_};
    reads.push_back(std::async(std::launch::async, [&] {
        auto request = Request("a", 0, {{first.data(), 4}});
        request.range_read = true;
        return backend_->BatchRead({request});
    }));
    ASSERT_TRUE(controlled_->WaitUntilBlocked());
    auto check_separate = [&](const DfsReadRequest& request) {
        auto read = std::async(std::launch::async,
                               [&] { return backend_->BatchRead({request}); });
        const auto ready = read.wait_for(std::chrono::seconds(5));
        if (ready != std::future_status::ready) controlled_->Release();
        EXPECT_EQ(ready, std::future_status::ready);
        EXPECT_TRUE(read.get()[0]);
    };
    auto different_window = Request("a", 0, {{other.data(), 4}});
    different_window.range_read = true;
    different_window.value_offset = 4;
    check_separate(different_window);
    EXPECT_EQ(std::string(other.data(), 4), "efgh");
    auto different_id = Request("a", 0, {{other.data(), 4}}, 42);
    different_id.range_read = true;
    check_separate(different_id);
    auto different_source = Request("a", 4096, {{other.data(), 4}}, 41);
    different_source.range_read = true;
    check_separate(different_source);
    EXPECT_EQ(std::string(other.data(), 4), "ABCD");
    auto different_key = Request("other-namespace/a", 0, {{other.data(), 4}});
    different_key.range_read = true;
    check_separate(different_key);
    controlled_->Release();
    EXPECT_TRUE(reads.front().get()[0]);
    EXPECT_EQ(controlled_->read_calls, 5U);
}

TEST_F(DfsSharedReadTest, MutationDetachesTheOldInFlightSource) {
    std::array<char, 16> before{}, after{};
    std::vector<std::future<std::vector<tl::expected<void, ErrorCode>>>> reads;
    ReleaseSharedRead release{controlled_};
    reads.push_back(std::async(std::launch::async, [&] {
        return backend_->BatchRead({Request("a", 0, {{before.data(), 16}})});
    }));
    ASSERT_TRUE(controlled_->WaitUntilBlocked());
    std::string replacement = "replacement-data";
    ASSERT_EQ(replacement.size(), 16U);
    ASSERT_TRUE(backend_->BatchWrite(
        {{"a", Describe(), {{replacement.data(), replacement.size()}}}})[0]);
    reads.push_back(std::async(std::launch::async, [&] {
        return backend_->BatchRead({Request("a", 0, {{after.data(), 16}})});
    }));
    const auto ready = reads.back().wait_for(std::chrono::seconds(5));
    controlled_->Release();
    ASSERT_EQ(ready, std::future_status::ready);
    for (auto& read : reads) ASSERT_TRUE(read.get()[0]);
    EXPECT_EQ(std::string(before.data(), 16), "abcdefghijklmnop");
    EXPECT_EQ(std::string(after.data(), 16), replacement);
    EXPECT_EQ(controlled_->read_calls, 2U);
}

TEST_F(DfsSharedReadTest, FailedSourceIsSharedAndNextReadRetries) {
    controlled_->fail_first = true;
    std::array<char, 16> first{}, second{};
    std::vector<std::future<std::vector<tl::expected<void, ErrorCode>>>> reads;
    ReleaseSharedRead release{controlled_};
    reads.push_back(std::async(std::launch::async, [&] {
        return backend_->BatchRead({Request("a", 0, {{first.data(), 16}})});
    }));
    ASSERT_TRUE(controlled_->WaitUntilBlocked());
    reads.push_back(std::async(std::launch::async, [&] {
        return backend_->BatchRead({Request("a", 0, {{second.data(), 16}})});
    }));
    EXPECT_EQ(reads.back().wait_for(std::chrono::milliseconds(50)),
              std::future_status::timeout);
    controlled_->Release();
    for (auto& read : reads) {
        const auto result = read.get();
        ASSERT_FALSE(result[0]);
        EXPECT_EQ(result[0].error(), ErrorCode::FILE_READ_FAIL);
    }
    EXPECT_EQ(controlled_->read_calls, 1U);
    ASSERT_TRUE(
        backend_->BatchRead({Request("a", 0, {{first.data(), 16}})})[0]);
    EXPECT_EQ(controlled_->read_calls, 2U);
}

TEST_F(DfsSharedReadTest, UnknownIdentityAndAliasedScatterKeepDirectReads) {
    std::array<char, 16> first{}, second{};
    std::vector<std::future<std::vector<tl::expected<void, ErrorCode>>>> reads;
    ReleaseSharedRead release{controlled_};
    reads.push_back(std::async(std::launch::async, [&] {
        return backend_->BatchRead({Request("a", 0, {{first.data(), 16}}, 0)});
    }));
    ASSERT_TRUE(controlled_->WaitUntilBlocked());
    reads.push_back(std::async(std::launch::async, [&] {
        return backend_->BatchRead({Request("a", 0, {{second.data(), 16}}, 0)});
    }));
    const auto ready = reads.back().wait_for(std::chrono::seconds(5));
    controlled_->Release();
    ASSERT_EQ(ready, std::future_status::ready);
    for (auto& read : reads) ASSERT_TRUE(read.get()[0]);
    EXPECT_EQ(controlled_->read_calls, 2U);

    auto aliased = Request("a", 0, {{first.data(), 8}, {first.data(), 8}});
    ASSERT_TRUE(backend_->BatchRead({aliased})[0]);
    EXPECT_EQ(std::string(first.data(), 8), "ijklmnop");
    EXPECT_EQ(controlled_->FirstReadBuffer(), first.data());
    EXPECT_EQ(controlled_->read_calls, 3U);
}

TEST_F(DfsSharedReadTest, RangeConsumerStillChecksTruncatedWholeValue) {
    std::array<char, 16> first{}, second{};
    std::vector<std::future<std::vector<tl::expected<void, ErrorCode>>>> reads;
    ReleaseSharedRead release{controlled_};
    reads.push_back(std::async(std::launch::async, [&] {
        return backend_->BatchRead({Request("a", 0, {{first.data(), 16}})});
    }));
    ASSERT_TRUE(controlled_->WaitUntilBlocked());
    ASSERT_EQ(::truncate(ShardPath(0).c_str(), 8), 0);
    auto window = Request("a", 0, {{second.data(), 4}});
    window.range_read = true;
    const auto result = backend_->BatchRead({window});
    ASSERT_FALSE(result[0]);
    EXPECT_EQ(result[0].error(), ErrorCode::FILE_READ_FAIL);
    controlled_->Release();
    EXPECT_TRUE(reads.front().get()[0]);
    EXPECT_EQ(controlled_->read_calls, 1U);
}

class BlockingShardFsAdapter : public PosixFsAdapter {
   public:
    BlockingShardFsAdapter(std::string path, bool block_file_size)
        : path_(std::move(path)), block_file_size_(block_file_size) {}

    bool WaitUntilBlocked() {
        return blocked_.wait_for(std::chrono::seconds(5)) ==
               std::future_status::ready;
    }

    void Release() {
        if (!released_once_.exchange(true)) release_signal_.set_value();
    }

    int OpenCallCount() const { return open_calls_.load(); }

    tl::expected<size_t, ErrorCode> GetFileSize(
        const std::string& path) override {
        if (path == path_ && block_file_size_) Block();
        return PosixFsAdapter::GetFileSize(path);
    }

    tl::expected<int, ErrorCode> OpenFile(const std::string& path) override {
        if (path == path_) {
            ++open_calls_;
            if (!block_file_size_) Block();
        }
        return PosixFsAdapter::OpenFile(path);
    }

   private:
    void Block() {
        if (!blocked_once_.exchange(true)) blocked_signal_.set_value();
        released_.wait();
    }

    std::string path_;
    bool block_file_size_;
    std::atomic<int> open_calls_{0};
    std::atomic<bool> blocked_once_{false};
    std::atomic<bool> released_once_{false};
    std::promise<void> blocked_signal_;
    std::future<void> blocked_{blocked_signal_.get_future()};
    std::promise<void> release_signal_;
    std::shared_future<void> released_{release_signal_.get_future().share()};
};

TEST_F(DfsBackendTest, PosixAdapterAcceptsArbitraryHostReadBuffers) {
    EXPECT_TRUE(PosixFsAdapter().SupportsArbitraryHostReadBuffers());
    EXPECT_TRUE(backend_->SupportsArbitraryHostReadBuffers());
}

TEST_F(DfsBackendTest, HostReadBufferCapabilityIgnoresAdapterName) {
    ControlledPosixFsAdapter* controlled = nullptr;
    auto backend = MakeControlledBackend(tmp_->path(), &controlled);
    ASSERT_TRUE(backend->Init().has_value());
    ASSERT_STREQ(controlled->GetName(), "posix");
    EXPECT_TRUE(backend->SupportsArbitraryHostReadBuffers());

    controlled->SetSupportsArbitraryHostReadBuffers(false);
    EXPECT_FALSE(backend->SupportsArbitraryHostReadBuffers());
}

TEST_F(DfsBackendTest, SlowShardInitializationDoesNotBlockOtherShards) {
    for (bool block_file_size : {false, true}) {
        SCOPED_TRACE(block_file_size ? "GetFileSize" : "OpenFile");
        FileStorageConfig file_config;
        file_config.storage_backend_type = StorageBackendType::kDistributed;
        file_config.storage_filepath = tmp_->path();
        auto config =
            MakeAllocatorConfig(tmp_->path(), 4, 64 * 1024 * 1024, 4096);
        config.fs_adapter_type = "posix";
        auto adapter = std::make_unique<BlockingShardFsAdapter>(
            ShardPath(1), block_file_size);
        auto* controlled = adapter.get();
        backend_ = std::make_unique<DistributedStorageBackend>(
            file_config, config, std::move(adapter));
        ASSERT_TRUE(backend_->Init());

        auto write_and_read = [&](int index, uint64_t offset) {
            std::string input(4096, 'V'), output(4096, '\0');
            const DistributedFSDescriptor descriptor{ShardPath(index), offset,
                                                     4096, 4096, index};
            auto writes = backend_->BatchWrite(
                {{"value", descriptor, {{input.data(), input.size()}}}});
            auto reads = backend_->BatchRead(
                {{"value", descriptor, {{output.data(), output.size()}}}});
            return writes.size() == 1 && writes[0] && reads.size() == 1 &&
                   reads[0] && output == input;
        };
        ASSERT_TRUE(write_and_read(0, 0));

        // Release the adapter before waiting on any async future's destructor,
        // including when an assertion fails while initialization is blocked.
        std::future<bool> first, same_shard, other_shards;
        struct ReleaseOnExit {
            BlockingShardFsAdapter* adapter;
            ~ReleaseOnExit() { adapter->Release(); }
        } release{controlled};
        first = std::async(std::launch::async,
                           [&] { return write_and_read(1, 0); });
        ASSERT_TRUE(controlled->WaitUntilBlocked());
        same_shard = std::async(std::launch::async,
                                [&] { return write_and_read(1, 4096); });
        other_shards = std::async(std::launch::async, [&] {
            std::string output(4096, '\0');
            auto reads =
                backend_->BatchRead({{"cached",
                                      {ShardPath(0), 0, 4096, 4096, 0},
                                      {{output.data(), output.size()}}}});
            return reads.size() == 1 && reads[0] &&
                   output == std::string(4096, 'V') &&
                   write_and_read(0, 4096) && write_and_read(2, 0);
        });
        EXPECT_EQ(other_shards.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        EXPECT_EQ(same_shard.wait_for(std::chrono::seconds(0)),
                  std::future_status::timeout);
        controlled->Release();
        EXPECT_TRUE(first.get());
        EXPECT_TRUE(same_shard.get());
        EXPECT_TRUE(other_shards.get());
        EXPECT_EQ(controlled->OpenCallCount(), 1);
    }
}

TEST(DfsBackendInitializationTest, ClientBeforeMasterDoesNotCreateShards) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    TempDir tmp("dfs_client_before_master");
    const auto client_config = MakeAllocatorConfig(tmp.path(), 4, 8192, 4096);
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = tmp.path();
    DistributedStorageBackend client(file_config, client_config,
                                     std::make_unique<PosixFsAdapter>());
    ASSERT_TRUE(client.Init());
    EXPECT_TRUE(std::filesystem::is_empty(tmp.path()));

    ShardAllocator allocator;
    ASSERT_TRUE(allocator.Init(MakeAllocatorConfig(tmp.path(), 1, 8192, 4096)));
    EXPECT_EQ(allocator.GetShardCount(), 1);
    EXPECT_FALSE(std::filesystem::exists(tmp.file("dfs_shard_01.data")));
    ASSERT_TRUE(allocator.ExpandShards(4));
    auto descriptor = allocator.Allocate("after_master_start", 100);
    ASSERT_TRUE(descriptor);
    std::string value(100, 'S'), output(100, '\0');
    auto writes = client.BatchWrite(
        {{"after_master_start", *descriptor, {{value.data(), value.size()}}}});
    ASSERT_EQ(writes.size(), 1);
    ASSERT_TRUE(writes[0]);
    auto reads = client.BatchRead({{"after_master_start",
                                    *descriptor,
                                    {{output.data(), output.size()}}}});
    ASSERT_EQ(reads.size(), 1);
    ASSERT_TRUE(reads[0]);
    EXPECT_EQ(output, value);
}

TEST(DfsBackendInitializationTest, DoesNotCacheRolledBackPreparedShard) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    TempDir tmp("dfs_prepared_shard_rollback");
    auto config = MakeAllocatorConfig(tmp.path(), 1, 8192, 4096);
    ShardAllocator allocator;
    ASSERT_TRUE(allocator.Init(config));
    PosixFsAdapter adapter;
    ASSERT_TRUE(adapter.Init(tmp.path()));
    const auto path = tmp.file("dfs_shard_01.data");
    // Reproduce the preparation window before an expansion publishes shard 1.
    ASSERT_TRUE(adapter.PreallocateFile(path, config.shard_capacity));
    const int prepared_fd = ::open(path.c_str(), O_RDONLY);
    ASSERT_GE(prepared_fd, 0);
    struct stat prepared_stat{};
    ASSERT_EQ(::fstat(prepared_fd, &prepared_stat), 0);

    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = tmp.path();
    auto client_config = config;
    client_config.shard_count = 2;
    DistributedStorageBackend writer(file_config, client_config,
                                     std::make_unique<PosixFsAdapter>());
    ASSERT_TRUE(writer.Init());
    // A failed expansion removes the unpublished file. Keep its old inode
    // alive until retry creates a different file with the same pathname.
    ASSERT_TRUE(std::filesystem::remove(path));
    ASSERT_TRUE(allocator.ExpandShards(2));
    struct stat published_stat{};
    ASSERT_EQ(::stat(path.c_str(), &published_stat), 0);
    EXPECT_NE(prepared_stat.st_ino, published_stat.st_ino);
    ASSERT_EQ(::close(prepared_fd), 0);

    std::string key;
    for (int i = 0; i < 1000; ++i) {
        key = "retry_shard_" + std::to_string(i);
        if (std::hash<std::string>{}(key) % 2 == 1) break;
    }
    ASSERT_EQ(std::hash<std::string>{}(key) % 2, 1);
    auto descriptor = allocator.Allocate(key, 100);
    ASSERT_TRUE(descriptor);
    ASSERT_EQ(descriptor->shard_idx, 1);
    std::string value(100, 'R'), output(100, '\0');
    auto writes =
        writer.BatchWrite({{key, *descriptor, {{value.data(), value.size()}}}});
    ASSERT_EQ(writes.size(), 1);
    ASSERT_TRUE(writes[0]);
    DistributedStorageBackend reader(file_config, config,
                                     std::make_unique<PosixFsAdapter>());
    ASSERT_TRUE(reader.Init());
    auto reads = reader.BatchRead(
        {{key, *descriptor, {{output.data(), output.size()}}}});
    ASSERT_EQ(reads.size(), 1);
    ASSERT_TRUE(reads[0]);
    EXPECT_EQ(output, value);
}

TEST(DfsBackendInitializationTest, OpensLegacyPaddedDescriptorWithoutAliases) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    TempDir tmp("dfs_backend_legacy_padding");
    const auto config = MakeAllocatorConfig(tmp.path(), 2, 8192, 4096);
    PosixFsAdapter adapter;
    ASSERT_TRUE(adapter.Init(tmp.path()));
    const auto path = tmp.file("dfs_shard_000.data");
    ASSERT_TRUE(adapter.PreallocateFile(path, config.shard_capacity));
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = tmp.path();
    DistributedStorageBackend client(file_config, config,
                                     std::make_unique<PosixFsAdapter>());
    ASSERT_TRUE(client.Init());
    const DistributedFSDescriptor descriptor{path, 0, 100, 4096, 0};
    std::string value(100, 'L'), output(100, '\0');
    auto writes = client.BatchWrite(
        {{"legacy", descriptor, {{value.data(), value.size()}}}});
    ASSERT_EQ(writes.size(), 1);
    ASSERT_TRUE(writes[0]);
    auto reads = client.BatchRead(
        {{"legacy", descriptor, {{output.data(), output.size()}}}});
    ASSERT_EQ(reads.size(), 1);
    ASSERT_TRUE(reads[0]);
    EXPECT_EQ(output, value);
    EXPECT_FALSE(std::filesystem::exists(tmp.file("dfs_shard_00.data")));
    EXPECT_FALSE(std::filesystem::exists(tmp.file("dfs_shard_01.data")));
}

// Four shard files exist before initialization. A descriptor published after
// capacity expansion must work without restarting that existing client.
TEST_F(DfsBackendTest, OpensNewShardDescriptorAfterClientInitialization) {
    const std::string new_path = ShardPath(4);
    PosixFsAdapter adapter;
    ASSERT_TRUE(adapter.Init(tmp_->path()));
    ASSERT_TRUE(adapter.PreallocateFile(new_path, 64 * 1024 * 1024));

    AlignedBuffer expected(4096), actual(4096);
    ASSERT_NE(expected.data(), nullptr);
    ASSERT_NE(actual.data(), nullptr);
    expected.Fill('N');
    actual.Fill('X');
    const DistributedFSDescriptor descriptor{new_path, 0, 4096, 4096, 4};

    auto writes = backend_->BatchWrite(
        {{"new_shard", descriptor, {{expected.data(), expected.size()}}}});
    ASSERT_EQ(writes.size(), 1);
    ASSERT_TRUE(writes[0].has_value());
    auto reads = backend_->BatchRead(
        {{"new_shard", descriptor, {{actual.data(), actual.size()}}}});
    ASSERT_EQ(reads.size(), 1);
    ASSERT_TRUE(reads[0].has_value());
    EXPECT_EQ(std::memcmp(expected.data(), actual.data(), expected.size()), 0);
}

TEST_F(DfsBackendTest, LazyOpenRetriesAfterOpenFailure) {
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = tmp_->path();
    auto config = MakeAllocatorConfig(tmp_->path(), 4, 64 * 1024 * 1024, 4096);
    config.fs_adapter_type = "posix";
    auto adapter = std::make_unique<ControlledPosixFsAdapter>();
    auto* controlled = adapter.get();
    controlled->FailOpenCall(1);
    backend_ = std::make_unique<DistributedStorageBackend>(file_config, config,
                                                           std::move(adapter));
    ASSERT_TRUE(backend_->Init());

    std::string input(4096, 'R'), output(4096, '\0');
    const DistributedFSDescriptor descriptor{ShardPath(1), 0, 4096, 4096, 1};
    const std::vector<DfsWriteRequest> request{
        {"retry", descriptor, {{input.data(), input.size()}}}};
    auto failed = backend_->BatchWrite(request);
    ASSERT_EQ(failed.size(), 1);
    ASSERT_FALSE(failed[0]);
    EXPECT_EQ(failed[0].error(), ErrorCode::FILE_OPEN_FAIL);
    auto retried = backend_->BatchWrite(request);
    ASSERT_EQ(retried.size(), 1);
    ASSERT_TRUE(retried[0]);
    auto reads = backend_->BatchRead(
        {{"retry", descriptor, {{output.data(), output.size()}}}});
    ASSERT_EQ(reads.size(), 1);
    ASSERT_TRUE(reads[0]);
    EXPECT_EQ(output, input);
    EXPECT_EQ(controlled->OpenCallCount(), 2);
}

TEST_F(DfsBackendTest, LazyOpenRejectsMissingAndMalformedShardFiles) {
    AlignedBuffer value(4096);
    ASSERT_NE(value.data(), nullptr);
    value.Fill('V');
    const auto missing = ShardPath(4);
    auto write = backend_->BatchWrite({{"missing",
                                        {missing, 0, 4096, 4096, 4},
                                        {{value.data(), value.size()}}}});
    ASSERT_EQ(write.size(), 1);
    EXPECT_FALSE(write[0]);
    EXPECT_FALSE(std::filesystem::exists(missing));

    PosixFsAdapter adapter;
    ASSERT_TRUE(adapter.Init(tmp_->path()));
    ASSERT_TRUE(adapter.PreallocateFile(missing, 8192));
    write = backend_->BatchWrite({{"wrong_capacity",
                                   {missing, 0, 4096, 4096, 4},
                                   {{value.data(), value.size()}}}});
    ASSERT_EQ(write.size(), 1);
    ASSERT_FALSE(write[0]);
    EXPECT_EQ(write[0].error(), ErrorCode::INVALID_PARAMS);

    const auto mismatched = ShardPath(5);
    ASSERT_TRUE(adapter.PreallocateFile(mismatched, 64 * 1024 * 1024));
    write = backend_->BatchWrite({{"wrong_index",
                                   {mismatched, 0, 4096, 4096, 4},
                                   {{value.data(), value.size()}}}});
    ASSERT_EQ(write.size(), 1);
    ASSERT_FALSE(write[0]);
    EXPECT_EQ(write[0].error(), ErrorCode::INVALID_PARAMS);
}

// Once a shard is open, only the exact path validated at open time skips
// normalization. Aliases and changed descriptors must still be validated
// against the cached shard without reopening it.
TEST_F(DfsBackendTest, CachedShardRevalidatesChangedDescriptors) {
    ControlledPosixFsAdapter* controlled = nullptr;
    auto backend = MakeControlledBackend(tmp_->path(), &controlled);
    ASSERT_TRUE(backend->Init().has_value());

    AlignedBuffer buf(4096);
    ASSERT_NE(buf.data(), nullptr);
    const auto read = [&](const std::string& path, int shard_idx) {
        auto results = backend->BatchRead({{"cached",
                                            {path, 0, 4096, 4096, shard_idx},
                                            {{buf.data(), buf.size()}}}});
        return results.at(0);
    };
    const std::filesystem::path root(tmp_->path());
    const auto name = std::filesystem::path(ShardPath(0)).filename();

    ASSERT_TRUE(read(ShardPath(0), 0));
    ASSERT_TRUE(read(ShardPath(0), 0));
    EXPECT_TRUE(read((root / "." / name).string(), 0));

    for (const auto& [path, shard_idx] :
         std::vector<std::pair<std::string, int>>{
             {ShardPath(1), 0},
             {ShardPath(0), 1},
             {(root / ".." / name).string(), 0}}) {
        SCOPED_TRACE(path + " shard_idx=" + std::to_string(shard_idx));
        auto result = read(path, shard_idx);
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    EXPECT_EQ(controlled->OpenCallCount(), 1);
}

TEST_F(DfsBackendTest, ConcurrentLazyOpenPreservesIndependentWrites) {
    PosixFsAdapter adapter;
    ASSERT_TRUE(adapter.Init(tmp_->path()));
    const auto path = ShardPath(4);
    ASSERT_TRUE(adapter.PreallocateFile(path, 64 * 1024 * 1024));
    std::atomic<bool> start{false};
    std::atomic<int> failures{0};
    std::vector<std::thread> workers;
    for (int i = 0; i < 8; ++i) {
        workers.emplace_back([&, i] {
            AlignedBuffer input(4096), output(4096);
            if (!input.data() || !output.data()) {
                ++failures;
                return;
            }
            input.Fill(static_cast<char>('A' + i));
            output.Fill('X');
            const DistributedFSDescriptor descriptor{
                path, static_cast<uint64_t>(i) * 4096, 4096, 4096, 4};
            while (!start.load()) std::this_thread::yield();
            auto writes =
                backend_->BatchWrite({{std::to_string(i),
                                       descriptor,
                                       {{input.data(), input.size()}}}});
            auto reads =
                backend_->BatchRead({{std::to_string(i),
                                      descriptor,
                                      {{output.data(), output.size()}}}});
            if (writes.size() != 1 || !writes[0] || reads.size() != 1 ||
                !reads[0] ||
                std::memcmp(input.data(), output.data(), input.size())) {
                ++failures;
            }
        });
    }
    start.store(true);
    for (auto& worker : workers) worker.join();
    EXPECT_EQ(failures.load(), 0);
}

TEST_F(DfsBackendTest, BatchWriteUsesExplicitDescriptors) {
    AlignedBuffer write_buf(4096);
    ASSERT_NE(write_buf.data(), nullptr);
    write_buf.Fill('E');

    std::vector<DfsWriteRequest> requests{
        {"explicit",
         {ShardPath(1), 0, 4096, 4096, 1},
         {{write_buf.data(), write_buf.size()}}},
        {"bad_path",
         {tmp_->file("wrong.data"), 4096, 4096, 4096, 0},
         {{write_buf.data(), write_buf.size()}}},
        {"bad_size",
         {ShardPath(0), 4096, 2048, 4096, 0},
         {{write_buf.data(), write_buf.size()}}},
    };
    auto results = backend_->BatchWrite(requests);
    ASSERT_EQ(results.size(), 3);
    EXPECT_TRUE(results[0].has_value());
    ASSERT_FALSE(results[1].has_value());
    EXPECT_EQ(results[1].error(), ErrorCode::INVALID_PARAMS);
    ASSERT_FALSE(results[2].has_value());
    EXPECT_EQ(results[2].error(), ErrorCode::INVALID_PARAMS);

    AlignedBuffer read_buf(4096);
    auto read_results =
        backend_->BatchRead({{"explicit",
                              requests[0].descriptor,
                              {{read_buf.data(), read_buf.size()}}}});
    ASSERT_EQ(read_results.size(), 1);
    ASSERT_TRUE(read_results[0].has_value());
    EXPECT_EQ(std::memcmp(write_buf.data(), read_buf.data(), write_buf.size()),
              0);
}

TEST_F(DfsBackendTest, BatchWritePreservesPerKeyWriteErrors) {
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = tmp_->path();

    DistributedStorageConfig distributed_config;
    distributed_config.fsdir = tmp_->path();
    distributed_config.fs_adapter_type = "posix";
    distributed_config.shard_count = 4;
    distributed_config.shard_capacity = 64 * 1024 * 1024;
    distributed_config.alignment = 4096;

    auto adapter = std::make_unique<ControlledPosixFsAdapter>();
    auto* controlled_adapter = adapter.get();
    auto backend = std::make_unique<DistributedStorageBackend>(
        file_config, distributed_config, std::move(adapter));
    ASSERT_TRUE(backend->Init().has_value());
    // Offset-based injection so the reopen-and-retry hits the same failure and
    // the error still surfaces. "failed" is a hard error (retried once);
    // "short" is a short write (not retried).
    controlled_adapter->FailWriteAtOffset(4096);
    controlled_adapter->ShortWriteAtOffset(8192);

    AlignedBuffer write_buf(4096);
    ASSERT_NE(write_buf.data(), nullptr);
    std::vector<DfsWriteRequest> requests{
        {"ok",
         {ShardPath(0), 0, 4096, 4096, 0},
         {{write_buf.data(), write_buf.size()}}},
        {"failed",
         {ShardPath(0), 4096, 4096, 4096, 0},
         {{write_buf.data(), write_buf.size()}}},
        {"short",
         {ShardPath(0), 8192, 4096, 4096, 0},
         {{write_buf.data(), write_buf.size()}}},
    };
    auto results = backend->BatchWrite(requests);
    ASSERT_EQ(results.size(), 3);
    EXPECT_TRUE(results[0].has_value());
    ASSERT_FALSE(results[1].has_value());
    EXPECT_EQ(results[1].error(), ErrorCode::FILE_WRITE_FAIL);
    ASSERT_FALSE(results[2].has_value());
    EXPECT_EQ(results[2].error(), ErrorCode::FILE_WRITE_FAIL);
    // Shard opened once, then reopened once for the hard-failed write; the
    // short write is not retried.
    EXPECT_EQ(controlled_adapter->OpenCallCount(), 2);
}

TEST_F(DfsBackendTest, BatchReadUsesExplicitDescriptorsAndMultipleSlices) {
    AlignedBuffer first_value(4096), second_value(4096);
    ASSERT_NE(first_value.data(), nullptr);
    ASSERT_NE(second_value.data(), nullptr);
    first_value.Fill('R');
    second_value.Fill('S');

    const DistributedFSDescriptor first_desc{ShardPath(0), 0, 4096, 4096, 0};
    const DistributedFSDescriptor second_desc{ShardPath(0), 4096, 4096, 4096,
                                              0};
    auto write_results = backend_->BatchWrite(
        {{"same_key", first_desc, {{first_value.data(), first_value.size()}}},
         {"other_key",
          second_desc,
          {{second_value.data(), second_value.size()}}}});
    ASSERT_EQ(write_results.size(), 2);
    ASSERT_TRUE(write_results[0].has_value());
    ASSERT_TRUE(write_results[1].has_value());

    AlignedBuffer output_0(1024), output_1(3072), unused(64);
    ASSERT_NE(output_0.data(), nullptr);
    ASSERT_NE(output_1.data(), nullptr);
    ASSERT_NE(unused.data(), nullptr);
    unused.Fill('U');
    std::vector<DfsReadRequest> requests{
        {"same_key",
         first_desc,
         {{output_0.data(), output_0.size()},
          {output_1.data(), output_1.size()},
          {unused.data(), unused.size()}}},
        {"too_small", first_desc, {{output_0.data(), output_0.size()}}},
        {"null_slice", first_desc, {{nullptr, first_desc.object_size}}},
    };
    auto read_results = backend_->BatchRead(requests);
    ASSERT_EQ(read_results.size(), requests.size());
    ASSERT_TRUE(read_results[0].has_value());
    ASSERT_FALSE(read_results[1].has_value());
    EXPECT_EQ(read_results[1].error(), ErrorCode::INVALID_PARAMS);
    ASSERT_FALSE(read_results[2].has_value());
    EXPECT_EQ(read_results[2].error(), ErrorCode::INVALID_PARAMS);

    EXPECT_EQ(std::memcmp(first_value.data(), output_0.data(), output_0.size()),
              0);
    EXPECT_EQ(std::memcmp(first_value.data() + output_0.size(), output_1.data(),
                          output_1.size()),
              0);
    for (size_t i = 0; i < unused.size(); ++i) {
        EXPECT_EQ(unused.data()[i], 'U');
    }
}

TEST_F(DfsBackendTest, BatchReadPreservesPerKeyErrors) {
    // Failures are injected by file offset, so the failing indexes stay fixed
    // when the reads run concurrently. Use the pool to cover I/O errors and
    // reopen-on-failure on the parallel path.
    EnvGuard env;
    env.Set("MOONCAKE_DFS_READ_THREADS", "8");

    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = tmp_->path();

    DistributedStorageConfig distributed_config;
    distributed_config.fsdir = tmp_->path();
    distributed_config.fs_adapter_type = "posix";
    distributed_config.shard_count = 4;
    distributed_config.shard_capacity = 64 * 1024 * 1024;
    distributed_config.alignment = 4096;

    auto adapter = std::make_unique<ControlledPosixFsAdapter>();
    auto* controlled_adapter = adapter.get();
    auto backend = std::make_unique<DistributedStorageBackend>(
        file_config, distributed_config, std::move(adapter));
    ASSERT_TRUE(backend->Init().has_value());

    AlignedBuffer write_buf(4096);
    ASSERT_NE(write_buf.data(), nullptr);
    write_buf.Fill('T');
    std::vector<DfsWriteRequest> writes;
    for (size_t i = 0; i < 4; ++i) {
        writes.push_back({"key_" + std::to_string(i),
                          {ShardPath(0), i * 4096, 4096, 4096, 0},
                          {{write_buf.data(), write_buf.size()}}});
    }
    auto write_results = backend->BatchWrite(writes);
    ASSERT_EQ(write_results.size(), writes.size());
    for (const auto& result : write_results) {
        ASSERT_TRUE(result.has_value());
    }

    controlled_adapter->FailReadAtOffset(4096);
    controlled_adapter->ShortReadAtOffset(8192);
    AlignedBuffer out0(4096), out1(4096), out2(4096), out3(4096);
    std::vector<DfsReadRequest> reads{
        {"ok_0", writes[0].descriptor, {{out0.data(), out0.size()}}},
        {"failed", writes[1].descriptor, {{out1.data(), out1.size()}}},
        {"short", writes[2].descriptor, {{out2.data(), out2.size()}}},
        {"ok_3", writes[3].descriptor, {{out3.data(), out3.size()}}},
    };
    auto read_results = backend->BatchRead(reads);
    ASSERT_EQ(read_results.size(), reads.size());
    EXPECT_TRUE(read_results[0].has_value());
    ASSERT_FALSE(read_results[1].has_value());
    EXPECT_EQ(read_results[1].error(), ErrorCode::FILE_READ_FAIL);
    ASSERT_FALSE(read_results[2].has_value());
    EXPECT_EQ(read_results[2].error(), ErrorCode::FILE_READ_FAIL);
    EXPECT_TRUE(read_results[3].has_value());
    EXPECT_EQ(std::memcmp(write_buf.data(), out3.data(), write_buf.size()), 0);
    // One open for the initial writes, one reopen for the hard-failed read; the
    // short read is not retried.
    EXPECT_EQ(controlled_adapter->OpenCallCount(), 2);
}

TEST_F(DfsBackendTest, RangeReadRejectsTruncatedObjectWithoutReadingTail) {
    AlignedBuffer write_buf(4096);
    ASSERT_NE(write_buf.data(), nullptr);
    write_buf.Fill('T');
    const DistributedFSDescriptor desc{ShardPath(0), 0, 4096, 4096, 0};
    auto write_results = backend_->BatchWrite(
        {{"key", desc, {{write_buf.data(), write_buf.size()}}}});
    ASSERT_EQ(write_results.size(), 1);
    ASSERT_TRUE(write_results[0].has_value());

    AlignedBuffer window(512);
    ASSERT_NE(window.data(), nullptr);
    const DfsReadRequest request{
        "key", desc, {{window.data(), window.size()}}, 0, true};
    auto intact = backend_->BatchRead({request});
    ASSERT_EQ(intact.size(), 1);
    ASSERT_TRUE(intact[0].has_value());
    EXPECT_EQ(std::memcmp(write_buf.data(), window.data(), window.size()), 0);

    // The requested 512 bytes are still present. The object is not.
    std::error_code ec;
    std::filesystem::resize_file(desc.file_path,
                                 desc.offset + desc.object_size / 2, ec);
    ASSERT_FALSE(ec) << ec.message();
    window.Fill('Z');
    auto truncated = backend_->BatchRead({request});
    ASSERT_EQ(truncated.size(), 1);
    ASSERT_FALSE(truncated[0].has_value());
    EXPECT_EQ(truncated[0].error(), ErrorCode::FILE_READ_FAIL);
    EXPECT_EQ(window.data()[0], 'Z');
}

TEST_F(DfsBackendTest, ConcurrentReadsShareOneCachedShard) {
    for (bool concurrent : {false, true}) {
        SCOPED_TRACE(concurrent);
        auto adapter = std::make_unique<BlockingReadFsAdapter>();
        auto* controlled = adapter.get();
        controlled->SetSupportsConcurrentReadAt(concurrent);
        auto backend =
            MakeControlledBackend(tmp_->path(), nullptr, std::move(adapter));
        ASSERT_TRUE(backend->Init());

        AlignedBuffer source(4096), first(4096), second(4096);
        source.Fill('R');
        const DistributedFSDescriptor desc{ShardPath(0), 0, 4096, 4096, 0};
        ASSERT_TRUE(backend->BatchWrite(
            {{"key", desc, {{source.data(), source.size()}}}})[0]);

        auto read = [&](AlignedBuffer& out) {
            return backend->BatchRead(
                {{"key", desc, {{out.data(), out.size()}}}});
        };
        auto first_read =
            std::async(std::launch::async, [&] { return read(first); });
        const bool first_entered = controlled->WaitForReads(1);
        std::promise<void> second_started;
        auto second_read = std::async(std::launch::async, [&] {
            second_started.set_value();
            return read(second);
        });
        second_started.get_future().wait();
        const bool both_entered = controlled->WaitForReads(
            2, concurrent ? std::chrono::seconds(5)
                          : std::chrono::milliseconds(100));
        controlled->ReleaseReads();

        EXPECT_TRUE(first_entered);
        EXPECT_EQ(both_entered, concurrent);
        EXPECT_TRUE(first_read.get()[0]);
        EXPECT_TRUE(second_read.get()[0]);
        EXPECT_EQ(controlled->OpenCallCount(), 1);
        EXPECT_EQ(std::memcmp(source.data(), first.data(), source.size()), 0);
        EXPECT_EQ(std::memcmp(source.data(), second.data(), source.size()), 0);
    }
}

TEST_F(DfsBackendTest, ShardWriteWaitsForActiveRead) {
    auto adapter = std::make_unique<BlockingReadFsAdapter>();
    auto* controlled = adapter.get();
    auto backend =
        MakeControlledBackend(tmp_->path(), nullptr, std::move(adapter));
    ASSERT_TRUE(backend->Init());

    AlignedBuffer source(4096), out(4096);
    source.Fill('W');
    const DistributedFSDescriptor desc{ShardPath(0), 0, 4096, 4096, 0};
    const std::vector<DfsWriteRequest> writes{
        {"key", desc, {{source.data(), source.size()}}}};
    ASSERT_TRUE(backend->BatchWrite(writes)[0]);

    auto reader = std::async(std::launch::async, [&] {
        return backend->BatchRead({{"key", desc, {{out.data(), out.size()}}}});
    });
    const bool read_entered = controlled->WaitForReads(1);
    std::promise<void> writer_started;
    auto writer = std::async(std::launch::async, [&] {
        writer_started.set_value();
        return backend->BatchWrite(writes);
    });
    writer_started.get_future().wait();
    const auto write_status = writer.wait_for(std::chrono::milliseconds(50));
    const int write_calls = controlled->WriteCallCount();
    controlled->ReleaseReads();

    EXPECT_TRUE(read_entered);
    EXPECT_EQ(write_status, std::future_status::timeout);
    EXPECT_EQ(write_calls, 1);
    EXPECT_TRUE(reader.get()[0]);
    EXPECT_TRUE(writer.get()[0]);
    EXPECT_EQ(std::memcmp(source.data(), out.data(), source.size()), 0);
}

TEST_F(DfsBackendTest, ShardReopenWaitsForOtherReaders) {
    auto adapter = std::make_unique<BlockingReadFsAdapter>(false);
    auto* controlled = adapter.get();
    auto backend =
        MakeControlledBackend(tmp_->path(), nullptr, std::move(adapter));
    ASSERT_TRUE(backend->Init());

    AlignedBuffer source(4096), first(4096), second(4096);
    source.Fill('F');
    const DistributedFSDescriptor first_desc{ShardPath(0), 0, 4096, 4096, 0};
    const DistributedFSDescriptor second_desc{ShardPath(0), 4096, 4096, 4096,
                                              0};
    const auto writes = backend->BatchWrite(
        {{"first", first_desc, {{source.data(), source.size()}}},
         {"second", second_desc, {{source.data(), source.size()}}}});
    ASSERT_TRUE(writes[0]);
    ASSERT_TRUE(writes[1]);
    // The offset-zero reader blocks before calling the real read; the other
    // reader fails first and must wait for that reader before reopening.
    controlled->FailReadCall(1);
    auto first_read = std::async(std::launch::async, [&] {
        return backend->BatchRead(
            {{"first", first_desc, {{first.data(), first.size()}}}});
    });
    const bool first_entered = controlled->WaitForReads(1);
    auto second_read = std::async(std::launch::async, [&] {
        return backend->BatchRead(
            {{"second", second_desc, {{second.data(), second.size()}}}});
    });
    const bool failure_observed = controlled->WaitForReadFailure();
    const auto repair_status =
        second_read.wait_for(std::chrono::milliseconds(50));
    const int closes_before_release = controlled->CloseCallCount();
    controlled->ReleaseReads();

    EXPECT_TRUE(first_entered);
    EXPECT_TRUE(failure_observed);
    EXPECT_EQ(repair_status, std::future_status::timeout);
    EXPECT_EQ(closes_before_release, 0);
    EXPECT_TRUE(first_read.get()[0]);
    EXPECT_TRUE(second_read.get()[0]);
    EXPECT_FALSE(controlled->ClosedWhileReading());
    EXPECT_EQ(controlled->OpenCallCount(), 2);
    EXPECT_EQ(std::memcmp(source.data(), first.data(), source.size()), 0);
    EXPECT_EQ(std::memcmp(source.data(), second.data(), source.size()), 0);
}

TEST_F(DfsBackendTest, WriteReopensStaleDescriptorAndSucceeds) {
    ControlledPosixFsAdapter* controlled = nullptr;
    auto backend = MakeControlledBackend(tmp_->path(), &controlled);
    ASSERT_TRUE(backend->Init().has_value());

    // The first write fails as if the descriptor went stale; the backend should
    // reopen the shard once and retry, so the write ultimately succeeds.
    controlled->FailWriteCall(1);

    AlignedBuffer write_buf(4096);
    ASSERT_NE(write_buf.data(), nullptr);
    write_buf.Fill('W');
    const DistributedFSDescriptor desc{ShardPath(0), 0, 4096, 4096, 0};
    auto results = backend->BatchWrite(
        {{"key", desc, {{write_buf.data(), write_buf.size()}}}});
    ASSERT_EQ(results.size(), 1);
    EXPECT_TRUE(results[0].has_value());
    // One failed write + one retried write.
    EXPECT_EQ(controlled->WriteCallCount(), 2);
    // One initial open in GetOrOpenShard + one reopen.
    EXPECT_EQ(controlled->OpenCallCount(), 2);

    AlignedBuffer read_buf(4096);
    ASSERT_NE(read_buf.data(), nullptr);
    auto read_results = backend->BatchRead(
        {{"key", desc, {{read_buf.data(), read_buf.size()}}}});
    ASSERT_EQ(read_results.size(), 1);
    ASSERT_TRUE(read_results[0].has_value());
    EXPECT_EQ(std::memcmp(write_buf.data(), read_buf.data(), write_buf.size()),
              0);
}

TEST_F(DfsBackendTest, ReadReopensStaleDescriptorAndSucceeds) {
    ControlledPosixFsAdapter* controlled = nullptr;
    auto backend = MakeControlledBackend(tmp_->path(), &controlled);
    ASSERT_TRUE(backend->Init().has_value());

    AlignedBuffer write_buf(4096);
    ASSERT_NE(write_buf.data(), nullptr);
    write_buf.Fill('R');
    const DistributedFSDescriptor desc{ShardPath(0), 0, 4096, 4096, 0};
    auto write_results = backend->BatchWrite(
        {{"key", desc, {{write_buf.data(), write_buf.size()}}}});
    ASSERT_EQ(write_results.size(), 1);
    ASSERT_TRUE(write_results[0].has_value());
    const int opens_after_write = controlled->OpenCallCount();

    // The first read fails; the backend should reopen the shard once and retry.
    controlled->FailReadCall(1);
    AlignedBuffer read_buf(4096);
    ASSERT_NE(read_buf.data(), nullptr);
    auto read_results = backend->BatchRead(
        {{"key", desc, {{read_buf.data(), read_buf.size()}}}});
    ASSERT_EQ(read_results.size(), 1);
    ASSERT_TRUE(read_results[0].has_value());
    // One failed read + one retried read.
    EXPECT_EQ(controlled->ReadCallCount(), 2);
    // The read path reopens exactly once on top of the shard already opened by
    // the write.
    EXPECT_EQ(controlled->OpenCallCount(), opens_after_write + 1);
    EXPECT_EQ(std::memcmp(write_buf.data(), read_buf.data(), write_buf.size()),
              0);
}

TEST_F(DfsBackendTest, WriteReopenExhaustedSurfacesError) {
    ControlledPosixFsAdapter* controlled = nullptr;
    auto backend = MakeControlledBackend(tmp_->path(), &controlled);
    ASSERT_TRUE(backend->Init().has_value());

    // A persistent failure at this offset survives the reopen-and-retry, so the
    // error must surface after exactly one retry.
    controlled->FailWriteAtOffset(0);

    AlignedBuffer write_buf(4096);
    ASSERT_NE(write_buf.data(), nullptr);
    const DistributedFSDescriptor desc{ShardPath(0), 0, 4096, 4096, 0};
    auto results = backend->BatchWrite(
        {{"key", desc, {{write_buf.data(), write_buf.size()}}}});
    ASSERT_EQ(results.size(), 1);
    ASSERT_FALSE(results[0].has_value());
    EXPECT_EQ(results[0].error(), ErrorCode::FILE_WRITE_FAIL);
    // Retry is bounded to one attempt: initial write + one retry.
    EXPECT_EQ(controlled->WriteCallCount(), 2);
    // Initial open + one reopen; no unbounded reopen loop.
    EXPECT_EQ(controlled->OpenCallCount(), 2);
}

TEST_F(DfsBackendTest, ReadReopenExhaustedSurfacesError) {
    ControlledPosixFsAdapter* controlled = nullptr;
    auto backend = MakeControlledBackend(tmp_->path(), &controlled);
    ASSERT_TRUE(backend->Init().has_value());

    AlignedBuffer write_buf(4096);
    ASSERT_NE(write_buf.data(), nullptr);
    write_buf.Fill('X');
    const DistributedFSDescriptor desc{ShardPath(0), 0, 4096, 4096, 0};
    auto write_results = backend->BatchWrite(
        {{"key", desc, {{write_buf.data(), write_buf.size()}}}});
    ASSERT_EQ(write_results.size(), 1);
    ASSERT_TRUE(write_results[0].has_value());
    const int reads_before = controlled->ReadCallCount();

    // Persistent read failure survives the reopen-and-retry.
    controlled->FailReadAtOffset(0);
    AlignedBuffer read_buf(4096);
    ASSERT_NE(read_buf.data(), nullptr);
    auto read_results = backend->BatchRead(
        {{"key", desc, {{read_buf.data(), read_buf.size()}}}});
    ASSERT_EQ(read_results.size(), 1);
    ASSERT_FALSE(read_results[0].has_value());
    EXPECT_EQ(read_results[0].error(), ErrorCode::FILE_READ_FAIL);
    // Retry bounded to one attempt: initial read + one retry.
    EXPECT_EQ(controlled->ReadCallCount(), reads_before + 2);
}

TEST_F(DfsBackendTest, WriteSkipsReopenWhenAdapterOptsOut) {
    ControlledPosixFsAdapter* controlled = nullptr;
    auto backend = MakeControlledBackend(tmp_->path(), &controlled);
    ASSERT_TRUE(backend->Init().has_value());

    // An adapter whose faults are not fd-recoverable (SupportsFdReopen() ==
    // false, modelling 3FS) must surface the write error directly, with no
    // reopen-and-retry.
    controlled->SetSupportsFdReopen(false);
    controlled->FailWriteCall(1);

    AlignedBuffer write_buf(4096);
    ASSERT_NE(write_buf.data(), nullptr);
    const DistributedFSDescriptor desc{ShardPath(0), 0, 4096, 4096, 0};
    auto results = backend->BatchWrite(
        {{"key", desc, {{write_buf.data(), write_buf.size()}}}});
    ASSERT_EQ(results.size(), 1);
    ASSERT_FALSE(results[0].has_value());
    EXPECT_EQ(results[0].error(), ErrorCode::FILE_WRITE_FAIL);
    // No retry and no reopen: exactly one write, one initial open.
    EXPECT_EQ(controlled->WriteCallCount(), 1);
    EXPECT_EQ(controlled->OpenCallCount(), 1);
}

TEST_F(DfsBackendTest, ReadSkipsReopenWhenAdapterOptsOut) {
    ControlledPosixFsAdapter* controlled = nullptr;
    auto backend = MakeControlledBackend(tmp_->path(), &controlled);
    ASSERT_TRUE(backend->Init().has_value());

    AlignedBuffer write_buf(4096);
    ASSERT_NE(write_buf.data(), nullptr);
    write_buf.Fill('N');
    const DistributedFSDescriptor desc{ShardPath(0), 0, 4096, 4096, 0};
    auto write_results = backend->BatchWrite(
        {{"key", desc, {{write_buf.data(), write_buf.size()}}}});
    ASSERT_EQ(write_results.size(), 1);
    ASSERT_TRUE(write_results[0].has_value());
    const int opens_after_write = controlled->OpenCallCount();

    // Opt out of fd reopen, then fail the read: the error must surface with no
    // reopen-and-retry.
    controlled->SetSupportsFdReopen(false);
    controlled->FailReadCall(1);
    AlignedBuffer read_buf(4096);
    ASSERT_NE(read_buf.data(), nullptr);
    auto read_results = backend->BatchRead(
        {{"key", desc, {{read_buf.data(), read_buf.size()}}}});
    ASSERT_EQ(read_results.size(), 1);
    ASSERT_FALSE(read_results[0].has_value());
    EXPECT_EQ(read_results[0].error(), ErrorCode::FILE_READ_FAIL);
    // No reopen on the read path when the adapter opts out.
    EXPECT_EQ(controlled->OpenCallCount(), opens_after_write);
}

TEST_F(DfsBackendTest, ReopenOpenFailureLeavesShardReopenable) {
    ControlledPosixFsAdapter* controlled = nullptr;
    auto backend = MakeControlledBackend(tmp_->path(), &controlled);
    ASSERT_TRUE(backend->Init().has_value());

    // First write fails, triggering a reopen whose OpenFile (the 2nd open) also
    // fails. The shard's fd must be reset to -1 so a later request can re-open
    // it and succeed.
    controlled->FailWriteCall(1);
    controlled->FailOpenCall(2);

    AlignedBuffer write_buf(4096);
    ASSERT_NE(write_buf.data(), nullptr);
    write_buf.Fill('Z');
    const DistributedFSDescriptor desc{ShardPath(0), 0, 4096, 4096, 0};
    auto first = backend->BatchWrite(
        {{"key", desc, {{write_buf.data(), write_buf.size()}}}});
    ASSERT_EQ(first.size(), 1);
    ASSERT_FALSE(first[0].has_value());
    EXPECT_EQ(first[0].error(), ErrorCode::FILE_WRITE_FAIL);

    // The reopen failure left fd == -1; the next write re-initializes the shard
    // (3rd open) and succeeds because both the write-fail and open-fail
    // triggers are one-shot on earlier call indices.
    auto second = backend->BatchWrite(
        {{"key", desc, {{write_buf.data(), write_buf.size()}}}});
    ASSERT_EQ(second.size(), 1);
    ASSERT_TRUE(second[0].has_value());
    EXPECT_EQ(controlled->OpenCallCount(), 3);

    AlignedBuffer read_buf(4096);
    ASSERT_NE(read_buf.data(), nullptr);
    auto read_results = backend->BatchRead(
        {{"key", desc, {{read_buf.data(), read_buf.size()}}}});
    ASSERT_EQ(read_results.size(), 1);
    ASSERT_TRUE(read_results[0].has_value());
    EXPECT_EQ(std::memcmp(write_buf.data(), read_buf.data(), write_buf.size()),
              0);
}

TEST_F(DfsBackendTest, ConcurrentWritesWithReopenPreserveData) {
    ControlledPosixFsAdapter* controlled = nullptr;
    auto backend = MakeControlledBackend(tmp_->path(), &controlled);
    ASSERT_TRUE(backend->Init().has_value());

    constexpr int kThreads = 8;
    constexpr int64_t kBlock = 4096;
    // One thread's write fails exactly once and must recover via a single
    // reopen. Shard writes and reopen are exclusive, so close+reopen cannot
    // race the other threads' writes.
    controlled->FailWriteAtOffsetOnce(3 * kBlock);

    std::vector<std::unique_ptr<AlignedBuffer>> buffers(kThreads);
    for (int i = 0; i < kThreads; ++i) {
        buffers[i] = std::make_unique<AlignedBuffer>(kBlock);
        ASSERT_NE(buffers[i]->data(), nullptr);
        buffers[i]->Fill(static_cast<char>('A' + i));
    }

    std::vector<std::thread> threads;
    std::atomic<int> failures{0};
    for (int i = 0; i < kThreads; ++i) {
        threads.emplace_back([&, i]() {
            const DistributedFSDescriptor desc{
                ShardPath(0), static_cast<uint64_t>(i * kBlock), kBlock, kBlock,
                0};
            auto results = backend->BatchWrite(
                {{"key_" + std::to_string(i),
                  desc,
                  {{buffers[i]->data(), buffers[i]->size()}}}});
            if (results.size() != 1 || !results[0].has_value()) {
                ++failures;
            }
        });
    }
    for (auto& t : threads) t.join();
    EXPECT_EQ(failures.load(), 0);

    // Every distinct offset must hold exactly the bytes its writer produced,
    // including the offset that went through the reopen path.
    for (int i = 0; i < kThreads; ++i) {
        AlignedBuffer read_buf(kBlock);
        ASSERT_NE(read_buf.data(), nullptr);
        const DistributedFSDescriptor desc{
            ShardPath(0), static_cast<uint64_t>(i * kBlock), kBlock, kBlock, 0};
        auto read_results =
            backend->BatchRead({{"key_" + std::to_string(i),
                                 desc,
                                 {{read_buf.data(), read_buf.size()}}}});
        ASSERT_EQ(read_results.size(), 1);
        ASSERT_TRUE(read_results[0].has_value());
        EXPECT_EQ(std::memcmp(buffers[i]->data(), read_buf.data(), kBlock), 0);
    }
}

TEST_F(DfsBackendTest, RejectsInvalidDescriptorRangesBeforeIo) {
    constexpr uint64_t kShardCapacity = 64 * 1024 * 1024;

    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = tmp_->path();

    DistributedStorageConfig distributed_config;
    distributed_config.fsdir = tmp_->path();
    distributed_config.fs_adapter_type = "posix";
    distributed_config.shard_count = 4;
    distributed_config.shard_capacity = kShardCapacity;
    distributed_config.alignment = 4096;

    auto adapter = std::make_unique<ControlledPosixFsAdapter>();
    auto* controlled_adapter = adapter.get();
    auto backend = std::make_unique<DistributedStorageBackend>(
        file_config, distributed_config, std::move(adapter));
    ASSERT_TRUE(backend->Init().has_value());

    AlignedBuffer small_buf(4096);
    AlignedBuffer large_buf(8192);
    ASSERT_NE(small_buf.data(), nullptr);
    ASSERT_NE(large_buf.data(), nullptr);

    std::vector<DfsWriteRequest> requests{
        {"past_capacity",
         {ShardPath(0), kShardCapacity, 4096, 4096, 0},
         {{small_buf.data(), small_buf.size()}}},
        {"object_exceeds_allocation",
         {ShardPath(0), 0, 8192, 4096, 0},
         {{large_buf.data(), large_buf.size()}}},
        {"overflow",
         {ShardPath(0), std::numeric_limits<uint64_t>::max() - 4095, 4096, 4096,
          0},
         {{small_buf.data(), small_buf.size()}}},
        {"unaligned_offset",
         {ShardPath(0), 1, 4096, 4096, 0},
         {{small_buf.data(), small_buf.size()}}},
    };

    auto write_results = backend->BatchWrite(requests);
    ASSERT_EQ(write_results.size(), requests.size());
    for (const auto& result : write_results) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    EXPECT_EQ(controlled_adapter->WriteCallCount(), 0);

    AlignedBuffer read_buf(8192);
    ASSERT_NE(read_buf.data(), nullptr);
    std::vector<DfsReadRequest> read_requests;
    for (const auto& request : requests) {
        read_requests.push_back({request.key,
                                 request.descriptor,
                                 {{read_buf.data(), read_buf.size()}}});
    }
    auto read_results = backend->BatchRead(read_requests);
    ASSERT_EQ(read_results.size(), read_requests.size());
    for (const auto& result : read_results) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
    EXPECT_EQ(controlled_adapter->ReadCallCount(), 0);
}

TEST_F(DfsBackendTest, KeyOnlyStorageBackendOperationsAreNotSupported) {
    std::unordered_map<std::string, std::vector<Slice>> offload_batch;
    auto offload_result = backend_->BatchOffload(
        offload_batch,
        [](const std::vector<std::string>&,
           std::vector<StorageObjectMetadata>&) { return ErrorCode::OK; });
    ASSERT_FALSE(offload_result.has_value());
    EXPECT_EQ(offload_result.error(), ErrorCode::NOT_SUPPORTED);

    std::unordered_map<std::string, Slice> load_batch;
    auto load_result = backend_->BatchLoad(load_batch);
    ASSERT_FALSE(load_result.has_value());
    EXPECT_EQ(load_result.error(), ErrorCode::NOT_SUPPORTED);

    auto exists_result = backend_->IsExist("key");
    ASSERT_FALSE(exists_result.has_value());
    EXPECT_EQ(exists_result.error(), ErrorCode::NOT_SUPPORTED);
    auto enabled_result = backend_->IsEnableOffloading();
    ASSERT_TRUE(enabled_result.has_value());
    EXPECT_FALSE(*enabled_result);
}

TEST_F(DfsBackendTest, BatchReadAndWriteAcceptUnalignedBuffers) {
    constexpr size_t kObjectSize = 1234;
    AlignedBuffer write_storage(kObjectSize + 1);
    AlignedBuffer read_storage(kObjectSize + 3);
    ASSERT_NE(write_storage.data(), nullptr);
    ASSERT_NE(read_storage.data(), nullptr);

    char* write_ptr = write_storage.data() + 1;
    char* read_ptr = read_storage.data() + 3;
    ASSERT_NE(reinterpret_cast<std::uintptr_t>(write_ptr) % 4096, 0);
    ASSERT_NE(reinterpret_cast<std::uintptr_t>(read_ptr) % 4096, 0);
    for (size_t i = 0; i < kObjectSize; ++i) {
        write_ptr[i] = static_cast<char>('a' + (i % 26));
    }

    const DistributedFSDescriptor descriptor{ShardPath(0), 0, kObjectSize, 4096,
                                             0};
    auto write_results = backend_->BatchWrite(
        {{"unaligned", descriptor, {{write_ptr, kObjectSize}}}});
    ASSERT_EQ(write_results.size(), 1);
    ASSERT_TRUE(write_results[0].has_value());

    auto read_results = backend_->BatchRead(
        {{"unaligned", descriptor, {{read_ptr, kObjectSize}}}});
    ASSERT_EQ(read_results.size(), 1);
    ASSERT_TRUE(read_results[0].has_value());
    EXPECT_EQ(std::memcmp(write_ptr, read_ptr, kObjectSize), 0);
}

TEST_F(DfsBackendTest, MultipleKeysAcrossShards) {
    AlignedBuffer key0(4096), key1(4096), key2(8192);
    ASSERT_NE(key0.data(), nullptr);
    ASSERT_NE(key1.data(), nullptr);
    ASSERT_NE(key2.data(), nullptr);
    key0.Fill('A');
    key1.Fill('B');
    key2.Fill('C');

    const std::vector<DistributedFSDescriptor> descriptors{
        {ShardPath(0), 0, key0.size(), key0.size(), 0},
        {ShardPath(0), 4096, key1.size(), key1.size(), 0},
        {ShardPath(1), 0, key2.size(), key2.size(), 1},
    };
    auto write_results = backend_->BatchWrite(
        {{"key0", descriptors[0], {{key0.data(), key0.size()}}},
         {"key1", descriptors[1], {{key1.data(), key1.size()}}},
         {"key2", descriptors[2], {{key2.data(), key2.size()}}}});
    ASSERT_EQ(write_results.size(), 3);
    EXPECT_TRUE(write_results[0].has_value());
    EXPECT_TRUE(write_results[1].has_value());
    EXPECT_TRUE(write_results[2].has_value());

    AlignedBuffer out0(4096), out1(4096), out2(8192);
    ASSERT_NE(out0.data(), nullptr);
    ASSERT_NE(out1.data(), nullptr);
    ASSERT_NE(out2.data(), nullptr);
    auto read_results = backend_->BatchRead(
        {{"key0", descriptors[0], {{out0.data(), out0.size()}}},
         {"key1", descriptors[1], {{out1.data(), out1.size()}}},
         {"key2", descriptors[2], {{out2.data(), out2.size()}}}});
    ASSERT_EQ(read_results.size(), 3);
    EXPECT_TRUE(read_results[0].has_value());
    EXPECT_TRUE(read_results[1].has_value());
    EXPECT_TRUE(read_results[2].has_value());
    EXPECT_EQ(std::memcmp(key0.data(), out0.data(), key0.size()), 0);
    EXPECT_EQ(std::memcmp(key1.data(), out1.data(), key1.size()), 0);
    EXPECT_EQ(std::memcmp(key2.data(), out2.data(), key2.size()), 0);
}

TEST_F(DfsBackendTest, LargeObject) {
    constexpr size_t kLargeSize = 33 * 1024 * 1024;
    AlignedBuffer write_buf(kLargeSize);
    ASSERT_NE(write_buf.data(), nullptr);
    write_buf.Fill('L');
    const DistributedFSDescriptor descriptor{ShardPath(2), 0, write_buf.size(),
                                             write_buf.size(), 2};
    auto write_results = backend_->BatchWrite(
        {{"large", descriptor, {{write_buf.data(), write_buf.size()}}}});
    ASSERT_EQ(write_results.size(), 1);
    ASSERT_TRUE(write_results[0].has_value());

    AlignedBuffer read_buf(kLargeSize);
    ASSERT_NE(read_buf.data(), nullptr);
    auto read_results = backend_->BatchRead(
        {{"large", descriptor, {{read_buf.data(), read_buf.size()}}}});
    ASSERT_EQ(read_results.size(), 1);
    ASSERT_TRUE(read_results[0].has_value());
    EXPECT_EQ(std::memcmp(write_buf.data(), read_buf.data(), kLargeSize), 0);
}

// Requests whose size or buffer O_DIRECT cannot take go through an aligned
// copy.
TEST(PosixFsAdapterODirectTest, AlignedAndUnalignedRequestsRoundTrip) {
    EnvGuard env;
    env.Set("MOONCAKE_DFS_POSIX_O_DIRECT", "1");
    const size_t block = DefaultPosixDfsAlignment();
    EXPECT_EQ(block, std::max<size_t>(4096, ::sysconf(_SC_PAGESIZE)));

    TempDir tmp("dfs_odirect");
    PosixFsAdapter adapter;
    ASSERT_TRUE(adapter.Init(tmp.path()).has_value());
    auto fd = adapter.OpenFile(tmp.file("f"));
    if (!fd) GTEST_SKIP() << "no O_DIRECT on this filesystem";
    EXPECT_NE(::fcntl(*fd, F_GETFL) & O_DIRECT, 0);

    AlignedBuffer out(3 * block, block);
    AlignedBuffer in(3 * block, block);
    ASSERT_NE(out.data(), nullptr);
    ASSERT_NE(in.data(), nullptr);
    for (size_t i = 0; i < out.size(); ++i) {
        out.data()[i] = static_cast<char>(i * 31 + i / 4096);
    }
    struct Case {
        size_t shift;  // of the buffer address
        size_t size;
    };
    int64_t offset = 0;
    for (const auto& c : {Case{0, 2 * block}, Case{0, block + 1234},
                          Case{8, 2 * block}, Case{0, 100}}) {
        SCOPED_TRACE(c.size);
        in.Fill(0);
        iovec w{out.data() + c.shift, c.size};
        iovec r{in.data() + c.shift, c.size};
        EXPECT_EQ(adapter.WriteAt(*fd, &w, 1, offset).value_or(0), c.size);
        EXPECT_EQ(adapter.ReadAt(*fd, &r, 1, offset).value_or(0), c.size);
        EXPECT_EQ(std::memcmp(w.iov_base, r.iov_base, c.size), 0);
        offset += 3 * block;
    }

    // Reads may start anywhere.
    iovec w{out.data(), 2 * block};
    ASSERT_EQ(adapter.WriteAt(*fd, &w, 1, 0).value_or(0), 2 * block);
    iovec parts[2] = {{in.data() + 1, 10}, {in.data() + 100, block}};
    EXPECT_EQ(adapter.ReadAt(*fd, parts, 2, 7).value_or(0), block + 10);
    EXPECT_EQ(std::memcmp(in.data() + 1, out.data() + 7, 10), 0);
    EXPECT_EQ(std::memcmp(in.data() + 100, out.data() + 17, block), 0);
    // A write that does is refused where O_DIRECT needs alignment (tmpfs does
    // not), and never changes the bytes around it.
    iovec shifted{out.data(), 100};
    (void)adapter.WriteAt(*fd, &shifted, 1, 7);
    iovec all{in.data(), 2 * block};
    ASSERT_EQ(adapter.ReadAt(*fd, &all, 1, 0).value_or(0), 2 * block);
    EXPECT_EQ(std::memcmp(in.data(), out.data(), 7), 0);
    EXPECT_EQ(std::memcmp(in.data() + 107, out.data() + 107, 2 * block - 107),
              0);
    EXPECT_TRUE(adapter.CloseFile(*fd).has_value());
}

TEST(PosixFsAdapterODirectTest, UnalignedObjectsKeepTheirNeighbors) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    env.Set("MOONCAKE_DFS_POSIX_O_DIRECT", "1");
    const size_t block = DefaultPosixDfsAlignment();
    TempDir tmp("dfs_odirect_backend");
    {
        PosixFsAdapter probe;
        ASSERT_TRUE(probe.Init(tmp.path()).has_value());
        auto fd = probe.OpenFile(tmp.file("probe"));
        if (!fd) GTEST_SKIP() << "no O_DIRECT on this filesystem";
        ASSERT_TRUE(probe.CloseFile(*fd).has_value());
    }
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = tmp.path();
    DistributedStorageConfig config;
    config.fsdir = tmp.path();
    config.fs_adapter_type = "posix";
    config.shard_count = 1;
    config.shard_capacity = 64 * 1024 * 1024;

    config.alignment = block / 2;  // the zero-filled page would not fit
    EXPECT_FALSE(DistributedStorageBackend(file_config, config,
                                           std::make_unique<PosixFsAdapter>())
                     .Init()
                     .has_value());

    config.alignment = block;
    const std::string shard =
        tmp.file("dfs_shard_" + ShardAllocator::FormatShardIdx(0, 1) + ".data");
    PosixFsAdapter files;
    ASSERT_TRUE(files.PreallocateFile(shard, config.shard_capacity));
    DistributedStorageBackend backend(file_config, config,
                                      std::make_unique<PosixFsAdapter>());
    ASSERT_TRUE(backend.Init().has_value());

    // The middle object is written last and ends in the middle of its block.
    const size_t sizes[3] = {block, block - 1234, block};
    std::vector<std::unique_ptr<AlignedBuffer>> data;
    for (int i = 0; i < 3; ++i) {
        data.push_back(std::make_unique<AlignedBuffer>(block, block));
        data[i]->Fill(static_cast<char>('a' + i));
    }
    auto desc = [&](int i) {
        return DistributedFSDescriptor{shard, i * block, sizes[i], block, 0};
    };
    for (int i : {0, 2, 1}) {
        auto w = backend.BatchWrite({{"k" + std::to_string(i),
                                      desc(i),
                                      {{data[i]->data(), sizes[i]}}}});
        ASSERT_TRUE(w[0].has_value());
    }
    for (int i = 0; i < 3; ++i) {
        AlignedBuffer in(block, block);
        in.Fill(0);
        auto r = backend.BatchRead(
            {{"k" + std::to_string(i), desc(i), {{in.data(), sizes[i]}}}});
        ASSERT_TRUE(r[0].has_value());
        EXPECT_EQ(std::memcmp(in.data(), data[i]->data(), sizes[i]), 0);
    }
}

// Buffers above kMaxSliceSize arrive cut at an unaligned address, which
// O_DIRECT rejects, so adjacent slices must reach the adapter as one iovec.
TEST_F(DfsBackendTest, AdjacentSlicesAreJoined) {
    ControlledPosixFsAdapter* controlled = nullptr;
    auto backend = MakeControlledBackend(tmp_->path(), &controlled);
    ASSERT_TRUE(backend->Init().has_value());
    AlignedBuffer out(8192);
    AlignedBuffer in(8192);
    ASSERT_NE(out.data(), nullptr);
    ASSERT_NE(in.data(), nullptr);
    for (size_t i = 0; i < out.size(); ++i) {
        out.data()[i] = static_cast<char>(i * 31 + i / 4096);
    }
    in.Fill(0);
    const DistributedFSDescriptor desc{ShardPath(0), 0, 8192, 8192, 0};
    constexpr size_t kCut = 4096 - 16;

    auto written = backend->BatchWrite(
        {{"key",
          desc,
          {{out.data(), kCut}, {out.data() + kCut, 8192 - kCut}}}});
    ASSERT_TRUE(written[0].has_value());
    EXPECT_EQ(controlled->LastIovCount(), 1);
    auto read = backend->BatchRead(
        {{"key", desc, {{in.data(), kCut}, {in.data() + kCut, 8192 - kCut}}}});
    ASSERT_TRUE(read[0].has_value());
    EXPECT_EQ(controlled->LastIovCount(), 1);
    EXPECT_EQ(std::memcmp(out.data(), in.data(), out.size()), 0);

    // Slices in another order are not adjacent and must stay separate.
    read = backend->BatchRead(
        {{"key", desc, {{in.data() + 4096, 4096}, {in.data(), 4096}}}});
    ASSERT_TRUE(read[0].has_value());
    EXPECT_EQ(controlled->LastIovCount(), 2);
    EXPECT_EQ(std::memcmp(out.data(), in.data() + 4096, 4096), 0);
    EXPECT_EQ(std::memcmp(out.data() + 4096, in.data(), 4096), 0);
}

TEST_F(DfsBackendTest, FailurePaths) {
    PosixFsAdapter adapter;
    ASSERT_TRUE(adapter.Init(tmp_->path()).has_value());
    char buf[64] = {};
    iovec iov{buf, sizeof(buf)};
    auto write = adapter.WriteAt(-1, &iov, 1, 0);
    ASSERT_FALSE(write.has_value());
    EXPECT_EQ(write.error(), ErrorCode::INVALID_PARAMS);

    auto open = adapter.OpenExistingFile(tmp_->file("does_not_exist"));
    ASSERT_FALSE(open.has_value());
    EXPECT_EQ(open.error(), ErrorCode::FILE_NOT_FOUND);
}

TEST(DfsStorageFactoryTest, CreatesDistributedBackendWithPosixAdapter) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    TempDir tmp("dfs_factory");
    env.Set("MOONCAKE_DFS_ROOT_DIR", tmp.path().c_str());
    env.Set("MOONCAKE_DFS_SHARD_COUNT", "2");
    env.Set("MOONCAKE_DFS_SHARD_CAPACITY", "1048576");
    env.Set("MOONCAKE_DFS_ALIGNMENT", "4096");
    env.Set("MOONCAKE_DFS_SINGLE_TENANT", "true");

    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = tmp.path();

    auto backend = CreateStorageBackend(file_config);
    ASSERT_TRUE(backend.has_value());
    ASSERT_NE(*backend, nullptr);
    EXPECT_TRUE((*backend)->Init().has_value());
}

// ---------------------------------------------------------------------------
// Parallel BatchRead (MOONCAKE_DFS_READ_THREADS > 1). These build a backend
// after setting the env so Init() picks up the worker pool; EnvGuard restores
// MOONCAKE_DFS_READ_THREADS afterwards. Buffers use deterministic fills (no
// RNG) so failures are reproducible.
// ---------------------------------------------------------------------------
namespace {

std::string ParallelShardPath(const TempDir& tmp, int shard_idx,
                              int shard_count) {
    return tmp.file("dfs_shard_" +
                    ShardAllocator::FormatShardIdx(shard_idx, shard_count) +
                    ".data");
}

// Builds a POSIX DFS backend honoring the current MOONCAKE_DFS_READ_THREADS.
// Shards are preallocated because the backend only opens prepared shards.
std::unique_ptr<DistributedStorageBackend> MakePosixBackend(const TempDir& tmp,
                                                            int shard_count) {
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = tmp.path();

    DistributedStorageConfig dcfg;
    dcfg.fsdir = tmp.path();
    dcfg.fs_adapter_type = "posix";
    dcfg.shard_count = shard_count;
    dcfg.shard_capacity = 64 * 1024 * 1024;
    dcfg.alignment = 4096;

    PosixFsAdapter adapter;
    if (!adapter.Init(tmp.path())) return nullptr;
    for (int i = 0; i < shard_count; ++i) {
        if (!adapter.PreallocateFile(ParallelShardPath(tmp, i, shard_count),
                                     dcfg.shard_capacity)) {
            return nullptr;
        }
    }

    auto backend = std::make_unique<DistributedStorageBackend>(
        file_config, dcfg, std::make_unique<PosixFsAdapter>());
    if (!backend->Init().has_value()) return nullptr;
    return backend;
}

constexpr int kParallelObjectSize = 4096;

struct StripedDataset {
    std::vector<std::unique_ptr<AlignedBuffer>> src;
    std::vector<DfsWriteRequest> writes;
};

// Writes `n` objects striped across shards, each filled with a distinct byte.
bool WriteStriped(DistributedStorageBackend& backend, const TempDir& tmp,
                  int shard_count, int n, StripedDataset& data) {
    for (int i = 0; i < n; ++i) {
        auto buffer = std::make_unique<AlignedBuffer>(kParallelObjectSize);
        if (!buffer->data()) return false;
        buffer->Fill(static_cast<char>('A' + (i % 26)));
        const int shard = i % shard_count;
        const uint64_t offset =
            static_cast<uint64_t>(i / shard_count) * kParallelObjectSize;
        data.writes.push_back(
            {"k" + std::to_string(i),
             {ParallelShardPath(tmp, shard, shard_count), offset,
              kParallelObjectSize, kParallelObjectSize, shard},
             {{buffer->data(), kParallelObjectSize}}});
        data.src.push_back(std::move(buffer));
    }
    for (const auto& result : backend.BatchWrite(data.writes)) {
        if (!result) return false;
    }
    return true;
}

// Reads objects [begin, begin + count) in one BatchRead and returns how many
// failed or came back with the wrong content. Safe to call from any thread.
int ReadAndCountMismatches(DistributedStorageBackend& backend,
                           const StripedDataset& data, int begin, int count) {
    std::vector<std::unique_ptr<AlignedBuffer>> dst;
    std::vector<DfsReadRequest> reads;
    for (int i = begin; i < begin + count; ++i) {
        dst.push_back(std::make_unique<AlignedBuffer>(kParallelObjectSize));
        if (!dst.back()->data()) return count;
        reads.push_back({data.writes[i].key,
                         data.writes[i].descriptor,
                         {{dst.back()->data(), kParallelObjectSize}}});
    }
    auto results = backend.BatchRead(reads);
    if (results.size() != static_cast<size_t>(count)) return count;
    int mismatches = 0;
    for (int j = 0; j < count; ++j) {
        if (!results[j] ||
            std::memcmp(dst[j]->data(), data.src[begin + j]->data(),
                        kParallelObjectSize) != 0) {
            ++mismatches;
        }
    }
    return mismatches;
}

}  // namespace

// Reads must return the same per-index result and content with and without the
// pool. Thread count 1 pins the serial path, which posix no longer uses by
// default. Data is spread across shards so the pool uses several fds.
TEST(DfsBackendParallelTest, MatchesSerialAndPreservesOrder) {
    for (const char* threads : {"1", "8"}) {
        SCOPED_TRACE(std::string("MOONCAKE_DFS_READ_THREADS=") + threads);
        EnvGuard env;
        ConfigurePosixDfs(env);
        env.Set("MOONCAKE_DFS_READ_THREADS", threads);

        TempDir tmp("dfs_parallel_order");
        constexpr int kShardCount = 8;
        constexpr int kN = 256;
        auto backend = MakePosixBackend(tmp, kShardCount);
        ASSERT_NE(backend, nullptr);
        StripedDataset data;
        ASSERT_TRUE(WriteStriped(*backend, tmp, kShardCount, kN, data));
        EXPECT_EQ(ReadAndCountMismatches(*backend, data, 0, kN), 0);
    }
}

// Under concurrency the per-index error mapping must stay intact. Invalid
// descriptors are used (not call-count injection) because BatchRead validates
// each request independently, so the failing index is deterministic even when
// requests run on different threads.
TEST(DfsBackendParallelTest, MapsPerIndexErrorsByDescriptor) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    env.Set("MOONCAKE_DFS_READ_THREADS", "8");

    TempDir tmp("dfs_parallel_errors");
    constexpr int kShardCount = 4;
    auto backend = MakePosixBackend(tmp, kShardCount);
    ASSERT_NE(backend, nullptr);

    constexpr int kSize = 4096;
    AlignedBuffer payload(kSize);
    ASSERT_NE(payload.data(), nullptr);
    payload.Fill('V');
    const DistributedFSDescriptor good_desc{
        ParallelShardPath(tmp, 0, kShardCount), 0, kSize, kSize, 0};
    auto w =
        backend->BatchWrite({{"valid", good_desc, {{payload.data(), kSize}}}});
    ASSERT_EQ(w.size(), 1u);
    ASSERT_TRUE(w[0].has_value());

    // Index layout: 0 ok, 1 bad shard_idx, 2 ok, 3 path mismatch,
    // 4 unaligned offset, 5 ok.
    const DistributedFSDescriptor bad_shard{
        ParallelShardPath(tmp, 0, kShardCount), 0, kSize, kSize, 999};
    const DistributedFSDescriptor bad_path{tmp.file("nonexistent.data"), 0,
                                           kSize, kSize, 0};
    const DistributedFSDescriptor bad_align{
        ParallelShardPath(tmp, 0, kShardCount), 1, kSize, kSize, 0};

    std::vector<std::unique_ptr<AlignedBuffer>> out;
    for (int i = 0; i < 6; ++i) {
        out.push_back(std::make_unique<AlignedBuffer>(kSize));
    }
    std::vector<DfsReadRequest> reads{
        {"ok0", good_desc, {{out[0]->data(), kSize}}},
        {"bad_shard", bad_shard, {{out[1]->data(), kSize}}},
        {"ok2", good_desc, {{out[2]->data(), kSize}}},
        {"bad_path", bad_path, {{out[3]->data(), kSize}}},
        {"bad_align", bad_align, {{out[4]->data(), kSize}}},
        {"ok5", good_desc, {{out[5]->data(), kSize}}},
    };
    auto r = backend->BatchRead(reads);
    ASSERT_EQ(r.size(), 6u);
    EXPECT_TRUE(r[0].has_value());
    ASSERT_FALSE(r[1].has_value());
    EXPECT_EQ(r[1].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(r[2].has_value());
    ASSERT_FALSE(r[3].has_value());
    EXPECT_EQ(r[3].error(), ErrorCode::INVALID_PARAMS);
    ASSERT_FALSE(r[4].has_value());
    EXPECT_EQ(r[4].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(r[5].has_value());
    EXPECT_EQ(std::memcmp(out[0]->data(), payload.data(), kSize), 0);
    EXPECT_EQ(std::memcmp(out[5]->data(), payload.data(), kSize), 0);
}

// Two requests may name one destination buffer. BatchRead keeps aliased
// requests out of read coalescing, so both reach the fan-out as leaders and
// would write that buffer from two threads. Only the serial loop orders them,
// so the later request must win.
TEST(DfsBackendParallelTest, AliasedDestinationsKeepRequestOrder) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    env.Set("MOONCAKE_DFS_READ_THREADS", "8");

    TempDir tmp("dfs_parallel_alias");
    constexpr int kShardCount = 4;
    auto backend = MakePosixBackend(tmp, kShardCount);
    ASSERT_NE(backend, nullptr);

    constexpr int kSize = 4096;
    AlignedBuffer first_payload(kSize), second_payload(kSize);
    ASSERT_NE(first_payload.data(), nullptr);
    ASSERT_NE(second_payload.data(), nullptr);
    first_payload.Fill('A');
    second_payload.Fill('B');
    const DistributedFSDescriptor first_desc{
        ParallelShardPath(tmp, 0, kShardCount), 0, kSize, kSize, 0};
    const DistributedFSDescriptor second_desc{
        ParallelShardPath(tmp, 0, kShardCount), kSize, kSize, kSize, 0};
    auto w = backend->BatchWrite(
        {{"first", first_desc, {{first_payload.data(), kSize}}},
         {"second", second_desc, {{second_payload.data(), kSize}}}});
    ASSERT_EQ(w.size(), 2u);
    ASSERT_TRUE(w[0].has_value());
    ASSERT_TRUE(w[1].has_value());

    AlignedBuffer shared(kSize);
    ASSERT_NE(shared.data(), nullptr);
    std::vector<DfsReadRequest> reads{
        {"first", first_desc, {{shared.data(), kSize}}},
        {"second", second_desc, {{shared.data(), kSize}}},
    };
    auto r = backend->BatchRead(reads);
    ASSERT_EQ(r.size(), 2u);
    EXPECT_TRUE(r[0].has_value());
    EXPECT_TRUE(r[1].has_value());
    EXPECT_EQ(std::memcmp(shared.data(), second_payload.data(), kSize), 0);
}

// Empty and single-request batches must be handled even with the pool enabled
// (n <= 1 falls back to the serial path).
TEST(DfsBackendParallelTest, EmptyAndSingleRequestWithPoolEnabled) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    env.Set("MOONCAKE_DFS_READ_THREADS", "8");

    TempDir tmp("dfs_parallel_edge");
    constexpr int kShardCount = 2;
    auto backend = MakePosixBackend(tmp, kShardCount);
    ASSERT_NE(backend, nullptr);

    EXPECT_TRUE(backend->BatchRead({}).empty());

    constexpr int kSize = 4096;
    AlignedBuffer payload(kSize);
    ASSERT_NE(payload.data(), nullptr);
    payload.Fill('X');
    const DistributedFSDescriptor desc{ParallelShardPath(tmp, 1, kShardCount),
                                       0, kSize, kSize, 1};
    ASSERT_TRUE(
        backend->BatchWrite({{"one", desc, {{payload.data(), kSize}}}})[0]
            .has_value());

    AlignedBuffer out(kSize);
    ASSERT_NE(out.data(), nullptr);
    auto r = backend->BatchRead({{"one", desc, {{out.data(), kSize}}}});
    ASSERT_EQ(r.size(), 1u);
    ASSERT_TRUE(r[0].has_value());
    EXPECT_EQ(std::memcmp(out.data(), payload.data(), kSize), 0);
}

// Several threads calling BatchRead against a pool smaller than the caller
// count. This is the shape that regressed before the calling thread began
// draining the request cursor itself: the pool must not serialize independent
// callers, and the shared cursor plus completion barrier must still hand every
// caller exactly its own results.
TEST(DfsBackendParallelTest, ConcurrentCallersWithSmallPool) {
    EnvGuard env;
    ConfigurePosixDfs(env);
    env.Set("MOONCAKE_DFS_READ_THREADS", "2");  // deliberately < caller count

    TempDir tmp("dfs_parallel_callers");
    constexpr int kShardCount = 4;
    auto backend = MakePosixBackend(tmp, kShardCount);
    ASSERT_NE(backend, nullptr);

    constexpr int kCallers = 8;
    constexpr int kPerCaller = 16;
    // Each caller reads a disjoint range, so a cross-caller mix-up shows up as
    // a content mismatch.
    StripedDataset data;
    ASSERT_TRUE(
        WriteStriped(*backend, tmp, kShardCount, kCallers * kPerCaller, data));

    std::atomic<int> failures{0};
    std::atomic<bool> start{false};
    std::vector<std::thread> callers;
    callers.reserve(kCallers);
    for (int c = 0; c < kCallers; ++c) {
        callers.emplace_back([&, c]() {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            failures += ReadAndCountMismatches(*backend, data, c * kPerCaller,
                                               kPerCaller);
        });
    }
    start.store(true, std::memory_order_release);
    for (auto& t : callers) t.join();
    EXPECT_EQ(failures.load(), 0);
}

}  // namespace mooncake::test
