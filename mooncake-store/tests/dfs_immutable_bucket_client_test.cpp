#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <gtest/gtest.h>
#include <unistd.h>

#include "client_service.h"
#include "common/client_buffer_allocation.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/posix_fs_adapter.h"
#include "test_server_helpers.h"

namespace mooncake::test {
namespace {

class FailingBucketPosixAdapter : public PosixFsAdapter {
   public:
    void FailNextWrite() { fail_next_.store(true); }
    std::function<void()> after_read;
    tl::expected<size_t, ErrorCode> ReadAt(int fd, iovec* iov, int iovcnt,
                                           int64_t offset) override {
        auto result = PosixFsAdapter::ReadAt(fd, iov, iovcnt, offset);
        if (after_read) after_read();
        return result;
    }

    tl::expected<size_t, ErrorCode> WriteAt(int fd, const iovec* iov,
                                            int iovcnt,
                                            int64_t offset) override {
        if (fail_next_.exchange(false)) {
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        return PosixFsAdapter::WriteAt(fd, iov, iovcnt, offset);
    }

   private:
    std::atomic<bool> fail_next_{false};
};

class DfsImmutableBucketClientTest : public ::testing::Test {
   protected:
    virtual int MaxBucketCount() const { return 2; }
    virtual uint64_t DefaultKvLeaseTtl() const { return 0; }

    void SetUp() override {
        root_ = (std::filesystem::temp_directory_path() /
                 ("dfs_bucket_client_" + std::to_string(::getpid()) + "_" +
                  std::to_string(next_root_.fetch_add(1))))
                    .string();
        std::filesystem::create_directories(root_);
        SetEnv("MOONCAKE_ENABLE_DFS", "1");
        SetEnv("MOONCAKE_DFS_FS_ADAPTER", "posix");
        SetEnv("MOONCAKE_DFS_ROOT_DIR", root_);
        SetEnv("MOONCAKE_DFS_ALLOCATOR", "bucket");
        SetEnv("MOONCAKE_DFS_BUCKET_CAPACITY", "4096");
        SetEnv("MOONCAKE_DFS_MAX_BUCKET_COUNT",
               std::to_string(MaxBucketCount()));
        SetEnv("MOONCAKE_DFS_ALIGNMENT", "4096");
        SetEnv("MOONCAKE_DFS_EVICTION_ENABLED", "1");
        SetEnv("MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", "0.1");
        SetEnv("MOONCAKE_DFS_EVICTION_LOW_WATERMARK", "0.0");
        SetEnv("MOONCAKE_DFS_SINGLE_TENANT", "true");

        ASSERT_TRUE(
            master_.Start(InProcMasterConfigBuilder()
                              .set_default_kv_lease_ttl(DefaultKvLeaseTtl())
                              .build()));
        writer_ = CreateClient("127.0.0.1:18201");
        provider_ = CreateClient("127.0.0.1:18202");
        ASSERT_NE(writer_, nullptr);
        ASSERT_NE(provider_, nullptr);
        segment_size_ = 16 * 1024 * 1024;
        segment_ = allocate_buffer_allocator_memory(segment_size_);
        ASSERT_NE(segment_, nullptr);
        ASSERT_TRUE(provider_->MountSegment(segment_, segment_size_, "tcp"));

        FileStorageConfig file_config;
        file_config.storage_backend_type = StorageBackendType::kDistributed;
        file_config.storage_filepath = root_;
        DistributedStorageConfig distributed_config;
        distributed_config.fsdir = root_;
        distributed_config.fs_adapter_type = "posix";
        distributed_config.allocator_type = "bucket";
        distributed_config.alignment = 4096;
        distributed_config.bucket_capacity = 4096;
        distributed_config.max_bucket_count = MaxBucketCount();
        auto adapter = std::make_unique<FailingBucketPosixAdapter>();
        adapter_ = adapter.get();
        backend_ = std::make_shared<DistributedStorageBackend>(
            file_config, distributed_config, std::move(adapter));
        ASSERT_TRUE(backend_->Init());
        writer_->SetDfsStorageBackend(backend_);
    }

    void TearDown() override {
        if (provider_ && segment_) {
            (void)provider_->UnmountSegment(segment_, segment_size_);
        }
        writer_.reset();
        provider_.reset();
        backend_.reset();
        master_.Stop();
        if (segment_) std::free(segment_);
        for (auto it = saved_env_.rbegin(); it != saved_env_.rend(); ++it) {
            if (it->second) {
                ::setenv(it->first.c_str(), it->second->c_str(), 1);
            } else {
                ::unsetenv(it->first.c_str());
            }
        }
        std::error_code error;
        std::filesystem::remove_all(root_, error);
    }

    std::shared_ptr<Client> CreateClient(const std::string& hostname) {
        auto client = Client::Create(hostname, "P2PHANDSHAKE", "tcp",
                                     std::nullopt, master_.master_address());
        return client ? *client : nullptr;
    }

    void SetEnv(const std::string& name, const std::string& value) {
        const char* old = ::getenv(name.c_str());
        saved_env_.emplace_back(
            name, old ? std::optional<std::string>(old) : std::nullopt);
        ::setenv(name.c_str(), value.c_str(), 1);
    }

    ReplicateConfig DfsConfig() const {
        ReplicateConfig config;
        config.replica_num = 1;
        config.dfs_replica_num = 1;
        return config;
    }

    static std::vector<Slice> Slices(std::string& value) {
        return {{value.data(), value.size()}};
    }

    inline static std::atomic<int> next_root_{0};
    testing::InProcMaster master_;
    std::shared_ptr<Client> writer_;
    std::shared_ptr<Client> provider_;
    std::shared_ptr<DistributedStorageBackend> backend_;
    FailingBucketPosixAdapter* adapter_ = nullptr;
    void* segment_ = nullptr;
    size_t segment_size_ = 0;
    std::string root_;
    std::vector<std::pair<std::string, std::optional<std::string>>> saved_env_;
};

class DfsImmutableBucketLruClientTest : public DfsImmutableBucketClientTest {
   protected:
    int MaxBucketCount() const override { return 3; }
    uint64_t DefaultKvLeaseTtl() const override { return 50; }
};

// Hold the completed adapter read until the immutable query's deadline has
// passed. This guarantees expiry after transfer start without relying on I/O
// being slow enough, or mutating a QueryResult while it is being consumed.
TEST_F(DfsImmutableBucketClientTest, CompletedReadValidatesExpiredReplica) {
    std::string value(4096, 'V');
    auto slices = Slices(value);
    ASSERT_TRUE(writer_->Put("validated", slices, DfsConfig()));
    auto queried = writer_->Query("validated");
    ASSERT_TRUE(queried);
    std::vector<Replica::Descriptor> replicas;
    for (const auto& replica : queried->replicas)
        if (replica.is_dfs_replica()) replicas.push_back(replica);
    ASSERT_EQ(replicas.size(), 1u);
    std::string output(value.size(), '\0');
    auto destination = Slices(output);
    auto read = [&](bool remove, Client::ReadLeasePolicy policy) {
        QueryResult query(
            std::vector<Replica::Descriptor>(replicas),
            std::chrono::steady_clock::now() + std::chrono::seconds(1),
            queried->object_checksum);
        adapter_->after_read = [&] {
            std::this_thread::sleep_until(query.lease_timeout);
            if (remove) {
                EXPECT_TRUE(writer_->Remove("validated", true));
            }
        };
        auto result = writer_->Get("validated", query, destination, policy);
        adapter_->after_read = {};
        return result;
    };
    EXPECT_TRUE(read(false, Client::ReadLeasePolicy::ValidateReplica));
    EXPECT_EQ(output, value);
    QueryResult expired(
        std::vector<Replica::Descriptor>(replicas),
        std::chrono::steady_clock::now() - std::chrono::seconds(1));
    EXPECT_EQ(writer_->Get("validated", expired, destination).error(),
              ErrorCode::LEASE_EXPIRED);
    EXPECT_EQ(read(false, Client::ReadLeasePolicy::Strict).error(),
              ErrorCode::LEASE_EXPIRED);
    EXPECT_EQ(read(true, Client::ReadLeasePolicy::ValidateReplica).error(),
              ErrorCode::LEASE_EXPIRED);
}

TEST_F(DfsImmutableBucketClientTest, BatchExpiredValidationIsPerReplica) {
    const std::vector<std::string> keys{"unchanged", "removed"};
    std::vector<Replica::Descriptor> replicas;
    std::string value(4096, 'B');
    auto slices = Slices(value);
    for (const auto& key : keys) {
        ASSERT_TRUE(writer_->Put(key, slices, DfsConfig()));
        auto query = writer_->Query(key);
        ASSERT_TRUE(query);
        for (const auto& replica : query->replicas)
            if (replica.is_dfs_replica()) replicas.push_back(replica);
    }
    ASSERT_EQ(replicas.size(), 2u);
    std::string first(value.size(), '\0'), second(value.size(), '\0');
    std::unordered_map<std::string, std::vector<Slice>> destinations{
        {keys[0], Slices(first)}, {keys[1], Slices(second)}};
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(1);
    std::vector<QueryResult> queries;
    for (const auto& replica : replicas)
        queries.emplace_back(std::vector<Replica::Descriptor>{replica},
                             deadline);
    int reads = 0;
    adapter_->after_read = [&] {
        if (++reads != 2) return;
        std::this_thread::sleep_until(deadline);
        EXPECT_TRUE(writer_->Remove(keys[1], true));
    };
    auto results = writer_->BatchGet(keys, queries, destinations);
    adapter_->after_read = {};
    ASSERT_EQ(results.size(), 2u);
    EXPECT_TRUE(results[0]);
    ASSERT_FALSE(results[1]);
    EXPECT_EQ(results[1].error(), ErrorCode::LEASE_EXPIRED);
    EXPECT_EQ(first, value);
    EXPECT_EQ(second, value);
}

TEST_F(DfsImmutableBucketClientTest, PutReturnsAfterWriteAndFailureRevokes) {
    std::string value(4096, 'A');
    auto slices = Slices(value);
    ASSERT_TRUE(writer_->Put("ok", slices, DfsConfig()));
    auto query = writer_->Query("ok");
    ASSERT_TRUE(query);
    auto dfs = std::find_if(query->replicas.begin(), query->replicas.end(),
                            [](const Replica::Descriptor& descriptor) {
                                return descriptor.is_dfs_replica();
                            });
    ASSERT_NE(dfs, query->replicas.end());
    std::string output(value.size(), '\0');
    auto reads = backend_->BatchRead(
        {{"ok", dfs->get_dfs_descriptor(), {{output.data(), output.size()}}}});
    ASSERT_TRUE(reads[0]);
    EXPECT_EQ(output, value);

    adapter_->FailNextWrite();
    auto failed_value = std::string(4096, 'B');
    auto failed_slices = Slices(failed_value);
    auto failed = writer_->Put("failed", failed_slices, DfsConfig());
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error(), ErrorCode::FILE_WRITE_FAIL);
    auto missing = writer_->Query("failed");
    ASSERT_FALSE(missing);
    EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST_F(DfsImmutableBucketClientTest,
       SameSizeUpsertRecoversFromBucketExhaustion) {
    const std::string key = "same_size_upsert";
    std::string initial(4096, 'A');
    auto initial_slices = Slices(initial);
    ASSERT_TRUE(writer_->Put(key, initial_slices, DfsConfig()));

    auto initial_query = writer_->Query(key);
    ASSERT_TRUE(initial_query);
    auto initial_dfs = std::find_if(initial_query->replicas.begin(),
                                    initial_query->replicas.end(),
                                    [](const Replica::Descriptor& descriptor) {
                                        return descriptor.is_dfs_replica();
                                    });
    ASSERT_NE(initial_dfs, initial_query->replicas.end());
    const auto initial_descriptor = initial_dfs->get_dfs_descriptor();

    // Consume the final bucket so the upsert must evict the tombstoned old
    // bucket before it can append the replacement.
    std::string filler(4096, 'F');
    auto filler_slices = Slices(filler);
    ASSERT_TRUE(writer_->Put("filler", filler_slices, DfsConfig()));

    std::string replacement(4096, 'B');
    auto replacement_slices = Slices(replacement);
    ASSERT_TRUE(writer_->Upsert(key, replacement_slices, DfsConfig()));

    auto replacement_query = writer_->Query(key);
    ASSERT_TRUE(replacement_query);
    auto replacement_dfs = std::find_if(
        replacement_query->replicas.begin(), replacement_query->replicas.end(),
        [](const Replica::Descriptor& descriptor) {
            return descriptor.is_dfs_replica();
        });
    ASSERT_NE(replacement_dfs, replacement_query->replicas.end());
    const auto& replacement_descriptor = replacement_dfs->get_dfs_descriptor();
    EXPECT_NE(replacement_descriptor.shard_idx, initial_descriptor.shard_idx);
    EXPECT_NE(replacement_descriptor.file_path, initial_descriptor.file_path);
}

TEST_F(DfsImmutableBucketClientTest, ExhaustionEvictsWholeBucketAndRetries) {
    std::string first(4096, '1');
    std::string second(4096, '2');
    std::string third(4096, '3');
    auto first_slices = Slices(first);
    auto second_slices = Slices(second);
    auto third_slices = Slices(third);
    ASSERT_TRUE(writer_->Put("first", first_slices, DfsConfig()));
    ASSERT_TRUE(writer_->Put("second", second_slices, DfsConfig()));
    ASSERT_TRUE(writer_->Put("third", third_slices, DfsConfig()));

    auto first_query = writer_->Query("first");
    ASSERT_TRUE(first_query);
    EXPECT_EQ(first_query->replicas.size(), 1u);
    auto third_query = writer_->Query("third");
    ASSERT_TRUE(third_query);
    EXPECT_EQ(third_query->replicas.size(), 2u);
}

TEST_F(DfsImmutableBucketClientTest, DfsOnlyObjectsLiveAndDieWithTheirBucket) {
    ReplicateConfig dfs_only;
    dfs_only.replica_num = 0;
    dfs_only.dfs_replica_num = 1;
    auto expect_value = [this](const std::string& key,
                               const std::string& expected) {
        auto query = writer_->Query(key);
        ASSERT_TRUE(query) << key;
        ASSERT_EQ(query->replicas.size(), 1u) << key;
        ASSERT_TRUE(query->replicas[0].is_dfs_replica()) << key;
        // The fixture's zero lease TTL makes Client::Get report LEASE_EXPIRED,
        // so read the descriptor through the backend like the other tests.
        std::string output(expected.size(), '\0');
        auto reads =
            backend_->BatchRead({{key,
                                  query->replicas[0].get_dfs_descriptor(),
                                  {{output.data(), output.size()}}}});
        ASSERT_TRUE(reads[0]) << key;
        EXPECT_EQ(output, expected) << key;
    };

    std::string first(4096, '1');
    std::string second(4096, '2');
    std::string third(4096, '3');
    auto first_slices = Slices(first);
    auto second_slices = Slices(second);
    auto third_slices = Slices(third);
    ASSERT_TRUE(writer_->Put("first", first_slices, dfs_only));
    ASSERT_TRUE(writer_->Put("second", second_slices, dfs_only));
    // Both buckets are full: the third write forces a whole-bucket eviction.
    // With no memory replica, the evicted object disappears entirely.
    ASSERT_TRUE(writer_->Put("third", third_slices, dfs_only));
    auto first_query = writer_->Query("first");
    ASSERT_FALSE(first_query);
    EXPECT_EQ(first_query.error(), ErrorCode::OBJECT_NOT_FOUND);
    expect_value("third", third);

    adapter_->FailNextWrite();
    std::string failed(4096, 'F');
    auto failed_slices = Slices(failed);
    auto failed_put = writer_->Put("failed", failed_slices, dfs_only);
    ASSERT_FALSE(failed_put);
    EXPECT_EQ(failed_put.error(), ErrorCode::FILE_WRITE_FAIL);
    auto missing = writer_->Query("failed");
    ASSERT_FALSE(missing);
    EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);

    // Same-size upsert reallocates into a new bucket.
    std::string replacement(4096, 'R');
    auto replacement_slices = Slices(replacement);
    ASSERT_TRUE(writer_->Upsert("third", replacement_slices, dfs_only));
    expect_value("third", replacement);
}

TEST_F(DfsImmutableBucketLruClientTest, BatchQueryRefreshesDfsBucketLru) {
    std::string first(4096, '1');
    std::string second(4096, '2');
    std::string third(4096, '3');
    std::string fourth(4096, '4');
    auto first_slices = Slices(first);
    auto second_slices = Slices(second);
    auto third_slices = Slices(third);
    auto fourth_slices = Slices(fourth);
    ASSERT_TRUE(writer_->Put("first", first_slices, DfsConfig()));
    ASSERT_TRUE(writer_->Put("second", second_slices, DfsConfig()));
    ASSERT_TRUE(writer_->Put("third", third_slices, DfsConfig()));

    auto batch_queries = writer_->BatchQuery({"first"});
    ASSERT_EQ(batch_queries.size(), 1u);
    ASSERT_TRUE(batch_queries[0]);
    // Let the read lease expire so the next allocation can exercise LRU order.
    std::this_thread::sleep_for(
        std::chrono::milliseconds(DefaultKvLeaseTtl() + 100));

    ASSERT_TRUE(writer_->Put("fourth", fourth_slices, DfsConfig()));

    auto first_query = writer_->Query("first");
    ASSERT_TRUE(first_query);
    auto first_dfs =
        std::find_if(first_query->replicas.begin(), first_query->replicas.end(),
                     [](const Replica::Descriptor& descriptor) {
                         return descriptor.is_dfs_replica();
                     });
    ASSERT_NE(first_dfs, first_query->replicas.end());

    auto second_query = writer_->Query("second");
    ASSERT_TRUE(second_query);
    auto second_dfs = std::find_if(second_query->replicas.begin(),
                                   second_query->replicas.end(),
                                   [](const Replica::Descriptor& descriptor) {
                                       return descriptor.is_dfs_replica();
                                   });
    EXPECT_EQ(second_dfs, second_query->replicas.end());
}

}  // namespace
}  // namespace mooncake::test
