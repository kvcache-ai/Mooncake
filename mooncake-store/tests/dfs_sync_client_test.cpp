#include <gtest/gtest.h>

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
#include <unordered_map>
#include <utility>
#include <vector>
#include <array>

#include <unistd.h>

#include "client_service.h"
#include "../src/config/client_object_checksum_config.h"
#include "storage/distributed/shard_allocator.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/kvcs/kvcs_object_storage_adapter.h"
#include "storage/distributed/posix_fs_adapter.h"
#include "test_server_helpers.h"
#include "common/client_buffer_allocation.h"

namespace mooncake::test {

class FailingPosixFsAdapter : public PosixFsAdapter {
   public:
    int WriteCalls() const { return write_calls_.load(); }
    void FailWriteCall(int call) { fail_write_call_.store(call); }
    void ClearWriteFailure() { fail_write_call_.store(-1); }

    tl::expected<size_t, ErrorCode> WriteAt(int fd, const iovec* iov,
                                            int iovcnt,
                                            int64_t offset) override {
        const int call = ++write_calls_;
        const int fail = fail_write_call_.load();
        if (fail > 0 && call >= fail) {
            return tl::make_unexpected(ErrorCode::FILE_WRITE_FAIL);
        }
        return PosixFsAdapter::WriteAt(fd, iov, iovcnt, offset);
    }

   private:
    std::atomic<int> write_calls_{0};
    std::atomic<int> fail_write_call_{-1};
};

class DfsSyncClientTest : public ::testing::Test {
   protected:
    static constexpr char kProviderName[] = "127.0.0.1:18102";

    void SetUp() override {
        root_ = (std::filesystem::temp_directory_path() /
                 ("dfs_sync_client_" + std::to_string(::getpid()) + "_" +
                  std::to_string(++next_root_)))
                    .string();
        std::filesystem::create_directories(root_);

        SetEnv("MOONCAKE_ENABLE_DFS", "1");
        SetEnv("MOONCAKE_DFS_FS_ADAPTER", "posix");
        SetEnv("MOONCAKE_DFS_ROOT_DIR", root_);
        SetEnv("MOONCAKE_DFS_SHARD_COUNT", "2");
        SetEnv("MOONCAKE_DFS_SHARD_CAPACITY", "16777216");
        SetEnv("MOONCAKE_DFS_ALIGNMENT", "4096");
        SetEnv("MOONCAKE_DFS_EVICTION_ENABLED", "0");
        SetEnv("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
        SetEnv("MOONCAKE_DFS_SINGLE_TENANT", "true");

        ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder().build()));
        writer_ = CreateClient("127.0.0.1:18101");
        provider_ = CreateClient(kProviderName);
        ASSERT_NE(writer_, nullptr);
        ASSERT_NE(provider_, nullptr);

        segment_size_ = 16 * 1024 * 1024;
        segment_ = allocate_buffer_allocator_memory(segment_size_);
        ASSERT_NE(segment_, nullptr);
        ASSERT_TRUE(provider_->MountSegment(segment_, segment_size_, "tcp")
                        .has_value());

        FileStorageConfig file_config;
        file_config.storage_backend_type = StorageBackendType::kDistributed;
        file_config.storage_filepath = root_;

        DistributedStorageConfig distributed_config;
        distributed_config.fsdir = root_;
        distributed_config.fs_adapter_type = "posix";
        distributed_config.shard_count = 2;
        distributed_config.shard_capacity = 16 * 1024 * 1024;
        distributed_config.alignment = 4096;

        auto adapter = std::make_unique<FailingPosixFsAdapter>();
        adapter_ = adapter.get();
        backend_ = std::make_shared<DistributedStorageBackend>(
            file_config, distributed_config, std::move(adapter));
        ASSERT_TRUE(backend_->Init().has_value());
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
        if (segment_) {
            std::free(segment_);
            segment_ = nullptr;
        }
        RestoreEnv();
        std::error_code ec;
        std::filesystem::remove_all(root_, ec);
    }

    std::shared_ptr<Client> CreateClient(const std::string& hostname) {
        auto client = Client::Create(hostname, "P2PHANDSHAKE", "tcp",
                                     std::nullopt, master_.master_address());
        return client ? *client : nullptr;
    }

    ReplicateConfig DfsConfig() const {
        ReplicateConfig config;
        config.replica_num = 1;
        config.dfs_replica_num = 1;
        return config;
    }

    static ReplicateConfig DfsOnlyConfig() {
        ReplicateConfig config;
        config.replica_num = 0;
        config.dfs_replica_num = 1;
        return config;
    }

    // Reads through Query + Client::Get and checks that DFS is the only
    // replica.
    void ExpectDfsOnlyValue(const std::string& key,
                            const std::string& expected) {
        auto query = writer_->Query(key);
        ASSERT_TRUE(query.has_value()) << key;
        last_read_lease_deadline_ = query->lease_timeout;
        ASSERT_EQ(query->replicas.size(), 1) << key;
        ASSERT_TRUE(query->replicas[0].is_dfs_replica()) << key;
        std::string output(expected.size(), '\0');
        std::vector<Slice> slices{{output.data(), output.size()}};
        ASSERT_TRUE(writer_->Get(key, *query, slices).has_value()) << key;
        EXPECT_EQ(output, expected) << key;
    }

    void ExpectNotFound(const std::string& key) {
        auto query = writer_->Query(key);
        ASSERT_FALSE(query.has_value()) << key;
        EXPECT_EQ(query.error(), ErrorCode::OBJECT_NOT_FOUND) << key;
    }

    tl::expected<QueryResult, ErrorCode> QueryDfsOnly(const std::string& key) {
        auto query = writer_->Query(key);
        if (!query) {
            return tl::make_unexpected(query.error());
        }
        std::vector<Replica::Descriptor> replicas;
        for (const auto& replica : query->replicas) {
            if (replica.is_dfs_replica()) {
                replicas.push_back(replica);
            }
        }
        if (replicas.empty()) {
            return tl::make_unexpected(ErrorCode::INVALID_REPLICA);
        }
        return QueryResult(std::move(replicas), query->lease_timeout,
                           query->object_checksum);
    }

    void ExpectDfsValue(const std::string& key, const std::string& expected) {
        auto query = QueryDfsOnly(key);
        ASSERT_TRUE(query.has_value());
        last_read_lease_deadline_ = query->lease_timeout;
        std::vector<char> output(expected.size());
        const auto& descriptor = query->replicas[0].get_dfs_descriptor();
        auto results = backend_->BatchRead(
            {{key, descriptor, {{output.data(), output.size()}}}});
        ASSERT_EQ(results.size(), 1);
        ASSERT_TRUE(results[0].has_value());
        EXPECT_EQ(std::memcmp(output.data(), expected.data(), expected.size()),
                  0);
    }

    void WaitForReadLeaseExpiry() {
        // The verification read holds a lease too. Allow the master's deadline
        // to pass before testing the successful synchronous write path.
        std::this_thread::sleep_until(last_read_lease_deadline_ +
                                      std::chrono::milliseconds(100));
    }

    static std::vector<std::vector<Slice>> MakeSlices(
        std::vector<std::string>& values) {
        std::vector<std::vector<Slice>> slices;
        slices.reserve(values.size());
        for (auto& value : values) {
            slices.push_back({Slice{value.data(), value.size()}});
        }
        return slices;
    }

    void SetEnv(const std::string& key, const std::string& value) {
        const char* old_value = ::getenv(key.c_str());
        saved_env_.push_back({key, old_value
                                       ? std::optional<std::string>(old_value)
                                       : std::nullopt});
        ::setenv(key.c_str(), value.c_str(), 1);
    }

    void RestoreEnv() {
        for (auto it = saved_env_.rbegin(); it != saved_env_.rend(); ++it) {
            if (it->second) {
                ::setenv(it->first.c_str(), it->second->c_str(), 1);
            } else {
                ::unsetenv(it->first.c_str());
            }
        }
        saved_env_.clear();
    }

    inline static std::atomic<int> next_root_{0};
    testing::InProcMaster master_;
    std::shared_ptr<Client> writer_;
    std::shared_ptr<Client> provider_;
    std::shared_ptr<DistributedStorageBackend> backend_;
    FailingPosixFsAdapter* adapter_ = nullptr;
    void* segment_ = nullptr;
    size_t segment_size_ = 0;
    std::string root_;
    std::chrono::steady_clock::time_point last_read_lease_deadline_{};
    std::vector<std::pair<std::string, std::optional<std::string>>> saved_env_;
};

TEST_F(DfsSyncClientTest, KvcsRejectsStrictPutsBeforeAddingDfsReplica) {
    auto client = CreateClient("127.0.0.1:18103");
    ASSERT_NE(client, nullptr);
    FileStorageConfig file_config;
    file_config.storage_backend_type = StorageBackendType::kDistributed;
    file_config.storage_filepath = root_;
    DistributedStorageConfig distributed_config;
    distributed_config.fsdir = root_;
    distributed_config.fs_adapter_type = kKvcsLowLevelAdapterName;
    // Strict puts must fail before the adapter needs a live KVCS connection.
    auto backend = std::make_shared<DistributedStorageBackend>(
        file_config, distributed_config, nullptr,
        std::make_unique<KvcsObjectStorageAdapter>());
    ASSERT_TRUE(backend->UsesKvcs());
    client->SetDfsStorageBackend(backend);

    ReplicateConfig config;
    config.allowed_memory_segments = std::vector<std::string>{kProviderName};
    const std::vector<std::string> keys{"kvcs_0", "kvcs_1"};
    std::vector<std::string> values{"a", "b"};
    auto slices = MakeSlices(values);
    ASSERT_TRUE(writer_->Put("control", slices[0], config).has_value());

    auto put = client->Put(keys[0], slices[0], config);
    ASSERT_FALSE(put.has_value());
    EXPECT_EQ(put.error(), ErrorCode::NOT_SUPPORTED);

    auto expect_unsupported = [&](const auto& results) {
        ASSERT_EQ(results.size(), keys.size());
        for (const auto& result : results) {
            ASSERT_FALSE(result.has_value());
            EXPECT_EQ(result.error(), ErrorCode::NOT_SUPPORTED);
        }
    };
    expect_unsupported(client->BatchPut(keys, slices, config));
    expect_unsupported(client->StartBatchPutForSizes(keys, {1, 1}, config));
    for (const auto& key : keys) {
        ExpectNotFound(key);
    }
}

TEST_F(DfsSyncClientTest, PutAndUpsertReturnAfterDfsWrite) {
    const std::string key = "sync_put_upsert";
    std::string initial(4096, 'A');
    std::vector<Slice> initial_slices{{initial.data(), initial.size()}};
    ASSERT_TRUE(writer_->Put(key, initial_slices, DfsConfig()).has_value());
    ExpectDfsValue(key, initial);

    std::string updated(4096, 'B');
    std::vector<Slice> updated_slices{{updated.data(), updated.size()}};
    auto leased_upsert = writer_->Upsert(key, updated_slices, DfsConfig());
    ASSERT_FALSE(leased_upsert.has_value());
    EXPECT_EQ(leased_upsert.error(), ErrorCode::OBJECT_HAS_LEASE);
    WaitForReadLeaseExpiry();
    ASSERT_TRUE(writer_->Upsert(key, updated_slices, DfsConfig()).has_value());
    ExpectDfsValue(key, updated);
}

TEST_F(DfsSyncClientTest, BatchPutAndBatchUpsertReturnAfterDfsWrite) {
    std::vector<std::string> keys{"sync_batch_0", "sync_batch_1"};
    std::vector<std::string> initial{std::string(4096, 'C'),
                                     std::string(4096, 'D')};
    auto initial_slices = MakeSlices(initial);
    auto put_results = writer_->BatchPut(keys, initial_slices, DfsConfig());
    ASSERT_EQ(put_results.size(), keys.size());
    ASSERT_TRUE(put_results[0].has_value());
    ASSERT_TRUE(put_results[1].has_value());
    ExpectDfsValue(keys[0], initial[0]);
    ExpectDfsValue(keys[1], initial[1]);

    std::vector<std::string> updated{std::string(4096, 'E'),
                                     std::string(4096, 'F')};
    auto updated_slices = MakeSlices(updated);
    auto leased_upserts =
        writer_->BatchUpsert(keys, updated_slices, DfsConfig());
    ASSERT_EQ(leased_upserts.size(), keys.size());
    for (const auto& result : leased_upserts) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::OBJECT_HAS_LEASE);
    }
    WaitForReadLeaseExpiry();
    auto upsert_results =
        writer_->BatchUpsert(keys, updated_slices, DfsConfig());
    ASSERT_EQ(upsert_results.size(), keys.size());
    ASSERT_TRUE(upsert_results[0].has_value());
    ASSERT_TRUE(upsert_results[1].has_value());
    ExpectDfsValue(keys[0], updated[0]);
    ExpectDfsValue(keys[1], updated[1]);
}

TEST_F(DfsSyncClientTest, PreferSameNodeBatchPutReturnsAfterDfsWrite) {
    std::vector<std::string> keys{"sync_same_node_0", "sync_same_node_1"};
    std::vector<std::string> values{std::string(4096, 'J'),
                                    std::string(4096, 'K')};
    auto slices = MakeSlices(values);
    auto config = DfsConfig();
    config.prefer_alloc_in_same_node = true;

    auto results = writer_->BatchPut(keys, slices, config);
    ASSERT_EQ(results.size(), keys.size());
    ASSERT_TRUE(results[0].has_value());
    ASSERT_TRUE(results[1].has_value());
    ExpectDfsValue(keys[0], values[0]);
    ExpectDfsValue(keys[1], values[1]);
}

TEST_F(DfsSyncClientTest, BatchDfsFailureOnlyRevokesFailedKey) {
    std::vector<std::string> keys{"sync_success", "sync_failure"};
    std::vector<std::string> values{std::string(4096, 'G'),
                                    std::string(4096, 'H')};
    auto slices = MakeSlices(values);
    adapter_->FailWriteCall(adapter_->WriteCalls() + 2);

    auto results = writer_->BatchPut(keys, slices, DfsConfig());
    ASSERT_EQ(results.size(), keys.size());
    EXPECT_TRUE(results[0].has_value());
    ASSERT_FALSE(results[1].has_value());
    EXPECT_EQ(results[1].error(), ErrorCode::FILE_WRITE_FAIL);
    ExpectDfsValue(keys[0], values[0]);

    auto failed_query = writer_->Query(keys[1]);
    ASSERT_FALSE(failed_query.has_value());
    EXPECT_EQ(failed_query.error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST_F(DfsSyncClientTest, MissingDfsBackendRevokesObject) {
    auto client_without_backend = CreateClient("127.0.0.1:18103");
    ASSERT_NE(client_without_backend, nullptr);
    std::string value(4096, 'I');
    std::vector<Slice> slices{{value.data(), value.size()}};

    auto result =
        client_without_backend->Put("sync_no_backend", slices, DfsConfig());
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    auto query = client_without_backend->Query("sync_no_backend");
    ASSERT_FALSE(query.has_value());
    EXPECT_EQ(query.error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST_F(DfsSyncClientTest, ExistingClientUsesOnlineExpandedDfsCapacity) {
    const std::string old_key = "before_expansion";
    std::string old_value(4096, 'O');
    std::vector<Slice> old_slices{{old_value.data(), old_value.size()}};
    ASSERT_TRUE(writer_->Put(old_key, old_slices, DfsConfig()));
    auto old_query = QueryDfsOnly(old_key);
    ASSERT_TRUE(old_query);
    const auto old_path = old_query->replicas[0].get_dfs_descriptor().file_path;
    auto expanded = master_.service()->ExpandDfsShards(4);
    ASSERT_TRUE(expanded);
    EXPECT_EQ(*expanded, 4);

    std::string new_key;
    for (int i = 0; i < 1000; ++i) {
        new_key = "after_expansion_" + std::to_string(i);
        if (std::hash<std::string>{}(new_key) % 4 == 3) break;
    }
    ASSERT_EQ(std::hash<std::string>{}(new_key) % 4, 3);
    std::string value(4096, 'N');
    std::vector<Slice> write_slices{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put(new_key, write_slices, DfsConfig()));
    auto query = QueryDfsOnly(new_key);
    ASSERT_TRUE(query);
    EXPECT_EQ(query->replicas[0].get_dfs_descriptor().shard_idx, 3);
    std::string output(value.size(), '\0');
    std::vector<Slice> read_slices{{output.data(), output.size()}};
    ASSERT_TRUE(writer_->Get(new_key, *query, read_slices));
    EXPECT_EQ(output, value);
    ExpectDfsValue(old_key, old_value);
    auto after = QueryDfsOnly(old_key);
    ASSERT_TRUE(after);
    EXPECT_EQ(after->replicas[0].get_dfs_descriptor().file_path, old_path);
}

TEST_F(DfsSyncClientTest, GetReadsDfsIntoMultipleSlices) {
    const std::string key = "dfs_multi_slice_get";
    std::string value(4096, 'M');
    std::vector<Slice> write_slices{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put(key, write_slices, DfsConfig()).has_value());

    auto query = QueryDfsOnly(key);
    ASSERT_TRUE(query.has_value());
    std::vector<char> first(1024), second(3072);
    std::vector<Slice> read_slices{{first.data(), first.size()},
                                   {second.data(), second.size()}};
    ASSERT_TRUE(writer_->Get(key, *query, read_slices).has_value());
    EXPECT_EQ(std::memcmp(value.data(), first.data(), first.size()), 0);
    EXPECT_EQ(
        std::memcmp(value.data() + first.size(), second.data(), second.size()),
        0);
}

TEST_F(DfsSyncClientTest, BatchGetUsesExplicitDfsDescriptors) {
    std::vector<std::string> keys{"dfs_batch_read_0", "dfs_batch_read_1"};
    std::vector<std::string> values{std::string(4096, 'N'),
                                    std::string(4096, 'O')};
    auto write_slices = MakeSlices(values);
    auto put_results = writer_->BatchPut(keys, write_slices, DfsConfig());
    ASSERT_EQ(put_results.size(), keys.size());
    ASSERT_TRUE(put_results[0].has_value());
    ASSERT_TRUE(put_results[1].has_value());

    std::vector<QueryResult> queries;
    queries.reserve(keys.size());
    for (const auto& key : keys) {
        auto query = QueryDfsOnly(key);
        ASSERT_TRUE(query.has_value());
        queries.push_back(*query);
    }

    std::vector<std::string> output{std::string(4096, '\0'),
                                    std::string(4096, '\0')};
    std::unordered_map<std::string, std::vector<Slice>> read_slices;
    for (size_t i = 0; i < keys.size(); ++i) {
        read_slices[keys[i]] = {{output[i].data(), output[i].size()}};
    }
    auto get_results = writer_->BatchGet(keys, queries, read_slices);
    ASSERT_EQ(get_results.size(), keys.size());
    ASSERT_TRUE(get_results[0].has_value());
    ASSERT_TRUE(get_results[1].has_value());
    EXPECT_EQ(output[0], values[0]);
    EXPECT_EQ(output[1], values[1]);
}

TEST_F(DfsSyncClientTest, BatchGetVerifiesDfsChecksum) {
    if (!ClientObjectChecksumConfig::IsEnabledAtFirstUse()) {
        GTEST_SKIP() << "MOONCAKE_STORE_CHECKSUM is not enabled";
    }

    const std::string key = "dfs_batch_checksum";
    std::string value(4096, 'P');
    std::vector<Slice> write_slices{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put(key, write_slices, DfsConfig()).has_value());

    auto query = QueryDfsOnly(key);
    ASSERT_TRUE(query.has_value());
    ASSERT_TRUE(query->object_checksum.has_value());
    std::vector<Replica::Descriptor> replicas = query->replicas;
    std::vector<QueryResult> queries;
    queries.emplace_back(
        std::move(replicas), query->lease_timeout,
        std::optional<uint64_t>(*query->object_checksum ^ uint64_t{1}));

    std::string output(value.size(), '\0');
    std::unordered_map<std::string, std::vector<Slice>> read_slices;
    read_slices[key] = {{output.data(), output.size()}};
    auto results = writer_->BatchGet({key}, queries, read_slices);
    ASSERT_EQ(results.size(), 1);
    ASSERT_FALSE(results[0].has_value());
    EXPECT_EQ(results[0].error(), ErrorCode::CHECKSUM_MISMATCH);
}

TEST_F(DfsSyncClientTest, GetVerifiesDfsChecksumAndRecordsError) {
    if (!ClientObjectChecksumConfig::IsEnabledAtFirstUse()) {
        GTEST_SKIP() << "MOONCAKE_STORE_CHECKSUM is not enabled";
    }
    auto* metric = writer_->GetDfsMetricPtr();
    if (metric == nullptr) {
        GTEST_SKIP() << "Client metrics are disabled";
    }

    const std::string key = "dfs_single_checksum";
    std::string value(4096, 'V');
    std::vector<Slice> write_slices{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put(key, write_slices, DfsConfig()).has_value());

    auto query = QueryDfsOnly(key);
    ASSERT_TRUE(query.has_value());
    ASSERT_TRUE(query->object_checksum.has_value());

    const std::array<std::string, 1> mismatch_label{
        toString(ErrorCode::CHECKSUM_MISMATCH)};
    const int64_t base_read_ops = metric->dfs_read_ops.value();
    const int64_t base_errors = metric->dfs_read_errors.value(mismatch_label);

    const std::optional<uint64_t> bad_checksum(*query->object_checksum ^
                                               uint64_t{1});
    std::vector<Replica::Descriptor> replicas = query->replicas;
    QueryResult corrupted(std::move(replicas), query->lease_timeout,
                          bad_checksum);

    std::vector<char> output(value.size());
    std::vector<Slice> read_slices{{output.data(), output.size()}};
    auto result = writer_->Get(key, corrupted, read_slices);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::CHECKSUM_MISMATCH);

    // The I/O completed, so it still counts as a read op, exactly as in the
    // batch path; the rejection lands in the error family instead.
    EXPECT_EQ(metric->dfs_read_ops.value(), base_read_ops + 1);
    EXPECT_EQ(metric->dfs_read_errors.value(mismatch_label), base_errors + 1);
}

TEST_F(DfsSyncClientTest, DfsMetricsCountSuccessfulWriteAndRead) {
    auto* metric = writer_->GetDfsMetricPtr();
    if (metric == nullptr) {
        GTEST_SKIP() << "Client metrics are disabled";
    }
    const int64_t base_write_ops = metric->dfs_write_ops.value();
    const int64_t base_write_bytes = metric->dfs_write_bytes.value();
    const int64_t base_read_ops = metric->dfs_read_ops.value();
    const int64_t base_read_bytes = metric->dfs_read_bytes.value();

    const std::string key = "dfs_metric_success";
    std::string value(4096, 'Q');
    std::vector<Slice> write_slices{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put(key, write_slices, DfsConfig()).has_value());

    EXPECT_EQ(metric->dfs_write_ops.value(), base_write_ops + 1);
    EXPECT_EQ(metric->dfs_write_bytes.value(),
              base_write_bytes + static_cast<int64_t>(value.size()));

    auto query = QueryDfsOnly(key);
    ASSERT_TRUE(query.has_value());
    std::vector<char> output(value.size());
    std::vector<Slice> read_slices{{output.data(), output.size()}};
    ASSERT_TRUE(writer_->Get(key, *query, read_slices).has_value());

    EXPECT_EQ(metric->dfs_read_ops.value(), base_read_ops + 1);
    EXPECT_EQ(metric->dfs_read_bytes.value(),
              base_read_bytes + static_cast<int64_t>(value.size()));
    // Host-resident slices never go through the D2H staging path.
    EXPECT_EQ(metric->dfs_writes_skipped.value(), 0);
}

TEST_F(DfsSyncClientTest, RangeReadMetricsCountWindowBytes) {
    auto* metric = writer_->GetDfsMetricPtr();
    if (metric == nullptr) {
        GTEST_SKIP() << "Client metrics are disabled";
    }
    const int64_t base_read_ops = metric->dfs_read_ops.value();
    const int64_t base_read_bytes = metric->dfs_read_bytes.value();

    const std::string key = "dfs_metric_window";
    std::string value(4096, 'W');
    std::vector<Slice> write_slices{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put(key, write_slices, DfsConfig()).has_value());

    auto query = QueryDfsOnly(key);
    ASSERT_TRUE(query.has_value());
    ASSERT_FALSE(query->replicas.empty());

    constexpr size_t kWindow = 1024;
    std::vector<char> output(kWindow, '\0');
    auto results = writer_->BatchReadFileReplicaRanges(
        {key}, {query->replicas.front()}, {Slice{output.data(), kWindow}}, {0});
    ASSERT_EQ(results.size(), 1u);
    ASSERT_TRUE(results[0].has_value()) << toString(results[0].error());
    EXPECT_EQ(std::memcmp(output.data(), value.data(), kWindow), 0);
    EXPECT_EQ(metric->dfs_read_ops.value(), base_read_ops + 1);
    EXPECT_EQ(metric->dfs_read_bytes.value(),
              base_read_bytes + static_cast<int64_t>(kWindow));
}

TEST_F(DfsSyncClientTest, DfsMetricsCountWriteFailureSeparatelyFromOps) {
    auto* metric = writer_->GetDfsMetricPtr();
    if (metric == nullptr) {
        GTEST_SKIP() << "Client metrics are disabled";
    }
    const std::array<std::string, 1> write_fail_label{
        toString(ErrorCode::FILE_WRITE_FAIL)};
    const int64_t base_write_ops = metric->dfs_write_ops.value();
    const int64_t base_errors =
        metric->dfs_write_errors.value(write_fail_label);

    std::vector<std::string> keys{"dfs_metric_ok", "dfs_metric_fail"};
    std::vector<std::string> values{std::string(4096, 'R'),
                                    std::string(4096, 'S')};
    auto slices = MakeSlices(values);
    adapter_->FailWriteCall(adapter_->WriteCalls() + 2);

    auto results = writer_->BatchPut(keys, slices, DfsConfig());
    ASSERT_EQ(results.size(), keys.size());
    ASSERT_TRUE(results[0].has_value());
    ASSERT_FALSE(results[1].has_value());

    // The failed key must not inflate ops/bytes; it lands in the error family
    // instead, keyed by the ErrorCode name.
    EXPECT_EQ(metric->dfs_write_ops.value(), base_write_ops + 1);
    EXPECT_EQ(metric->dfs_write_errors.value(write_fail_label),
              base_errors + 1);
}

TEST_F(DfsSyncClientTest, DfsMetricsRecordUnavailableBackend) {
    auto client_without_backend = CreateClient("127.0.0.1:18104");
    ASSERT_NE(client_without_backend, nullptr);
    auto* metric = client_without_backend->GetDfsMetricPtr();
    if (metric == nullptr) {
        GTEST_SKIP() << "Client metrics are disabled";
    }
    const std::array<std::string, 1> unavailable_label{
        toString(ErrorCode::DFS_SERVICE_UNAVAILABLE)};
    ASSERT_EQ(metric->dfs_write_errors.value(unavailable_label), 0);

    std::string value(4096, 'T');
    std::vector<Slice> slices{{value.data(), value.size()}};
    auto result = client_without_backend->Put("dfs_metric_no_backend", slices,
                                              DfsConfig());
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
    EXPECT_EQ(metric->dfs_write_errors.value(unavailable_label), 1);
    EXPECT_EQ(metric->dfs_write_ops.value(), 0);
}

TEST_F(DfsSyncClientTest, DfsMetricsAppearInSerializedOutput) {
    auto* metric = writer_->GetDfsMetricPtr();
    if (metric == nullptr) {
        GTEST_SKIP() << "Client metrics are disabled";
    }
    const std::string key = "dfs_metric_serialize";
    std::string value(4096, 'U');
    std::vector<Slice> write_slices{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put(key, write_slices, DfsConfig()).has_value());

    auto serialized = writer_->SerializeMetrics();
    ASSERT_TRUE(serialized.has_value());
    EXPECT_NE(serialized->find("mooncake_dfs_write_bytes_total"),
              std::string::npos);
    EXPECT_NE(serialized->find("mooncake_dfs_write_ops_total"),
              std::string::npos);

    auto summary = writer_->GetSummaryMetrics();
    ASSERT_TRUE(summary.has_value());
    EXPECT_NE(summary->find("=== DFS Metrics Summary ==="), std::string::npos);
}

TEST_F(DfsSyncClientTest, DfsOnlyPutGetRemoveAndReput) {
    const std::string key = "dfs_only_put";
    std::string value(4096, 'a');
    std::vector<Slice> slices{{value.data(), value.size()}};
    ASSERT_TRUE(writer_->Put(key, slices, DfsOnlyConfig()).has_value());
    ExpectDfsOnlyValue(key, value);

    WaitForReadLeaseExpiry();
    ASSERT_TRUE(writer_->Remove(key).has_value());
    ExpectNotFound(key);

    std::string larger(8192, 'b');
    std::vector<Slice> larger_slices{{larger.data(), larger.size()}};
    ASSERT_TRUE(writer_->Put(key, larger_slices, DfsOnlyConfig()).has_value());
    ExpectDfsOnlyValue(key, larger);
}

TEST_F(DfsSyncClientTest, DfsOnlyBatchFailureOnlyRevokesFailedKey) {
    std::vector<std::string> keys{"dfs_only_ok", "dfs_only_fail"};
    std::vector<std::string> values{std::string(4096, 'c'),
                                    std::string(4096, 'd')};
    auto slices = MakeSlices(values);
    adapter_->FailWriteCall(adapter_->WriteCalls() + 2);

    auto results = writer_->BatchPut(keys, slices, DfsOnlyConfig());
    adapter_->ClearWriteFailure();
    ASSERT_EQ(results.size(), keys.size());
    EXPECT_TRUE(results[0].has_value());
    ASSERT_FALSE(results[1].has_value());
    EXPECT_EQ(results[1].error(), ErrorCode::FILE_WRITE_FAIL);
    ExpectDfsOnlyValue(keys[0], values[0]);
    ExpectNotFound(keys[1]);

    // The revoked key and its extent can be reused.
    std::vector<Slice> retry{{values[1].data(), values[1].size()}};
    ASSERT_TRUE(writer_->Put(keys[1], retry, DfsOnlyConfig()).has_value());
    ExpectDfsOnlyValue(keys[1], values[1]);
}

TEST_F(DfsSyncClientTest, DfsOnlyUpsertSameSizeResizeAndBatch) {
    const std::string key = "dfs_only_upsert";
    std::string initial(4096, 'e');
    std::vector<Slice> initial_slices{{initial.data(), initial.size()}};
    ASSERT_TRUE(
        writer_->Upsert(key, initial_slices, DfsOnlyConfig()).has_value());
    ExpectDfsOnlyValue(key, initial);

    WaitForReadLeaseExpiry();
    std::string same_size(4096, 'f');
    std::vector<Slice> same_slices{{same_size.data(), same_size.size()}};
    ASSERT_TRUE(writer_->Upsert(key, same_slices, DfsOnlyConfig()).has_value());
    ExpectDfsOnlyValue(key, same_size);

    WaitForReadLeaseExpiry();
    std::string resized(12288, 'g');
    std::vector<Slice> resized_slices{{resized.data(), resized.size()}};
    ASSERT_TRUE(
        writer_->Upsert(key, resized_slices, DfsOnlyConfig()).has_value());
    ExpectDfsOnlyValue(key, resized);

    WaitForReadLeaseExpiry();
    std::vector<std::string> keys{key, "dfs_only_upsert_new"};
    std::vector<std::string> values{std::string(4096, 'h'),
                                    std::string(4096, 'i')};
    auto batch_slices = MakeSlices(values);
    auto results = writer_->BatchUpsert(keys, batch_slices, DfsOnlyConfig());
    ASSERT_EQ(results.size(), keys.size());
    ASSERT_TRUE(results[0].has_value());
    ASSERT_TRUE(results[1].has_value());
    ExpectDfsOnlyValue(keys[0], values[0]);
    ExpectDfsOnlyValue(keys[1], values[1]);
}

TEST_F(DfsSyncClientTest, DfsOnlyUpsertMatchesMemoryLostTopology) {
    const std::string key = "dfs_only_memory_lost";
    std::string initial(4096, 'j');
    std::vector<Slice> initial_slices{{initial.data(), initial.size()}};
    ASSERT_TRUE(writer_->Put(key, initial_slices, DfsConfig()).has_value());
    ASSERT_TRUE(provider_->UnmountSegment(segment_, segment_size_).has_value());
    ExpectDfsOnlyValue(key, initial);

    WaitForReadLeaseExpiry();
    std::string updated(4096, 'k');
    std::vector<Slice> updated_slices{{updated.data(), updated.size()}};
    auto mismatched = writer_->Upsert(key, updated_slices, DfsConfig());
    ASSERT_FALSE(mismatched.has_value());
    EXPECT_EQ(mismatched.error(), ErrorCode::INVALID_PARAMS);
    ExpectDfsOnlyValue(key, initial);

    WaitForReadLeaseExpiry();
    ASSERT_TRUE(
        writer_->Upsert(key, updated_slices, DfsOnlyConfig()).has_value());
    ExpectDfsOnlyValue(key, updated);
}

}  // namespace mooncake::test
