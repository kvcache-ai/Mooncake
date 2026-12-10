#include "master_service.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <unistd.h>

#include "master_service_test_fixture.h"
#include "types.h"

namespace mooncake::test {
namespace {

class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const char* value) : name_(name) {
        const char* previous = ::getenv(name_.c_str());
        if (previous != nullptr) previous_ = previous;
        ::setenv(name_.c_str(), value, 1);
    }

    ~ScopedEnvVar() {
        if (previous_.has_value()) {
            ::setenv(name_.c_str(), previous_->c_str(), 1);
        } else {
            ::unsetenv(name_.c_str());
        }
    }

   private:
    std::string name_;
    std::optional<std::string> previous_;
};

// The DFS allocator reads its layout from the environment when the
// MasterService is constructed, so the root has to exist before the service.
class ScopedDfsRoot {
   public:
    explicit ScopedDfsRoot(const std::string& tag)
        : root_((std::filesystem::temp_directory_path() /
                 (tag + "_" + std::to_string(::getpid())))
                    .string()) {
        std::filesystem::create_directories(root_);
    }
    ~ScopedDfsRoot() {
        std::error_code ec;
        std::filesystem::remove_all(root_, ec);
    }

    const std::string& path() const { return root_; }

   private:
    std::string root_;
};

MasterServiceConfig OffloadWithDfsConfig() {
    MasterServiceConfig config;
    config.offload_config.enable_offload = true;
    config.default_kv_lease_ttl = 0;
    return config;
}

}  // namespace

// A deferred DFS replica is what a client that returns before the shared write
// leaves behind: the hot replica is complete, the DFS replica is still
// PROCESSING, and the offload queue owns its completion.
class DfsAsyncOffloadTest : public MasterServiceTest {
   protected:
    void SetUp() override {
        MasterServiceTest::SetUp();
        root_ = std::make_unique<ScopedDfsRoot>("mooncake_dfs_async_offload");
        enable_dfs_ =
            std::make_unique<ScopedEnvVar>("MOONCAKE_ENABLE_DFS", "1");
        fs_adapter_ =
            std::make_unique<ScopedEnvVar>("MOONCAKE_DFS_FS_ADAPTER", "posix");
        root_dir_ = std::make_unique<ScopedEnvVar>("MOONCAKE_DFS_ROOT_DIR",
                                                   root_->path().c_str());
        shard_count_ =
            std::make_unique<ScopedEnvVar>("MOONCAKE_DFS_SHARD_COUNT", "1");
        shard_capacity_ = std::make_unique<ScopedEnvVar>(
            "MOONCAKE_DFS_SHARD_CAPACITY", "1048576");
        alignment_ =
            std::make_unique<ScopedEnvVar>("MOONCAKE_DFS_ALIGNMENT", "4096");
        eviction_ = std::make_unique<ScopedEnvVar>(
            "MOONCAKE_DFS_EVICTION_ENABLED", "0");
        deferred_free_ = std::make_unique<ScopedEnvVar>(
            "MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
        single_tenant_ = std::make_unique<ScopedEnvVar>(
            "MOONCAKE_DFS_SINGLE_TENANT", "true");
    }

    void TearDown() override {
        single_tenant_.reset();
        deferred_free_.reset();
        eviction_.reset();
        alignment_.reset();
        shard_capacity_.reset();
        shard_count_.reset();
        root_dir_.reset();
        fs_adapter_.reset();
        enable_dfs_.reset();
        root_.reset();
        MasterServiceTest::TearDown();
    }

    static ReplicateConfig MemoryAndDfsConfig(size_t memory = 1) {
        ReplicateConfig config;
        config.replica_num = memory;
        config.dfs_replica_num = 1;
        return config;
    }

    // Only the replicas a reader may use; a PROCESSING DFS replica is absent.
    static std::vector<Replica::Descriptor> Readable(MasterService& service,
                                                     const std::string& key) {
        auto query = service.GetReplicaListForAdmin(key, TenantId::Default());
        if (!query) return {};
        return query->replicas;
    }

    static std::vector<OffloadTaskItem> DrainOffloadQueue(
        MasterService& service, const UUID& client_id) {
        auto heartbeat = service.OffloadObjectHeartbeat(client_id, true);
        if (!heartbeat) return {};
        return *heartbeat;
    }

    std::unique_ptr<ScopedDfsRoot> root_;
    std::unique_ptr<ScopedEnvVar> enable_dfs_;
    std::unique_ptr<ScopedEnvVar> fs_adapter_;
    std::unique_ptr<ScopedEnvVar> root_dir_;
    std::unique_ptr<ScopedEnvVar> shard_count_;
    std::unique_ptr<ScopedEnvVar> shard_capacity_;
    std::unique_ptr<ScopedEnvVar> alignment_;
    std::unique_ptr<ScopedEnvVar> eviction_;
    std::unique_ptr<ScopedEnvVar> deferred_free_;
    std::unique_ptr<ScopedEnvVar> single_tenant_;
};

TEST_F(DfsAsyncOffloadTest, HotEndLeavesDfsProcessingUntilWorkerReports) {
    MasterService service(OffloadWithDfsConfig());
    const auto context = PrepareSimpleSegment(service);
    ASSERT_TRUE(service.MountLocalDiskSegment(context.client_id, true));

    constexpr std::string_view key = "dfs_async_hot_end";
    constexpr size_t kSize = 64;
    auto start =
        service.PutStart(context.client_id, std::string(key),
                         TenantId::Default(), kSize, MemoryAndDfsConfig());
    ASSERT_TRUE(start.has_value()) << start.error();
    ASSERT_EQ(start->size(), 2u);
    auto dfs_it = std::find_if(start->begin(), start->end(),
                               [](const Replica::Descriptor& replica) {
                                   return replica.is_dfs_replica();
                               });
    ASSERT_NE(dfs_it, start->end());
    const auto descriptor = dfs_it->get_dfs_descriptor();

    // The client returns after the hot replica; the shared copy is deferred.
    ASSERT_TRUE(service
                    .PutEnd(context.client_id, std::string(key),
                            TenantId::Default(), ReplicaType::HOT)
                    .has_value());
    auto before = Readable(service, std::string(key));
    ASSERT_EQ(before.size(), 1u);
    EXPECT_TRUE(before.front().is_memory_replica());

    auto tasks = DrainOffloadQueue(service, context.client_id);
    ASSERT_EQ(tasks.size(), 1u);
    EXPECT_TRUE(tasks.front().IsDfsTask());
    EXPECT_EQ(tasks.front().key, key);
    EXPECT_NE(tasks.front().DfsReplicaId(), 0u);
    EXPECT_EQ(tasks.front().DfsTarget().offset, descriptor.offset);
    EXPECT_EQ(tasks.front().DfsTarget().object_size, descriptor.object_size);
    EXPECT_EQ(tasks.front().DfsTarget().file_path, descriptor.file_path);

    // The worker reports that exact range written; the completion then
    // publishes the replica PutStart allocated instead of adding a disk copy.
    ASSERT_TRUE(
        service
            .NotifyOffloadSuccess(
                context.client_id, tasks,
                {StorageObjectMetadata{-1, 0, static_cast<int64_t>(key.size()),
                                       static_cast<int64_t>(kSize), ""}})
            .has_value());
    auto after = Readable(service, std::string(key));
    ASSERT_EQ(after.size(), 2u);
    size_t dfs_replicas = 0;
    for (const auto& replica : after) {
        EXPECT_EQ(replica.status, ReplicaStatus::COMPLETE);
        if (replica.is_dfs_replica()) {
            ++dfs_replicas;
            EXPECT_EQ(replica.get_dfs_descriptor().offset, descriptor.offset);
        }
    }
    EXPECT_EQ(dfs_replicas, 1u);

    // Nothing is left queued once the replica is final (a local-disk mirror
    // for the memory replica is a different target and not our concern here).
    for (const auto& task : DrainOffloadQueue(service, context.client_id)) {
        EXPECT_FALSE(task.IsDfsTask()) << task.key;
    }
}

TEST_F(DfsAsyncOffloadTest, FailedDeferredWriteDropsReplicaAndKeepsHotCopy) {
    MasterService service(OffloadWithDfsConfig());
    const auto context = PrepareSimpleSegment(service);
    ASSERT_TRUE(service.MountLocalDiskSegment(context.client_id, true));

    constexpr std::string_view key = "dfs_async_failed_write";
    auto start =
        service.PutStart(context.client_id, std::string(key),
                         TenantId::Default(), 64, MemoryAndDfsConfig());
    ASSERT_TRUE(start.has_value());
    ASSERT_TRUE(service
                    .PutEnd(context.client_id, std::string(key),
                            TenantId::Default(), ReplicaType::HOT)
                    .has_value());

    auto tasks = DrainOffloadQueue(service, context.client_id);
    ASSERT_EQ(tasks.size(), 1u);
    ASSERT_TRUE(tasks.front().IsDfsTask());

    // A failed shared write must not leave a replica PROCESSING forever, and
    // it must not take the hot copy the readers are already using with it.
    // A negative data_size is the worker's NACK sentinel.
    ASSERT_TRUE(service
                    .NotifyOffloadSuccess(
                        context.client_id, tasks,
                        {StorageObjectMetadata{
                            -1, 0, static_cast<int64_t>(key.size()), -1, ""}})
                    .has_value());
    auto after = Readable(service, std::string(key));
    ASSERT_EQ(after.size(), 1u);
    EXPECT_TRUE(after.front().is_memory_replica());
    EXPECT_EQ(after.front().status, ReplicaStatus::COMPLETE);
    EXPECT_TRUE(DrainOffloadQueue(service, context.client_id).empty());

    // The key is still a normal object: it can be removed while warm.
    ASSERT_TRUE(service.Remove(std::string(key), TenantId::Default(), false)
                    .has_value());
}

TEST_F(DfsAsyncOffloadTest, SynchronousEndPublishesDfsWithoutQueueingIt) {
    MasterService service(OffloadWithDfsConfig());
    const auto context = PrepareSimpleSegment(service);
    ASSERT_TRUE(service.MountLocalDiskSegment(context.client_id, true));

    constexpr std::string_view key = "dfs_sync_end";
    ASSERT_TRUE(service
                    .PutStart(context.client_id, std::string(key),
                              TenantId::Default(), 64, MemoryAndDfsConfig())
                    .has_value());
    ASSERT_TRUE(service
                    .PutEnd(context.client_id, std::string(key),
                            TenantId::Default(), ReplicaType::ALL)
                    .has_value());

    auto readable = Readable(service, std::string(key));
    ASSERT_EQ(readable.size(), 2u);
    for (const auto& replica : readable) {
        EXPECT_EQ(replica.status, ReplicaStatus::COMPLETE);
    }

    // The synchronous path keeps its old contract: the DFS replica is never
    // handed to the offload queue.
    for (const auto& task : DrainOffloadQueue(service, context.client_id)) {
        EXPECT_FALSE(task.IsDfsTask()) << task.key;
    }
}

TEST_F(DfsAsyncOffloadTest, HotEndRefusesPlacementWithoutHotReplica) {
    MasterService service(OffloadWithDfsConfig());
    const auto context = PrepareSimpleSegment(service);
    ASSERT_TRUE(service.MountLocalDiskSegment(context.client_id, true));

    constexpr std::string_view key = "dfs_only_hot_end";
    ReplicateConfig config;
    config.replica_num = 0;
    config.dfs_replica_num = 1;
    auto start = service.PutStart(context.client_id, std::string(key),
                                  TenantId::Default(), 64, config);
    ASSERT_TRUE(start.has_value()) << start.error();

    // Without a hot replica there is no source for the worker to read and
    // nothing the foreground could have completed.
    auto end = service.PutEnd(context.client_id, std::string(key),
                              TenantId::Default(), ReplicaType::HOT);
    EXPECT_FALSE(end.has_value());
    ASSERT_TRUE(service
                    .PutEnd(context.client_id, std::string(key),
                            TenantId::Default(), ReplicaType::DFS)
                    .has_value());
    auto readable = Readable(service, std::string(key));
    ASSERT_EQ(readable.size(), 1u);
    EXPECT_TRUE(readable.front().is_dfs_replica());
}

TEST_F(DfsAsyncOffloadTest, RepeatedHotEndDoesNotQueueTheDfsWriteTwice) {
    MasterService service(OffloadWithDfsConfig());
    const auto context = PrepareSimpleSegment(service);
    ASSERT_TRUE(service.MountLocalDiskSegment(context.client_id, true));

    constexpr std::string_view key = "dfs_async_retried_end";
    ASSERT_TRUE(service
                    .PutStart(context.client_id, std::string(key),
                              TenantId::Default(), 64, MemoryAndDfsConfig())
                    .has_value());
    ASSERT_TRUE(service
                    .PutEnd(context.client_id, std::string(key),
                            TenantId::Default(), ReplicaType::HOT)
                    .has_value());
    // A retried end is a normal client retry, not a second write.
    ASSERT_TRUE(service
                    .PutEnd(context.client_id, std::string(key),
                            TenantId::Default(), ReplicaType::HOT)
                    .has_value());

    auto tasks = DrainOffloadQueue(service, context.client_id);
    ASSERT_EQ(tasks.size(), 1u);
    EXPECT_TRUE(tasks.front().IsDfsTask());
}

}  // namespace mooncake::test
