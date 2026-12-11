// Regression tests for Client::PrepareStorageBackend (issue #3134): an
// invalid storage configuration must surface as an error instead of
// dereferencing a null backend or leaving a half-initialized one behind.

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <filesystem>

#include "client_service.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "storage/distributed/kvcs/kvcs_driver.h"
#include "storage/distributed/kvcs/kvcs_object_storage_adapter.h"
#include "tenant_id.h"

namespace mooncake {
namespace test {
struct ClientDfsStorageKeyTestPeer {
    static std::vector<ErrorCode> Write(
        Client& client, const std::vector<std::string>& keys,
        const std::vector<const std::vector<Slice>*>& slices,
        const std::vector<DistributedFSDescriptor>& descriptors) {
        return client.WriteDfsReplicas(keys, slices, descriptors);
    }
    static ErrorCode Read(Client& client, const std::string& key,
                          const Replica::Descriptor& descriptor,
                          std::vector<Slice>& slices) {
        return client.ReadDfsReplica(key, descriptor, slices);
    }
};
}  // namespace test

namespace {

class TestableClient : public Client {
   public:
    TestableClient()
        : Client(/*local_hostname=*/"localhost:9003",
                 /*metadata_connstring=*/"",
                 /*protocol=*/"tcp",
                 /*labels=*/{}) {}

    using Client::PrepareStorageBackend;
};

// Records the logical keys the KVCS adapter hands to the driver.
struct RecordingKvcsState {
    std::vector<ObjectKey> put_keys;
    std::vector<ObjectKey> get_keys;
};

class RecordingKvcsDriver : public KvcsDriver {
   public:
    explicit RecordingKvcsDriver(std::shared_ptr<RecordingKvcsState> state)
        : state_(std::move(state)) {}

    tl::expected<void, ErrorCode> Init() override { return {}; }
    uint64_t MaxValueSize() const override { return 4 * 1024 * 1024; }
    KvcsIoResults BatchPut(std::span<const KvcsIoRequest> requests) override {
        KvcsIoResults results;
        results.reserve(requests.size());
        for (const auto& request : requests) {
            state_->put_keys.push_back(request.logical_key);
            results.emplace_back();
        }
        return results;
    }
    KvcsIoResults BatchGet(std::span<const KvcsIoRequest> requests) override {
        KvcsIoResults results;
        results.reserve(requests.size());
        for (const auto& request : requests) {
            state_->get_keys.push_back(request.logical_key);
            results.emplace_back();
        }
        return results;
    }
    KvcsIoResults BatchDelete(std::span<const ObjectKey> keys) override {
        return KvcsIoResults(keys.size(), tl::expected<void, ErrorCode>{});
    }

   private:
    std::shared_ptr<RecordingKvcsState> state_;
};

// The synchronous DFS path must address provider objects by the same
// tenant-scoped storage key the offload path writes. Otherwise an object
// written synchronously lives under "key" while eviction and Remove delete
// "default\0key", and the provider's idempotent miss hides the leak.
TEST(ClientDfsStorageKeyTest, SyncWriteAndReadUseTenantScopedKey) {
    FileStorageConfig file_config;
    DistributedStorageConfig dfs_config;
    dfs_config.fs_adapter_type = "kvcs-standard";
    auto state = std::make_shared<RecordingKvcsState>();
    auto backend = std::make_shared<DistributedStorageBackend>(
        file_config, dfs_config, nullptr,
        std::make_unique<KvcsObjectStorageAdapter>(
            std::make_unique<RecordingKvcsDriver>(state)));
    ASSERT_TRUE(backend->Init().has_value());

    TestableClient client;
    client.SetDfsStorageBackendForTesting(backend);

    const std::string key = "sync-dfs-key";
    std::string value(1024, 'v');
    std::vector<Slice> slices{{value.data(), value.size()}};
    const DistributedFSDescriptor descriptor{.file_path = "kvcs",
                                             .offset = 0,
                                             .object_size = value.size(),
                                             .aligned_size = value.size(),
                                             .shard_idx = 0};

    auto write_results = test::ClientDfsStorageKeyTestPeer::Write(
        client, {key}, {&slices}, {descriptor});
    ASSERT_EQ(write_results.size(), 1u);
    ASSERT_EQ(write_results[0], ErrorCode::OK);
    ASSERT_EQ(state->put_keys.size(), 1u);
    const auto expected = EncodeKvcsKey(TenantId::Default().MakeScopedKey(key));
    EXPECT_EQ(state->put_keys.front(), expected);

    Replica replica(descriptor, ReplicaStatus::COMPLETE);
    std::vector<Slice> read_slices{{value.data(), value.size()}};
    ASSERT_EQ(test::ClientDfsStorageKeyTestPeer::Read(
                  client, key, replica.get_descriptor(), read_slices),
              ErrorCode::OK);
    ASSERT_EQ(state->get_keys.size(), 1u);
    EXPECT_EQ(state->get_keys.front(), expected);
}

TEST(ClientPrepareStorageBackendTest, InvalidRootDirReturnsErrorWithoutCrash) {
    TestableClient client;
    // Before the fix this dereferenced a null StorageBackend and crashed.
    ErrorCode err = client.PrepareStorageBackend(
        "/nonexistent_mooncake_store_test_path/12345", "fsdir", true, 0);
    EXPECT_NE(err, ErrorCode::OK);
}

TEST(ClientPrepareStorageBackendTest, EmptyFsdirReturnsErrorWithoutCrash) {
    TestableClient client;
    ErrorCode err = client.PrepareStorageBackend(
        std::filesystem::current_path().string(), "", true, 0);
    EXPECT_NE(err, ErrorCode::OK);
}

TEST(ClientPrepareStorageBackendTest, ValidRootDirSucceeds) {
    std::string root = std::filesystem::current_path().string() +
                       "/data/client_prepare_storage_backend_test";
    std::filesystem::create_directories(root);

    TestableClient client;
    EXPECT_EQ(client.PrepareStorageBackend(root, "fsdir", true, 0),
              ErrorCode::OK);

    std::filesystem::remove_all(root);
}

}  // namespace
}  // namespace mooncake
