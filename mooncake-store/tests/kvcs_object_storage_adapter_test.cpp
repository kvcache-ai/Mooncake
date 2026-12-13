#include "storage/distributed/kvcs/kvcs_object_storage_adapter.h"
#include "storage/distributed/kvcs/kvcs_capacity_provider.h"
#include "storage/distributed/kvcs/kvcs_capi_driver.h"
#include "storage/distributed/kvcs/kvcs_efc_target.h"
#include "client_service.h"
#include "common/client_buffer_allocation.h"
#include "storage/distributed/distributed_storage_backend.h"
#include "test_server_helpers.h"

#include <array>
#include <cstdlib>
#include <cstring>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

namespace mooncake {
namespace {

constexpr size_t kOversizeLogicalKeyLength = 511;  // Encodes to 1026 bytes.

class MemoryDriver final : public KvcsDriver {
   public:
    explicit MemoryDriver(std::vector<KvcsMountpointStat> stats = {})
        : stats_(std::move(stats)) {}

    tl::expected<void, ErrorCode> Init() override { return {}; }
    uint64_t MaxValueSize() const override { return 8; }
    tl::expected<std::vector<KvcsMountpointStat>, ErrorCode>
    GetMountpointStats() override {
        return stats_;
    }
    void set_namespace_usage(KvcsNamespaceUsage usage) {
        namespace_usage_ = usage;
    }
    tl::expected<KvcsNamespaceUsage, ErrorCode> GetNamespaceUsage() override {
        if (!namespace_usage_)
            return tl::make_unexpected(ErrorCode::NOT_SUPPORTED);
        return *namespace_usage_;
    }

    KvcsIoResults BatchPut(std::span<const KvcsIoRequest> requests) override {
        ++put_calls_;
        KvcsIoResults results;
        for (const auto& request : requests) {
            if (values_.contains(request.logical_key)) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::OBJECT_ALREADY_EXISTS));
                continue;
            }
            std::string value;
            for (const auto& slice : request.slices)
                value.append(static_cast<const char*>(slice.ptr), slice.size);
            values_[request.logical_key] = std::move(value);
            results.emplace_back();
        }
        return results;
    }

    KvcsIoResults BatchGet(std::span<const KvcsIoRequest> requests) override {
        KvcsIoResults results;
        for (const auto& request : requests) {
            auto it = values_.find(request.logical_key);
            if (it == values_.end()) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
                continue;
            }
            size_t offset = 0;
            if (request.size != it->second.size()) {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::FILE_READ_FAIL));
                continue;
            }
            for (const auto& slice : request.slices) {
                std::memcpy(slice.ptr, it->second.data() + offset, slice.size);
                offset += slice.size;
            }
            if (offset == it->second.size())
                results.emplace_back();
            else
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::INVALID_PARAMS));
        }
        return results;
    }

    KvcsIoResults BatchDelete(std::span<const ObjectKey> keys) override {
        KvcsIoResults results;
        for (const auto& key : keys) {
            deleted_keys_.push_back(key);
            values_.erase(key);
            results.emplace_back();
        }
        return results;
    }

    KvcsIoResults BatchQuery(std::span<const ObjectKey> keys) override {
        KvcsIoResults results;
        for (const auto& key : keys) {
            if (values_.contains(key)) {
                results.emplace_back();
            } else {
                results.emplace_back(
                    tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND));
            }
        }
        return results;
    }

    size_t put_calls() const { return put_calls_; }
    const std::vector<ObjectKey>& deleted_keys() const { return deleted_keys_; }

   private:
    size_t put_calls_ = 0;
    std::map<ObjectKey, std::string> values_;
    std::vector<KvcsMountpointStat> stats_;
    std::vector<ObjectKey> deleted_keys_;
    std::optional<KvcsNamespaceUsage> namespace_usage_;
};

class ScopedEnvironment {
   public:
    ScopedEnvironment(
        std::initializer_list<std::string> clear,
        std::initializer_list<std::pair<std::string, std::string>> set = {}) {
        for (const auto& name : clear) Save(name);
        for (const auto& [name, value] : set) {
            Save(name);
            setenv(name.c_str(), value.c_str(), 1);
        }
    }
    ~ScopedEnvironment() {
        for (const auto& [name, value] : saved_) {
            if (value)
                setenv(name.c_str(), value->c_str(), 1);
            else
                unsetenv(name.c_str());
        }
    }

   private:
    void Save(const std::string& name) {
        const char* value = std::getenv(name.c_str());
        saved_.emplace_back(
            name, value ? std::optional<std::string>(value) : std::nullopt);
    }

    std::vector<std::pair<std::string, std::optional<std::string>>> saved_;
};
KvcsObjectStorageAdapter MakeAdapter() {
    return KvcsObjectStorageAdapter(std::make_unique<MemoryDriver>());
}

TEST(KvcsClientTest, BatchGetEvictsMissingReplicasByUserKey) {
    ScopedEnvironment environment(
        {}, {{"MOONCAKE_DFS_FS_ADAPTER", "kvcs-lowlevel"},
             {"MOONCAKE_KVCS_EFC_SOCKET", "/dev/null/kvcs-test.sock"}});
    testing::InProcMaster master;
    ASSERT_TRUE(master.Start(InProcMasterConfigBuilder().build()));
    constexpr size_t capacity = 16 * 1024 * 1024;
    std::unique_ptr<void, decltype(&std::free)> segment(
        allocate_buffer_allocator_memory(capacity), &std::free);
    ASSERT_NE(segment, nullptr);
    auto created = Client::Create("127.0.0.1:0", "P2PHANDSHAKE", "tcp",
                                  std::nullopt, master.master_address());
    ASSERT_TRUE(created);
    auto& client = **created;
    ASSERT_TRUE(client.MountSegment(segment.get(), capacity, "tcp"));
    DistributedStorageConfig config;
    config.fs_adapter_type = "kvcs-lowlevel";
    auto backend = std::make_shared<DistributedStorageBackend>(
        FileStorageConfig{}, config, nullptr,
        std::make_unique<KvcsObjectStorageAdapter>(
            std::make_unique<MemoryDriver>()));
    ASSERT_TRUE(backend->Init());
    client.SetDfsStorageBackendForTesting(backend);

    ReplicateConfig dfs;
    dfs.replica_num = 0;
    dfs.dfs_replica_num = 1;
    const std::vector<std::string> keys{"first", "memory", "middle", "last"};
    std::string value = "original";
    std::vector<Slice> slices{{value.data(), value.size()}};
    std::vector<std::string> output(keys.size(),
                                    std::string(value.size(), '\0'));
    std::unordered_map<std::string, std::vector<Slice>> destinations;
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_TRUE(
            client.Put(keys[i], slices, i == 1 ? ReplicateConfig{} : dfs));
        destinations[keys[i]] = {{output[i].data(), output[i].size()}};
    }

    // Provider GC leaves the master unaware. The memory hit shifts the
    // middle key's index in the DFS sub-batch.
    for (size_t missing : {0, 2}) {
        const auto& key = keys[missing];
        SCOPED_TRACE(key);
        auto before = client.Query(key);
        ASSERT_TRUE(before);
        ASSERT_EQ(before->replicas.size(), 1u);
        const std::array storage_keys{TenantId::Default().MakeScopedKey(key)};
        ASSERT_TRUE(backend->BatchDeleteObjects(storage_keys).at(0));
        auto results = client.BatchGet(keys, destinations);
        auto exists = client.BatchIsExist(keys);
        ASSERT_EQ(results.size(), keys.size());
        ASSERT_EQ(exists.size(), keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            EXPECT_EQ(results[i].has_value(), i != missing) << keys[i];
            ASSERT_TRUE(exists[i]);
            EXPECT_EQ(*exists[i], i != missing) << keys[i];
        }
        ASSERT_FALSE(results[missing]);
        EXPECT_EQ(results[missing].error(), ErrorCode::OBJECT_NOT_FOUND);

        std::string refill = "refilled";
        std::vector<Slice> replacement{{refill.data(), refill.size()}};
        ASSERT_TRUE(client.Put(key, replacement, dfs));
        auto after = client.Query(key);
        ASSERT_TRUE(after);
        ASSERT_EQ(after->replicas.size(), 1u);
        EXPECT_NE(after->replicas.front().id, before->replicas.front().id);
        ASSERT_TRUE(client.BatchGet(keys, destinations).at(missing));
        EXPECT_EQ(output[missing], refill);
    }
}

TEST(KvcsCapacityProviderTest, SelectsConfiguredMountpoint) {
    std::vector<KvcsMountpointStat> stats{
        {.index = 0, .id = "total", .total_bytes = 300, .used_bytes = 75},
        {.index = 1, .id = "other", .total_bytes = 200, .used_bytes = 50},
        {.index = 2, .id = "target-mp", .total_bytes = 100, .used_bytes = 25}};
    KvcsCapacityProvider provider(
        2, "target-mp", std::make_unique<MemoryDriver>(std::move(stats)));
    auto capacity = provider.GetCapacity();
    ASSERT_TRUE(capacity.has_value()) << capacity.error();
    EXPECT_TRUE(capacity->enabled);
    EXPECT_EQ(capacity->used_bytes, 25u);
    EXPECT_EQ(capacity->capacity_bytes, 100u);
}

TEST(KvcsCapacityProviderTest, ReadsLowLevelPoolCapacityAtIndexZero) {
    std::vector<KvcsMountpointStat> stats{
        {.index = 0, .id = "total", .total_bytes = 300, .used_bytes = 75},
        {.index = 1, .id = "target-mp", .total_bytes = 100, .used_bytes = 25}};
    KvcsCapacityProvider provider(
        0, "total", std::make_unique<MemoryDriver>(std::move(stats)));
    auto capacity = provider.GetCapacity();
    ASSERT_TRUE(capacity.has_value()) << capacity.error();
    EXPECT_EQ(capacity->capacity_bytes, 300u);
    EXPECT_EQ(capacity->used_bytes, 75u);
}

TEST(KvcsCapacityProviderTest, SelectsMountpointByIndexWithoutId) {
    std::vector<KvcsMountpointStat> stats{
        {.index = 0, .id = "total", .total_bytes = 300, .used_bytes = 75},
        {.index = 2, .id = "target-mp", .total_bytes = 100, .used_bytes = 25}};
    KvcsCapacityProvider provider(
        2, "", std::make_unique<MemoryDriver>(std::move(stats)));
    auto capacity = provider.GetCapacity();
    ASSERT_TRUE(capacity.has_value()) << capacity.error();
    EXPECT_EQ(capacity->capacity_bytes, 100u);
    EXPECT_EQ(capacity->used_bytes, 25u);
}

TEST(KvcsCapacityProviderTest, RejectsUnknownOrInconsistentCapacity) {
    auto get_capacity = [](std::vector<KvcsMountpointStat> stats) {
        KvcsCapacityProvider provider(
            2, "target-mp", std::make_unique<MemoryDriver>(std::move(stats)));
        return provider.GetCapacity();
    };
    EXPECT_FALSE(get_capacity({}).has_value());
    EXPECT_FALSE(
        get_capacity(
            {{.index = 2, .id = "other", .total_bytes = 100, .used_bytes = 25}})
            .has_value());
    EXPECT_FALSE(get_capacity({{.index = 2,
                                .id = "target-mp",
                                .total_bytes = 0,
                                .used_bytes = 0}})
                     .has_value());
    EXPECT_FALSE(get_capacity({{.index = 2,
                                .id = "target-mp",
                                .total_bytes = 100,
                                .used_bytes = 101}})
                     .has_value());
}

TEST(KvcsCapacityProviderTest, DeletesLogicalKeyWithSharedEncoding) {
    auto driver = std::make_unique<MemoryDriver>();
    auto* driver_ptr = driver.get();
    KvcsCapacityProvider provider(1, "target-mp", std::move(driver));
    EXPECT_TRUE(provider.DeleteObject("key"));
    auto invalid =
        provider.DeleteObject(std::string(kOversizeLogicalKeyLength, 'x'));
    ASSERT_FALSE(invalid);
    EXPECT_EQ(invalid.error(), ErrorCode::INVALID_PARAMS);
    ASSERT_EQ(driver_ptr->deleted_keys().size(), 1u);
    EXPECT_EQ(driver_ptr->deleted_keys()[0], EncodeKvcsKey("key"));
}

TEST(KvcsObjectStorageAdapterTest, PutGetAndRemove) {
    auto adapter = MakeAdapter();
    ASSERT_TRUE(adapter.Init());

    std::string value = "12345678";
    iovec put_iov{value.data(), value.size()};
    ASSERT_TRUE(adapter.PutBatch({{"key", &put_iov, 1}})[0]);

    std::string output(value.size(), '\0');
    ASSERT_TRUE(adapter.GetBatch({{"key", output.data(), output.size()}})[0]);
    EXPECT_EQ(output, value);

    ASSERT_TRUE(adapter.Delete("key"));
    auto missing = adapter.GetBatch({{"key", output.data(), output.size()}});
    ASSERT_FALSE(missing[0]);
    EXPECT_EQ(missing[0].error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST(KvcsObjectStorageAdapterTest, RejectsOversizeBeforeProviderWrite) {
    auto driver = std::make_unique<MemoryDriver>();
    auto* driver_ptr = driver.get();
    KvcsObjectStorageAdapter adapter(std::move(driver));
    ASSERT_TRUE(adapter.Init());
    std::string value(9, 'x');
    iovec put_iov{value.data(), value.size()};
    auto result = adapter.PutBatch({{"large", &put_iov, 1}});
    ASSERT_FALSE(result[0]);
    EXPECT_EQ(result[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(driver_ptr->put_calls(), 0u);
}

TEST(KvcsObjectStorageAdapterTest, DeleteKeepsPerKeyErrorsIsolated) {
    auto adapter = MakeAdapter();
    ASSERT_TRUE(adapter.Init());
    std::string value = "value";
    iovec put_iov{value.data(), value.size()};
    ASSERT_TRUE(adapter.PutBatch({{"valid", &put_iov, 1}})[0]);

    const std::array<std::string, 2> keys{
        "valid", std::string(kOversizeLogicalKeyLength, 'x')};
    auto removed = adapter.DeleteBatch(keys);
    ASSERT_EQ(removed.size(), keys.size());
    EXPECT_TRUE(removed[0]);
    ASSERT_FALSE(removed[1]);
    EXPECT_EQ(removed[1].error(), ErrorCode::INVALID_PARAMS);
    std::string output(value.size(), '\0');
    auto missing = adapter.GetBatch({{"valid", output.data(), output.size()}});
    ASSERT_FALSE(missing[0]);
    EXPECT_EQ(missing[0].error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST(KvcsObjectStorageAdapterTest, GetRejectsMasterSizeMismatch) {
    auto adapter = MakeAdapter();
    ASSERT_TRUE(adapter.Init());
    std::string value = "value";
    iovec put_iov{value.data(), value.size()};
    ASSERT_TRUE(adapter.PutBatch({{"key", &put_iov, 1}})[0]);
    std::string output(value.size() - 1, '\0');
    auto result = adapter.GetBatch({{"key", output.data(), output.size()}});
    ASSERT_FALSE(result[0]);
    EXPECT_EQ(result[0].error(), ErrorCode::FILE_READ_FAIL);
}

TEST(KvcsObjectStorageAdapterTest, PutOverwritesAndKeepsErrorsIsolated) {
    auto adapter = MakeAdapter();
    ASSERT_TRUE(adapter.Init());
    std::string first = "one";
    iovec first_iov{first.data(), first.size()};
    ASSERT_TRUE(adapter.PutBatch({{"key", &first_iov, 1}})[0]);
    std::string replacement = "new";
    iovec replacement_iov{replacement.data(), replacement.size()};
    // Stored keys are skipped by the existence pre-check, so the provider
    // never sees the duplicate write and the first value stays.
    ASSERT_TRUE(adapter.PutBatch({{"key", &replacement_iov, 1}})[0]);
    std::string output(first.size(), '\0');
    ASSERT_TRUE(adapter.GetBatch({{"key", output.data(), output.size()}})[0]);
    EXPECT_EQ(output, first);

    std::string second = "two";
    iovec invalid_iov{nullptr, second.size()};
    iovec second_iov{second.data(), second.size()};
    const std::array<ObjectPutRequest, 2> requests{
        ObjectPutRequest{"second", &invalid_iov, 1},
        ObjectPutRequest{"second", &second_iov, 1}};
    auto invalid = adapter.PutBatch(
        std::vector<ObjectPutRequest>(requests.begin(), requests.end()));
    ASSERT_FALSE(invalid[0]);
    EXPECT_EQ(invalid[0].error(), ErrorCode::INVALID_PARAMS);
    ASSERT_TRUE(invalid[1]);
}

TEST(KvcsObjectStorageAdapterTest, RejectsInvalidRequests) {
    auto adapter = MakeAdapter();
    ASSERT_TRUE(adapter.Init());
    std::string value = "x";
    iovec put_iov{value.data(), value.size()};
    auto result = adapter.PutBatch({{"", &put_iov, 1}});
    ASSERT_FALSE(result[0]);
    EXPECT_EQ(result[0].error(), ErrorCode::INVALID_PARAMS);
}

TEST(KvcsObjectStorageAdapterTest, EfcTargetUsesScalarMountpointIndex) {
    constexpr char variable[] = "MOONCAKE_KVCS_MOUNTPOINT_INDEX";
    ScopedEnvironment environment{variable};
    auto target = LoadKvcsEfcTarget("");
    ASSERT_TRUE(target);
    EXPECT_EQ(target->mountpoint_index, 0u);
    EXPECT_TRUE(target->mountpoint_id.empty());

    setenv(variable, "0", 1);
    target = LoadKvcsEfcTarget("");
    ASSERT_TRUE(target);
    EXPECT_EQ(target->mountpoint_index, 0u);

    setenv(variable, "2", 1);
    target = LoadKvcsEfcTarget("");
    ASSERT_TRUE(target);
    EXPECT_EQ(target->mountpoint_index, 2u);
    EXPECT_TRUE(target->mountpoint_id.empty());

    for (const char* value : {"-1", "4294967296", "1,2"}) {
        setenv(variable, value, 1);
        auto invalid = LoadKvcsEfcTarget("");
        ASSERT_FALSE(invalid) << value;
        EXPECT_EQ(invalid.error(), ErrorCode::INVALID_PARAMS);
    }
}

#ifdef MOONCAKE_KVCS_TEST_NO_SDK
TEST(KvcsObjectStorageAdapterTest, MissingSdkIsExplicitlyUnsupported) {
    ScopedEnvironment environment{"MOONCAKE_KVCS_MOUNTPOINT_INDEX"};
    KvcsObjectStorageAdapter adapter;
    auto result = adapter.Init();
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::NOT_SUPPORTED);
}
#endif

#ifdef MOONCAKE_KVCS_TEST_SDK
TEST(KvcsObjectStorageAdapterTest, OfficialMockSingleValueRoundTrip) {
    if (!std::getenv("MOONCAKE_KVCS_TEST_MOCK")) GTEST_SKIP();
    auto created = CreateKvcsLowLevelDriver(0);
    ASSERT_TRUE(created);
    auto& driver = **created;
    ASSERT_TRUE(driver.Init());
    auto stats = driver.GetMountpointStats();
    ASSERT_TRUE(stats);
    ASSERT_FALSE(stats->empty());
    EXPECT_GT(stats->front().total_bytes, 0u);
    std::string value = "value";
    const KvcsIoRequest put{.logical_key = "pr1-mock-roundtrip",
                            .slices = {{value.data(), value.size()}},
                            .size = value.size()};
    ASSERT_TRUE(driver.BatchPut({&put, 1})[0]);

    std::string output(value.size(), '\0');
    const KvcsIoRequest get{.logical_key = put.logical_key,
                            .slices = {{output.data(), output.size()}},
                            .size = output.size()};
    ASSERT_TRUE(driver.BatchGet({&get, 1})[0]);
    EXPECT_EQ(output, value);
    const std::array<ObjectKey, 1> keys{put.logical_key};
    ASSERT_TRUE(driver.BatchDelete(keys)[0]);
    auto after_delete = driver.BatchGet({&get, 1});
    ASSERT_FALSE(after_delete[0]);
    EXPECT_EQ(after_delete[0].error(), ErrorCode::OBJECT_NOT_FOUND);
}
#endif

}  // namespace

TEST(KvcsCapacityProviderTest, StandardModeUsesNamespaceAccounting) {
    auto driver = std::make_unique<MemoryDriver>();
    driver->set_namespace_usage({.capacity_bytes = 4096, .used_bytes = 1024});
    KvcsCapacityProvider provider(std::move(driver));
    auto capacity = provider.GetCapacity();
    ASSERT_TRUE(capacity.has_value()) << capacity.error();
    EXPECT_TRUE(capacity->enabled);
    EXPECT_EQ(capacity->used_bytes, 1024u);
    EXPECT_EQ(capacity->capacity_bytes, 4096u);
}
TEST(KvcsCapacityProviderTest, StandardModeRejectsUnknownOrInconsistentUsage) {
    auto get_capacity = [](KvcsNamespaceUsage usage) {
        auto driver = std::make_unique<MemoryDriver>();
        driver->set_namespace_usage(usage);
        KvcsCapacityProvider provider(std::move(driver));
        return provider.GetCapacity();
    };
    EXPECT_FALSE(
        get_capacity({.capacity_bytes = 0, .used_bytes = 0}).has_value());
    EXPECT_FALSE(
        get_capacity({.capacity_bytes = 100, .used_bytes = 101}).has_value());
    KvcsCapacityProvider provider(std::make_unique<MemoryDriver>());
    auto unsupported = provider.GetCapacity();
    ASSERT_FALSE(unsupported);
    EXPECT_EQ(unsupported.error(), ErrorCode::NOT_SUPPORTED);
}
TEST(KvcsObjectStorageAdapterTest, ReportsAdapterNameByMode) {
    KvcsObjectStorageAdapter low_level;
    EXPECT_STREQ(low_level.GetName(), "kvcs-lowlevel");
    KvcsObjectStorageAdapter standard({}, KvcsAdapterMode::kStandard);
    EXPECT_STREQ(standard.GetName(), "kvcs-standard");
}
TEST(KvcsObjectStorageAdapterTest, StandardModeRequiresControlPlane) {
    ScopedEnvironment environment{"MOONCAKE_KVCS_REDIS_ENDPOINTS",
                                  "MOONCAKE_KVCS_NAMESPACE"};
    KvcsObjectStorageAdapter adapter({}, KvcsAdapterMode::kStandard);
    auto result = adapter.Init();
    ASSERT_FALSE(result);
#ifdef MOONCAKE_KVCS_TEST_NO_SDK
    EXPECT_EQ(result.error(), ErrorCode::NOT_SUPPORTED);
#else
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
#endif
}
TEST(KvcsObjectStorageAdapterTest, PutDoesNotDeleteBeforeWrite) {
    auto driver = std::make_unique<MemoryDriver>();
    auto* driver_ptr = driver.get();
    KvcsObjectStorageAdapter adapter(std::move(driver));
    ASSERT_TRUE(adapter.Init());

    std::string value = "value";
    iovec put_iov{value.data(), value.size()};
    ASSERT_TRUE(adapter.PutBatch({{"key", &put_iov, 1}})[0]);
    ASSERT_TRUE(adapter.PutBatch({{"fresh", &put_iov, 1}})[0]);
    // The old delete-then-write path deleted every key before writing it.
    // Providers with deferred deletes reject the re-write of the just
    // tombstoned chunk as a duplicate, so the offload dropped the key; puts
    // must reach the provider without a preceding delete.
    EXPECT_TRUE(driver_ptr->deleted_keys().empty());
}
TEST(KvcsObjectStorageAdapterTest, DuplicatePutIsSkippedWhenStored) {
    auto driver = std::make_unique<MemoryDriver>();
    auto* driver_ptr = driver.get();
    KvcsObjectStorageAdapter adapter(std::move(driver));
    ASSERT_TRUE(adapter.Init());

    std::string first = "one";
    iovec first_iov{first.data(), first.size()};
    ASSERT_TRUE(adapter.PutBatch({{"key", &first_iov, 1}})[0]);
    const size_t puts_after_first = driver_ptr->put_calls();
    std::string replacement = "new";
    iovec replacement_iov{replacement.data(), replacement.size()};
    // A stored key is skipped instead of re-written: the provider rejects
    // duplicate writes, so the pre-check must answer before it does.
    ASSERT_TRUE(adapter.PutBatch({{"key", &replacement_iov, 1}})[0]);
    EXPECT_EQ(driver_ptr->put_calls(), puts_after_first);
    EXPECT_TRUE(driver_ptr->deleted_keys().empty());
    std::string output(first.size(), '\0');
    ASSERT_TRUE(adapter.GetBatch({{"key", output.data(), output.size()}})[0]);
    EXPECT_EQ(output, first);

    std::string second = "two";
    iovec invalid_iov{nullptr, second.size()};
    iovec second_iov{second.data(), second.size()};
    const std::array<ObjectPutRequest, 2> requests{
        ObjectPutRequest{"second", &invalid_iov, 1},
        ObjectPutRequest{"second", &second_iov, 1}};
    auto invalid = adapter.PutBatch(
        std::vector<ObjectPutRequest>(requests.begin(), requests.end()));
    ASSERT_FALSE(invalid[0]);
    EXPECT_EQ(invalid[0].error(), ErrorCode::INVALID_PARAMS);
    ASSERT_TRUE(invalid[1]);
}
#ifdef MOONCAKE_KVCS_TEST_SDK
TEST(KvcsStandardDriverTest, RequiresControlPlaneEndpoints) {
    ScopedEnvironment environment{"MOONCAKE_KVCS_REDIS_ENDPOINTS",
                                  "MOONCAKE_KVCS_NAMESPACE"};
    auto missing = CreateKvcsStandardDriver();
    ASSERT_FALSE(missing);
    EXPECT_EQ(missing.error(), ErrorCode::INVALID_PARAMS);

    setenv("MOONCAKE_KVCS_REDIS_ENDPOINTS", "tcp://127.0.0.1:6379", 1);
    auto created = CreateKvcsStandardDriver();
    ASSERT_TRUE(created);
    EXPECT_EQ((**created).MaxKeySize(), kKvcsDefaultMaxKeySize);
    EXPECT_EQ((**created).MaxValueSize(), 4ULL * 1024 * 1024);
    // Before Init there is no client, so accounting must stay unavailable
    // instead of reporting a made-up capacity.
    auto usage = (**created).GetNamespaceUsage();
    ASSERT_FALSE(usage);
    EXPECT_EQ(usage.error(), ErrorCode::INTERNAL_ERROR);
}
TEST(KvcsStandardDriverTest, OfficialMockSingleValueRoundTrip) {
    if (!std::getenv("MOONCAKE_KVCS_TEST_MOCK")) GTEST_SKIP();
    ScopedEnvironment environment{"MOONCAKE_KVCS_REDIS_ENDPOINTS",
                                  "MOONCAKE_KVCS_NAMESPACE"};
    setenv("MOONCAKE_KVCS_REDIS_ENDPOINTS", "tcp://127.0.0.1:6379", 1);
    setenv("MOONCAKE_KVCS_NAMESPACE", "mooncake-standard-test", 1);
    auto created = CreateKvcsStandardDriver();
    ASSERT_TRUE(created);
    auto& driver = **created;
    ASSERT_TRUE(driver.Init());
    // The namespace carries no space limit, so capacity falls back to the
    // pool listing instead of a namespace quota.
    auto usage = driver.GetNamespaceUsage();
    ASSERT_TRUE(usage) << usage.error();
    EXPECT_GT(usage->capacity_bytes, 0u);

    std::string value = "value";
    const KvcsIoRequest put{.logical_key = "standard-mock-roundtrip",
                            .slices = {{value.data(), value.size()}},
                            .size = value.size()};
    ASSERT_TRUE(driver.BatchPut({&put, 1})[0]);

    std::string output(value.size(), '\0');
    const KvcsIoRequest get{.logical_key = put.logical_key,
                            .slices = {{output.data(), output.size()}},
                            .size = output.size()};
    ASSERT_TRUE(driver.BatchGet({&get, 1})[0]);
    EXPECT_EQ(output, value);

    const std::array<ObjectKey, 1> stored_key{put.logical_key};
    auto stored = driver.BatchQuery(stored_key);
    ASSERT_EQ(stored.size(), 1u);
    ASSERT_TRUE(stored[0]) << stored[0].error();

    const std::array<ObjectKey, 1> absent_key{"standard-mock-absent"};
    auto absent = driver.BatchQuery(absent_key);
    ASSERT_EQ(absent.size(), 1u);
    ASSERT_FALSE(absent[0]);
    EXPECT_EQ(absent[0].error(), ErrorCode::OBJECT_NOT_FOUND);

    std::string short_buffer(value.size() - 1, '\0');
    const KvcsIoRequest short_get{
        .logical_key = put.logical_key,
        .slices = {{short_buffer.data(), short_buffer.size()}},
        .size = short_buffer.size()};
    auto short_result = driver.BatchGet({&short_get, 1});
    ASSERT_FALSE(short_result[0]);
    EXPECT_EQ(short_result[0].error(), ErrorCode::FILE_READ_FAIL);

    const std::array<ObjectKey, 1> keys{put.logical_key};
    ASSERT_TRUE(driver.BatchDelete(keys)[0]);
    // Deleting a missing key stays idempotent, both for a key this call already
    // removed and for one that never existed.
    ASSERT_TRUE(driver.BatchDelete(keys)[0]);
    const std::array<ObjectKey, 1> never_written{"never-written"};
    ASSERT_TRUE(driver.BatchDelete(never_written)[0]);
    auto after_delete = driver.BatchGet({&get, 1});
    ASSERT_FALSE(after_delete[0]);
    EXPECT_EQ(after_delete[0].error(), ErrorCode::OBJECT_NOT_FOUND);
}
#endif

}  // namespace mooncake
