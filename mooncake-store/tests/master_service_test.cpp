#include "master_service.h"
#include "common/shrink_buckets.h"
#include "config/replica_selection_config.h"
#include "master_service/master_service_test_peer.h"
#include "placement/replica_allocator.h"
#include "rpc_service.h"
#include "segment/pool.h"
#include "segment/pool_read_access.h"
#include "segment/pool_write_access.h"
#include "storage/distributed/kvcs/kvcs_capacity_provider.h"
#include "storage/distributed/kvcs/kvcs_driver.h"
#include "weight_store_backend.h"

#include <glog/logging.h>
#include <gtest/gtest.h>
#include <ylt/struct_json/json_reader.h>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <limits>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>
#include <unordered_set>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <condition_variable>
#include <mutex>
#include <shared_mutex>

#include "tenant/quota_policy_store.h"
#include "random.h"
#include "types.h"
#include "master_service_test_fixture.h"

namespace mooncake::test {

class ScopedEnvVar {
   public:
    explicit ScopedEnvVar(const char* name) : name_(name) {
        Capture();
        ::unsetenv(name_.c_str());
    }

    ScopedEnvVar(const char* name, const char* value) : name_(name) {
        Capture();
        ::setenv(name_.c_str(), value, 1);
    }

    ~ScopedEnvVar() {
        if (previous_value_.has_value()) {
            ::setenv(name_.c_str(), previous_value_->c_str(), 1);
        } else {
            ::unsetenv(name_.c_str());
        }
    }

   private:
    void Capture() {
        const char* value = ::getenv(name_.c_str());
        if (value != nullptr) {
            previous_value_ = value;
        }
    }

    std::string name_;
    std::optional<std::string> previous_value_;
};

class ScopedTempDir {
   public:
    explicit ScopedTempDir(std::string_view prefix) {
        static std::atomic<uint64_t> counter{0};
        path_ =
            std::filesystem::temp_directory_path() /
            (std::string(prefix) + "_" + std::to_string(::getpid()) + "_" +
             std::to_string(counter.fetch_add(1, std::memory_order_relaxed)));
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
        std::filesystem::create_directories(path_);
    }

    ~ScopedTempDir() {
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
    }

    ScopedTempDir(const ScopedTempDir&) = delete;
    ScopedTempDir& operator=(const ScopedTempDir&) = delete;

    std::string string() const { return path_.string(); }

   private:
    std::filesystem::path path_;
};

struct KvcsWatermarkDriverState {
    std::vector<ObjectKey> deleted_keys;
    bool fail_delete{false};
    int stat_calls{0};
    std::function<void()> on_get_stats;
};

class KvcsWatermarkDriver final : public KvcsDriver {
   public:
    explicit KvcsWatermarkDriver(
        std::shared_ptr<KvcsWatermarkDriverState> state)
        : state_(std::move(state)) {}

    tl::expected<void, ErrorCode> Init() override { return {}; }
    uint64_t MaxValueSize() const override { return 4 * 1024 * 1024; }
    tl::expected<std::vector<KvcsMountpointStat>, ErrorCode>
    GetMountpointStats() override {
        ++state_->stat_calls;
        if (state_->on_get_stats) {
            state_->on_get_stats();
        }
        return std::vector<KvcsMountpointStat>{{.index = 1,
                                                .id = "target-mp",
                                                .total_bytes = 100,
                                                .used_bytes = 95}};
    }
    KvcsIoResults BatchPut(std::span<const KvcsIoRequest> requests) override {
        return Errors(requests.size(), ErrorCode::NOT_SUPPORTED);
    }
    KvcsIoResults BatchGet(std::span<const KvcsIoRequest> requests) override {
        return Errors(requests.size(), ErrorCode::NOT_SUPPORTED);
    }
    KvcsIoResults BatchDelete(std::span<const ObjectKey> keys) override {
        KvcsIoResults results;
        results.reserve(keys.size());
        for (const auto& key : keys) {
            state_->deleted_keys.push_back(key);
            if (state_->fail_delete) {
                results.emplace_back(tl::make_unexpected(ErrorCode::RPC_FAIL));
            } else {
                results.emplace_back();
            }
        }
        return results;
    }

   private:
    static KvcsIoResults Errors(size_t count, ErrorCode error) {
        return KvcsIoResults(count, tl::make_unexpected(error));
    }

    std::shared_ptr<KvcsWatermarkDriverState> state_;
};

TEST_F(MasterServiceTest,
       KvcsStorageModeSkipsFilesystemAllocatorRecoveryRestriction) {
    ScopedEnvVar clear_enable_dfs("MOONCAKE_ENABLE_DFS");
    ScopedEnvVar clear_dfs_enabled("MOONCAKE_DFS_ENABLED");
    ScopedEnvVar kvcs_adapter("MOONCAKE_DFS_FS_ADAPTER", "kvcs-lowlevel");
    MasterServiceConfig config;
    config.enable_ha = true;
    config.enable_oplog = true;
    config.ha_backend_type = "etcd";
    MasterService service(config);
    EXPECT_TRUE(MasterServiceTestPeer::EnableDfs(service));
    EXPECT_FALSE(MasterServiceTestPeer::FilesystemDfsEnabled(service));
    EXPECT_TRUE(MasterServiceTestPeer::UsesKvcs(service));
}

TEST_F(MasterServiceTest,
       KvcsCapacityWatermarkEvictsDfsReplicaAndProviderData) {
    ScopedEnvVar clear_enable_dfs("MOONCAKE_ENABLE_DFS");
    ScopedEnvVar clear_dfs_enabled("MOONCAKE_DFS_ENABLED");
    ScopedEnvVar clear_adapter("MOONCAKE_DFS_FS_ADAPTER");

    MasterServiceConfig config;
    config.default_kv_lease_ttl = 0;
    config.default_kv_soft_pin_ttl = 0;
    MasterService service(config);
    const auto context = PrepareSimpleSegment(service);
    MasterServiceTestPeer peer(service);
    MasterServiceTestPeer::StopEvictionForTesting(service);

    auto driver_state = std::make_shared<KvcsWatermarkDriverState>();
    peer.ConfigureKvcsCapacityForTesting(
        std::make_unique<KvcsCapacityProvider>(
            1, "target-mp",
            std::make_unique<KvcsWatermarkDriver>(driver_state)),
        true, 0.9, 0.7);

    ReplicateConfig replicate;
    replicate.replica_num = 1;
    replicate.dfs_replica_num = 1;
    constexpr std::string_view key = "kvcs-watermark";
    ASSERT_TRUE(service.PutStart(context.client_id, std::string(key),
                                 TenantId::Default(), 64, replicate));
    ASSERT_TRUE(service.PutEnd(context.client_id, std::string(key),
                               TenantId::Default(), ReplicaType::ALL));

    // Skip refresh when workers are disallowed at entry or mid-stat.
    MasterServiceTestPeer::SetRestoreLifecycleStateForTesting(
        service, MasterService::RestoreLifecycleState::kRecovering);
    peer.RefreshKvcsDfsUsageForTesting();
    EXPECT_EQ(driver_state->stat_calls, 0);
    EXPECT_TRUE(driver_state->deleted_keys.empty());

    MasterServiceTestPeer::SetRestoreLifecycleStateForTesting(
        service, MasterService::RestoreLifecycleState::kConstructed);
    driver_state->on_get_stats = [&] {
        MasterServiceTestPeer::SetRestoreLifecycleStateForTesting(
            service, MasterService::RestoreLifecycleState::kFailed);
    };
    peer.RefreshKvcsDfsUsageForTesting();
    EXPECT_EQ(driver_state->stat_calls, 1);
    EXPECT_TRUE(driver_state->deleted_keys.empty());
    driver_state->on_get_stats = nullptr;
    MasterServiceTestPeer::SetRestoreLifecycleStateForTesting(
        service, MasterService::RestoreLifecycleState::kConstructed);

    driver_state->fail_delete = true;
    peer.RefreshKvcsDfsUsageForTesting();
    auto unchanged =
        service.GetReplicaList(std::string(key), TenantId::Default());
    ASSERT_TRUE(unchanged);
    ASSERT_EQ(unchanged->replicas.size(), 2u);
    ASSERT_EQ(driver_state->deleted_keys.size(), 1u);

    driver_state->fail_delete = false;
    peer.RefreshKvcsDfsUsageForTesting();

    auto remaining =
        service.GetReplicaList(std::string(key), TenantId::Default());
    ASSERT_TRUE(remaining);
    ASSERT_EQ(remaining->replicas.size(), 1u);
    EXPECT_TRUE(remaining->replicas.front().is_memory_replica());
    ASSERT_EQ(driver_state->deleted_keys.size(), 2u);
    EXPECT_EQ(driver_state->deleted_keys.back(), EncodeKvcsKey(key));

    const auto usage = service.GetStorageUsageSnapshot().dfs;
    EXPECT_TRUE(usage.enabled);
    EXPECT_EQ(usage.used_bytes, 95u);
    EXPECT_EQ(usage.capacity_bytes, 100u);
}

TEST_F(MasterServiceTest, MasterStoreBackendRespectsMasterStateLock) {
    MasterService service(MasterServiceConfig{});
    const auto context = PrepareSimpleSegment(service);
    MasterServiceTestPeer::StopEvictionForTesting(service);
    ReplicateConfig replicate;
    replicate.replica_num = 1;
    replicate.group_ids = std::vector<std::string>{"g"};
    ASSERT_TRUE(service.PutStart(context.client_id, "k", TenantId::Default(),
                                 64, replicate));
    ASSERT_TRUE(service.PutEnd(context.client_id, "k", TenantId::Default(),
                               ReplicaType::MEMORY));

    MasterStoreBackend backend(service);
    WeightRevisionIdentity default_id;
    default_id.tenant_id = "default";
    // Unregistered tenant ensures Lookup() itself waits on the shared lock.
    WeightRevisionMetadata missing_tenant_rev;
    missing_tenant_rev.identity.tenant_id = "missing-tenant";
    auto& state_mutex = MasterServiceTestPeer::MasterStateMutex(service);
    auto run_while = [](const char* label, auto&& fn, auto&& while_blocked) {
        SCOPED_TRACE(label);
        std::promise<void> started;
        std::promise<void> done;
        auto done_future = done.get_future();
        std::thread worker([&] {
            started.set_value();
            fn();
            done.set_value();
        });
        started.get_future().wait();
        while_blocked(done_future);
        if (done_future.wait_for(std::chrono::seconds(5)) !=
            std::future_status::ready) {
            LOG(FATAL) << label << " did not finish after unlock";
        }
        worker.join();
    };
    auto wait_lockable = [&](bool want, std::chrono::milliseconds limit) {
        const auto deadline = std::chrono::steady_clock::now() + limit;
        while (std::chrono::steady_clock::now() < deadline) {
            if (std::unique_lock probe(state_mutex, std::try_to_lock);
                probe.owns_lock() == want) {
                return true;
            }
            std::this_thread::yield();
        }
        return false;
    };

    const std::pair<const char*, std::function<void()>> ops[] = {
        {"GetGroupMemberKeys",
         [&] { (void)backend.GetGroupMemberKeys(TenantId::Default(), "g"); }},
        {"SnapshotWeightGroup",
         [&] { (void)backend.SnapshotWeightGroup(default_id, "g"); }},
        {"PromoteWeightObject",
         [&] { (void)backend.PromoteWeightObject(TenantId::Default(), "k"); }},
        {"EvictManagedWeightMembersToCold",
         [&] {
             backend.EvictManagedWeightMembersToCold(missing_tenant_rev, {"k"});
         }},
    };
    for (const auto& [name, fn] : ops) {
        std::unique_lock<std::shared_mutex> lock(state_mutex);
        run_while(name, fn, [&](auto& done_future) {
            EXPECT_EQ(done_future.wait_for(std::chrono::milliseconds(100)),
                      std::future_status::timeout);
            lock.unlock();
        });
    }

    // Stall SnapshotWeightGroup on "k" to confirm master_state_mutex_ stays
    // shared-locked after GroupMembers() returns.
    std::optional<MasterServiceTestPeer::MetadataAccessorRW> member_lock(
        std::in_place, &service,
        MasterServiceTestPeer::ObjectIdentity{TenantId::Default(), "k"});
    ASSERT_TRUE(member_lock->Exists());
    WeightMetadataStore::Result<std::vector<WeightGroupMemberSnapshot>>
        snapshot;
    run_while(
        "SnapshotWeightGroup(member read)",
        [&] { snapshot = backend.SnapshotWeightGroup(default_id, "g"); },
        [&](auto& done_future) {
            const bool locked = wait_lockable(false, std::chrono::seconds(5));
            const bool released =
                locked && wait_lockable(true, std::chrono::milliseconds(50));
            EXPECT_EQ(done_future.wait_for(std::chrono::milliseconds(0)),
                      std::future_status::timeout);
            EXPECT_TRUE(locked);
            EXPECT_FALSE(released);
            member_lock.reset();
        });
    ASSERT_TRUE(snapshot.has_value());
    EXPECT_EQ(snapshot->size(), 1u);
}

// The KVCS DFS watermark evictor walks the eviction index memory eviction
// walks. A memory-only key has nothing for it to release; skipping it must
// not hide the key from the memory eviction that comes next.
TEST_F(MasterServiceTest,
       KvcsWatermarkRunLeavesMemoryOnlyKeysToMemoryEviction) {
    ScopedEnvVar clear_enable_dfs("MOONCAKE_ENABLE_DFS");
    ScopedEnvVar clear_dfs_enabled("MOONCAKE_DFS_ENABLED");
    ScopedEnvVar clear_adapter("MOONCAKE_DFS_FS_ADAPTER");

    MasterServiceConfig config;
    config.default_kv_lease_ttl = 1;
    MasterService service(config);
    const auto context = PrepareSimpleSegment(service);
    MasterServiceTestPeer peer(service);
    peer.EvictionRunning(service).store(false, std::memory_order_relaxed);
    if (peer.EvictionThread(service).joinable()) {
        peer.EvictionThread(service).join();
    }
    auto driver_state = std::make_shared<KvcsWatermarkDriverState>();
    peer.ConfigureKvcsCapacityForTesting(
        std::make_unique<KvcsCapacityProvider>(
            1, "target-mp",
            std::make_unique<KvcsWatermarkDriver>(driver_state)),
        true, 0.9, 0.7);

    constexpr size_t kKeys = 16;
    std::vector<std::string> keys;
    ReplicateConfig replicate;
    replicate.replica_num = 1;  // memory only, no DFS replica
    for (size_t i = 0; i < kKeys; ++i) {
        keys.push_back("memory-only-" + std::to_string(i));
        ASSERT_TRUE(service.PutStart(context.client_id, keys.back(),
                                     TenantId::Default(), 1024, replicate));
        ASSERT_TRUE(service.PutEnd(context.client_id, keys.back(),
                                   TenantId::Default(), ReplicaType::MEMORY));
    }
    // Read without a lease.
    const auto memory_replicas = [&] {
        size_t count = 0;
        for (const auto& listed :
             service.BatchGetReplicaListForAdmin(keys, TenantId::Default())) {
            if (listed) {
                for (const auto& replica : listed->replicas) {
                    count += replica.is_memory_replica();
                }
            }
        }
        return count;
    };
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    ASSERT_EQ(memory_replicas(), kKeys);

    // DFS usage 95% is over the 90% watermark: a KVCS run walks the keys and
    // finds no DFS replica to delete.
    peer.RefreshKvcsDfsUsageForTesting();
    EXPECT_TRUE(driver_state->deleted_keys.empty());

    // Memory eviction right after it still meets, and takes, every key.
    peer.RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_EQ(memory_replicas(), 0u);
}

// When soft-pinned objects may not be evicted, a namespace's eviction index
// files a soft-pinned key at its soft pin rather than its lease, so memory
// eviction does not lock and skip it until the soft pin runs out; when they
// may be (taken only to make up a round's minimum), by its lease.
TEST_F(MasterServiceTest, ASoftPinnedKeyIsDueAtItsSoftPinOnlyIfSoftPinsStay) {
    for (const bool allow : {false, true}) {
        SCOPED_TRACE(allow);
        MasterServiceConfig config;
        config.default_kv_lease_ttl = 0;
        config.allow_evict_soft_pinned_objects = allow;
        MasterService service(config);
        const auto context = PrepareSimpleSegment(service);
        MasterServiceTestPeer peer(service);
        peer.EvictionRunning(service).store(false, std::memory_order_relaxed);
        if (peer.EvictionThread(service).joinable()) {
            peer.EvictionThread(service).join();
        }
        for (const std::string key : {"pinned", "plain"}) {
            ReplicateConfig replicate;
            replicate.replica_num = 1;
            if (key == "pinned") {
                replicate.soft_pin_action = SoftPinAction::ENABLE;
                replicate.soft_pin_ttl_ms = 60'000;
            }
            ASSERT_TRUE(service.PutStart(context.client_id, key,
                                         TenantId::Default(), 1024, replicate));
            ASSERT_TRUE(service.PutEnd(context.client_id, key,
                                       TenantId::Default(),
                                       ReplicaType::MEMORY));
        }
        const auto due = [&](std::chrono::system_clock::time_point at) {
            auto keys = peer.DueEvictionKeysForTesting(TenantId::Default(), at);
            std::sort(keys.begin(), keys.end());
            return keys;
        };
        const auto now = std::chrono::system_clock::now();
        EXPECT_EQ(due(now + std::chrono::seconds(1)),
                  allow ? (std::vector<std::string>{"pinned", "plain"})
                        : (std::vector<std::string>{"plain"}));
        EXPECT_EQ(due(now + std::chrono::minutes(2)),
                  (std::vector<std::string>{"pinned", "plain"}));
    }
}

TEST_F(MasterServiceTest,
       FilesystemStorageModeRetainsAllocatorRecoveryRestriction) {
    ScopedEnvVar clear_enable_dfs("MOONCAKE_ENABLE_DFS");
    ScopedEnvVar clear_dfs_enabled("MOONCAKE_DFS_ENABLED");

    ScopedTempDir dfs_dir("master_dfs_recovery_restriction");
    const auto dfs_root = dfs_dir.string();
    ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
    ScopedEnvVar fs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
    ScopedEnvVar root_dir("MOONCAKE_DFS_ROOT_DIR", dfs_root.c_str());
    ScopedEnvVar shard_count("MOONCAKE_DFS_SHARD_COUNT", "1");
    ScopedEnvVar shard_capacity("MOONCAKE_DFS_SHARD_CAPACITY", "1048576");
    ScopedEnvVar alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
    ScopedEnvVar single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");

    MasterServiceConfig config;
    config.enable_ha = true;
    config.enable_oplog = true;
    config.ha_backend_type = "etcd";
    EXPECT_THROW({ MasterService service(config); }, std::invalid_argument);
}

TEST_F(MasterServiceTest, KvcsStandbyRestoreAcceptsObjectStorageDfsReplica) {
    ScopedEnvVar clear_enable_dfs("MOONCAKE_ENABLE_DFS");
    ScopedEnvVar clear_dfs_enabled("MOONCAKE_DFS_ENABLED");
    ScopedEnvVar kvcs_adapter("MOONCAKE_DFS_FS_ADAPTER", "kvcs-lowlevel");

    MasterServiceConfig config;
    config.enable_ha = true;
    config.enable_oplog = true;
    config.ha_backend_type = "etcd";
    MasterService service(config);

    constexpr uint64_t kObjectSize = 128;
    DistributedFSDescriptor dfs_descriptor;
    dfs_descriptor.object_size = kObjectSize;
    dfs_descriptor.aligned_size = kObjectSize;
    dfs_descriptor.shard_idx = -1;
    Replica replica(std::move(dfs_descriptor), ReplicaStatus::COMPLETE);

    StandbyObjectMetadata metadata;
    metadata.client_id = generate_uuid();
    metadata.size = kObjectSize;
    metadata.replicas.push_back(replica.get_descriptor());

    const std::string key = "restored-kvcs-dfs-object";
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {{std::string(TenantId::kDefaultValue), key, metadata}},
                        /*initial_oplog_sequence_id=*/0, {})
                    .has_value());

    auto response = service.GetReplicaListForAdmin(key, TenantId::Default());
    ASSERT_TRUE(response);
    ASSERT_EQ(response->replicas.size(), 1u);
    ASSERT_TRUE(response->replicas[0].is_dfs_replica());
    const auto& restored = response->replicas[0].get_dfs_descriptor();
    EXPECT_EQ(restored.object_size, kObjectSize);
}

TEST_F(MasterServiceTest, KvcsMissEvictsOnlyTheObservedDfsReplica) {
    ScopedEnvVar clear_enable_dfs("MOONCAKE_ENABLE_DFS");
    ScopedEnvVar clear_dfs_enabled("MOONCAKE_DFS_ENABLED");
    ScopedEnvVar kvcs_adapter("MOONCAKE_DFS_FS_ADAPTER", "kvcs-lowlevel");

    MasterService service;
    const UUID client_id = generate_uuid();
    const std::string key = "missing-kvcs-value";
    DistributedFSDescriptor descriptor;
    descriptor.object_size = 128;
    descriptor.aligned_size = 128;
    descriptor.shard_idx = -1;
    Replica first(descriptor, ReplicaStatus::COMPLETE);
    Replica second(descriptor, ReplicaStatus::COMPLETE);
    const ReplicaID first_id = first.id();
    const ReplicaID second_id = second.id();
    ASSERT_NE(first_id, second_id);

    StandbyObjectMetadata metadata;
    metadata.client_id = client_id;
    metadata.size = descriptor.object_size;
    metadata.replicas = {first.get_descriptor(), second.get_descriptor()};
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {{std::string(TenantId::kDefaultValue), key, metadata}},
                        /*initial_oplog_sequence_id=*/0, {})
                    .has_value());

    auto unconditional = service.EvictDiskReplica(
        client_id, key, TenantId::Default(), ReplicaType::DFS);
    ASSERT_FALSE(unconditional.has_value());
    EXPECT_EQ(unconditional.error(), ErrorCode::INVALID_PARAMS);

    ReplicaID missing_id = 0;
    while (missing_id == first_id || missing_id == second_id) ++missing_id;
    auto stale = service.EvictDiskReplicaIfCurrent(
        client_id, key, TenantId::Default(), ReplicaType::DFS, missing_id);
    ASSERT_TRUE(stale.has_value());
    EXPECT_FALSE(*stale);
    ASSERT_TRUE(service.GetReplicaList(key, TenantId::Default()).has_value());

    auto current = service.EvictDiskReplicaIfCurrent(
        client_id, key, TenantId::Default(), ReplicaType::DFS, first_id);
    ASSERT_TRUE(current.has_value());
    EXPECT_TRUE(*current);
    auto remaining = service.GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(remaining.has_value());
    ASSERT_EQ(remaining->replicas.size(), 1u);
    EXPECT_EQ(remaining->replicas.front().id, second_id);

    current = service.EvictDiskReplicaIfCurrent(
        client_id, key, TenantId::Default(), ReplicaType::DFS, second_id);
    ASSERT_TRUE(current.has_value());
    EXPECT_TRUE(*current);
    auto missing = service.GetReplicaList(key, TenantId::Default());
    ASSERT_FALSE(missing.has_value());
    EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST(TenantScopedStorageKeyTest, RoundTripsAndParsesLegacyKeys) {
    const auto scoped =
        TenantId("tenant:with:colon").MakeScopedKey("path/key:with:colon");
    EXPECT_NE(scoped.find('\0'), std::string::npos);

    auto [tenant_id, key] = TenantId::ParseScopedKey(scoped);
    EXPECT_EQ(tenant_id.value(), "tenant:with:colon");
    EXPECT_EQ(key, "path/key:with:colon");

    auto [default_tenant, default_key] = TenantId::ParseScopedKey("raw_key");
    EXPECT_EQ(default_tenant.value(), TenantId::kDefaultValue);
    EXPECT_EQ(default_key, "raw_key");

    std::string legacy = "legacy_tenant";
    legacy.push_back('\0');
    legacy.append("legacy_key");
    auto [legacy_tenant, legacy_key] = TenantId::ParseScopedKey(legacy);
    EXPECT_EQ(legacy_tenant.value(), "legacy_tenant");
    EXPECT_EQ(legacy_key, "legacy_key");
}

std::string GenerateKeyForSegment(const UUID& client_id,
                                  const std::unique_ptr<MasterService>& service,
                                  const std::string& segment_name) {
    static std::atomic<uint64_t> counter(0);

    while (true) {
        std::string key = "key_" + std::to_string(counter.fetch_add(1));
        std::vector<Replica::Descriptor> replica_list;

        // Check if the key already exists.
        auto exist_result = service->ExistKey(key, TenantId::Default());
        if (exist_result.has_value() && exist_result.value()) {
            continue;  // Retry if the key already exists
        }

        // Attempt to put the key.
        auto put_result = service->PutStart(client_id, key, TenantId::Default(),
                                            {1024}, {.replica_num = 1});
        if (put_result.has_value()) {
            replica_list = std::move(put_result.value());
        }
        ErrorCode code =
            put_result.has_value() ? ErrorCode::OK : put_result.error();

        if (code == ErrorCode::OBJECT_ALREADY_EXISTS) {
            continue;  // Retry if the key already exists
        }
        if (code != ErrorCode::OK) {
            throw std::runtime_error("PutStart failed with code: " +
                                     std::to_string(static_cast<int>(code)));
        }
        auto put_end_result = service->PutEnd(
            client_id, key, TenantId::Default(), ReplicaType::MEMORY);
        if (!put_end_result.has_value()) {
            throw std::runtime_error("PutEnd failed");
        }
        if (replica_list[0]
                .get_memory_descriptor()
                .buffer_descriptor.transport_endpoint_ == segment_name) {
            return key;
        }
        // Clean up failed attempt
        auto remove_result = service->Remove(key, TenantId::Default());
        if (!remove_result.has_value()) {
            // Ignore cleanup failure
        }
    }
}

TEST_F(MasterServiceTest, HcaHintFallsBackForLargeOffsetObject) {
    MasterService service(MasterServiceConfig::builder()
                              .set_memory_allocator(BufferAllocatorType::OFFSET)
                              .build());
    const auto owner = generate_uuid();
    constexpr size_t mib = 1024 * 1024;
    auto matching = MakeSegment("receiver");
    matching.size = 16 * mib;
    matching.locality = SegmentLocality{7, {"mlx5_0"}};
    auto original = matching;
    original.id = generate_uuid();
    original.base += matching.size;
    original.size = 32 * mib;
    original.locality.reset();
    ASSERT_TRUE(service.MountSegment(matching, owner));
    ASSERT_TRUE(service.MountSegment(original, owner));
    ReplicateConfig request;
    request.preferred_hca_names = std::vector<std::string>{"mlx5_0"};
    const auto result = service.PutStart(
        owner, "large-hca-object", TenantId::Default(), 24 * mib, request);
    ASSERT_TRUE(result) << toString(result.error());
    const auto& buffer = (*result)[0].get_memory_descriptor().buffer_descriptor;
    EXPECT_EQ(buffer.size_, 24 * mib);
    EXPECT_GE(buffer.buffer_address_, original.base);
    EXPECT_LT(buffer.buffer_address_, original.base + original.size);
}

TEST_F(MasterServiceTest, ReplicaDescriptorCarriesTheMountedProtocol) {
    MasterService service(MasterServiceConfig::builder()
                              .set_memory_allocator(BufferAllocatorType::OFFSET)
                              .build());
    const auto owner = generate_uuid();
    auto segment = MakeSegment("nvlink-provider");
    segment.protocol = "nvlink";
    ASSERT_TRUE(service.MountSegment(segment, owner));
    const auto result =
        service.PutStart(owner, "nvlink-object", TenantId::Default(), 1024, {});
    ASSERT_TRUE(result) << toString(result.error());
    EXPECT_EQ((*result)[0].get_memory_descriptor().buffer_descriptor.protocol_,
              "nvlink");
}

TEST_F(MasterServiceTest, MixedGpuBatchUsesEachKeysHcaHint) {
    if (!StoreHcaAffinityEnabled()) GTEST_SKIP();
    MasterService service(MasterServiceConfig::builder()
                              .set_memory_allocator(BufferAllocatorType::OFFSET)
                              .build());
    const auto owner = generate_uuid();
    auto first = MakeSegment("receiver");
    first.protocol = "rdma";
    first.locality = SegmentLocality{7, {"mlx5_0"}};
    auto second = first;
    second.id = generate_uuid();
    second.base += first.size;
    second.locality = SegmentLocality{0, {"mlx5_1"}};
    ASSERT_TRUE(service.MountSegment(first, owner));
    ASSERT_TRUE(service.MountSegment(second, owner));
    ReplicateConfig config;
    config.per_key_preferred_hca_names =
        std::vector<std::vector<std::string>>{{"mlx5_0"}, {"mlx5_1"}};
    auto results = service.BatchUpsertStart(
        owner, {"gpu0", "gpu1"}, TenantId::Default(), {1024, 1024}, config);
    ASSERT_EQ(results.size(), 2);
    for (size_t i = 0; i < results.size(); ++i) {
        ASSERT_TRUE(results[i]);
        const auto& memory = (*results[i])[0].get_memory_descriptor();
        ASSERT_TRUE(memory.locality);
        EXPECT_EQ(memory.locality->numa_node, i == 0 ? 7 : 0);
    }
    config.per_key_preferred_hca_names->pop_back();
    results =
        service.BatchUpsertStart(owner, {"invalid0", "invalid1"},
                                 TenantId::Default(), {1024, 1024}, config);
    for (const auto& result : results) {
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }
}

TEST_F(MasterServiceTest, PutAndBatchUpsertHonorReceiverHcaLocality) {
    if (!StoreHcaAffinityEnabled()) GTEST_SKIP();
    auto config = MasterServiceConfig::builder()
                      .set_memory_allocator(BufferAllocatorType::OFFSET)
                      .build();
    MasterService service(config);
    const auto owner = generate_uuid();
    auto other = MakeSegment("receiver");
    other.protocol = "rdma";
    other.locality = SegmentLocality{0, {"mlx5_1"}};
    auto matching = other;
    matching.id = generate_uuid();
    matching.base += matching.size;
    matching.locality = SegmentLocality{7, {"mlx5_0"}};
    ASSERT_TRUE(service.MountSegment(other, owner));
    ASSERT_TRUE(service.MountSegment(matching, owner));
    ReplicateConfig request;
    request.preferred_hca_names = std::vector<std::string>{"mlx5_0"};
    auto result = service.PutStart(owner, "hca-put", TenantId::Default(),
                                   {1024}, request);
    ASSERT_TRUE(result);
    const auto address =
        (*result)[0].get_memory_descriptor().buffer_descriptor.buffer_address_;
    EXPECT_GE(address, matching.base);
    EXPECT_LT(address, matching.base + matching.size);
    auto conflicting = matching;
    conflicting.locality = SegmentLocality{0, {"mlx5_1"}};
    auto remounted = service.ReMountSegment({conflicting}, owner);
    ASSERT_FALSE(remounted);
    EXPECT_EQ(remounted.error(), ErrorCode::INVALID_PARAMS);
    auto batch =
        service.BatchUpsertStart(owner, {"hca-upsert-a", "hca-upsert-b"},
                                 TenantId::Default(), {1024, 1024}, request);
    ASSERT_EQ(batch.size(), 2);
    for (const auto& entry : batch) {
        ASSERT_TRUE(entry);
        const auto target = (*entry)[0]
                                .get_memory_descriptor()
                                .buffer_descriptor.buffer_address_;
        EXPECT_GE(target, matching.base);
        EXPECT_LT(target, matching.base + matching.size);
    }
}

TEST_F(MasterServiceTest, DisabledAffinityIgnoresExplicitHints) {
    if (StoreHcaAffinityEnabled()) GTEST_SKIP();
    MasterService service(
        MasterServiceConfig::builder()
            .set_memory_allocator(BufferAllocatorType::OFFSET)
            .set_allocation_strategy_type(AllocationStrategyType::RANDOM)
            .build());
    const auto owner = generate_uuid();
    auto first = MakeSegment("receiver");
    first.locality = SegmentLocality{0, {"mlx5_0"}};
    auto second = first;
    second.id = generate_uuid();
    second.base += first.size;
    second.locality = SegmentLocality{1, {"mlx5_1"}};
    ASSERT_TRUE(service.MountSegment(first, owner));
    ASSERT_TRUE(service.MountSegment(second, owner));
    const auto engine = threadLocalRandomEngine();
    auto baseline =
        service.PutStart(owner, "without-hint", TenantId::Default(), 1024, {});
    ASSERT_TRUE(baseline);
    const auto locality = baseline->front().get_memory_descriptor().locality;
    ASSERT_TRUE(locality);
    ReplicateConfig request;
    request.preferred_hca_names = std::vector<std::string>{
        locality->numa_node == 0 ? "mlx5_1" : "mlx5_0"};
    threadLocalRandomEngine() = engine;
    auto hinted = service.PutStart(owner, "with-hint", TenantId::Default(),
                                   1024, request);
    ASSERT_TRUE(hinted);
    EXPECT_EQ(hinted->front().get_memory_descriptor().locality, locality);
}

TEST_F(MasterServiceTest, DuplicateMountEnrichesOnlyUnknownLocality) {
    MasterService service(MasterServiceConfig::builder()
                              .set_memory_allocator(BufferAllocatorType::OFFSET)
                              .build());
    const auto owner = generate_uuid();
    auto legacy = MakeSegment("legacy-locality");
    ASSERT_TRUE(service.MountSegment(legacy, owner));
    auto known = legacy;
    known.locality = SegmentLocality{7, {"mlx5_0"}};
    ASSERT_TRUE(service.MountSegment(known, owner));
    ASSERT_TRUE(service.MountSegment(legacy, owner));
    auto replicas = service.PutStart(owner, "enriched-locality",
                                     TenantId::Default(), 1024, {});
    ASSERT_TRUE(replicas);
    EXPECT_EQ(replicas->front().get_memory_descriptor().locality,
              known.locality);
}

TEST(MasterFabricPlacementTest, PutUpsertCopyMoveRespectFabricBoundary) {
    MasterServiceConfig service_config;
    service_config.memory_allocator = BufferAllocatorType::OFFSET;
    service_config.default_kv_lease_ttl = 0;
    MasterService service(service_config);
    const auto client_id = generate_uuid();
    auto mount = [&](const std::string& name, const std::string& domain,
                     const std::string& protocol) {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = name;
        segment.base = 0x300000000ULL;
        segment.size = 64 * 1024 * 1024;
        segment.te_endpoint = "10.0.0.1:18060";
        segment.protocol = protocol;
        if (protocol == "mnnvl")
            segment.physical_placement =
                PhysicalPlacement{domain, "rack1", name, 3, 0};
        EXPECT_TRUE(service.MountSegment(segment, client_id));
    };
    mount("a", "fabric-a", "mnnvl");
    mount("a2", "fabric-a", "mnnvl");
    mount("b", "fabric-b", "mnnvl");
    mount("tcp", "", "tcp");
    ReplicateConfig config;
    config.fabric_domain = "fabric-a";
    config.requester_self_id = "rack1.a#g3";
    config.preferred_segments = {"a"};
    auto start = service.PutStart(client_id, "fabric-key", TenantId::Default(),
                                  1024, config);
    ASSERT_TRUE(start);
    ASSERT_EQ(start->size(), 1);
    const auto original_address = start->front()
                                      .get_memory_descriptor()
                                      .buffer_descriptor.buffer_address_;
    ASSERT_TRUE(service.PutEnd(client_id, "fabric-key", TenantId::Default(),
                               ReplicaType::MEMORY));
    auto foreign = config;
    foreign.fabric_domain = "fabric-b";
    foreign.preferred_segments = {"b"};
    auto rejected = service.UpsertStart(client_id, "fabric-key",
                                        TenantId::Default(), 1024, foreign);
    ASSERT_FALSE(rejected);
    EXPECT_EQ(rejected.error(), ErrorCode::INVALID_PARAMS);
    rejected = service.UpsertStart(client_id, "fabric-key", TenantId::Default(),
                                   1024, ReplicateConfig{});
    ASSERT_FALSE(rejected);
    EXPECT_EQ(rejected.error(), ErrorCode::INVALID_PARAMS);
    auto reused = service.UpsertStart(client_id, "fabric-key",
                                      TenantId::Default(), 1024, config);
    ASSERT_TRUE(reused);
    EXPECT_EQ(reused->front()
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_,
              original_address);
    ASSERT_TRUE(service.UpsertEnd(client_id, "fabric-key", TenantId::Default(),
                                  ReplicaType::MEMORY));
    {
        auto access =
            MasterServiceTestPeer::GetSegmentPool(service).AcquireWriteAccess();
        ASSERT_EQ(access.SetSegmentStatusByName("a", SegmentStatus::DRAINING),
                  ErrorCode::OK);
        EXPECT_FALSE(access.IsMemorySegmentAllocatable("a"));
    }
    auto copy = service.CopyStart(client_id, "fabric-key", TenantId::Default(),
                                  "a", {"b"});
    ASSERT_FALSE(copy);
    EXPECT_EQ(copy.error(), ErrorCode::INVALID_PARAMS);
    copy = service.CopyStart(client_id, "fabric-key", TenantId::Default(), "a",
                             {"tcp"});
    ASSERT_FALSE(copy);
    EXPECT_EQ(copy.error(), ErrorCode::INVALID_PARAMS);
    copy = service.CopyStart(client_id, "fabric-key", TenantId::Default(), "a",
                             {"a2"});
    ASSERT_TRUE(copy);
    ASSERT_EQ(copy->targets.size(), 1);
    ASSERT_TRUE(service.CopyEnd(client_id, "fabric-key", TenantId::Default()));
    auto move = service.MoveStart(client_id, "fabric-key", TenantId::Default(),
                                  "a", "b");
    ASSERT_FALSE(move);
    EXPECT_EQ(move.error(), ErrorCode::INVALID_PARAMS);
    move = service.MoveStart(client_id, "fabric-key", TenantId::Default(), "a",
                             "tcp");
    ASSERT_FALSE(move);
    EXPECT_EQ(move.error(), ErrorCode::INVALID_PARAMS);
    move = service.MoveStart(client_id, "fabric-key", TenantId::Default(), "a",
                             "a2");
    ASSERT_TRUE(move);
    ASSERT_TRUE(service.MoveEnd(client_id, "fabric-key", TenantId::Default()));
    config.preferred_segments = {"b"};
    auto escaped = service.PutStart(client_id, "foreign-preference",
                                    TenantId::Default(), 1024, config);
    ASSERT_FALSE(escaped);
    EXPECT_EQ(escaped.error(), ErrorCode::INVALID_PARAMS);
}

TEST(MasterFabricPlacementTest, EvictionHintStaysWithinRequestedFabric) {
    MasterServiceConfig service_config;
    service_config.memory_allocator = BufferAllocatorType::OFFSET;
    service_config.default_kv_lease_ttl = 0;
    service_config.eviction_ratio = 0;
    service_config.eviction_high_watermark_ratio = 1;
    MasterService service(service_config);
    const auto client_id = generate_uuid();
    Segment segment;
    segment.id = generate_uuid();
    segment.name = "a";
    segment.base = 0x300000000ULL;
    segment.size = 64 * 1024 * 1024;
    segment.te_endpoint = "10.0.0.1:18060";
    segment.protocol = "mnnvl";
    segment.physical_placement =
        PhysicalPlacement{"fabric-a", "rack1", "tray1", 3, 0};
    ASSERT_TRUE(service.MountSegment(segment, client_id));

    // A domain with no segments cannot be helped by evicting objects from
    // healthy foreign fabrics, so the hint must stay disarmed.
    ReplicateConfig empty;
    empty.fabric_domain = "fabric-empty";
    auto rejected = service.PutStart(client_id, "empty-domain",
                                     TenantId::Default(), 1024, empty);
    ASSERT_FALSE(rejected);
    EXPECT_EQ(rejected.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_FALSE(MasterServiceTestPeer::NeedMemEviction(service));

    // Inside a fabric with serving segments, a capacity failure still arms
    // eviction as before.
    ReplicateConfig config;
    config.fabric_domain = "fabric-a";
    ASSERT_TRUE(service.PutStart(client_id, "fill", TenantId::Default(),
                                 segment.size, config));
    auto full = service.PutStart(client_id, "overflow", TenantId::Default(),
                                 1024, config);
    ASSERT_FALSE(full);
    EXPECT_EQ(full.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_TRUE(MasterServiceTestPeer::NeedMemEviction(service));
}

TEST_F(MasterServiceTest, MountUnmountSegmentWithCachelibAllocator) {
    // Create a MasterService instance for testing.
    auto service_config =
        MasterServiceConfig::builder()
            .set_memory_allocator(BufferAllocatorType::CACHELIB)
            .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    auto segment = MakeSegment();
    UUID client_id = generate_uuid();
    const auto original_base = segment.base;
    const auto original_size = segment.size;

    // Test invalid parameters.
    // Invalid buffer address (0).
    segment.base = 0;
    segment.size = original_size;
    auto mount_result1 = service_->MountSegment(segment, client_id);
    EXPECT_FALSE(mount_result1.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, mount_result1.error());

    // Invalid segment size (0).
    segment.base = original_base;
    segment.size = 0;
    auto mount_result2 = service_->MountSegment(segment, client_id);
    EXPECT_FALSE(mount_result2.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, mount_result2.error());

    // Base is not aligned
    segment.base = original_base + 1;
    segment.size = original_size;
    auto mount_result3 = service_->MountSegment(segment, client_id);
    EXPECT_FALSE(mount_result3.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, mount_result3.error());

    // Size is not aligned
    segment.base = original_base;
    segment.size = original_size + 1;
    auto mount_result4 = service_->MountSegment(segment, client_id);
    EXPECT_FALSE(mount_result4.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, mount_result4.error());

    // Test normal mount operation.
    segment.base = original_base;
    segment.size = original_size;
    auto mount_result5 = service_->MountSegment(segment, client_id);
    EXPECT_TRUE(mount_result5.has_value());

    // Test mounting the same segment again (idempotent request should succeed).
    auto mount_result6 = service_->MountSegment(segment, client_id);
    EXPECT_TRUE(mount_result6.has_value());

    // Test unmounting the segment.
    auto unmount_result1 = service_->UnmountSegment(segment.id, client_id);
    EXPECT_TRUE(unmount_result1.has_value());

    // Test unmounting the same segment again (idempotent request should
    // succeed).
    auto unmount_result2 = service_->UnmountSegment(segment.id, client_id);
    EXPECT_TRUE(unmount_result2.has_value());

    // Test unmounting a non-existent segment (idempotent request should
    // succeed).
    UUID non_existent_id = generate_uuid();
    auto unmount_result3 = service_->UnmountSegment(non_existent_id, client_id);
    EXPECT_TRUE(unmount_result3.has_value());

    // Test remounting after unmount.
    auto mount_result7 = service_->MountSegment(segment, client_id);
    EXPECT_TRUE(mount_result7.has_value());
    auto unmount_result4 = service_->UnmountSegment(segment.id, client_id);
    EXPECT_TRUE(unmount_result4.has_value());
}

TEST_F(MasterServiceTest, MountUnmountSegmentWithOffsetAllocator) {
    // Create a MasterService instance for testing.
    auto service_config = MasterServiceConfig::builder()
                              .set_memory_allocator(BufferAllocatorType::OFFSET)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    auto segment = MakeSegment();
    UUID client_id = generate_uuid();
    const auto original_base = segment.base;
    const auto original_size = segment.size;

    // Test invalid parameters.
    // Invalid buffer address (0).
    segment.base = 0;
    segment.size = original_size;
    auto mount_result1 = service_->MountSegment(segment, client_id);
    EXPECT_FALSE(mount_result1.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, mount_result1.error());

    // Invalid segment size (0).
    segment.base = original_base;
    segment.size = 0;
    auto mount_result2 = service_->MountSegment(segment, client_id);
    EXPECT_FALSE(mount_result2.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, mount_result2.error());

    // Test normal mount operation.
    segment.base = original_base;
    segment.size = original_size;
    auto mount_result5 = service_->MountSegment(segment, client_id);
    EXPECT_TRUE(mount_result5.has_value());

    // Test mounting the same segment again (idempotent request should succeed).
    auto mount_result6 = service_->MountSegment(segment, client_id);
    EXPECT_TRUE(mount_result6.has_value());

    // Test unmounting the segment.
    auto unmount_result1 = service_->UnmountSegment(segment.id, client_id);
    EXPECT_TRUE(unmount_result1.has_value());

    // Test unmounting the same segment again (idempotent request should
    // succeed).
    auto unmount_result2 = service_->UnmountSegment(segment.id, client_id);
    EXPECT_TRUE(unmount_result2.has_value());

    // Test unmounting a non-existent segment (idempotent request should
    // succeed).
    UUID non_existent_id = generate_uuid();
    auto unmount_result3 = service_->UnmountSegment(non_existent_id, client_id);
    EXPECT_TRUE(unmount_result3.has_value());

    // Test remounting after unmount.
    auto mount_result7 = service_->MountSegment(segment, client_id);
    EXPECT_TRUE(mount_result7.has_value());
    auto unmount_result4 = service_->UnmountSegment(segment.id, client_id);
    EXPECT_TRUE(unmount_result4.has_value());
}

TEST_F(MasterServiceTest, StandaloneSoftPinLifecycle) {
    auto config = MasterServiceConfig::builder()
                      .set_max_kv_soft_pin_ttl(60000)
                      .set_default_kv_soft_pin_ttl(1000)
                      .build();
    MasterService service(config);
    [[maybe_unused]] const auto context = PrepareSimpleSegment(service);
    const auto client = generate_uuid();
    ASSERT_TRUE(service.PutStart(client, "pin-key", TenantId::Default(), 1024,
                                 ReplicateConfig{}));
    ASSERT_TRUE(service.PutEnd(client, {"pin-key", std::nullopt},
                               TenantId::Default(), ReplicaType::MEMORY));
    const auto baseline =
        MasterMetricManager::instance().get_soft_pin_key_count();
    auto results = service.BatchUpdateSoftPin({"pin-key", "missing", ""},
                                              TenantId::Default(), 30000);
    ASSERT_EQ(results.size(), 3);
    ASSERT_TRUE(results[0]);
    EXPECT_EQ(results[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(results[2].error(), ErrorCode::INVALID_PARAMS);
    auto first = GetSoftPinDeadline(service, "pin-key");
    ASSERT_TRUE(first);
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline + 1);
    ASSERT_TRUE(
        service.BatchUpdateSoftPin({"pin-key"}, TenantId::Default(), 60000)[0]);
    auto renewed = GetSoftPinDeadline(service, "pin-key");
    ASSERT_GT(*renewed, *first);
    CleanupExpiredSoftPinsAt(service, *first);
    EXPECT_EQ(GetSoftPinDeadline(service, "pin-key"), renewed);
    ASSERT_TRUE(
        service.BatchUpdateSoftPin({"pin-key"}, TenantId::Default(), 10000)[0]);
    auto shortened = GetSoftPinDeadline(service, "pin-key");
    ASSERT_LT(*shortened, *renewed);
    CleanupExpiredSoftPinsAt(service, *shortened);
    EXPECT_FALSE(GetSoftPinDeadline(service, "pin-key"));
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);
    ASSERT_TRUE(
        service.BatchUpdateSoftPin({"pin-key"}, TenantId::Default(), 60000)[0]);
    ASSERT_TRUE(
        service.BatchUpdateSoftPin({"pin-key"}, TenantId::Default(), 0)[0]);
    ASSERT_TRUE(
        service.BatchUpdateSoftPin({"pin-key"}, TenantId::Default(), 0)[0]);
    EXPECT_FALSE(GetSoftPinDeadline(service, "pin-key"));
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);
    EXPECT_TRUE(service.ExistKey("pin-key", TenantId::Default()).value());
}

TEST_F(MasterServiceTest, StandaloneSoftPinRejectsPendingWriteAndInvalidTtl) {
    MasterService service(MasterServiceConfig::builder().build());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(service);
    const auto client = generate_uuid();
    ReplicateConfig config;
    config.soft_pin_action = SoftPinAction::ENABLE;
    config.soft_pin_ttl_ms = 30000;
    ASSERT_TRUE(service.PutStart(client, "pending-pin", TenantId::Default(),
                                 1024, config));
    auto pending =
        service.BatchUpdateSoftPin({"pending-pin"}, TenantId::Default(), 0);
    EXPECT_EQ(pending[0].error(), ErrorCode::REPLICA_IS_NOT_READY);
    ASSERT_TRUE(service.PutEnd(client, {"pending-pin", std::nullopt},
                               TenantId::Default(), ReplicaType::MEMORY));
    auto deadline = GetSoftPinDeadline(service, "pending-pin");
    ASSERT_TRUE(deadline);
    auto invalid =
        service.BatchUpdateSoftPin({"pending-pin"}, TenantId::Default(),
                                   std::numeric_limits<uint64_t>::max());
    EXPECT_EQ(invalid[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(GetSoftPinDeadline(service, "pending-pin"), deadline);
    EXPECT_TRUE(service.BatchUpdateSoftPin({}, TenantId::Default(), 0).empty());
}

TEST_F(MasterServiceTest,
       StandaloneSoftPinIsTenantScopedAndPreservesOtherMetadata) {
    MasterService service(MakeStrictTenantConfig({"pin-a", "pin-b"}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(service);
    const auto client = generate_uuid();
    ReplicateConfig config;
    config.with_hard_pin = true;
    config.session_ids = std::vector<std::string>{"writing-session"};
    for (const auto& tenant : {TenantId("pin-a"), TenantId("pin-b")}) {
        ASSERT_TRUE(
            service.PutStart(client, "shared-key", tenant, 1024, config));
        ASSERT_TRUE(service.PutEnd(client, {"shared-key", std::nullopt}, tenant,
                                   ReplicaType::MEMORY));
    }
    auto read_deadline = [&]() {
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service,
            MasterServiceTestPeer(service).MakeObjectIdentityForRequest(
                "shared-key", TenantId("pin-a")));
        EXPECT_TRUE(accessor.Get().IsHardPinned());
        EXPECT_EQ(accessor.Get().session_id,
                  std::optional<std::string>("writing-session"));
        return accessor.Get().EvictionDeadline();
    };
    const auto lease = read_deadline();
    ASSERT_TRUE(service.BatchUpdateSoftPin({"shared-key"}, TenantId("pin-a"),
                                           30000)[0]);
    EXPECT_FALSE(GetSoftPinDeadline(service, "shared-key", "pin-b"));
    ASSERT_TRUE(service.BatchUpdateSoftPin({"shared-key"}, TenantId("pin-b"),
                                           30000)[0]);
    const auto other_deadline =
        GetSoftPinDeadline(service, "shared-key", "pin-b");
    ASSERT_TRUE(
        service.BatchUpdateSoftPin({"shared-key"}, TenantId("pin-a"), 0)[0]);
    EXPECT_FALSE(GetSoftPinDeadline(service, "shared-key", "pin-a"));
    EXPECT_EQ(GetSoftPinDeadline(service, "shared-key", "pin-b"),
              other_deadline);
    EXPECT_EQ(read_deadline(), lease);
}

TEST_F(MasterServiceTest, SoftPinZeroTtlSkipsSoftPinRegistration) {
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_soft_pin_ttl(50)
                              .set_max_kv_soft_pin_ttl(100)
                              .build();
    std::unique_ptr<MasterService> service(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service);
    const UUID client_id = generate_uuid();

    ReplicateConfig config;
    const int64_t baseline =
        MasterMetricManager::instance().get_soft_pin_key_count();
    config.soft_pin_action = SoftPinAction::ENABLE;
    config.soft_pin_ttl_ms = 0;
    ASSERT_TRUE(
        service
            ->PutStart(client_id, "zero_ttl", TenantId::Default(), 1024, config)
            .has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_id, "zero_ttl", TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    EXPECT_FALSE(GetSoftPinDeadline(*service, "zero_ttl").has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);
}

TEST_F(MasterServiceTest, SoftPinMasterConfigRejectsDefaultAboveMaximum) {
    auto invalid_config = MasterServiceConfig::builder()
                              .set_default_kv_soft_pin_ttl(101)
                              .set_max_kv_soft_pin_ttl(100)
                              .build();
    EXPECT_THROW(MasterService service(invalid_config), std::invalid_argument);
}

TEST_F(MasterServiceTest, RejectsTooManyEvictionWorkerThreads) {
    auto max_config =
        MasterServiceConfig::builder()
            .set_eviction_worker_threads(MAX_EVICTION_WORKER_THREADS)
            .build();
    EXPECT_NO_THROW(MasterService service(max_config));
    auto invalid_config =
        MasterServiceConfig::builder()
            .set_eviction_worker_threads(MAX_EVICTION_WORKER_THREADS + 1)
            .build();
    EXPECT_THROW(MasterService service(invalid_config), std::invalid_argument);
}

TEST_F(MasterServiceTest, SoftPinDeadlineCalculationSaturatesAtMaximum) {
    using Clock = std::chrono::system_clock;

    const auto normal_now = Clock::time_point(std::chrono::seconds(10));
    EXPECT_EQ(ComputeSoftPinDeadlineForTest(normal_now,
                                            std::chrono::milliseconds(25)),
              normal_now + std::chrono::milliseconds(25));
    EXPECT_EQ(ComputeSoftPinDeadlineForTest(normal_now,
                                            std::chrono::milliseconds::max()),
              Clock::time_point::max());

    const auto near_max =
        Clock::time_point::max() - std::chrono::milliseconds(5);
    EXPECT_EQ(
        ComputeSoftPinDeadlineForTest(near_max, std::chrono::milliseconds(10)),
        Clock::time_point::max());

    const auto pre_epoch_now = Clock::time_point(-std::chrono::seconds(2600));
    EXPECT_EQ(
        ComputeSoftPinDeadlineForTest(pre_epoch_now, std::chrono::hours(1)),
        pre_epoch_now + std::chrono::hours(1));
    EXPECT_EQ(ComputeSoftPinDeadlineForTest(Clock::time_point::min(),
                                            std::chrono::milliseconds::max()),
              Clock::time_point::max());
}

#ifdef USE_NOF
TEST_F(MasterServiceTest, PutEndAllCompletesMemoryAndNoFReplicas) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto mem_context = PrepareSimpleSegment(*service_);
    NoFSegment nof_segment = MakeNoFSegment();
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service_->MountNoFSegment(nof_segment, client_id).has_value());

    ReplicateConfig config;
    config.replica_num = 1;
    config.nof_replica_num = 1;
    auto put_start_result = service_->PutStart(
        client_id, "test_key_all", TenantId::Default(), 1024, config);
    ASSERT_TRUE(put_start_result.has_value());

    auto put_end_result = service_->PutEnd(
        client_id, "test_key_all", TenantId::Default(), ReplicaType::ALL);
    ASSERT_TRUE(put_end_result.has_value());

    auto get_replica_result =
        service_->GetReplicaList("test_key_all", TenantId::Default());
    ASSERT_TRUE(get_replica_result.has_value());

    bool has_complete_memory = false;
    bool has_complete_nof = false;
    for (const auto& replica : get_replica_result->replicas) {
        if (replica.is_memory_replica() &&
            replica.status == ReplicaStatus::COMPLETE) {
            has_complete_memory = true;
        }
        if (replica.is_nof_replica() &&
            replica.status == ReplicaStatus::COMPLETE) {
            has_complete_nof = true;
        }
    }
    EXPECT_TRUE(has_complete_memory);
    EXPECT_TRUE(has_complete_nof);
}

TEST_F(MasterServiceTest, PutEndMemoryDoesNotCompleteNoFReplica) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto mem_context = PrepareSimpleSegment(*service_);
    NoFSegment nof_segment =
        MakeNoFSegment("test_nof_segment_2", "test_nof_segment_endpoint_2");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service_->MountNoFSegment(nof_segment, client_id).has_value());

    ReplicateConfig config;
    config.replica_num = 1;
    config.nof_replica_num = 1;
    auto put_start_result = service_->PutStart(
        client_id, "test_key_split", TenantId::Default(), 1024, config);
    ASSERT_TRUE(put_start_result.has_value());

    auto put_end_result = service_->PutEnd(
        client_id, "test_key_split", TenantId::Default(), ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    auto get_replica_result =
        service_->GetReplicaList("test_key_split", TenantId::Default());
    ASSERT_TRUE(get_replica_result.has_value());
    ASSERT_EQ(get_replica_result->replicas.size(), 1u);
    EXPECT_TRUE(get_replica_result->replicas[0].is_memory_replica());
    EXPECT_EQ(get_replica_result->replicas[0].status, ReplicaStatus::COMPLETE);

    auto put_revoke_result = service_->PutRevoke(
        client_id, "test_key_split", TenantId::Default(), ReplicaType::NOF_SSD);
    ASSERT_TRUE(put_revoke_result.has_value());

    auto final_replica_result =
        service_->GetReplicaList("test_key_split", TenantId::Default());
    ASSERT_TRUE(final_replica_result.has_value());
    ASSERT_EQ(final_replica_result->replicas.size(), 1u);
    EXPECT_TRUE(final_replica_result->replicas[0].is_memory_replica());
    EXPECT_EQ(final_replica_result->replicas[0].status,
              ReplicaStatus::COMPLETE);
}

TEST_F(MasterServiceTest, PartialRevokePreservesPendingSoftPin) {
    std::unique_ptr<MasterService> service(new MasterService());
    [[maybe_unused]] const auto mem_context = PrepareSimpleSegment(*service);
    NoFSegment nof_segment =
        MakeNoFSegment("soft_pin_nof", "soft_pin_nof_endpoint");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service->MountNoFSegment(nof_segment, client_id).has_value());

    const int64_t baseline =
        MasterMetricManager::instance().get_soft_pin_key_count();
    ReplicateConfig config;
    config.replica_num = 1;
    config.nof_replica_num = 1;
    config.soft_pin_action = SoftPinAction::ENABLE;
    ASSERT_TRUE(service
                    ->PutStart(client_id, "partial_revoke_soft_pin",
                               TenantId::Default(), 1024, config)
                    .has_value());
    ASSERT_TRUE(service
                    ->PutRevoke(client_id, "partial_revoke_soft_pin",
                                TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);

    ASSERT_TRUE(service
                    ->PutEnd(client_id, "partial_revoke_soft_pin",
                             TenantId::Default(), ReplicaType::NOF_SSD)
                    .has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline + 1);
    EXPECT_TRUE(
        GetSoftPinDeadline(*service, "partial_revoke_soft_pin").has_value());
}

TEST_F(MasterServiceTest, LaterReplicaEndDoesNotRefreshSoftPin) {
    std::unique_ptr<MasterService> service(new MasterService());
    [[maybe_unused]] const auto mem_context = PrepareSimpleSegment(*service);
    NoFSegment nof_segment =
        MakeNoFSegment("soft_pin_later_end", "soft_pin_later_end_endpoint");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service->MountNoFSegment(nof_segment, client_id).has_value());

    ReplicateConfig config;
    config.replica_num = 1;
    config.nof_replica_num = 1;
    config.soft_pin_action = SoftPinAction::ENABLE;
    ASSERT_TRUE(service
                    ->PutStart(client_id, "later_end_soft_pin",
                               TenantId::Default(), 1024, config)
                    .has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_id, "later_end_soft_pin",
                             TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());
    const auto first_deadline =
        GetSoftPinDeadline(*service, "later_end_soft_pin");
    ASSERT_TRUE(first_deadline.has_value());

    ASSERT_TRUE(service
                    ->PutEnd(client_id, "later_end_soft_pin",
                             TenantId::Default(), ReplicaType::NOF_SSD)
                    .has_value());
    EXPECT_EQ(GetSoftPinDeadline(*service, "later_end_soft_pin"),
              first_deadline);
}

TEST_F(MasterServiceTest, PutStartOnePlusOneAllowsSingleAllocatedReplica) {
    std::unique_ptr<MasterService> service_(new MasterService());
    [[maybe_unused]] const auto mem_context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    ReplicateConfig config;
    config.replica_num = 1;
    config.nof_replica_num = 1;
    auto put_start_result = service_->PutStart(
        client_id, "test_key_one_plus_one", TenantId::Default(), 1024, config);
    ASSERT_TRUE(put_start_result.has_value());
    ASSERT_EQ(put_start_result->size(), 1u);
    EXPECT_TRUE(put_start_result->front().is_memory_replica());
}
#endif

TEST_F(MasterServiceTest, DfsPutEndAllAndUpsertTopologyAreAtomic) {
    ScopedTempDir dfs_dir("master_dfs_sync");
    const auto dfs_root = dfs_dir.string();
    ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
    ScopedEnvVar fs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
    ScopedEnvVar root_dir("MOONCAKE_DFS_ROOT_DIR", dfs_root.c_str());
    ScopedEnvVar shard_count("MOONCAKE_DFS_SHARD_COUNT", "1");
    ScopedEnvVar shard_capacity("MOONCAKE_DFS_SHARD_CAPACITY", "1048576");
    ScopedEnvVar alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
    ScopedEnvVar eviction("MOONCAKE_DFS_EVICTION_ENABLED", "0");
    ScopedEnvVar deferred_free("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
    ScopedEnvVar single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");

    {
        MasterService service;
        const auto context = PrepareSimpleSegment(service);
        ReplicateConfig config;
        config.replica_num = 1;
        config.dfs_replica_num = 1;

        auto start = service.PutStart(context.client_id, "dfs_atomic",
                                      TenantId::Default(), 4096, config);
        ASSERT_TRUE(start.has_value());
        ASSERT_EQ(start->size(), 2);
        ASSERT_TRUE(service
                        .PutEnd(context.client_id, "dfs_atomic",
                                TenantId::Default(), ReplicaType::ALL)
                        .has_value());

        auto query = service.GetReplicaList("dfs_atomic", TenantId::Default());
        ASSERT_TRUE(query.has_value());
        ASSERT_EQ(query->replicas.size(), 2);
        for (const auto& replica : query->replicas) {
            EXPECT_EQ(replica.status, ReplicaStatus::COMPLETE);
        }

        ReplicateConfig mismatched_config;
        auto leased_upsert = service.UpsertStart(
            context.client_id, "dfs_atomic", TenantId::Default(), 4096, config);
        ASSERT_FALSE(leased_upsert.has_value());
        EXPECT_EQ(leased_upsert.error(), ErrorCode::OBJECT_HAS_LEASE);

        mismatched_config.replica_num = 1;
        auto upsert =
            service.UpsertStart(context.client_id, "dfs_atomic",
                                TenantId::Default(), 4096, mismatched_config);
        ASSERT_FALSE(upsert.has_value());
        EXPECT_EQ(upsert.error(), ErrorCode::INVALID_PARAMS);

        query = service.GetReplicaList("dfs_atomic", TenantId::Default());
        ASSERT_TRUE(query.has_value());
        ASSERT_EQ(query->replicas.size(), 2);
        for (const auto& replica : query->replicas) {
            EXPECT_EQ(replica.status, ReplicaStatus::COMPLETE);
        }

        auto revoke_start = service.PutStart(context.client_id, "dfs_revoke",
                                             TenantId::Default(), 4096, config);
        ASSERT_TRUE(revoke_start.has_value());
        ASSERT_TRUE(service
                        .PutRevoke(context.client_id, "dfs_revoke",
                                   TenantId::Default(), ReplicaType::ALL)
                        .has_value());
        auto revoked =
            service.GetReplicaList("dfs_revoke", TenantId::Default());
        ASSERT_FALSE(revoked.has_value());
        EXPECT_EQ(revoked.error(), ErrorCode::OBJECT_NOT_FOUND);
    }

    {
        MasterService service(MakeStrictTenantConfig({"default"}));
        const auto context = PrepareSimpleSegment(service);
        ReplicateConfig dfs_config;
        dfs_config.replica_num = 1;
        dfs_config.dfs_replica_num = 1;

        auto failed = service.PutStart(context.client_id, "dfs_quota_failure",
                                       TenantId::Default(),
                                       kStrictTenantQuotaBytes, dfs_config);
        ASSERT_FALSE(failed.has_value());
        EXPECT_EQ(failed.error(), ErrorCode::NO_AVAILABLE_HANDLE);

        ReplicateConfig memory_config;
        memory_config.replica_num = 1;
        auto retry = service.PutStart(
            context.client_id, "quota_after_dfs_failure", TenantId::Default(),
            kStrictTenantQuotaBytes, memory_config);
        ASSERT_TRUE(retry.has_value()) << toString(retry.error());
        ASSERT_TRUE(service
                        .PutRevoke(context.client_id, "quota_after_dfs_failure",
                                   TenantId::Default(), ReplicaType::ALL)
                        .has_value());
    }
}

// A one-object shard allocator: any DFS extent leaked by a lifecycle path makes
// the next DFS-only allocation fail.
class OneSlotDfsShardEnv {
   public:
    explicit OneSlotDfsShardEnv(const std::string& root)
        : enable_dfs_("MOONCAKE_ENABLE_DFS", "1"),
          fs_adapter_("MOONCAKE_DFS_FS_ADAPTER", "posix"),
          root_dir_("MOONCAKE_DFS_ROOT_DIR", root.c_str()),
          shard_count_("MOONCAKE_DFS_SHARD_COUNT", "1"),
          shard_capacity_("MOONCAKE_DFS_SHARD_CAPACITY", "32768"),
          alignment_("MOONCAKE_DFS_ALIGNMENT", "4096"),
          eviction_("MOONCAKE_DFS_EVICTION_ENABLED", "0"),
          deferred_free_("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0"),
          single_tenant_("MOONCAKE_DFS_SINGLE_TENANT", "true") {}

    static constexpr uint64_t kObjectSize = 20480;

   private:
    ScopedEnvVar enable_dfs_, fs_adapter_, root_dir_, shard_count_,
        shard_capacity_, alignment_, eviction_, deferred_free_, single_tenant_;
};

ReplicateConfig DfsOnlyConfig() {
    ReplicateConfig config;
    config.replica_num = 0;
    config.dfs_replica_num = 1;
    return config;
}

TEST_F(MasterServiceTest, DfsOnlyLifecyclePathsReleaseTheExtent) {
    ScopedTempDir dfs_dir("master_dfs_only");
    OneSlotDfsShardEnv env(dfs_dir.string());
    constexpr uint64_t kSize = OneSlotDfsShardEnv::kObjectSize;

    MasterServiceConfig master_config;
    master_config.put_start_discard_timeout_sec = 1;
    master_config.put_start_release_timeout_sec = 2;
    MasterService service(master_config);
    MasterServiceTestPeer::StopEvictionForTesting(service);
    const UUID writer = generate_uuid();
    const UUID other = generate_uuid();

    auto start = service.PutStart(writer, "a", TenantId::Default(), kSize,
                                  DfsOnlyConfig());
    ASSERT_TRUE(start.has_value()) << toString(start.error());
    ASSERT_EQ(start->size(), 1u);
    EXPECT_TRUE(start->front().is_dfs_replica());
    auto not_ready = service.GetReplicaList("a", TenantId::Default());
    ASSERT_FALSE(not_ready.has_value());
    EXPECT_EQ(not_ready.error(), ErrorCode::REPLICA_IS_NOT_READY);
    auto full = service.PutStart(writer, "b", TenantId::Default(), kSize,
                                 DfsOnlyConfig());
    ASSERT_FALSE(full.has_value());
    EXPECT_EQ(full.error(), ErrorCode::NO_AVAILABLE_HANDLE);

    // Revoke releases the extent.
    ASSERT_TRUE(
        service.PutRevoke(writer, "a", TenantId::Default(), ReplicaType::ALL));
    auto revoked = service.GetReplicaList("a", TenantId::Default());
    ASSERT_FALSE(revoked.has_value());
    EXPECT_EQ(revoked.error(), ErrorCode::OBJECT_NOT_FOUND);

    // Upsert preemption releases the in-flight writer's extent.
    ASSERT_TRUE(service.PutStart(writer, "b", TenantId::Default(), kSize,
                                 DfsOnlyConfig()));
    ASSERT_TRUE(service.UpsertStart(other, "b", TenantId::Default(), kSize,
                                    DfsOnlyConfig()));
    auto stale_end =
        service.PutEnd(writer, "b", TenantId::Default(), ReplicaType::ALL);
    ASSERT_FALSE(stale_end.has_value());
    EXPECT_EQ(stale_end.error(), ErrorCode::ILLEGAL_CLIENT);
    ASSERT_TRUE(
        service.UpsertEnd(other, "b", TenantId::Default(), ReplicaType::ALL));
    auto complete = service.GetReplicaList("b", TenantId::Default());
    ASSERT_TRUE(complete.has_value());
    ASSERT_EQ(complete->replicas.size(), 1u);
    EXPECT_EQ(complete->replicas[0].status, ReplicaStatus::COMPLETE);

    // Remove honours the read lease, then releases the extent.
    auto leased = service.Remove("b", TenantId::Default());
    ASSERT_FALSE(leased.has_value());
    EXPECT_EQ(leased.error(), ErrorCode::OBJECT_HAS_LEASE);
    ASSERT_TRUE(service.Remove("b", TenantId::Default(), /*force=*/true));

    // An abandoned write is reaped after the release timeout.
    ASSERT_TRUE(service.PutStart(writer, "c", TenantId::Default(), kSize,
                                 DfsOnlyConfig()));
    MasterServiceTestPeer(service).DiscardExpiredProcessingReplicas(
        TenantId::Default(),
        std::chrono::system_clock::now() +
            std::chrono::seconds(master_config.put_start_release_timeout_sec +
                                 1));
    auto reaped = service.GetReplicaList("c", TenantId::Default());
    ASSERT_FALSE(reaped.has_value());
    EXPECT_EQ(reaped.error(), ErrorCode::OBJECT_NOT_FOUND);
    auto reuse = service.PutStart(other, "d", TenantId::Default(), kSize,
                                  DfsOnlyConfig());
    ASSERT_TRUE(reuse.has_value()) << toString(reuse.error());
}

TEST_F(MasterServiceTest, DfsOnlyObjectsIgnoreMemoryEvictionAndSegmentLoss) {
    ScopedTempDir dfs_dir("master_dfs_only_eviction");
    OneSlotDfsShardEnv env(dfs_dir.string());

    MasterServiceConfig master_config;
    master_config.default_kv_lease_ttl = 0;
    MasterService service(master_config);
    MasterServiceTestPeer::StopEvictionForTesting(service);
    const auto context = PrepareSimpleSegment(service);
    const UUID writer = generate_uuid();

    ASSERT_TRUE(service.PutStart(writer, "dfs_only", TenantId::Default(),
                                 OneSlotDfsShardEnv::kObjectSize,
                                 DfsOnlyConfig()));
    ASSERT_TRUE(service.PutEnd(writer, "dfs_only", TenantId::Default(),
                               ReplicaType::ALL));
    ReplicateConfig memory_config;
    memory_config.replica_num = 1;
    for (int i = 0; i < 8; ++i) {
        const auto key = "memory_" + std::to_string(i);
        ASSERT_TRUE(service.PutStart(writer, key, TenantId::Default(), 1 << 20,
                                     memory_config));
        ASSERT_TRUE(service.PutEnd(writer, key, TenantId::Default(),
                                   ReplicaType::MEMORY));
    }
    MasterServiceTestPeer(service).RunBatchEvictForTesting(1.0, 1.0);

    auto query = service.GetReplicaList("dfs_only", TenantId::Default());
    ASSERT_TRUE(query.has_value()) << toString(query.error());
    ASSERT_EQ(query->replicas.size(), 1u);
    EXPECT_TRUE(query->replicas[0].is_dfs_replica());
    ASSERT_TRUE(service.UnmountSegment(context.segment_id, context.client_id));
    EXPECT_TRUE(
        service.GetReplicaList("dfs_only", TenantId::Default()).has_value());
}

TEST_F(MasterServiceTest, DfsBucketMemoryAllocationFailurePreservesBuckets) {
    ScopedTempDir dfs_dir("master_dfs_bucket_memory_failure");
    const auto dfs_root = dfs_dir.string();
    ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
    ScopedEnvVar fs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
    ScopedEnvVar root_dir("MOONCAKE_DFS_ROOT_DIR", dfs_root.c_str());
    ScopedEnvVar allocator("MOONCAKE_DFS_ALLOCATOR", "bucket");
    ScopedEnvVar bucket_capacity("MOONCAKE_DFS_BUCKET_CAPACITY", "8192");
    ScopedEnvVar max_bucket_count("MOONCAKE_DFS_MAX_BUCKET_COUNT", "4");
    ScopedEnvVar alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
    ScopedEnvVar eviction("MOONCAKE_DFS_EVICTION_ENABLED", "1");
    ScopedEnvVar high_watermark("MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", "1.0");
    ScopedEnvVar low_watermark("MOONCAKE_DFS_EVICTION_LOW_WATERMARK", "0.9");
    ScopedEnvVar deferred_free("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
    ScopedEnvVar single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");

    {
        MasterService service;
        const auto context = PrepareSimpleSegment(service, "small_memory",
                                                  kDefaultSegmentBase, 8192);
        ReplicateConfig config;
        config.replica_num = 1;
        config.dfs_replica_num = 1;

        for (const char* key : {"memory_full_a", "memory_full_b"}) {
            auto start = service.PutStart(context.client_id, key,
                                          TenantId::Default(), 4096, config);
            ASSERT_TRUE(start.has_value()) << key << ": " << start.error();
            ASSERT_TRUE(service
                            .PutEnd(context.client_id, key, TenantId::Default(),
                                    ReplicaType::ALL)
                            .has_value());
        }

        ASSERT_TRUE(
            service.UnmountSegment(context.segment_id, context.client_id)
                .has_value());

        auto failed = service.PutStart(context.client_id, "memory_full_c",
                                       TenantId::Default(), 4096, config);
        ASSERT_FALSE(failed.has_value());
        EXPECT_EQ(failed.error(), ErrorCode::NO_AVAILABLE_HANDLE);

        for (const char* key : {"memory_full_a", "memory_full_b"}) {
            auto query = service.GetReplicaList(key, TenantId::Default());
            ASSERT_TRUE(query.has_value()) << key;
            ASSERT_EQ(query->replicas.size(), 1u);
            EXPECT_TRUE(query->replicas.front().is_dfs_replica());
        }
    }
}

TEST_F(MasterServiceTest, DfsBucketUpsertRestoresEvictedReplica) {
    ScopedTempDir dfs_dir("master_dfs_bucket_upsert_restore");
    const auto dfs_root = dfs_dir.string();
    ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
    ScopedEnvVar fs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
    ScopedEnvVar root_dir("MOONCAKE_DFS_ROOT_DIR", dfs_root.c_str());
    ScopedEnvVar allocator("MOONCAKE_DFS_ALLOCATOR", "bucket");
    ScopedEnvVar bucket_capacity("MOONCAKE_DFS_BUCKET_CAPACITY", "8192");
    ScopedEnvVar max_bucket_count("MOONCAKE_DFS_MAX_BUCKET_COUNT", "2");
    ScopedEnvVar alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
    ScopedEnvVar eviction("MOONCAKE_DFS_EVICTION_ENABLED", "1");
    ScopedEnvVar high_watermark("MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", "0.7");
    ScopedEnvVar low_watermark("MOONCAKE_DFS_EVICTION_LOW_WATERMARK", "0.5");
    ScopedEnvVar eviction_interval("MOONCAKE_DFS_EVICTION_CHECK_INTERVAL",
                                   "60");
    ScopedEnvVar deferred_free("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
    ScopedEnvVar single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");

    {
        MasterService service;
        MasterServiceTestPeer::StopEvictionForTesting(service);
        const auto context = PrepareSimpleSegment(service);
        ReplicateConfig config;
        config.replica_num = 1;
        config.dfs_replica_num = 1;

        std::optional<uint64_t> old_memory_address;
        std::optional<int> old_bucket_id;
        for (const std::string key :
             {"upsert_restore", "bucket_0_peer", "bucket_1_peer"}) {
            auto start = service.PutStart(context.client_id, key,
                                          TenantId::Default(), 4096, config);
            ASSERT_TRUE(start.has_value()) << key << ": " << start.error();
            if (key == "upsert_restore") {
                for (const auto& descriptor : *start) {
                    if (descriptor.is_memory_replica()) {
                        old_memory_address =
                            descriptor.get_memory_descriptor()
                                .buffer_descriptor.buffer_address_;
                    } else if (descriptor.is_dfs_replica()) {
                        old_bucket_id =
                            descriptor.get_dfs_descriptor().shard_idx;
                    }
                }
            }
            ASSERT_TRUE(service
                            .PutEnd(context.client_id, key, TenantId::Default(),
                                    ReplicaType::ALL)
                            .has_value());
        }
        ASSERT_TRUE(old_memory_address.has_value());
        ASSERT_TRUE(old_bucket_id.has_value());

        MasterServiceTestPeer(service).RunDfsEvictionForTesting();
        auto after_eviction =
            service.GetReplicaList("upsert_restore", TenantId::Default());
        ASSERT_TRUE(after_eviction.has_value());
        ASSERT_EQ(after_eviction->replicas.size(), 1u);
        EXPECT_TRUE(after_eviction->replicas.front().is_memory_replica());

        auto mismatched_config = config;
        mismatched_config.replica_num = 2;
        auto mismatched =
            service.UpsertStart(context.client_id, "upsert_restore",
                                TenantId::Default(), 4096, mismatched_config);
        ASSERT_FALSE(mismatched.has_value());
        EXPECT_EQ(mismatched.error(), ErrorCode::INVALID_PARAMS);

        auto restored = service.UpsertStart(context.client_id, "upsert_restore",
                                            TenantId::Default(), 4096, config);
        ASSERT_TRUE(restored.has_value()) << restored.error();
        ASSERT_EQ(restored->size(), 2u);
        bool restored_memory = false;
        bool restored_dfs = false;
        for (const auto& descriptor : *restored) {
            if (descriptor.is_memory_replica()) {
                restored_memory = true;
                EXPECT_NE(descriptor.get_memory_descriptor()
                              .buffer_descriptor.buffer_address_,
                          *old_memory_address);
            } else if (descriptor.is_dfs_replica()) {
                restored_dfs = true;
                EXPECT_NE(descriptor.get_dfs_descriptor().shard_idx,
                          *old_bucket_id);
            }
        }
        EXPECT_TRUE(restored_memory);
        EXPECT_TRUE(restored_dfs);
        ASSERT_TRUE(service
                        .UpsertEnd(context.client_id, "upsert_restore",
                                   TenantId::Default(), ReplicaType::ALL)
                        .has_value());

        auto complete =
            service.GetReplicaList("upsert_restore", TenantId::Default());
        ASSERT_TRUE(complete.has_value());
        EXPECT_EQ(complete->replicas.size(), 2u);
        EXPECT_EQ(
            std::count_if(complete->replicas.begin(), complete->replicas.end(),
                          [](const Replica::Descriptor& descriptor) {
                              return descriptor.is_dfs_replica();
                          }),
            1);
    }
}

// A bucket goes as a whole: one member under a live lease keeps every
// member's replica in it.
TEST_F(MasterServiceTest, DfsBucketEvictionKeepsBucketWithLeasedMember) {
    ScopedTempDir dfs_dir("master_dfs_bucket_leased_member");
    const auto dfs_root = dfs_dir.string();
    ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
    ScopedEnvVar fs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
    ScopedEnvVar root_dir("MOONCAKE_DFS_ROOT_DIR", dfs_root.c_str());
    ScopedEnvVar allocator("MOONCAKE_DFS_ALLOCATOR", "bucket");
    ScopedEnvVar bucket_capacity("MOONCAKE_DFS_BUCKET_CAPACITY", "8192");
    ScopedEnvVar max_bucket_count("MOONCAKE_DFS_MAX_BUCKET_COUNT", "2");
    ScopedEnvVar alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
    ScopedEnvVar eviction("MOONCAKE_DFS_EVICTION_ENABLED", "1");
    ScopedEnvVar high_watermark("MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", "0.7");
    ScopedEnvVar low_watermark("MOONCAKE_DFS_EVICTION_LOW_WATERMARK", "0.5");
    ScopedEnvVar eviction_interval("MOONCAKE_DFS_EVICTION_CHECK_INTERVAL",
                                   "60");
    ScopedEnvVar deferred_free("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
    ScopedEnvVar single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");

    {
        MasterService service;
        MasterServiceTestPeer::StopEvictionForTesting(service);
        const auto context = PrepareSimpleSegment(service);
        ReplicateConfig config;
        config.replica_num = 1;
        config.dfs_replica_num = 1;

        // The first two keys fill the first bucket, the third starts another.
        for (const std::string key :
             {"leased_member", "bucket_0_peer", "bucket_1_peer"}) {
            auto start = service.PutStart(context.client_id, key,
                                          TenantId::Default(), 4096, config);
            ASSERT_TRUE(start.has_value()) << key << ": " << start.error();
            ASSERT_TRUE(service
                            .PutEnd(context.client_id, key, TenantId::Default(),
                                    ReplicaType::ALL)
                            .has_value());
        }
        // A read leases the member.
        ASSERT_TRUE(service.GetReplicaList("leased_member", TenantId::Default())
                        .has_value());

        MasterServiceTestPeer(service).RunDfsEvictionForTesting();

        for (const std::string key : {"leased_member", "bucket_0_peer"}) {
            auto replicas = service.GetReplicaList(key, TenantId::Default());
            ASSERT_TRUE(replicas.has_value()) << key;
            EXPECT_EQ(std::count_if(replicas->replicas.begin(),
                                    replicas->replicas.end(),
                                    [](const Replica::Descriptor& descriptor) {
                                        return descriptor.is_dfs_replica();
                                    }),
                      1)
                << key;
        }
    }
}

TEST_F(MasterServiceTest,
       DfsBucketConcurrentPutAndUpsertShareSingleRecoveryBucket) {
    ScopedTempDir dfs_dir("master_dfs_bucket_single_flight");
    const auto dfs_root = dfs_dir.string();
    ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
    ScopedEnvVar fs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
    ScopedEnvVar root_dir("MOONCAKE_DFS_ROOT_DIR", dfs_root.c_str());
    ScopedEnvVar allocator("MOONCAKE_DFS_ALLOCATOR", "bucket");
    ScopedEnvVar bucket_capacity("MOONCAKE_DFS_BUCKET_CAPACITY", "32768");
    ScopedEnvVar max_bucket_count("MOONCAKE_DFS_MAX_BUCKET_COUNT", "4");
    ScopedEnvVar alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
    ScopedEnvVar eviction("MOONCAKE_DFS_EVICTION_ENABLED", "1");
    ScopedEnvVar high_watermark("MOONCAKE_DFS_EVICTION_HIGH_WATERMARK", "1.0");
    ScopedEnvVar low_watermark("MOONCAKE_DFS_EVICTION_LOW_WATERMARK", "0.9");
    ScopedEnvVar eviction_interval("MOONCAKE_DFS_EVICTION_CHECK_INTERVAL",
                                   "60");
    ScopedEnvVar deferred_free("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
    ScopedEnvVar single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");

    {
        MasterService service;
        MasterServiceTestPeer::StopEvictionForTesting(service);
        const auto context = PrepareSimpleSegment(service);
        ReplicateConfig config;
        config.replica_num = 1;
        config.dfs_replica_num = 1;

        constexpr size_t kObjectSize = 4096;
        constexpr size_t kConcurrentWrites = 8;
        constexpr size_t kOldKeyCount = 32;
        std::vector<std::string> old_keys;
        std::vector<std::string> new_keys;
        for (size_t i = 0; i < kOldKeyCount; ++i) {
            old_keys.push_back("single_flight_old_" + std::to_string(i));
        }
        for (size_t i = 0; i < kConcurrentWrites; ++i) {
            new_keys.push_back("single_flight_new_" + std::to_string(i));
        }

        for (const auto& key : old_keys) {
            auto start =
                service.PutStart(context.client_id, key, TenantId::Default(),
                                 kObjectSize, config);
            ASSERT_TRUE(start.has_value()) << key << ": " << start.error();
            ASSERT_TRUE(service
                            .PutEnd(context.client_id, key, TenantId::Default(),
                                    ReplicaType::ALL)
                            .has_value());
        }

        // Holding every old key blocks the eviction's validation of the
        // bucket they share.
        std::vector<route::WriteGuard> old_key_holds;
        for (const auto& key : old_keys) {
            auto hold = MasterServiceTestPeer::WriteObject(
                service, MasterServiceTestPeer::ObjectIdentity{
                             TenantId::Default(), key});
            ASSERT_TRUE(hold.has_value()) << key;
            old_key_holds.push_back(std::move(*hold));
        }
        std::barrier start_barrier(kConcurrentWrites + 1);
        std::vector<int> errors(kConcurrentWrites,
                                static_cast<int>(ErrorCode::INTERNAL_ERROR));
        std::vector<int> bucket_ids(kConcurrentWrites, -1);
        std::vector<std::thread> writers;
        writers.reserve(kConcurrentWrites);
        for (size_t i = 0; i < kConcurrentWrites; ++i) {
            writers.emplace_back([&, i] {
                start_barrier.arrive_and_wait();
                auto result =
                    i % 2 == 0
                        ? service.PutStart(context.client_id, new_keys[i],
                                           TenantId::Default(), kObjectSize,
                                           config)
                        : service.UpsertStart(context.client_id, new_keys[i],
                                              TenantId::Default(), kObjectSize,
                                              config);
                if (!result) {
                    errors[i] = static_cast<int>(result.error());
                    return;
                }
                errors[i] = static_cast<int>(ErrorCode::OK);
                for (const auto& descriptor : *result) {
                    if (descriptor.is_dfs_replica()) {
                        bucket_ids[i] =
                            descriptor.get_dfs_descriptor().shard_idx;
                    }
                }
            });
        }

        start_barrier.arrive_and_wait();
        // Keep eviction validation blocked until every writer has hit the full
        // allocator and entered recovery serialization. Without single-flight
        // recovery they freeze different LRU buckets while waiting on these
        // keys.
        WaitUntil([&] {
            return MasterServiceTestPeer::DfsBucketRecoveryWaiters(service) ==
                   kConcurrentWrites;
        });
        old_key_holds.clear();
        for (auto& writer : writers) writer.join();

        for (size_t i = 0; i < kConcurrentWrites; ++i) {
            EXPECT_EQ(errors[i], static_cast<int>(ErrorCode::OK))
                << new_keys[i];
            EXPECT_GE(bucket_ids[i], 0) << new_keys[i];
            EXPECT_EQ(bucket_ids[i], bucket_ids.front()) << new_keys[i];
        }

        size_t old_dfs_replicas = 0;
        for (const auto& key : old_keys) {
            auto query = service.GetReplicaList(key, TenantId::Default());
            ASSERT_TRUE(query.has_value()) << key;
            old_dfs_replicas +=
                std::count_if(query->replicas.begin(), query->replicas.end(),
                              [](const Replica::Descriptor& descriptor) {
                                  return descriptor.is_dfs_replica();
                              });
        }
        EXPECT_EQ(old_dfs_replicas, kOldKeyCount - kConcurrentWrites);
    }
}

TEST_F(MasterServiceTest, LeasedUpsertAllocationFailurePreservesObject) {
    MasterServiceConfig service_config;
    service_config.memory_allocator = BufferAllocatorType::OFFSET;
    service_config.default_kv_lease_ttl = 10 * 1000;
    MasterService service(service_config);

    constexpr size_t kSegmentSize = 1024 * 1024;
    const auto context = PrepareSimpleSegment(
        service, "leased_upsert_segment", kDefaultSegmentBase, kSegmentSize);
    ReplicateConfig config;
    config.replica_num = 1;

    const std::string key = "leased_upsert_allocation_failure";
    auto initial = service.PutStart(context.client_id, key, TenantId::Default(),
                                    kSegmentSize, config);
    ASSERT_TRUE(initial.has_value()) << toString(initial.error());
    ASSERT_TRUE(service
                    .PutEnd(context.client_id, key, TenantId::Default(),
                            ReplicaType::MEMORY)
                    .has_value());

    // Retain a read lease so UpsertStart must allocate a replacement instead
    // of reusing the old buffer.
    auto snapshot = service.GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(snapshot.has_value());

    auto failed = service.UpsertStart(
        context.client_id, key, TenantId::Default(), kSegmentSize, config);
    ASSERT_FALSE(failed.has_value());
    EXPECT_EQ(failed.error(), ErrorCode::NO_AVAILABLE_HANDLE);

    auto still_readable = service.GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(still_readable.has_value());
    ASSERT_EQ(still_readable->replicas.size(), snapshot->replicas.size());
    EXPECT_EQ(still_readable->replicas[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_,
              snapshot->replicas[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_);
}

// DFS replicas live in their own variant branch, so is_disk_replica() does not
// match them. KV subscribers still expect one logical tier per storage class,
// which is what these assertions pin down.
TEST_F(MasterServiceTest, DfsReplicaNormalizesToDiskMediumForKvEvents) {
    ScopedTempDir dfs_dir("master_dfs_kv_media");
    const auto dfs_root = dfs_dir.string();
    ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
    ScopedEnvVar fs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
    ScopedEnvVar root_dir("MOONCAKE_DFS_ROOT_DIR", dfs_root.c_str());
    ScopedEnvVar shard_count("MOONCAKE_DFS_SHARD_COUNT", "1");
    ScopedEnvVar shard_capacity("MOONCAKE_DFS_SHARD_CAPACITY", "1048576");
    ScopedEnvVar alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
    ScopedEnvVar eviction("MOONCAKE_DFS_EVICTION_ENABLED", "0");
    ScopedEnvVar deferred_free("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
    ScopedEnvVar single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");

    {
        MasterService service;
        MasterServiceTestPeer(service).SetKvTenantEpochTrackingForTesting(true);
        const auto context = PrepareSimpleSegment(service);
        ReplicateConfig config;
        config.replica_num = 1;
        config.dfs_replica_num = 1;

        auto start = service.PutStart(context.client_id, "dfs_kv_media",
                                      TenantId::Default(), 4096, config);
        ASSERT_TRUE(start.has_value());
        ASSERT_EQ(start->size(), 2);
        ASSERT_TRUE(service
                        .PutEnd(context.client_id, "dfs_kv_media",
                                TenantId::Default(), ReplicaType::ALL)
                        .has_value());

        // Memory + DFS collapse to the two logical KV media bits on the route.
        auto media = AnnouncedKvMediaForKey(service, "dfs_kv_media");
        ASSERT_TRUE(media.has_value());
        EXPECT_EQ(KvEventPublisher::kMediumCpu | KvEventPublisher::kMediumDisk,
                  *media);
    }
}

// PutStart without PutEnd leaves the replica PROCESSING; the route observer
// keeps announced_kv_media at 0, so revoking the uncommitted write tears down
// the slot without bumping the tenant epoch or retracting an unannounced tier.
TEST_F(MasterServiceTest, ProcessingReplicaRemainsUnannouncedOnRoute) {
    MasterService service;
    MasterServiceTestPeer(service).SetKvTenantEpochTrackingForTesting(true);
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.replica_num = 1;

    auto start = service.PutStart(context.client_id, "processing_kv_media",
                                  TenantId::Default(), 4096, config);
    ASSERT_TRUE(start.has_value());

    auto media = AnnouncedKvMediaForKey(service, "processing_kv_media");
    ASSERT_TRUE(media.has_value());
    EXPECT_EQ(0u, *media) << "a PROCESSING replica is not yet available and "
                             "must not be marked announced";

    ASSERT_TRUE(service
                    .PutRevoke(context.client_id, "processing_kv_media",
                               TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());
    EXPECT_FALSE(
        AnnouncedKvMediaForKey(service, "processing_kv_media").has_value());
}

// A RemoveAll whose oplog slot reservation fails must leave the object in
// place. That is the state in which announcing `cleared` would be a lie, so the
// skip has to be recorded rather than treated as a successful wipe.
TEST_F(MasterServiceTest, RemoveAllKeepsObjectWhenOpLogReservationFails) {
    // enable_oplog_ needs HA + oplog + the etcd backend, but the ordered oplog
    // writer is only installed by a separate init that needs a live etcd. So
    // this config reaches ReserveBatchOpLogSlot with a null writer, which is
    // exactly the reservation-failure branch.
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_ha_backend_type("etcd")
                      .build();
    auto service = std::make_unique<MasterService>(config);
    const auto context = PrepareSimpleSegment(*service);

    ReplicateConfig replicate_config;
    replicate_config.replica_num = 1;
    ASSERT_TRUE(service
                    ->PutStart(context.client_id, "reservation_fail_key",
                               TenantId::Default(), 4096, replicate_config)
                    .has_value());
    ASSERT_TRUE(service
                    ->PutEnd(context.client_id, "reservation_fail_key",
                             TenantId::Default(), ReplicaType::ALL)
                    .has_value());

    // force=true clears the lease gate, so the reservation is the only thing
    // left that can stop the removal.
    EXPECT_EQ(0, service->RemoveAll(TenantId::Default(), true));

    auto exists =
        service->ExistKey("reservation_fail_key", TenantId::Default());
    ASSERT_TRUE(exists.has_value());
    EXPECT_TRUE(exists.value())
        << "the object survived, so the tenant was never emptied";
}

// RemoveAll holds no lock across its walk, so a commit can land in a tenant the
// walk already passed. The walk's own bookkeeping cannot see it, and publishing
// `cleared` would order it after that commit's `stored` — telling subscribers
// to drop an object that is live. Pause the walk right after the tenant the new
// key belongs to, commit there, and the clear must be withheld.
TEST_F(MasterServiceTest, ConcurrentCommitDuringScanSuppressesClear) {
    MasterService service;
    MasterServiceTestPeer(service).SetKvTenantEpochTrackingForTesting(true);
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.replica_num = 1;

    ASSERT_TRUE(service
                    .PutStart(context.client_id, "victim_key",
                              TenantId::Default(), 1024, config)
                    .has_value());
    ASSERT_TRUE(service
                    .PutEnd(context.client_id, "victim_key",
                            TenantId::Default(), ReplicaType::ALL)
                    .has_value());

    bool committed = false;
    MasterServiceTestPeer(service).SetRemoveAllTenantHookForTesting(
        [&](const TenantId& tenant_id) {
            // Commit exactly once, immediately after the walk finishes the
            // tenant the new key belongs to, so the walk can never observe it.
            if (!tenant_id.IsDefault() || committed) {
                return;
            }
            committed = true;
            ASSERT_TRUE(service
                            .PutStart(context.client_id, "racer_key",
                                      TenantId::Default(), 1024, config)
                            .has_value());
            ASSERT_TRUE(service
                            .PutEnd(context.client_id, "racer_key",
                                    TenantId::Default(), ReplicaType::ALL)
                            .has_value());
        });

    service.RemoveAll(true);
    MasterServiceTestPeer(service).SetRemoveAllTenantHookForTesting(nullptr);

    ASSERT_TRUE(committed) << "the hook never fired, so nothing was raced";
    auto exists = service.ExistKey("racer_key", TenantId::Default());
    ASSERT_TRUE(exists.has_value());
    EXPECT_TRUE(exists.value()) << "the raced commit must still be live";

    EXPECT_EQ(0u,
              MasterServiceTestPeer(service).GetKvClearedPublishedForTesting())
        << "a clear here would retract racer_key, which was just announced";
    EXPECT_EQ(
        1u, MasterServiceTestPeer(service).GetKvClearedSuppressedForTesting());
}

// The mirror image: with no concurrent commit the epoch is unchanged, so the
// clear must still go out. Without this the fix could pass by never publishing.
TEST_F(MasterServiceTest, UncontendedScanStillPublishesClear) {
    MasterService service;
    MasterServiceTestPeer(service).SetKvTenantEpochTrackingForTesting(true);
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.replica_num = 1;

    ASSERT_TRUE(service
                    .PutStart(context.client_id, "lonely_key",
                              TenantId::Default(), 1024, config)
                    .has_value());
    ASSERT_TRUE(service
                    .PutEnd(context.client_id, "lonely_key",
                            TenantId::Default(), ReplicaType::ALL)
                    .has_value());

    service.RemoveAll(true);

    EXPECT_EQ(1u,
              MasterServiceTestPeer(service).GetKvClearedPublishedForTesting());
    EXPECT_EQ(
        0u, MasterServiceTestPeer(service).GetKvClearedSuppressedForTesting());
}

// The tenant-scoped overload reads the epoch before its scan instead of at
// first sight of an object, so it needs its own coverage of the same ordering
// rule.
TEST_F(MasterServiceTest, TenantScopedRemoveAllSuppressesClearOnRace) {
    MasterService service;
    MasterServiceTestPeer(service).SetKvTenantEpochTrackingForTesting(true);
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.replica_num = 1;

    ASSERT_TRUE(service
                    .PutStart(context.client_id, "scoped_victim",
                              TenantId::Default(), 1024, config)
                    .has_value());
    ASSERT_TRUE(service
                    .PutEnd(context.client_id, "scoped_victim",
                            TenantId::Default(), ReplicaType::ALL)
                    .has_value());

    bool committed = false;
    MasterServiceTestPeer(service).SetRemoveAllTenantHookForTesting(
        [&](const TenantId& tenant_id) {
            if (!tenant_id.IsDefault() || committed) {
                return;
            }
            committed = true;
            ASSERT_TRUE(service
                            .PutStart(context.client_id, "scoped_racer",
                                      TenantId::Default(), 1024, config)
                            .has_value());
            ASSERT_TRUE(service
                            .PutEnd(context.client_id, "scoped_racer",
                                    TenantId::Default(), ReplicaType::ALL)
                            .has_value());
        });

    service.RemoveAll(TenantId::Default(), true);
    MasterServiceTestPeer(service).SetRemoveAllTenantHookForTesting(nullptr);

    ASSERT_TRUE(committed) << "the hook never fired, so nothing was raced";
    EXPECT_EQ(0u,
              MasterServiceTestPeer(service).GetKvClearedPublishedForTesting());
    EXPECT_EQ(
        1u, MasterServiceTestPeer(service).GetKvClearedSuppressedForTesting());
}

namespace {

StandbyObjectEntry MakeStandbyEntry(const std::string& key, uint64_t obj_size,
                                    uintptr_t addr,
                                    const std::string& endpoint) {
    StandbyObjectEntry entry;
    entry.tenant_id = TenantId::Default().value();
    entry.key = key;
    entry.metadata.client_id = generate_uuid();
    entry.metadata.size = obj_size;
    AllocatedBuffer::Descriptor buf;
    buf.size_ = obj_size;
    buf.buffer_address_ = addr;
    buf.transport_endpoint_ = endpoint;
    Replica::Descriptor desc;
    desc.id = addr;
    desc.descriptor_variant = MemoryDescriptor{buf};
    desc.status = ReplicaStatus::COMPLETE;
    entry.metadata.replicas.push_back(desc);
    return entry;
}

StandbySegmentInfo MakeStandbySegment(const std::string& name,
                                      const std::string& endpoint,
                                      uint64_t capacity) {
    StandbySegmentInfo seg;
    seg.segment_name = name;
    seg.transport_endpoint = endpoint;
    seg.capacity = capacity;
    seg.is_memory_segment = true;
    return seg;
}

}  // namespace

TEST_F(MasterServiceTest, StandbyRemountFindsSameEndpointRangeByAddress) {
    MasterService service(MasterServiceConfig::builder()
                              .set_memory_allocator(BufferAllocatorType::OFFSET)
                              .build());
    auto first = MakeSegment("shared-range");
    auto second = first;
    second.id = generate_uuid();
    second.base += first.size;
    first.locality = SegmentLocality{0, {"mlx5_0"}};
    second.locality = SegmentLocality{1, {"mlx5_1"}};
    auto a = MakeStandbyEntry("range-a", 1024, first.base, first.te_endpoint);
    auto b = MakeStandbyEntry("range-b", 1024, second.base, second.te_endpoint);
    ASSERT_TRUE(service.RestoreFromStandbySnapshot(
        {a, b}, 1,
        {MakeStandbySegment(first.name, first.te_endpoint, first.size)}));
    ASSERT_TRUE(service.ReMountSegment({first, second}, generate_uuid()));
    for (const auto& [key, address] :
         {std::pair{"range-a", first.base}, {"range-b", second.base}}) {
        auto result = service.GetReplicaList(key, TenantId::Default());
        ASSERT_TRUE(result);
        EXPECT_EQ(result->replicas.front()
                      .get_memory_descriptor()
                      .buffer_descriptor.buffer_address_,
                  address);
    }
}

TEST_F(MasterServiceTest,
       RemountedReplicaAdvertisesTheSegmentsCurrentProtocol) {
    // A snapshot taken before the segment changed protocol, or by a master
    // that stamped every replica "tcp", must not outlive the remount.
    MasterService service(MasterServiceConfig::builder()
                              .set_memory_allocator(BufferAllocatorType::OFFSET)
                              .build());
    auto segment = MakeSegment("egm-provider");
    segment.protocol = "nvlink";
    auto entry =
        MakeStandbyEntry("egm-object", 1024, segment.base, segment.te_endpoint);
    std::get<MemoryDescriptor>(entry.metadata.replicas[0].descriptor_variant)
        .buffer_descriptor.protocol_ = "tcp";
    ASSERT_TRUE(service.RestoreFromStandbySnapshot(
        {entry}, 1,
        {MakeStandbySegment(segment.name, segment.te_endpoint, segment.size)}));
    ASSERT_TRUE(service.ReMountSegment({segment}, generate_uuid()));

    auto result = service.GetReplicaList("egm-object", TenantId::Default());
    ASSERT_TRUE(result);
    EXPECT_EQ(result->replicas.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.protocol_,
              "nvlink");
}

TEST_F(MasterServiceTest, StandbyRestoreSkipsInvalidObjectAndRestoresTheRest) {
    // #3760: one bad descriptor must not cost the whole index.
    MasterService service(MakeStrictTenantConfig({"default"}));
    // Mount the endpoint live: replicas restored onto an unmounted endpoint
    // stay unreadable until the segment comes back, which is not what this
    // test checks.
    [[maybe_unused]] const auto context = PrepareSimpleSegment(service, "ep1");
    const auto seg = MakeStandbySegment("seg", "ep1", 4096);
    auto good = MakeStandbyEntry("good_key", 128, 0x1000, "ep1");
    auto bad = MakeStandbyEntry("bad_key", 128, 0x2000, "ep1");
    bad.metadata.size = 256;  // descriptor size no longer matches metadata

    auto result = service.RestoreFromStandbySnapshot(
        {good, bad},
        /*initial_oplog_sequence_id=*/0, {seg});
    ASSERT_TRUE(result.has_value());
    EXPECT_TRUE(
        service.ExistKey("good_key", TenantId::Default()).value_or(false));
    EXPECT_FALSE(
        service.ExistKey("bad_key", TenantId::Default()).value_or(true));
}

TEST_F(MasterServiceTest, StandbyRestoreDiscardsAmbiguousOverlap) {
    // #3760: eviction frees and reallocates a buffer; a standby that missed
    // the removal replays both replicas at the same address. No replay order
    // reaches the promotion context, so neither side can prove it is newer:
    // both are discarded, and with nothing restored the restore fails closed.
    MasterService service(MakeStrictTenantConfig({"default"}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(service, "ep1");
    const auto seg = MakeStandbySegment("seg", "ep1", 4096);
    auto stale = MakeStandbyEntry("stale_key", 128, 0x1000, "ep1");
    auto fresh = MakeStandbyEntry("fresh_key", 128, 0x1040, "ep1");

    auto result = service.RestoreFromStandbySnapshot(
        {stale, fresh},
        /*initial_oplog_sequence_id=*/0, {seg});
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(
        service.ExistKey("stale_key", TenantId::Default()).value_or(true));
    EXPECT_FALSE(
        service.ExistKey("fresh_key", TenantId::Default()).value_or(false));
}

TEST_F(MasterServiceTest, StandbySnapshotRestorePreservesTenantScopedKeys) {
    const TenantId tenant_a("tenant_restore_a");
    const TenantId tenant_b("tenant_restore_b");
    MasterService service(
        MakeStrictTenantConfig({tenant_a.value(), tenant_b.value()}));
    const std::string key = "shared_restore_key";

    Replica replica(generate_uuid(), 128, "local://standby",
                    ReplicaStatus::COMPLETE);
    StandbyObjectMetadata metadata;
    metadata.client_id = generate_uuid();
    metadata.size = 128;
    metadata.replicas.push_back(replica.get_descriptor());

    ASSERT_TRUE(
        service
            .RestoreFromStandbySnapshot({{tenant_a.value(), key, metadata}},
                                        /*initial_oplog_sequence_id=*/0, {})
            .has_value());

    EXPECT_TRUE(service.ExistKey(key, tenant_a).value_or(false));
    EXPECT_FALSE(service.ExistKey(key, tenant_b).value_or(true));
    EXPECT_FALSE(service.ExistKey(key, TenantId::Default()).value_or(true));
}

TEST_F(MasterServiceTest, GetAllKeysListsOnlyRequestedTenant) {
    const TenantId tenant_a("tenant_get_all_keys_a");
    auto service_ = std::make_unique<MasterService>(MakeStrictTenantConfig(
        {std::string(TenantId::kDefaultValue), tenant_a.value()}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    const std::string shared_key = "shared_listing_key";
    const std::string default_only_key = "default_listing_key";
    const std::string tenant_only_key = "tenant_listing_key";

    ReplicateConfig config;
    config.replica_num = 1;
    ASSERT_TRUE(
        service_
            ->PutStart(client_id, shared_key, TenantId::Default(), 1024, config)
            .has_value());
    ASSERT_TRUE(service_
                    ->PutEnd(client_id, shared_key, TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    ASSERT_TRUE(service_
                    ->PutStart(client_id, default_only_key, TenantId::Default(),
                               1024, config)
                    .has_value());
    ASSERT_TRUE(service_
                    ->PutEnd(client_id, default_only_key, TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    ASSERT_TRUE(
        service_->PutStart(client_id, shared_key, tenant_a, 1024, config)
            .has_value());
    ASSERT_TRUE(
        service_->PutEnd(client_id, shared_key, tenant_a, ReplicaType::MEMORY)
            .has_value());
    ASSERT_TRUE(
        service_->PutStart(client_id, tenant_only_key, tenant_a, 1024, config)
            .has_value());
    ASSERT_TRUE(
        service_
            ->PutEnd(client_id, tenant_only_key, tenant_a, ReplicaType::MEMORY)
            .has_value());

    auto default_keys = service_->GetAllKeys(TenantId::Default());
    ASSERT_TRUE(default_keys.has_value());
    EXPECT_NE(std::find(default_keys->begin(), default_keys->end(), shared_key),
              default_keys->end());
    EXPECT_NE(
        std::find(default_keys->begin(), default_keys->end(), default_only_key),
        default_keys->end());
    EXPECT_EQ(
        std::find(default_keys->begin(), default_keys->end(), tenant_only_key),
        default_keys->end());

    auto tenant_keys = service_->GetAllKeys(tenant_a);
    ASSERT_TRUE(tenant_keys.has_value());
    EXPECT_NE(std::find(tenant_keys->begin(), tenant_keys->end(), shared_key),
              tenant_keys->end());
    EXPECT_NE(
        std::find(tenant_keys->begin(), tenant_keys->end(), tenant_only_key),
        tenant_keys->end());
    EXPECT_EQ(
        std::find(tenant_keys->begin(), tenant_keys->end(), default_only_key),
        tenant_keys->end());
}

TEST_F(MasterServiceTest, TenantScopedPutsAndRemovesUpdateGlobalKeyCount) {
    const std::string key = "shared_user_key";
    const TenantId tenant_a("tenant_key_count_a");
    const TenantId tenant_b("tenant_key_count_b");
    auto service_ = std::make_unique<MasterService>(
        MakeStrictTenantConfig({tenant_a.value(), tenant_b.value()}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service_);
    const UUID client_id = generate_uuid();

    ReplicateConfig config;
    config.replica_num = 1;

    EXPECT_EQ(service_->GetKeyCount(), 0u);
    ASSERT_TRUE(
        service_->PutStart(client_id, key, tenant_a, 1024, config).has_value());
    ASSERT_TRUE(service_->PutEnd(client_id, key, tenant_a, ReplicaType::MEMORY)
                    .has_value());
    ASSERT_TRUE(
        service_->PutStart(client_id, key, tenant_b, 2048, config).has_value());
    ASSERT_TRUE(service_->PutEnd(client_id, key, tenant_b, ReplicaType::MEMORY)
                    .has_value());
    EXPECT_EQ(service_->GetKeyCount(), 2u);

    ASSERT_TRUE(service_->Remove(key, tenant_a, /*force=*/true).has_value());
    EXPECT_TRUE(service_->GetReplicaList(key, tenant_b).has_value());
    EXPECT_EQ(service_->GetKeyCount(), 1u);

    ASSERT_TRUE(service_->Remove(key, tenant_b, /*force=*/true).has_value());
    EXPECT_EQ(service_->GetKeyCount(), 0u);
}

TEST_F(MasterServiceTest, MasterConfigParsesLocalFirstStrategy) {
    MasterConfig config{};
    config.allocation_strategy = "local_first";

    WrappedMasterServiceConfig wrapped_config(config, 0);
    MasterServiceConfig service_config(wrapped_config);
    EXPECT_EQ(service_config.allocation_strategy_type,
              AllocationStrategyType::LOCAL_FIRST);
}

namespace {
std::vector<std::string> CollectHostOrderedNames(
    const MasterService& service, std::string_view writer_host_id,
    std::string_view key) {
    std::vector<std::string> visited;
    auto access =
        MasterServiceTestPeer::GetSegmentPool(service).AcquireReadAccess();
    access.Placement().VisitHostOrderedSegmentNames(
        writer_host_id, key, [&](std::string_view name) {
            visited.emplace_back(name);
            return false;
        });
    return visited;
}

std::string AllocatedEndpoint(
    const std::vector<Replica::Descriptor>& replicas) {
    if (replicas.empty()) return {};
    return replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.transport_endpoint_;
}
}  // namespace

TEST_F(MasterServiceTest,
       LocalFirstMergePreservesExplicitPriorityAndFirstOccurrence) {
    for (bool use_hint : {false, true}) {
        SCOPED_TRACE(use_hint);
        MasterServiceConfig config;
        config.memory_allocator = BufferAllocatorType::OFFSET;
        config.allocation_strategy_type =
            use_hint ? AllocationStrategyType::RANDOM
                     : AllocationStrategyType::LOCAL_FIRST;
        MasterService service(config);
        const UUID owner{1, 1};
        size_t index = 0;
        for (const auto& [name, host] :
             std::vector<std::pair<std::string, std::string>>{
                 {"A", "host-a"},
                 {"B", "host-b"},
                 {"A", "host-c"},
                 {"C", "host-c"}}) {
            auto segment =
                MakeSegment(name, kDefaultSegmentBase + index++ * 65536, 65536);
            segment.host_id = host;
            ASSERT_TRUE(service.MountSegment(segment, owner));
        }

        // Explicit preferences are honored before host affinity: C beats A
        // and B even though host-b owns B locally.
        ReplicateConfig incoming;
        incoming.host_id = "host-b";
        incoming.prefer_alloc_in_same_node = use_hint;
        incoming.preferred_segments = {"", "C", "C", "A", ""};
        auto put_c = service.PutStart(owner, "array-c", TenantId::Default(),
                                      4096, incoming);
        ASSERT_TRUE(put_c);
        EXPECT_EQ(AllocatedEndpoint(*put_c), "C");
        ASSERT_TRUE(service.PutRevoke(owner, "array-c", TenantId::Default(),
                                      ReplicaType::MEMORY));

        // Draining C falls through to the second explicit preference A.
        {
            auto access = MasterServiceTestPeer::GetSegmentPool(service)
                              .AcquireWriteAccess();
            ASSERT_EQ(
                access.SetSegmentStatusByName("C", SegmentStatus::DRAINING),
                ErrorCode::OK);
        }
        auto put_a = service.PutStart(owner, "array-a", TenantId::Default(),
                                      4096, incoming);
        ASSERT_TRUE(put_a);
        EXPECT_EQ(AllocatedEndpoint(*put_a), "A");
        ASSERT_TRUE(service.PutRevoke(owner, "array-a", TenantId::Default(),
                                      ReplicaType::MEMORY));
        {
            auto access = MasterServiceTestPeer::GetSegmentPool(service)
                              .AcquireWriteAccess();
            ASSERT_EQ(access.SetSegmentStatusByName("C", SegmentStatus::OK),
                      ErrorCode::OK);
        }

        // The singular preference takes precedence and falls back to local B
        // before C when C is full/draining.
        incoming.preferred_segment = "C";
        auto single = service.PutStart(owner, "single", TenantId::Default(),
                                       4096, incoming);
        ASSERT_TRUE(single);
        EXPECT_EQ(AllocatedEndpoint(*single), "C");
        ASSERT_TRUE(service.PutRevoke(owner, "single", TenantId::Default(),
                                      ReplicaType::MEMORY));

        incoming.preferred_segment.clear();
        incoming.preferred_segments.clear();
        const std::string key = "cross-host-duplicate";
        // host-b comes first, then host-c's rotated A/C, then host-a's A.
        // The final A must not be visited again.
        const bool c_first = std::hash<std::string>{}(key) % 2 != 0;
        EXPECT_EQ(CollectHostOrderedNames(service, "host-b", key),
                  (c_first ? std::vector<std::string>{"B", "C", "A"}
                           : std::vector<std::string>{"B", "A", "C"}));
        auto local =
            service.PutStart(owner, key, TenantId::Default(), 4096, incoming);
        ASSERT_TRUE(local);
        EXPECT_EQ(AllocatedEndpoint(*local), "B");
        ASSERT_TRUE(service.PutRevoke(owner, key, TenantId::Default(),
                                      ReplicaType::MEMORY));
    }
}

TEST_F(MasterServiceTest,
       LocalFirstMergePreservesExplicitNamesAcrossManyAppends) {
    for (bool use_hint : {false, true}) {
        for (size_t prefix_length : {0U, 96U}) {
            SCOPED_TRACE(use_hint);
            SCOPED_TRACE(prefix_length);
            MasterServiceConfig config;
            config.memory_allocator = BufferAllocatorType::OFFSET;
            config.allocation_strategy_type =
                use_hint ? AllocationStrategyType::RANDOM
                         : AllocationStrategyType::LOCAL_FIRST;
            MasterService service(config);
            const UUID owner{1, 1};
            const std::string prefix(prefix_length, 'x');
            const std::string explicit_name = prefix + "preferred";
            std::vector<std::string> expected;
            size_t index = 0;
            auto mount = [&](const std::string& name, const std::string& host) {
                auto segment = MakeSegment(
                    name, kDefaultSegmentBase + index++ * 65536, 65536);
                segment.host_id = host;
                return service.MountSegment(segment, owner);
            };
            for (size_t i = 0; i < 64; ++i) {
                const auto name = prefix + "s" + std::to_string(i);
                ASSERT_TRUE(mount(name, "host-" + std::to_string(100 + i)));
                expected.push_back(name);
            }
            // These duplicates arrive on later hosts. Short names exercise SSO;
            // duplicate content across hosts must still deduplicate cleanly.
            ASSERT_TRUE(mount(explicit_name, "host-z"));
            ASSERT_TRUE(mount(expected[0], "host-zz"));
            expected.push_back(explicit_name);

            ReplicateConfig incoming;
            incoming.host_id = "host-100";
            incoming.prefer_alloc_in_same_node = use_hint;
            incoming.preferred_segments = {"", explicit_name, explicit_name,
                                           ""};
            for (size_t request = 0; request < 2; ++request) {
                const auto key = "many-appends-" + std::to_string(request);
                EXPECT_EQ(CollectHostOrderedNames(service, "host-100", key),
                          expected);
                auto allocated = service.PutStart(
                    owner, key, TenantId::Default(), 4096, incoming);
                ASSERT_TRUE(allocated);
                EXPECT_EQ(AllocatedEndpoint(*allocated), explicit_name);
                ASSERT_TRUE(service.PutRevoke(owner, key, TenantId::Default(),
                                              ReplicaType::MEMORY));
            }
        }
    }
}

TEST_F(MasterServiceTest,
       LocalFirstMergePreservesUnknownHostAndUnavailableSegmentFallback) {
    MasterServiceConfig config;
    config.memory_allocator = BufferAllocatorType::OFFSET;
    config.allocation_strategy_type = AllocationStrategyType::LOCAL_FIRST;
    MasterService service(config);
    const UUID owner{1, 1};
    std::vector<Segment> segments;
    for (size_t i = 0; i < 3; ++i) {
        auto segment = MakeSegment(std::string(1, 'A' + i),
                                   kDefaultSegmentBase + i * 65536, 65536);
        segment.host_id = "host-" + std::string(1, 'a' + i);
        ASSERT_TRUE(service.MountSegment(segment, owner));
        segments.push_back(segment);
    }
    ReplicateConfig incoming;
    incoming.host_id = "host-bb";
    EXPECT_EQ(CollectHostOrderedNames(service, incoming.host_id, "unknown"),
              (std::vector<std::string>{"C", "A", "B"}));
    auto unknown =
        service.PutStart(owner, "unknown", TenantId::Default(), 4096, incoming);
    ASSERT_TRUE(unknown);
    EXPECT_EQ(AllocatedEndpoint(*unknown), "C");
    ASSERT_TRUE(service.PutRevoke(owner, "unknown", TenantId::Default(),
                                  ReplicaType::MEMORY));

    incoming.host_id = "host-z";
    EXPECT_EQ(CollectHostOrderedNames(service, incoming.host_id, "wrap"),
              (std::vector<std::string>{"A", "B", "C"}));
    auto wrap =
        service.PutStart(owner, "wrap", TenantId::Default(), 4096, incoming);
    ASSERT_TRUE(wrap);
    EXPECT_EQ(AllocatedEndpoint(*wrap), "A");
    ASSERT_TRUE(service.PutRevoke(owner, "wrap", TenantId::Default(),
                                  ReplicaType::MEMORY));

    {
        auto access =
            MasterServiceTestPeer::GetSegmentPool(service).AcquireWriteAccess();
        ASSERT_EQ(access.SetSegmentStatusByName("B", SegmentStatus::DRAINING),
                  ErrorCode::OK);
    }
    incoming.host_id = "host-b";
    auto draining = service.PutStart(owner, "draining", TenantId::Default(),
                                     4096, incoming);
    ASSERT_TRUE(draining);
    EXPECT_EQ(AllocatedEndpoint(*draining), "C");
    ASSERT_TRUE(service.PutRevoke(owner, "draining", TenantId::Default(),
                                  ReplicaType::MEMORY));

    ASSERT_TRUE(service.UnmountSegment(segments[2].id, owner));
    EXPECT_EQ(CollectHostOrderedNames(service, incoming.host_id, "unmounted"),
              (std::vector<std::string>{"A"}));
    auto unmounted = service.PutStart(owner, "unmounted", TenantId::Default(),
                                      4096, incoming);
    ASSERT_TRUE(unmounted);
    EXPECT_EQ(AllocatedEndpoint(*unmounted), "A");
}

TEST_F(MasterServiceTest,
       LocalFirstMergePreservesPreferencesWithoutAutomaticCandidates) {
    for (bool local_first : {false, true}) {
        SCOPED_TRACE(local_first);
        MasterServiceConfig config;
        config.memory_allocator = BufferAllocatorType::OFFSET;
        config.allocation_strategy_type =
            local_first ? AllocationStrategyType::LOCAL_FIRST
                        : AllocationStrategyType::RANDOM;
        MasterService service(config);
        const UUID owner{1, 1};
        // No host identity is registered, so local-first has no automatic
        // candidates; ordinary placement must not add any either.
        ASSERT_TRUE(service.MountSegment(MakeSegment("A"), owner));
        EXPECT_TRUE(
            CollectHostOrderedNames(service, "unknown", "no-host").empty());
        ReplicateConfig incoming;
        incoming.host_id = "unknown";
        incoming.preferred_segments = {"", "A", "A", ""};
        auto put = service.PutStart(owner, "no-host", TenantId::Default(), 4096,
                                    incoming);
        ASSERT_TRUE(put);
        EXPECT_EQ(AllocatedEndpoint(*put), "A");
    }
}

TEST_F(MasterServiceTest, ProtectCopyMoveSourceFromEviction) {
    const uint64_t kv_lease_ttl = 0;
    const uint64_t client_live_ttl = 600;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .set_client_live_ttl_sec(client_live_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    MasterServiceTestPeer::StopEvictionForTesting(*service_);

    // Mount 2 segments (segment_1, segment_2) with PrepareSimpleSegment, each
    // 16 MB
    constexpr size_t kBaseAddr = 0x100000000;
    constexpr size_t kSegmentSize = 16 * 1024 * 1024;  // 16 MB
    [[maybe_unused]] const auto context1 =
        PrepareSimpleSegment(*service_, "segment_1", kBaseAddr, kSegmentSize);
    [[maybe_unused]] const auto context2 =
        PrepareSimpleSegment(*service_, "segment_2", kBaseAddr, kSegmentSize);

    const UUID client_id = context1.client_id;

    const std::string copy_key = "copy_key";
    const std::string move_key = "move_key";
    uint64_t slice_length = 1024 * 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_1";

    // Put two objects for move and copy tests.
    auto put_start_result = service_->PutStart(
        client_id, copy_key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(
        client_id, copy_key, TenantId::Default(), ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    put_start_result = service_->PutStart(
        client_id, move_key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    put_end_result = service_->PutEnd(client_id, move_key, TenantId::Default(),
                                      ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // Start copy and move operations.
    auto copy_start_result = service_->CopyStart(
        client_id, copy_key, TenantId::Default(), "segment_1", {"segment_2"});
    ASSERT_TRUE(copy_start_result.has_value());

    auto move_start_result = service_->MoveStart(
        client_id, move_key, TenantId::Default(), "segment_1", "segment_2");
    ASSERT_TRUE(move_start_result.has_value());

    // Put filler objects and trigger full batch eviction synchronously; copy
    // and move sources must survive while unprotected objects are evicted.
    config.preferred_segment = "";
    constexpr size_t kFillerCount = 20;
    for (size_t i = 0; i < kFillerCount; ++i) {
        std::string key = "test_key_" + std::to_string(i);
        auto filler_start = service_->PutStart(
            client_id, key, TenantId::Default(), slice_length, config);
        ASSERT_TRUE(filler_start.has_value());
        auto filler_end = service_->PutEnd(client_id, key, TenantId::Default(),
                                           ReplicaType::MEMORY);
        ASSERT_TRUE(filler_end.has_value());
    }

    MasterServiceTestPeer(*service_).RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_EQ(service_->GetKeyCount(), 2u);

    // Put one unprotected object and verify RemoveAll removes it without
    // touching the active copy/move sources.
    auto probe_start =
        service_->PutStart(client_id, "remove_all_probe", TenantId::Default(),
                           slice_length, config);
    ASSERT_TRUE(probe_start.has_value());
    ASSERT_TRUE(service_
                    ->PutEnd(client_id, "remove_all_probe", TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    auto remove_all_result = service_->RemoveAll();
    EXPECT_EQ(remove_all_result, 1u);

    // Try end copy and move operations, should success.
    auto copy_end_result =
        service_->CopyEnd(client_id, copy_key, TenantId::Default());
    EXPECT_TRUE(copy_end_result.has_value());

    auto move_end_result =
        service_->MoveEnd(client_id, move_key, TenantId::Default());
    EXPECT_TRUE(move_end_result.has_value());
}

TEST_F(MasterServiceTest, DiscardTimeoutCopyMove) {
    const uint64_t kv_lease_ttl = 0;
    const uint64_t client_live_ttl = 600;
    const uint64_t put_discard_timeout = 1;
    const uint64_t put_release_timeout = 2;
    auto service_config =
        MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(kv_lease_ttl)
            .set_client_live_ttl_sec(client_live_ttl)
            .set_put_start_discard_timeout_sec(put_discard_timeout)
            .set_put_start_release_timeout_sec(put_release_timeout)
            .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    MasterServiceTestPeer::StopEvictionForTesting(*service_);

    // Mount 2 segments (segment_1, segment_2) with PrepareSimpleSegment, each
    // 16 MB
    constexpr size_t kBaseAddr = 0x100000000;
    constexpr size_t kSegmentSize = 16 * 1024 * 1024;  // 16 MB
    [[maybe_unused]] const auto context1 =
        PrepareSimpleSegment(*service_, "segment_1", kBaseAddr, kSegmentSize);
    [[maybe_unused]] const auto context2 =
        PrepareSimpleSegment(*service_, "segment_2", kBaseAddr, kSegmentSize);

    const UUID client_id = context1.client_id;

    const std::string copy_key = "copy_key";
    const std::string move_key = "move_key";
    uint64_t slice_length = 1024 * 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_1";

    // Put two objects for move and copy tests.
    auto put_start_result = service_->PutStart(
        client_id, copy_key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(
        client_id, copy_key, TenantId::Default(), ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    put_start_result = service_->PutStart(
        client_id, move_key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    put_end_result = service_->PutEnd(client_id, move_key, TenantId::Default(),
                                      ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // Start copy and move operations.
    auto copy_start_result = service_->CopyStart(
        client_id, copy_key, TenantId::Default(), "segment_1", {"segment_2"});
    ASSERT_TRUE(copy_start_result.has_value());

    auto move_start_result = service_->MoveStart(
        client_id, move_key, TenantId::Default(), "segment_1", "segment_2");
    ASSERT_TRUE(move_start_result.has_value());

    // Advance past the replication task timeout, discard and release the
    // expired tasks, then evict the unpinned source objects deterministically.
    MasterServiceTestPeer peer(*service_);
    const auto expired_now = std::chrono::system_clock::now() +
                             std::chrono::seconds(put_release_timeout + 1);
    peer.DiscardExpiredProcessingReplicas(TenantId::Default(), expired_now);
    peer.ReleaseExpiredDiscardedReplicas(expired_now);
    peer.RunBatchEvictForTesting(1.0, 1.0);

    // Try end copy and move operations, should fail because the objects are
    // evicted.
    auto copy_end_result =
        service_->CopyEnd(client_id, copy_key, TenantId::Default());
    EXPECT_FALSE(copy_end_result.has_value());
    EXPECT_EQ(copy_end_result.error(), ErrorCode::OBJECT_NOT_FOUND);

    auto move_end_result =
        service_->MoveEnd(client_id, move_key, TenantId::Default());
    EXPECT_FALSE(move_end_result.has_value());
    EXPECT_EQ(move_end_result.error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST_F(MasterServiceTest, CleanupStaleHandlesTest) {
    std::unique_ptr<MasterService> service_(new MasterService());

    // Mount a segment for testing
    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 16;  // 16MB
    auto segment = MakeSegment("test_segment", buffer, size);
    UUID client_id = generate_uuid();

    // Mount the segment
    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    // Create an object that will be stored in the segment
    std::string key = "segment_object";
    uint64_t slice_length = 1024 * 1024;  // One 1MB slice
    ReplicateConfig config;
    config.replica_num = 1;  // One replica

    // Create the object
    auto put_start_result = service_->PutStart(
        client_id, key, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    auto put_end_result = service_->PutEnd(client_id, key, TenantId::Default(),
                                           ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());

    // Verify object exists
    auto get_result = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(get_result.has_value());
    auto retrieved_replicas = get_result.value().replicas;
    ASSERT_EQ(1, retrieved_replicas.size());

    // Unmount the segment
    auto unmount_result1 = service_->UnmountSegment(segment.id, client_id);
    ASSERT_TRUE(unmount_result1.has_value());

    // Try to get the object - it should be automatically removed since the
    // replica is invalid
    auto get_result2 = service_->GetReplicaList(key, TenantId::Default());
    EXPECT_FALSE(get_result2.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, get_result2.error());

    // Mount the segment again
    mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    // Create another object
    std::string key2 = "another_segment_object";
    auto put_start_result2 = service_->PutStart(
        client_id, key2, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result2.has_value());
    auto put_end_result2 = service_->PutEnd(
        client_id, key2, TenantId::Default(), ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result2.has_value());

    // Verify we can get it
    auto get_result3 = service_->GetReplicaList(key2, TenantId::Default());
    ASSERT_TRUE(get_result3.has_value());

    // Unmount the segment
    auto unmount_result2 = service_->UnmountSegment(segment.id, client_id);
    ASSERT_TRUE(unmount_result2.has_value());

    // Try to remove the object that should already be cleaned up
    auto remove_result = service_->Remove(key2, TenantId::Default());
    EXPECT_FALSE(remove_result.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, remove_result.error());
}

TEST_F(MasterServiceTest, LocalDiskBucketProtectsLastReadableReplica) {
    const auto tenant = TenantId::Default();
    const std::vector<std::string> keys{"hard", "protected", "soft"};
    for (const bool allow_soft : {false, true}) {
        SCOPED_TRACE(allow_soft);
        MasterServiceConfig config;
        config.default_kv_lease_ttl = 0;
        config.allow_evict_soft_pinned_objects = allow_soft;
        config.kv_cache_kind_evict = "MAMBA=PROTECT";
        MasterService service(config);
        const auto memory = PrepareSimpleSegment(service);
        for (const auto& key : keys) {
            ReplicateConfig replicate;
            replicate.with_hard_pin = key == "hard";
            if (key == "protected") {
                replicate.data_type = ObjectDataType::KVCACHE;
                replicate.kv_cache_kinds =
                    std::vector<KVCacheKind>{KVCacheKind::MAMBA};
            }
            ASSERT_TRUE(service.PutStart(memory.client_id, key, tenant, 1024,
                                         replicate));
            ASSERT_TRUE(service.PutEnd(memory.client_id, key, tenant,
                                       ReplicaType::MEMORY));
        }
        ASSERT_TRUE(service.BatchUpdateSoftPin({"soft"}, tenant, 60'000)[0]);
        const auto owner =
            PrepareSimpleSegment(service, "ssd_owner", 0x400000000).client_id;
        const auto add_disk_replicas = [&] {
            for (const auto& key : keys) {
                Replica disk(owner, 1024, "ssd_owner", ReplicaStatus::COMPLETE);
                ASSERT_TRUE(service.AddReplica(owner, key, tenant, disk)
                                .value_or(false));
            }
        };

        // All three objects remain readable from memory.
        add_disk_replicas();
        ASSERT_TRUE(service.BatchEvictLocalDiskBuckets(owner, keys, {3})[0]);
        add_disk_replicas();
        PauseReplicaCleanup(service);
        ASSERT_TRUE(
            service.UnmountSegment(memory.segment_id, memory.client_id));

        // Check each policy independently once the memory copy is unavailable.
        auto results =
            service.BatchEvictLocalDiskBuckets(owner, keys, {1, 2, 3});
        ASSERT_EQ(results.size(), keys.size());
        for (size_t i = 0; i < keys.size(); ++i) {
            if (allow_soft && keys[i] == "soft") {
                EXPECT_TRUE(results[i]);
                continue;
            }
            ASSERT_FALSE(results[i]) << keys[i];
            EXPECT_EQ(results[i].error(),
                      ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
            EXPECT_TRUE(service.ProbeKey(keys[i], tenant).value_or(false));
        }
    }
}

TEST_F(MasterServiceTest, StaleCleanupUsesLocalDiskSessionState) {
    MasterService service;
    // Drive liveness synchronously, without the offboarding worker removing
    // replicas before the generic stale-handle sweep can inspect them.
    StopClientSessionsForTest(service);
    auto memory_segment = MakeSegment("cleanup_memory_owner");
    const UUID memory_owner = generate_uuid();
    ASSERT_TRUE(service.MountSegment(memory_segment, memory_owner).has_value());
    const auto key =
        PutObjectOnSegment(service, memory_owner, memory_segment.name);

    auto disk_segment = MakeSegment("cleanup_disk_owner", 0x400000000);
    const UUID disk_owner = generate_uuid();
    ASSERT_TRUE(service.MountSegment(disk_segment, disk_owner).has_value());
    Replica disk(disk_owner, 1024, "disk-endpoint", ReplicaStatus::COMPLETE);
    ASSERT_TRUE(service.AddReplica(disk_owner, key, TenantId::Default(), disk)
                    .has_value());
    const auto record = FindClientLivenessForTest(service, disk_owner);
    ASSERT_TRUE(record);

    const auto expect_replica_count = [&](size_t count) {
        auto result = service.GetReplicaList(key, TenantId::Default());
        ASSERT_TRUE(result.has_value());
        EXPECT_EQ(result->replicas.size(), count);
    };
    ClearInvalidHandlesForTest(service);
    expect_replica_count(2);

    const auto now = ClientLivenessRecord::Clock::now();
    ASSERT_EQ(record->Evaluate(now, std::chrono::seconds::zero(),
                               std::chrono::hours(1)),
              ClientLivenessTransition::BECAME_SUSPECTED);
    ClearInvalidHandlesForTest(service);
    // Recover after sweeping so the read API exposes the retained disk replica.
    ASSERT_EQ(record->Observe(now),
              ClientLivenessObservation::RECOVERED_ACTIVE);
    expect_replica_count(2);

    ASSERT_EQ(record->Evaluate(now, std::chrono::seconds::zero(),
                               std::chrono::seconds::zero()),
              ClientLivenessTransition::BECAME_SUSPECTED);
    ASSERT_EQ(record->Evaluate(now, std::chrono::seconds::zero(),
                               std::chrono::seconds::zero()),
              ClientLivenessTransition::BECAME_OFFLINE);
    ClearInvalidHandlesForTest(service);
    expect_replica_count(1);
}

TEST_F(MasterServiceTest, UnmountSegmentHidesReplicasBeforeAsyncCleanup) {
    std::unique_ptr<MasterService> service_(new MasterService());

    // Mount two segments for testing
    constexpr size_t buffer1 = 0x300000000;
    constexpr size_t buffer2 = 0x400000000;
    constexpr size_t size = 1024 * 1024 * 16;

    auto segment1 = MakeSegment("segment1", buffer1, size);
    auto segment2 = MakeSegment("segment2", buffer2, size);
    UUID client_id = generate_uuid();
    auto mount_result1 = service_->MountSegment(segment1, client_id);
    ASSERT_TRUE(mount_result1.has_value());
    auto mount_result2 = service_->MountSegment(segment2, client_id);
    ASSERT_TRUE(mount_result2.has_value());

    // Create two objects in the two segments
    std::string key1 =
        GenerateKeyForSegment(client_id, service_, segment1.name);
    std::string key2 =
        GenerateKeyForSegment(client_id, service_, segment2.name);
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;

    PauseReplicaCleanup(*service_);

    // Unmount segment1. The allocator becomes unavailable synchronously while
    // physical metadata cleanup runs on the background worker.
    auto unmount_result1 = service_->UnmountSegment(segment1.id, client_id);
    ASSERT_TRUE(unmount_result1.has_value());

    // Query paths must not expose the unavailable replica while its physical
    // metadata is still waiting for background cleanup.
    ASSERT_EQ(2u, service_->GetKeyCount());
    auto get_result1 = service_->GetReplicaList(key1, TenantId::Default());
    ASSERT_FALSE(get_result1.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, get_result1.error());

    auto exists1 = service_->ExistKey(key1, TenantId::Default());
    ASSERT_TRUE(exists1.has_value());
    EXPECT_FALSE(*exists1);
    auto exists2 = service_->ExistKey(key2, TenantId::Default());
    ASSERT_TRUE(exists2.has_value());
    EXPECT_TRUE(*exists2);

    auto batch_exists =
        service_->BatchExistKey({key1, key2}, TenantId::Default());
    ASSERT_EQ(2u, batch_exists.size());
    ASSERT_TRUE(batch_exists[0].has_value());
    EXPECT_FALSE(*batch_exists[0]);
    ASSERT_TRUE(batch_exists[1].has_value());
    EXPECT_TRUE(*batch_exists[1]);

    auto all_keys = service_->GetAllKeys(TenantId::Default());
    ASSERT_TRUE(all_keys.has_value());
    EXPECT_EQ(all_keys->end(),
              std::find(all_keys->begin(), all_keys->end(), key1));
    EXPECT_NE(all_keys->end(),
              std::find(all_keys->begin(), all_keys->end(), key2));

    // Verify objects in segment2 is still there
    auto get_result2 = service_->GetReplicaList(key2, TenantId::Default());
    ASSERT_TRUE(get_result2.has_value());

    // The worker eventually removes the old physical metadata, after which
    // the same key can be inserted again.
    ResumeReplicaCleanup(*service_);
    WaitUntil([&] { return service_->GetKeyCount() == 1; });
    ASSERT_EQ(1u, service_->GetKeyCount());

    // Verify put key1 will put into segment2 rather than segment1
    auto put_start_result = service_->PutStart(
        client_id, key1, TenantId::Default(), slice_length, config);
    ASSERT_TRUE(put_start_result.has_value());
    replica_list = put_start_result.value();
    auto put_end_result = service_->PutEnd(client_id, key1, TenantId::Default(),
                                           ReplicaType::MEMORY);
    ASSERT_TRUE(put_end_result.has_value());
    auto get_result3 = service_->GetReplicaList(key1, TenantId::Default());
    ASSERT_TRUE(get_result3.has_value());
    auto retrieved = get_result3.value();
    ASSERT_EQ(replica_list[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              segment2.name);
    EXPECT_EQ(2u, service_->GetKeyCount());
}

// A mass client expiry marks handles stale all over the metadata table, so
// the sweep cleans each object under its own write lock instead of holding a
// stripe exclusively for the whole walk. Dropping and retaking the lock
// mid-stripe must not cost coverage: every key of the departed segment is
// erased, and every key of a live segment survives. The keys are forced onto
// one stripe of the route so the sweep returns to it many times.
TEST_F(MasterServiceTest, ClearInvalidHandlesSweepsStripeAcrossLockBatches) {
    auto service = std::make_unique<MasterService>();
    PauseReplicaCleanup(*service);

    constexpr size_t kSegmentSize = 1024 * 1024 * 128;
    const std::string stale_segment_name = "batch_sweep_stale_segment";
    const std::string live_segment_name = "batch_sweep_live_segment";
    const auto stale_segment = PrepareSimpleSegment(
        *service, stale_segment_name, 0x300000000, kSegmentSize);
    const auto live_segment = PrepareSimpleSegment(*service, live_segment_name,
                                                   0x400000000, kSegmentSize);

    // Enough keys per segment that draining the stripe takes several batches.
    constexpr size_t kKeysPerSegment = 100;
    const size_t target_stripe = RouteStripeIndex("batch_sweep_seed");

    std::vector<std::string> stale_keys;
    std::vector<std::string> live_keys;
    for (size_t i = 0;
         stale_keys.size() + live_keys.size() < 2 * kKeysPerSegment; ++i) {
        ASSERT_LT(i, 1000000u)
            << "could not gather enough keys on stripe " << target_stripe;
        const std::string key = "batch_sweep_key_" + std::to_string(i);
        if (RouteStripeIndex(key) != target_stripe) {
            continue;
        }

        const bool on_stale_segment = stale_keys.size() < kKeysPerSegment;
        const UUID& client_id =
            on_stale_segment ? stale_segment.client_id : live_segment.client_id;
        const std::string& segment_name =
            on_stale_segment ? stale_segment_name : live_segment_name;
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {segment_name};

        auto put_start = service->PutStart(client_id, key, TenantId::Default(),
                                           1024, config);
        ASSERT_TRUE(put_start.has_value()) << "key=" << key;
        ASSERT_EQ(1u, put_start->size());
        ASSERT_EQ(segment_name, (*put_start)[0]
                                    .get_memory_descriptor()
                                    .buffer_descriptor.transport_endpoint_);
        ASSERT_TRUE(service
                        ->PutEnd(client_id, key, TenantId::Default(),
                                 ReplicaType::MEMORY)
                        .has_value());
        (on_stale_segment ? stale_keys : live_keys).push_back(key);
    }

    ASSERT_TRUE(
        service
            ->UnmountSegment(stale_segment.segment_id, stale_segment.client_id)
            .has_value());
    ClearInvalidHandlesForTest(*service);

    // GetKeyCount counts physical metadata, so it distinguishes "swept" from
    // "merely hidden from the read paths by the unmount".
    EXPECT_EQ(live_keys.size(), service->GetKeyCount());
    for (const auto& key : stale_keys) {
        auto get_result = service->GetReplicaList(key, TenantId::Default());
        ASSERT_FALSE(get_result.has_value()) << "key=" << key;
        EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, get_result.error())
            << "key=" << key;
    }
    for (const auto& key : live_keys) {
        auto get_result = service->GetReplicaList(key, TenantId::Default());
        ASSERT_TRUE(get_result.has_value()) << "key=" << key << " was swept";
        ASSERT_EQ(1u, get_result->replicas.size()) << "key=" << key;
        EXPECT_TRUE(get_result->replicas[0].is_memory_replica())
            << "key=" << key;
    }
}

// The sweep walks one tenant at a time, so a departed segment's replicas must
// be cleared from every tenant, and one tenant's sweep must leave another's
// object under the same user key alone.
TEST_F(MasterServiceTest, ClearInvalidHandlesSweepsEveryTenant) {
    const TenantId tenant_a("sweep_tenant_a");
    const TenantId tenant_b("sweep_tenant_b");
    auto service = std::make_unique<MasterService>(
        MakeStrictTenantConfig({tenant_a.value(), tenant_b.value()}));
    PauseReplicaCleanup(*service);

    const std::string stale_segment_name = "tenant_sweep_stale_segment";
    const std::string live_segment_name = "tenant_sweep_live_segment";
    const auto stale_segment =
        PrepareSimpleSegment(*service, stale_segment_name, 0x300000000);
    const auto live_segment =
        PrepareSimpleSegment(*service, live_segment_name, 0x400000000);

    ReplicateConfig stale_config;
    stale_config.replica_num = 1;
    stale_config.preferred_segments = {stale_segment_name};
    ReplicateConfig live_config;
    live_config.replica_num = 1;
    live_config.preferred_segments = {live_segment_name};
    for (const auto& tenant_id : {tenant_a, tenant_b}) {
        PutCompletedObject(*service, stale_segment.client_id, "stale_key",
                           tenant_id, stale_config);
        PutCompletedObject(*service, live_segment.client_id, "live_key",
                           tenant_id, live_config);
    }
    // tenant_b also holds the user key tenant_a loses, on the live segment.
    PutCompletedObject(*service, live_segment.client_id, "mixed_key", tenant_b,
                       live_config);
    PutCompletedObject(*service, stale_segment.client_id, "mixed_key", tenant_a,
                       stale_config);

    ASSERT_TRUE(
        service
            ->UnmountSegment(stale_segment.segment_id, stale_segment.client_id)
            .has_value());
    ClearInvalidHandlesForTest(*service);

    EXPECT_EQ(3u, service->GetKeyCount());
    for (const auto& tenant_id : {tenant_a, tenant_b}) {
        auto stale = service->GetReplicaList("stale_key", tenant_id);
        ASSERT_FALSE(stale.has_value()) << "tenant=" << tenant_id;
        EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, stale.error())
            << "tenant=" << tenant_id;
        EXPECT_TRUE(service->GetReplicaList("live_key", tenant_id).has_value())
            << "tenant=" << tenant_id;
    }
    EXPECT_FALSE(service->GetReplicaList("mixed_key", tenant_a).has_value());
    EXPECT_TRUE(service->GetReplicaList("mixed_key", tenant_b).has_value());
}

TEST_F(MasterServiceTest, UnmountSegmentKeepsSynchronousCleanupInHaMode) {
    auto config = MasterServiceConfig::builder().set_enable_ha(true).build();
    auto service = std::make_unique<MasterService>(config);

    auto segment = MakeSegment("ha_sync_segment");
    UUID client_id = generate_uuid();
    ASSERT_TRUE(service->MountSegment(segment, client_id).has_value());
    const auto key = GenerateKeyForSegment(client_id, service, segment.name);
    auto exists = service->ExistKey(key, TenantId::Default());
    ASSERT_TRUE(exists.has_value());
    ASSERT_TRUE(exists.value());

    ASSERT_TRUE(service->UnmountSegment(segment.id, client_id).has_value());
    EXPECT_EQ(0u, service->GetKeyCount());
}

TEST_F(MasterServiceTest, CopyInProgressDoesNotKeepUnmountedSourceVisible) {
    auto service = std::make_unique<MasterService>();
    const auto source =
        PrepareSimpleSegment(*service, "copy_source", kDefaultSegmentBase);
    PrepareSimpleSegment(*service, "copy_target",
                         kDefaultSegmentBase + kDefaultSegmentSize);

    const UUID client_id = source.client_id;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "copy_source";
    PutCompletedObject(*service, client_id, "copy_key", config);
    ASSERT_TRUE(service
                    ->CopyStart(client_id, "copy_key", TenantId::Default(),
                                "copy_source", {"copy_target"})
                    .has_value());

    PauseReplicaCleanup(*service);
    ASSERT_TRUE(service->UnmountSegment(source.segment_id, source.client_id)
                    .has_value());

    ExpectKeyHiddenFromReadApis(*service, "copy_key");

    ASSERT_TRUE(service->CopyRevoke(client_id, "copy_key", TenantId::Default())
                    .has_value());
    ResumeReplicaCleanup(*service);
}

TEST_F(MasterServiceTest, MoveInProgressDoesNotKeepUnmountedSourceVisible) {
    auto service = std::make_unique<MasterService>();
    const auto source =
        PrepareSimpleSegment(*service, "move_source", kDefaultSegmentBase);
    PrepareSimpleSegment(*service, "move_target",
                         kDefaultSegmentBase + kDefaultSegmentSize);

    const UUID client_id = source.client_id;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "move_source";
    PutCompletedObject(*service, client_id, "move_key", config);
    ASSERT_TRUE(service
                    ->MoveStart(client_id, "move_key", TenantId::Default(),
                                "move_source", "move_target")
                    .has_value());

    PauseReplicaCleanup(*service);
    ASSERT_TRUE(service->UnmountSegment(source.segment_id, source.client_id)
                    .has_value());

    ExpectKeyHiddenFromReadApis(*service, "move_key");

    ASSERT_TRUE(service->MoveRevoke(client_id, "move_key", TenantId::Default())
                    .has_value());
    ResumeReplicaCleanup(*service);
}

TEST_F(MasterServiceTest, MoveEndReleasesSourceRefcountWhenTargetGone) {
    // The client-visible flow (MoveEnd fails with REPLICA_IS_GONE, a
    // subsequent UpsertStart succeeds, MoveRevoke reports no task) is covered
    // by the MoveEndWithVanishedTargetReleasesSource scenario. This test keeps
    // the private invariant: the source refcount must be released before the
    // move task is erased.
    auto service = std::make_unique<MasterService>();
    const auto source =
        PrepareSimpleSegment(*service, "refcnt_source", kDefaultSegmentBase);
    const auto target = PrepareSimpleSegment(
        *service, "refcnt_target", kDefaultSegmentBase + kDefaultSegmentSize);

    const UUID client_id = source.client_id;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "refcnt_source";
    PutCompletedObject(*service, client_id, "refcnt_key", config);

    ASSERT_TRUE(service
                    ->MoveStart(client_id, "refcnt_key", TenantId::Default(),
                                "refcnt_source", "refcnt_target")
                    .has_value());
    ASSERT_TRUE(service->UnmountSegment(target.segment_id, target.client_id)
                    .has_value());

    auto move_end =
        service->MoveEnd(client_id, "refcnt_key", TenantId::Default());
    ASSERT_FALSE(move_end.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_IS_GONE, move_end.error());

    const auto source_refcnt =
        GetReplicaRefcntBySegmentName(*service, "refcnt_key", "refcnt_source");
    ASSERT_TRUE(source_refcnt.has_value());
    EXPECT_EQ(0, source_refcnt.value());
}

TEST_F(MasterServiceTest, PutStartPartialMemoryAllocationDoesNotArmEviction) {
    MasterServiceConfig service_config;
    service_config.memory_allocator = BufferAllocatorType::OFFSET;
    service_config.eviction_ratio = 0;
    service_config.eviction_high_watermark_ratio = 1;
    MasterService service(service_config);
    const auto full = PrepareSimpleSegment(service, "full");
    PrepareSimpleSegment(service, "available",
                         kDefaultSegmentBase + kDefaultSegmentSize);
    ReplicateConfig fill;
    fill.replica_num = 1;
    fill.preferred_segment = "full";
    ASSERT_TRUE(service.PutStart(full.client_id, "fill", TenantId::Default(),
                                 kDefaultSegmentSize, fill));
    ASSERT_TRUE(service.PutEnd(full.client_id, "fill", TenantId::Default(),
                               ReplicaType::MEMORY));
    ASSERT_FALSE(MasterServiceTestPeer::NeedMemEviction(service));
    {
        auto access =
            MasterServiceTestPeer::GetSegmentPool(service).AcquireReadAccess();
        EXPECT_GE(access.Placement()
                      .active_entries(AllocationCandidateKind::NATIVE)
                      .size(),
                  2u);
    }

    ReplicateConfig config;
    config.replica_num = 2;
    auto result = service.PutStart(full.client_id, "partial",
                                   TenantId::Default(), 1024, config);
    ASSERT_TRUE(result);
    ASSERT_EQ(result->size(), 1u);
    EXPECT_FALSE(MasterServiceTestPeer::NeedMemEviction(service));
}

TEST_F(MasterServiceTest, PutStartLargerThanAnySegmentDoesNotArmEviction) {
    MasterServiceConfig service_config;
    service_config.memory_allocator = BufferAllocatorType::OFFSET;
    service_config.eviction_ratio = 0;
    service_config.eviction_high_watermark_ratio = 1;
    MasterService service(service_config);
    const auto segment = PrepareSimpleSegment(service, "segment");
    ReplicateConfig config;
    config.replica_num = 1;

    // Eviction cannot make room for a value larger than the segment.
    auto oversized =
        service.PutStart(segment.client_id, "oversized", TenantId::Default(),
                         kDefaultSegmentSize + 1, config);
    ASSERT_FALSE(oversized);
    EXPECT_EQ(ErrorCode::NO_AVAILABLE_HANDLE, oversized.error());
    EXPECT_FALSE(MasterServiceTestPeer::NeedMemEviction(service));

    // A value that fits the segment still arms eviction when it is full.
    ASSERT_TRUE(service.PutStart(segment.client_id, "fill", TenantId::Default(),
                                 kDefaultSegmentSize, config));
    ASSERT_TRUE(service.PutEnd(segment.client_id, "fill", TenantId::Default(),
                               ReplicaType::MEMORY));
    auto blocked = service.PutStart(segment.client_id, "blocked",
                                    TenantId::Default(), 1024, config);
    ASSERT_FALSE(blocked);
    EXPECT_EQ(ErrorCode::NO_AVAILABLE_HANDLE, blocked.error());
    EXPECT_TRUE(MasterServiceTestPeer::NeedMemEviction(service));
}

TEST_F(MasterServiceTest, PutStartThatFitsOneFullSegmentArmsEviction) {
    MasterServiceConfig service_config;
    service_config.memory_allocator = BufferAllocatorType::OFFSET;
    service_config.eviction_ratio = 0;
    service_config.eviction_high_watermark_ratio = 1;
    MasterService service(service_config);
    const auto large = PrepareSimpleSegment(service, "large");
    PrepareSimpleSegment(service, "small",
                         kDefaultSegmentBase + kDefaultSegmentSize,
                         kDefaultSegmentSize / 2);
    ReplicateConfig fill;
    fill.replica_num = 1;
    fill.preferred_segment = "large";
    ASSERT_TRUE(service.PutStart(large.client_id, "fill", TenantId::Default(),
                                 kDefaultSegmentSize, fill));
    ASSERT_TRUE(service.PutEnd(large.client_id, "fill", TenantId::Default(),
                               ReplicaType::MEMORY));

    // Only the large segment can hold the value, and it is full. Evicting
    // from it lets the put through with one replica.
    ReplicateConfig config;
    config.replica_num = 2;
    auto result =
        service.PutStart(large.client_id, "blocked", TenantId::Default(),
                         kDefaultSegmentSize * 3 / 4, config);
    ASSERT_FALSE(result);
    EXPECT_EQ(ErrorCode::NO_AVAILABLE_HANDLE, result.error());
    EXPECT_TRUE(MasterServiceTestPeer::NeedMemEviction(service));
}

TEST_F(MasterServiceTest, PutStartPartialAllocationIsObservable) {
    std::unique_ptr<MasterService> service_(new MasterService());

    // Mount two segments only
    constexpr size_t buffer1 = 0x300000000;
    constexpr size_t buffer2 = 0x400000000;
    constexpr size_t segment_size = 1024 * 1024 * 64;  // 64MB

    auto segment1 = MakeSegment("segment1", buffer1, segment_size);
    auto segment2 = MakeSegment("segment2", buffer2, segment_size);
    UUID client_id = generate_uuid();
    ASSERT_TRUE(service_->MountSegment(segment1, client_id).has_value());
    ASSERT_TRUE(service_->MountSegment(segment2, client_id).has_value());

    auto& metrics = MasterMetricManager::instance();
    const int64_t partial_before = metrics.get_put_start_partial_allocations();

    // Request more replicas than available segments: best-effort keeps the
    // put successful but the degradation must be recorded.
    ReplicateConfig config;
    config.replica_num = 3;
    auto put_start_result = service_->PutStart(
        client_id, "partial_alloc_key", TenantId::Default(), 1024, config);
    ASSERT_TRUE(put_start_result.has_value());
    ASSERT_EQ(2u, put_start_result->size());
    ASSERT_EQ(metrics.get_put_start_partial_allocations(), partial_before + 1);

    // A fully satisfied allocation must not be counted as partial.
    ReplicateConfig full_config;
    full_config.replica_num = 2;
    auto full_result = service_->PutStart(
        client_id, "full_alloc_key", TenantId::Default(), 1024, full_config);
    ASSERT_TRUE(full_result.has_value());
    ASSERT_EQ(2u, full_result->size());
    ASSERT_EQ(metrics.get_put_start_partial_allocations(), partial_before + 1);
}

TEST_F(MasterServiceTest, UnmountSegmentPerformance) {
    std::unique_ptr<MasterService> service_(new MasterService());
    constexpr size_t kBufferAddress = 0x300000000;
    constexpr size_t kSegmentSize = 1024 * 1024 * 256;  // 256MB
    std::string segment_name = "perf_test_segment";
    auto segment = MakeSegment(segment_name, kBufferAddress, kSegmentSize);
    UUID client_id = generate_uuid();

    // Mount a segment for testing
    auto mount_result = service_->MountSegment(segment, client_id);
    ASSERT_TRUE(mount_result.has_value());

    // Create 10000 keys for testing
    constexpr int kNumKeys = 1000;
    std::vector<std::string> keys;
    keys.reserve(kNumKeys);

    auto start = std::chrono::steady_clock::now();

    // Create `kNumKeys` keys
    for (int i = 0; i < kNumKeys; ++i) {
        std::string key =
            GenerateKeyForSegment(client_id, service_, segment_name);
        keys.push_back(key);
    }

    auto create_end = std::chrono::steady_clock::now();

    // Pause async metadata cleanup to verify UnmountSegment hides all keys
    // immediately without blocking on O(N) physical metadata erasure.
    PauseReplicaCleanup(*service_);
    auto unmount_start = std::chrono::steady_clock::now();
    auto unmount_result = service_->UnmountSegment(segment.id, client_id);
    EXPECT_TRUE(unmount_result.has_value());
    auto unmount_end = std::chrono::steady_clock::now();

    auto unmount_duration =
        std::chrono::duration_cast<std::chrono::milliseconds>(unmount_end -
                                                              unmount_start);

    // Physical metadata cleanup is deferred to the background worker.
    EXPECT_EQ(static_cast<size_t>(kNumKeys), service_->GetKeyCount());

    // Verify all keys are immediately hidden from lookups.
    for (const auto& key : keys) {
        auto get_result = service_->GetReplicaList(key, TenantId::Default());
        EXPECT_FALSE(get_result.has_value());
        EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, get_result.error());
    }

    ResumeReplicaCleanup(*service_);
    WaitUntil([&] { return service_->GetKeyCount() == 0; });
    EXPECT_EQ(0u, service_->GetKeyCount());

    // Output performance report
    auto total_create_duration =
        std::chrono::duration_cast<std::chrono::milliseconds>(create_end -
                                                              start);
    std::cout << "\nPerformance Metrics:\n"
              << "Keys created: " << kNumKeys << "\n"
              << "Creation time: " << total_create_duration.count() << "ms\n"
              << "Unmount time: " << unmount_duration.count() << "ms\n";
}

TEST_F(MasterServiceTest, ShrinkBucketsIfSparseThresholds) {
    // Small containers stay untouched regardless of sparsity: their bucket
    // memory is negligible and rehash churn is not worth it.
    std::unordered_map<std::string, int> small;
    small.emplace("small_key", 0);
    const size_t small_buckets = small.bucket_count();
    ASSERT_LE(small_buckets, kShrinkMinBucketCount);
    ShrinkBucketsIfSparse(small);
    EXPECT_EQ(small.bucket_count(), small_buckets);

    // Grow a map well past the bucket floor, then erase most entries: the
    // bucket array keeps its high-water size until explicitly shrunk.
    std::unordered_map<std::string, int> map;
    for (size_t i = 0; i < 4 * kShrinkMinBucketCount; ++i) {
        map.emplace("key" + std::to_string(i), 0);
    }
    const size_t high_water = map.bucket_count();
    ASSERT_GT(high_water, kShrinkMinBucketCount);

    // At exactly a quarter full there is nothing to shrink yet.
    while (map.size() > high_water / 4) {
        map.erase(map.begin());
    }
    ShrinkBucketsIfSparse(map);
    EXPECT_EQ(map.bucket_count(), high_water);

    // One more erase crosses the threshold and triggers the shrink.
    map.erase(map.begin());
    ShrinkBucketsIfSparse(map);
    EXPECT_LT(map.bucket_count(), high_water);
    EXPECT_GE(map.bucket_count(), map.size());
}

TEST_F(MasterServiceTest, BatchEvictShrinksSparseMetadataMaps) {
    // Zero lease TTL so every committed object is immediately evictable.
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    const UUID client_id = generate_uuid();
    constexpr size_t buffer = 0x300000000;
    constexpr size_t object_size = 1024;
    constexpr size_t object_count = 2 * kShrinkMinBucketCount;
    // Size the segment with ample headroom so the background eviction
    // thread never fires; only the explicit call below evicts.
    [[maybe_unused]] const auto context = PrepareSimpleSegment(
        *service_, "test_segment", buffer, object_size * object_count * 16);

    // Pick keys that all hash to one stripe of the route so its map grows
    // past the shrink floor; random keys would spread these objects thinly
    // across all 1024 stripes.
    const size_t target_stripe = RouteStripeIndex("shrink_key_0");
    std::vector<std::string> keys;
    for (size_t i = 0; keys.size() < object_count; ++i) {
        std::string key = "shrink_key_" + std::to_string(i);
        if (RouteStripeIndex(key) != target_stripe) continue;
        keys.push_back(std::move(key));
    }

    ReplicateConfig config;
    config.replica_num = 1;
    for (const auto& key : keys) {
        // Hard-pin the first object: it is excluded from eviction, so the
        // tenant (and its metadata map) deterministically survives the
        // full eviction below and the shrunk bucket count stays
        // observable.
        config.with_hard_pin = (&key == &keys.front());
        ASSERT_TRUE(service_
                        ->PutStart(client_id, key, TenantId::Default(),
                                   object_size, config)
                        .has_value());
        ASSERT_TRUE(service_
                        ->PutEnd(client_id, key, TenantId::Default(),
                                 ReplicaType::MEMORY)
                        .has_value());
    }

    const size_t buckets_before =
        RouteStripeBucketCount(*service_, target_stripe);
    ASSERT_GT(buckets_before, kShrinkMinBucketCount);

    MasterServiceTestPeer(*service_).RunBatchEvictForTesting(1.0, 1.0);

    const size_t buckets_after =
        RouteStripeBucketCount(*service_, target_stripe);
    ASSERT_GT(buckets_after, 0u);
    // Without the route shrinking a stripe as its slots go, the bucket array
    // would still sit at its high-water mark and this assertion would fail.
    EXPECT_LT(buckets_after, buckets_before / 2);
}

TEST_F(MasterServiceTest, BatchEvictCountsARoundOnlyWhenItHadSomethingToDo) {
    // Zero lease TTL so the committed object is immediately evictable.
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service = std::make_unique<MasterService>(service_config);
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service);
    const UUID client_id = generate_uuid();
    ReplicateConfig config;
    config.replica_num = 1;
    ASSERT_TRUE(
        service->PutStart(client_id, "key", TenantId::Default(), 1024, config)
            .has_value());
    ASSERT_TRUE(
        service
            ->PutEnd(client_id, "key", TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    auto& metrics = MasterMetricManager::instance();
    const int64_t successes = metrics.get_mem_eviction_success();
    const int64_t attempts = metrics.get_mem_eviction_attempts();

    MasterServiceTestPeer(*service).RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_EQ(metrics.get_mem_eviction_success(), successes + 1);
    EXPECT_EQ(metrics.get_mem_eviction_attempts(), attempts + 1);

    // Nothing left filed and nothing discarded: neither a success nor a
    // failure.
    MasterServiceTestPeer(*service).RunBatchEvictForTesting(1.0, 1.0);
    EXPECT_EQ(metrics.get_mem_eviction_attempts(), attempts + 1);
}

TEST_F(MasterServiceTest, ClearStaleHandlesShrinksSparseMetadataMaps) {
    // Regression for the lease-expire / client-offboarding delete path.
    // ClearInvalidHandles -> ClearStaleHandles can erase tens of millions of
    // keys from a shared tenant; erase() never returns bucket memory, so a
    // tenant that loses most (but not all) of its keys would keep its
    // high-water bucket array forever and RSS would never drop. The route
    // shrinks a stripe as its slots go, whichever path erases them.
    auto service = std::make_unique<MasterService>();
    PauseReplicaCleanup(*service);

    constexpr size_t kSegmentSize = 1024 * 1024 * 128;
    const std::string stale_segment_name = "clear_shrink_stale_segment";
    const std::string live_segment_name = "clear_shrink_live_segment";
    const auto stale_segment = PrepareSimpleSegment(
        *service, stale_segment_name, 0x300000000, kSegmentSize);
    const auto live_segment = PrepareSimpleSegment(*service, live_segment_name,
                                                   0x400000000, kSegmentSize);

    // Gather keys on one stripe of the route so its map grows past the shrink
    // floor; spreading them across all 1024 stripes would leave each map tiny.
    const size_t target_stripe = RouteStripeIndex("clear_shrink_key_0");
    // A few live keys keep the shared tenant alive after the sweep (partial
    // drain, not full erase); the rest are swept and must trigger a shrink.
    constexpr size_t kLiveKeys = 128;
    constexpr size_t kTotalKeys = 2 * kShrinkMinBucketCount;

    std::vector<std::string> stale_keys;
    std::vector<std::string> live_keys;
    for (size_t i = 0; stale_keys.size() + live_keys.size() < kTotalKeys; ++i) {
        ASSERT_LT(i, 5000000u)
            << "could not gather enough keys on stripe " << target_stripe;
        const std::string key = "clear_shrink_key_" + std::to_string(i);
        if (RouteStripeIndex(key) != target_stripe) {
            continue;
        }

        const bool on_live = live_keys.size() < kLiveKeys;
        const UUID& client_id =
            on_live ? live_segment.client_id : stale_segment.client_id;
        const std::string& segment_name =
            on_live ? live_segment_name : stale_segment_name;
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {segment_name};

        ASSERT_TRUE(
            service->PutStart(client_id, key, TenantId::Default(), 1024, config)
                .has_value())
            << "key=" << key;
        ASSERT_TRUE(service
                        ->PutEnd(client_id, key, TenantId::Default(),
                                 ReplicaType::MEMORY)
                        .has_value())
            << "key=" << key;
        (on_live ? live_keys : stale_keys).push_back(key);
    }
    ASSERT_GT(stale_keys.size(), live_keys.size());

    const size_t buckets_before =
        RouteStripeBucketCount(*service, target_stripe);
    ASSERT_GT(buckets_before, kShrinkMinBucketCount);

    // Unmount the stale segment, then sweep inline. The tenant survives
    // because the live segment still holds keys, so the metadata map is only
    // partially drained — exactly the case that leaks bucket memory without
    // the shrink.
    ASSERT_TRUE(
        service
            ->UnmountSegment(stale_segment.segment_id, stale_segment.client_id)
            .has_value());
    ClearInvalidHandlesForTest(*service);

    // GetKeyCount counts physical metadata, so it distinguishes "swept" from
    // "merely hidden by the unmount".
    EXPECT_EQ(live_keys.size(), service->GetKeyCount());

    const size_t buckets_after =
        RouteStripeBucketCount(*service, target_stripe);
    ASSERT_GT(buckets_after, 0u);
    // Without the route shrinking a stripe as its slots go, the bucket array
    // would stay at its high-water mark and this assertion would fail.
    EXPECT_LT(buckets_after, buckets_before / 2);
    // The shrunk map must still be large enough to hold every live key.
    EXPECT_GE(buckets_after, live_keys.size());

    for (const auto& key : live_keys) {
        auto get_result = service->GetReplicaList(key, TenantId::Default());
        ASSERT_TRUE(get_result.has_value()) << "key=" << key << " was swept";
        ASSERT_EQ(1u, get_result->replicas.size()) << "key=" << key;
    }
    for (const auto& key : stale_keys) {
        auto get_result = service->GetReplicaList(key, TenantId::Default());
        ASSERT_FALSE(get_result.has_value()) << "key=" << key;
        EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, get_result.error())
            << "key=" << key;
    }
}

TEST_F(MasterServiceTest, RemoveSoftPinObject) {
    const uint64_t kv_lease_ttl = 200;
    // set a large soft_pin_ttl so the granted soft pin will not quickly expire
    const uint64_t kv_soft_pin_ttl = 10000;
    const bool allow_evict_soft_pinned_objects = true;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .set_default_kv_soft_pin_ttl(kv_soft_pin_ttl)
                              .set_allow_evict_soft_pinned_objects(
                                  allow_evict_soft_pinned_objects)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    const UUID client_id = generate_uuid();
    // Mount segment and put an object
    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 16;
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service_, "test_segment", buffer, size);

    std::string key = "test_key";
    uint64_t slice_length = 1024;
    ReplicateConfig config;
    config.replica_num = 1;
    config.soft_pin_action = SoftPinAction::ENABLE;

    // Verify soft pin does not block remove
    ASSERT_TRUE(service_
                    ->PutStart(client_id, key, TenantId::Default(),
                               slice_length, config)
                    .has_value());
    ASSERT_TRUE(
        service_
            ->PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    EXPECT_EQ(SoftPinRegistrationCount(*service_), 1u);
    EXPECT_TRUE(service_->Remove(key, TenantId::Default()).has_value());
    EXPECT_EQ(SoftPinRegistrationCount(*service_), 0u);

    // Verify soft pin does not block RemoveAll
    ASSERT_TRUE(service_
                    ->PutStart(client_id, key, TenantId::Default(),
                               slice_length, config)
                    .has_value());
    ASSERT_TRUE(
        service_
            ->PutEnd(client_id, key, TenantId::Default(), ReplicaType::MEMORY)
            .has_value());
    EXPECT_EQ(SoftPinRegistrationCount(*service_), 1u);
    EXPECT_EQ(1, service_->RemoveAll());
    EXPECT_EQ(SoftPinRegistrationCount(*service_), 0u);
}

TEST_F(MasterServiceTest, SoftPinActionsCommitOnFirstReadableUpsert) {
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_soft_pin_ttl(10000)
                              .build();
    std::unique_ptr<MasterService> service(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service);
    const UUID client_id = generate_uuid();
    const int64_t baseline =
        MasterMetricManager::instance().get_soft_pin_key_count();

    ReplicateConfig enable;
    enable.soft_pin_action = SoftPinAction::ENABLE;
    enable.soft_pin_ttl_ms = 5000;
    ASSERT_TRUE(service
                    ->PutStart(client_id, "action_key", TenantId::Default(),
                               1024, enable)
                    .has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);
    const auto before_first_completion = std::chrono::system_clock::now();
    ASSERT_TRUE(service
                    ->PutEnd(client_id, "action_key", TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    const auto after_first_completion = std::chrono::system_clock::now();
    const auto initial_deadline = GetSoftPinDeadline(*service, "action_key");
    ASSERT_TRUE(initial_deadline.has_value());
    EXPECT_GE(*initial_deadline,
              before_first_completion + std::chrono::milliseconds(5000));
    EXPECT_LE(*initial_deadline,
              after_first_completion + std::chrono::milliseconds(5000));
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline + 1);

    ReplicateConfig preserve;
    ASSERT_TRUE(service
                    ->UpsertStart(client_id, "action_key", TenantId::Default(),
                                  1024, preserve)
                    .has_value());
    EXPECT_EQ(GetSoftPinDeadline(*service, "action_key"), initial_deadline);
    ASSERT_TRUE(service
                    ->UpsertEnd(client_id, "action_key", TenantId::Default(),
                                ReplicaType::MEMORY)
                    .has_value());
    EXPECT_EQ(GetSoftPinDeadline(*service, "action_key"), initial_deadline);

    ReplicateConfig disable;
    disable.soft_pin_action = SoftPinAction::DISABLE;
    ASSERT_TRUE(service
                    ->UpsertStart(client_id, "action_key", TenantId::Default(),
                                  2048, disable)
                    .has_value());
    EXPECT_TRUE(GetSoftPinDeadline(*service, "action_key").has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline + 1);
    ASSERT_TRUE(service
                    ->UpsertEnd(client_id, "action_key", TenantId::Default(),
                                ReplicaType::MEMORY)
                    .has_value());
    EXPECT_FALSE(GetSoftPinDeadline(*service, "action_key").has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);

    ReplicateConfig enable_again;
    enable_again.soft_pin_action = SoftPinAction::ENABLE;
    enable_again.soft_pin_ttl_ms = 3000;
    ASSERT_TRUE(service
                    ->UpsertStart(client_id, "action_key", TenantId::Default(),
                                  2048, enable_again)
                    .has_value());
    EXPECT_FALSE(GetSoftPinDeadline(*service, "action_key").has_value());
    const auto before_enable_again = std::chrono::system_clock::now();
    ASSERT_TRUE(service
                    ->UpsertEnd(client_id, "action_key", TenantId::Default(),
                                ReplicaType::MEMORY)
                    .has_value());
    const auto after_enable_again = std::chrono::system_clock::now();
    const auto enabled_again_deadline =
        GetSoftPinDeadline(*service, "action_key");
    ASSERT_TRUE(enabled_again_deadline.has_value());
    EXPECT_GE(*enabled_again_deadline,
              before_enable_again + std::chrono::milliseconds(3000));
    EXPECT_LE(*enabled_again_deadline,
              after_enable_again + std::chrono::milliseconds(3000));
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline + 1);
}

TEST_F(MasterServiceTest, SoftPinDeadlineIndexExpiresOnlyDueEntries) {
    std::unique_ptr<MasterService> service(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service);
    const UUID client_id = generate_uuid();
    const int64_t baseline =
        MasterMetricManager::instance().get_soft_pin_key_count();

    ReplicateConfig config;
    config.soft_pin_action = SoftPinAction::ENABLE;
    PutCompletedObject(*service, client_id, "deadline_key", config);

    ReplicateConfig grouped_config = config;
    grouped_config.group_ids =
        std::vector<std::string>{"grouped_deadline_key_group"};
    PutCompletedObject(*service, client_id, "grouped_deadline_key",
                       grouped_config);

    const auto first_deadline =
        std::chrono::system_clock::now() + std::chrono::hours(1);
    const auto second_deadline = first_deadline + std::chrono::seconds(1);
    SetSoftPinDeadlineForTest(*service, "deadline_key", first_deadline);
    SetSoftPinDeadlineForTest(*service, "grouped_deadline_key",
                              second_deadline);

    EXPECT_EQ(SoftPinRegistrationCount(*service), 2u);
    CleanupExpiredSoftPinsAt(*service, first_deadline);
    EXPECT_FALSE(GetSoftPinDeadline(*service, "deadline_key").has_value());
    EXPECT_EQ(GetSoftPinDeadline(*service, "grouped_deadline_key"),
              second_deadline);
    EXPECT_EQ(SoftPinRegistrationCount(*service), 1u);
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline + 1);

    CleanupExpiredSoftPinsAt(*service, second_deadline);
    EXPECT_FALSE(
        GetSoftPinDeadline(*service, "grouped_deadline_key").has_value());
    EXPECT_EQ(SoftPinRegistrationCount(*service), 0u);
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);
}

TEST_F(MasterServiceTest, SoftPinTtlUpdateInvalidatesOldHeapEntry) {
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_soft_pin_ttl(5000)
                              .build();
    std::unique_ptr<MasterService> service(new MasterService(service_config));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service);
    const UUID client_id = generate_uuid();
    const int64_t baseline =
        MasterMetricManager::instance().get_soft_pin_key_count();

    ReplicateConfig enable;
    enable.soft_pin_action = SoftPinAction::ENABLE;
    PutCompletedObject(*service, client_id, "ttl_update_key", enable);
    const auto first_deadline = GetSoftPinDeadline(*service, "ttl_update_key");
    ASSERT_TRUE(first_deadline.has_value());

    enable.soft_pin_ttl_ms = 20000;
    ASSERT_TRUE(service
                    ->UpsertStart(client_id, "ttl_update_key",
                                  TenantId::Default(), 1024, enable)
                    .has_value());
    ASSERT_TRUE(service
                    ->UpsertEnd(client_id, "ttl_update_key",
                                TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());
    const auto updated_deadline =
        GetSoftPinDeadline(*service, "ttl_update_key");
    ASSERT_TRUE(updated_deadline.has_value());
    EXPECT_GT(*updated_deadline, *first_deadline);
    EXPECT_EQ(SoftPinRegistrationCount(*service), 1u);
    EXPECT_GE(SoftPinDeadlineHeapSize(*service), 2u);
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline + 1);

    CleanupExpiredSoftPinsAt(*service, *first_deadline);
    EXPECT_EQ(GetSoftPinDeadline(*service, "ttl_update_key"), updated_deadline);
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline + 1);

    CleanupExpiredSoftPinsAt(*service, *updated_deadline);
    EXPECT_FALSE(GetSoftPinDeadline(*service, "ttl_update_key").has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);
}

TEST_F(MasterServiceTest,
       SizeChangingUpsertIndexesInheritedDeadlineBeforeCompletion) {
    std::unique_ptr<MasterService> service(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service);
    const UUID client_id = generate_uuid();
    const int64_t baseline =
        MasterMetricManager::instance().get_soft_pin_key_count();

    ReplicateConfig enable;
    enable.soft_pin_action = SoftPinAction::ENABLE;
    PutCompletedObject(*service, client_id, "resize_pending", enable);
    const auto inherited_deadline =
        std::chrono::system_clock::now() + std::chrono::hours(1);
    SetSoftPinDeadlineForTest(*service, "resize_pending", inherited_deadline);

    ReplicateConfig preserve;
    ASSERT_TRUE(service
                    ->UpsertStart(client_id, "resize_pending",
                                  TenantId::Default(), 2048, preserve)
                    .has_value());
    EXPECT_EQ(GetSoftPinDeadline(*service, "resize_pending"),
              inherited_deadline);
    EXPECT_EQ(SoftPinRegistrationCount(*service), 1u);

    CleanupExpiredSoftPinsAt(*service, inherited_deadline);
    EXPECT_FALSE(GetSoftPinDeadline(*service, "resize_pending").has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);

    ASSERT_TRUE(service
                    ->UpsertEnd(client_id, "resize_pending",
                                TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());
    EXPECT_FALSE(GetSoftPinDeadline(*service, "resize_pending").has_value());
    EXPECT_EQ(SoftPinRegistrationCount(*service), 0u);
}

TEST_F(MasterServiceTest, SoftPinDeadlineHeapCompactsRepeatedUpdates) {
    MasterService service;
    const auto base = std::chrono::system_clock::now();
    constexpr size_t kUpdates = 5000;
    for (size_t i = 0; i < kUpdates; ++i) {
        UpsertSoftPinDeadlineIndexForTest(
            service, "compaction_key", base + std::chrono::milliseconds(i + 1));
    }

    EXPECT_EQ(SoftPinRegistrationCount(service), 1u);
    EXPECT_LE(SoftPinDeadlineHeapSize(service), 4096u);
    EXPECT_EQ(PopExpiredSoftPinDeadlinesForTest(
                  service, base + std::chrono::milliseconds(kUpdates - 1)),
              0u);
    EXPECT_EQ(SoftPinRegistrationCount(service), 1u);
    EXPECT_EQ(PopExpiredSoftPinDeadlinesForTest(
                  service, base + std::chrono::milliseconds(kUpdates)),
              1u);
}

TEST_F(MasterServiceTest,
       ExpiredSoftPinIsNotCarriedAcrossUpsertMetadataReplacement) {
    std::unique_ptr<MasterService> service(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service);
    const UUID client_a = generate_uuid();
    const UUID client_b = generate_uuid();
    const int64_t baseline =
        MasterMetricManager::instance().get_soft_pin_key_count();

    ReplicateConfig enable;
    enable.soft_pin_action = SoftPinAction::ENABLE;
    enable.soft_pin_ttl_ms = 10000;
    ReplicateConfig preserve;

    ASSERT_TRUE(
        service
            ->PutStart(client_a, "preempted", TenantId::Default(), 1024, enable)
            .has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_a, "preempted", TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    SetSoftPinDeadlineForTest(
        *service, "preempted",
        std::chrono::system_clock::now() - std::chrono::seconds(1));
    ASSERT_TRUE(service
                    ->UpsertStart(client_a, "preempted", TenantId::Default(),
                                  1024, preserve)
                    .has_value());
    ASSERT_TRUE(service
                    ->UpsertStart(client_b, "preempted", TenantId::Default(),
                                  1024, preserve)
                    .has_value());
    EXPECT_FALSE(GetSoftPinDeadline(*service, "preempted").has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);

    ASSERT_TRUE(
        service
            ->PutStart(client_a, "resized", TenantId::Default(), 1024, enable)
            .has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_a, "resized", TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    SetSoftPinDeadlineForTest(
        *service, "resized",
        std::chrono::system_clock::now() - std::chrono::seconds(1));
    ASSERT_TRUE(service
                    ->UpsertStart(client_a, "resized", TenantId::Default(),
                                  2048, preserve)
                    .has_value());
    EXPECT_FALSE(GetSoftPinDeadline(*service, "resized").has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);
}

TEST_F(MasterServiceTest, RepeatedPutEndDoesNotRefreshSoftPin) {
    std::unique_ptr<MasterService> service(new MasterService());
    [[maybe_unused]] const auto context = PrepareSimpleSegment(*service);
    const UUID client_id = generate_uuid();

    ReplicateConfig config;
    config.soft_pin_action = SoftPinAction::ENABLE;
    config.soft_pin_ttl_ms = 5000;
    ASSERT_TRUE(service
                    ->PutStart(client_id, "repeat_end", TenantId::Default(),
                               1024, config)
                    .has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_id, "repeat_end", TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    const auto first_deadline = GetSoftPinDeadline(*service, "repeat_end");
    ASSERT_TRUE(first_deadline.has_value());

    ASSERT_TRUE(service
                    ->PutEnd(client_id, "repeat_end", TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    EXPECT_EQ(GetSoftPinDeadline(*service, "repeat_end"), first_deadline);
}

TEST_F(MasterServiceTest, SoftPinExpiresAndGetDoesNotReactivate) {
    const uint64_t kv_lease_ttl = 200;
    const uint64_t kv_soft_pin_ttl = 20;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .set_default_kv_soft_pin_ttl(kv_soft_pin_ttl)
                              .build();
    std::unique_ptr<MasterService> service_(new MasterService(service_config));
    const UUID client_id = generate_uuid();

    constexpr size_t buffer = 0x300000000;
    constexpr size_t segment_size = 1024 * 1024 * 16;
    constexpr size_t value_size = 1024;
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service_, "test_segment", buffer, segment_size);

    const int64_t baseline =
        MasterMetricManager::instance().get_soft_pin_key_count();
    ReplicateConfig config;
    config.soft_pin_action = SoftPinAction::ENABLE;
    ASSERT_TRUE(service_
                    ->PutStart(client_id, "pin_key", TenantId::Default(),
                               value_size, config)
                    .has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);
    ASSERT_TRUE(service_
                    ->PutEnd(client_id, "pin_key", TenantId::Default(),
                             ReplicaType::MEMORY)
                    .has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline + 1);

    const auto deadline = GetSoftPinDeadline(*service_, "pin_key");
    ASSERT_TRUE(deadline.has_value());
    CleanupExpiredSoftPinsAt(*service_, *deadline);
    ASSERT_TRUE(
        service_->GetReplicaList("pin_key", TenantId::Default()).has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);

    ASSERT_TRUE(service_->ExistKey("pin_key", TenantId::Default()).value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);
    service_->RemoveAll();
}

TEST_F(MasterServiceTest,
       SoftPinUsesNormalizedTenantWhenMultiTenancyIsDisabled) {
    const uint64_t kv_lease_ttl = 200;
    const uint64_t kv_soft_pin_ttl = 20;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .set_default_kv_soft_pin_ttl(kv_soft_pin_ttl)
                              .build();
    std::unique_ptr<MasterService> service(new MasterService(service_config));
    const UUID client_id = generate_uuid();
    const TenantId requested_tenant("tenant-a");

    constexpr size_t buffer = 0x300000000;
    constexpr size_t segment_size = 1024 * 1024 * 16;
    constexpr size_t value_size = 1024;
    [[maybe_unused]] const auto context =
        PrepareSimpleSegment(*service, "test_segment", buffer, segment_size);

    const int64_t baseline =
        MasterMetricManager::instance().get_soft_pin_key_count();
    ReplicateConfig config;
    config.soft_pin_action = SoftPinAction::ENABLE;

    ASSERT_TRUE(service
                    ->PutStart(client_id, "pin_expire", requested_tenant,
                               value_size, config)
                    .has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_id, "pin_expire", requested_tenant,
                             ReplicaType::MEMORY)
                    .has_value());
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline + 1);
    EXPECT_EQ(SoftPinRegistrationCount(*service), 1u);

    // With multi-tenancy disabled, the object lives in the default namespace;
    // soft-pin indexing must use the normalized tenant so expiry sweeps find
    // it and clear both the metadata deadline and the index entry.
    const auto deadline = GetSoftPinDeadline(*service, "pin_expire");
    ASSERT_TRUE(deadline.has_value());
    CleanupExpiredSoftPinsAt(*service, *deadline);
    EXPECT_FALSE(GetSoftPinDeadline(*service, "pin_expire").has_value());
    EXPECT_EQ(SoftPinRegistrationCount(*service), 0u);
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);

    // Erasing a soft-pinned object must also remove its deadline registration
    // under the normalized tenant.
    ASSERT_TRUE(service
                    ->PutStart(client_id, "pin_remove", requested_tenant,
                               value_size, config)
                    .has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_id, "pin_remove", requested_tenant,
                             ReplicaType::MEMORY)
                    .has_value());
    EXPECT_EQ(SoftPinRegistrationCount(*service), 1u);
    ASSERT_TRUE(
        service->Remove("pin_remove", requested_tenant, /*force=*/true));
    EXPECT_EQ(SoftPinRegistrationCount(*service), 0u);
    EXPECT_EQ(MasterMetricManager::instance().get_soft_pin_key_count(),
              baseline);

    service->RemoveAll();
}

TEST_F(MasterServiceTest, ExistKeyLeasesPinSegmentButProbeKeyDoesNot) {
    // Set a long lease TTL so leases granted by ExistKey will not expire
    // during the test.
    const uint64_t kv_lease_ttl = 60000;
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(kv_lease_ttl)
                              .build();
    constexpr size_t kSegmentSize = 4 * 1024 * 1024;
    constexpr size_t kObjectSize = 2 * 1024 * 1024;

    // ExistKey grants a read lease on every hit, so a scan-heavy client can
    // pin the entire segment: eviction cannot reclaim the probed objects and
    // new allocations fail.
    {
        std::unique_ptr<MasterService> service_(
            new MasterService(service_config));
        MasterServiceTestPeer::StopEvictionForTesting(*service_);
        [[maybe_unused]] const auto context =
            PrepareSimpleSegment(*service_, "exist_lease_segment",
                                 kDefaultSegmentBase, kSegmentSize);
        const UUID client_id = generate_uuid();

        ReplicateConfig config;
        config.replica_num = 1;
        for (const auto& key : {"exist_key_a", "exist_key_b"}) {
            PutCompletedObject(*service_, client_id, key, config, kObjectSize);
            auto exists = service_->ExistKey(key, TenantId::Default());
            ASSERT_TRUE(exists.has_value());
            ASSERT_TRUE(exists.value());
        }

        MasterServiceTestPeer(*service_).RunBatchEvictForTesting(1.0, 1.0);

        ReplicateConfig trigger_config;
        trigger_config.replica_num = 1;
        auto trigger_result = service_->PutStart(
            client_id, "trigger_exist_eviction", TenantId::Default(),
            kObjectSize, trigger_config);
        ASSERT_FALSE(trigger_result.has_value());
        EXPECT_EQ(ErrorCode::NO_AVAILABLE_HANDLE, trigger_result.error());
    }

    // ProbeKey shares the lookup path but grants no lease, so the probed
    // objects stay evictable and batch eviction reclaims them for new
    // allocations.
    {
        std::unique_ptr<MasterService> service_(
            new MasterService(service_config));
        MasterServiceTestPeer::StopEvictionForTesting(*service_);
        [[maybe_unused]] const auto context = PrepareSimpleSegment(
            *service_, "probe_segment", kDefaultSegmentBase, kSegmentSize);
        const UUID client_id = generate_uuid();

        ReplicateConfig config;
        config.replica_num = 1;
        for (const auto& key : {"probe_key_a", "probe_key_b"}) {
            PutCompletedObject(*service_, client_id, key, config, kObjectSize);
            auto probed = service_->ProbeKey(key, TenantId::Default());
            ASSERT_TRUE(probed.has_value());
            ASSERT_TRUE(probed.value());
        }

        // A missing key reports false.
        auto missing =
            service_->ProbeKey("probe_missing_key", TenantId::Default());
        ASSERT_TRUE(missing.has_value());
        EXPECT_FALSE(missing.value());

        MasterServiceTestPeer(*service_).RunBatchEvictForTesting(1.0, 1.0);

        ReplicateConfig trigger_config;
        trigger_config.replica_num = 1;
        auto trigger_result = service_->PutStart(
            client_id, "trigger_probe_eviction", TenantId::Default(),
            kObjectSize, trigger_config);
        EXPECT_TRUE(trigger_result.has_value());
    }
}

TEST_F(MasterServiceTest, BatchProbeKeyReportsPointInTimeExistence) {
    std::unique_ptr<MasterService> service_(new MasterService());

    constexpr size_t buffer = 0x300000000;
    constexpr size_t size = 1024 * 1024 * 16;
    auto segment = MakeSegment("probe_batch_segment", buffer, size);
    UUID client_id = generate_uuid();
    ASSERT_TRUE(service_->MountSegment(segment, client_id).has_value());

    const std::string existing_key = "probe_batch_existing_key";
    ReplicateConfig config;
    config.replica_num = 1;
    PutCompletedObject(*service_, client_id, existing_key, config);

    const std::string missing_key = "probe_batch_missing_key";
    auto results = service_->BatchProbeKey(
        {}, {existing_key, missing_key, existing_key}, TenantId::Default());
    ASSERT_EQ(3u, results.size());
    ASSERT_TRUE(results[0].has_value());
    EXPECT_TRUE(*results[0]);
    ASSERT_TRUE(results[1].has_value());
    EXPECT_FALSE(*results[1]);
    ASSERT_TRUE(results[2].has_value());
    EXPECT_TRUE(*results[2]);
}

TEST_F(MasterServiceTest, WrappedBatchExistKeyUsesTenantAwareBatchPath) {
    const TenantId tenant_id("wrapped_batch_exist_tenant");
    auto service_config = MakeStrictWrappedConfig(
        {std::string(TenantId::kDefaultValue), tenant_id.value()});
    WrappedMasterService service_(service_config);

    Segment segment = MakeSegment("wrapped_batch_exist_segment");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service_.MountSegment(segment, client_id).has_value());

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string tenant_key_a = "wrapped_batch_tenant_a";
    const std::string tenant_key_b = "wrapped_batch_tenant_b";
    const std::string default_only_key = "wrapped_batch_default_only";
    const std::string missing_key = "wrapped_batch_missing";

    std::vector<std::string> tenant_keys = {tenant_key_a, tenant_key_b};
    std::vector<uint64_t> tenant_sizes = {1024, 2048};
    auto tenant_put_start = service_.BatchPutStart(
        client_id, tenant_keys, tenant_sizes, config, tenant_id.value());
    ASSERT_EQ(tenant_put_start.size(), tenant_keys.size());
    for (const auto& result : tenant_put_start) {
        ASSERT_TRUE(result.has_value()) << toString(result.error());
    }
    auto tenant_put_end =
        service_.BatchPutEnd(client_id, MakeObjectMetas(tenant_keys),
                             ReplicaType::MEMORY, tenant_id.value());
    ASSERT_EQ(tenant_put_end.size(), tenant_keys.size());
    for (const auto& result : tenant_put_end) {
        ASSERT_TRUE(result.has_value()) << toString(result.error());
    }

    auto default_put_start =
        service_.PutStart(client_id, default_only_key, 1024, config);
    ASSERT_TRUE(default_put_start.has_value());
    ASSERT_TRUE(service_
                    .PutEnd(client_id,
                            ObjectMeta{default_only_key, std::nullopt},
                            ReplicaType::MEMORY)
                    .has_value());

    auto& metrics = MasterMetricManager::instance();
    const auto base_requests = metrics.get_batch_exist_key_requests();
    const auto base_items = metrics.get_batch_exist_key_items();
    const auto base_failures = metrics.get_batch_exist_key_failures();
    const auto base_partial = metrics.get_batch_exist_key_partial_successes();
    const auto base_failed_items = metrics.get_batch_exist_key_failed_items();

    std::vector<std::string> lookup_keys = {tenant_key_a, default_only_key,
                                            missing_key, tenant_key_b};
    auto resp = service_.BatchExistKey(lookup_keys, tenant_id.value());
    ASSERT_EQ(resp.size(), lookup_keys.size());
    EXPECT_TRUE(resp[0].value());
    EXPECT_FALSE(resp[1].value());
    EXPECT_FALSE(resp[2].value());
    EXPECT_TRUE(resp[3].value());

    EXPECT_EQ(base_requests + 1, metrics.get_batch_exist_key_requests());
    EXPECT_EQ(base_items + lookup_keys.size(),
              metrics.get_batch_exist_key_items());
    EXPECT_EQ(base_failures, metrics.get_batch_exist_key_failures());
    EXPECT_EQ(base_partial, metrics.get_batch_exist_key_partial_successes());
    EXPECT_EQ(base_failed_items, metrics.get_batch_exist_key_failed_items());
}

TEST_F(MasterServiceTest, WrappedWriteBoundaryRejectsInvalidTenantIds) {
    WrappedMasterService service(
        MakeStrictWrappedConfig({"registered-tenant"}));
    ReplicateConfig config;
    config.replica_num = 1;
    const UUID client_id = generate_uuid();

    auto empty =
        service.PutStart(client_id, "empty-tenant-key", 1024, config, "");
    ASSERT_FALSE(empty.has_value());
    EXPECT_EQ(empty.error(), ErrorCode::TENANT_NOT_REGISTERED);

    const std::string control_tenant("tenant\0bad", 10);
    auto invalid = service.PutStart(client_id, "invalid-tenant-key", 1024,
                                    config, control_tenant);
    ASSERT_FALSE(invalid.has_value());
    EXPECT_EQ(invalid.error(), ErrorCode::TENANT_NOT_REGISTERED);
}

TEST_F(MasterServiceTest, WrappedRequestBoundaryRejectsInvalidTenantIds) {
    WrappedMasterService service(
        MakeStrictWrappedConfig({std::string(TenantId::kDefaultValue)}));

    auto invalid = service.GetReplicaList("missing-key", "_invalid-tenant");
    ASSERT_FALSE(invalid.has_value());
    EXPECT_EQ(invalid.error(), ErrorCode::INVALID_PARAMS);

    const std::string control_tenant("tenant\0bad", 10);
    auto batch =
        service.BatchGetReplicaList({"key-a", "key-b"}, control_tenant);
    ASSERT_EQ(batch.size(), 2u);
    for (const auto& result : batch) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }

    std::vector<OffloadTaskItem> tasks = {
        {.tenant_id = "_invalid-tenant", .key = "key", .size = 1}};
    std::vector<StorageObjectMetadata> metadatas = {
        {.bucket_id = 0,
         .offset = 0,
         .key_size = 3,
         .data_size = 1,
         .transport_endpoint = "segment"}};
    auto offload =
        service.NotifyOffloadSuccess(generate_uuid(), tasks, metadatas);
    ASSERT_FALSE(offload.has_value());
    EXPECT_EQ(offload.error(), ErrorCode::INVALID_PARAMS);

    // RemoveAll has a legacy scalar return type and cannot carry ErrorCode.
    EXPECT_EQ(service.RemoveAll(false, "_invalid-tenant"), 0);
}

TEST_F(MasterServiceTest, WrappedRequestBoundaryPreservesTenantNormalization) {
    WrappedMasterService multi_tenant_service(
        MakeStrictWrappedConfig({std::string(TenantId::kDefaultValue)}));
    auto empty = multi_tenant_service.ExistKey("missing-key", "");
    ASSERT_TRUE(empty.has_value());
    EXPECT_FALSE(empty.value());

    WrappedMasterServiceConfig single_tenant_config;
    single_tenant_config.default_kv_lease_ttl = 100;
    single_tenant_config.enable_metric_reporting = false;
    single_tenant_config.enable_multi_tenants = false;
    WrappedMasterService single_tenant_service(single_tenant_config);
    auto invalid =
        single_tenant_service.ExistKey("missing-key", "_invalid-tenant");
    ASSERT_TRUE(invalid.has_value());
    EXPECT_FALSE(invalid.value());
}

TEST_F(MasterServiceTest, PutStartExpiringTest) {
    // Reset storage space metrics.
    MasterMetricManager::instance().reset_allocated_mem_size();
    MasterMetricManager::instance().reset_total_mem_capacity();

    MasterServiceConfig master_config;
    master_config.default_kv_lease_ttl = 60000;
    master_config.client_active_ttl_sec = 600;
    master_config.put_start_discard_timeout_sec = 30;
    master_config.put_start_release_timeout_sec = 60;
    std::unique_ptr<MasterService> service_(new MasterService(master_config));
    MasterServiceTestPeer peer(*service_);
    // Drive setup deterministically without background eviction races; restart
    // the eviction thread below for the async allocation-pressure trigger
    // check.
    MasterServiceTestPeer::StopEvictionForTesting(*service_);

    constexpr size_t kReplicaCnt = 3;
    constexpr size_t kBaseAddr = 0x300000000;
    constexpr size_t kSegmentSize = 1024 * 1024 * 16;  // 16MB

    // Mount 3 segments.
    std::vector<MountedSegmentContext> contexts;
    contexts.reserve(kReplicaCnt);
    for (size_t i = 0; i < kReplicaCnt; ++i) {
        auto context = PrepareSimpleSegment(
            *service_, "segment_" + std::to_string(i),
            kBaseAddr + static_cast<size_t>(i) * kSegmentSize, kSegmentSize);
        contexts.push_back(context);
    }

    // The client_id used to put objects.
    auto client_id = generate_uuid();
    std::string key_1 = "test_key_1", key_2 = "test_key_2";
    uint64_t value_length = 6 * 1024 * 1024;  // 6MB
    uint64_t slice_length = value_length;
    ReplicateConfig config;
    config.replica_num = kReplicaCnt;

    // Put key_1, should success.
    auto put_start_result = service_->PutStart(
        client_id, key_1, TenantId::Default(), slice_length, config);
    EXPECT_TRUE(put_start_result.has_value());
    replica_list = put_start_result.value();
    EXPECT_EQ(replica_list.size(), kReplicaCnt);
    for (size_t i = 0; i < kReplicaCnt; i++) {
        EXPECT_EQ(ReplicaStatus::PROCESSING, replica_list[i].status);
    }

    // Put key_1 again, should fail because the key exists.
    put_start_result = service_->PutStart(client_id, key_1, TenantId::Default(),
                                          slice_length, config);
    EXPECT_FALSE(put_start_result.has_value());
    EXPECT_EQ(put_start_result.error(), ErrorCode::OBJECT_ALREADY_EXISTS);

    // Backdate key_1 past the discard timeout while keeping it before the
    // release timeout.
    ASSERT_TRUE(peer.SetPutStartTimeForTesting(
        TenantId::Default(), key_1,
        std::chrono::system_clock::now() -
            std::chrono::seconds(master_config.put_start_discard_timeout_sec +
                                 5)));

    // Put key_1 again, should success because the old one has expired and will
    // be discarded by this put.
    put_start_result = service_->PutStart(client_id, key_1, TenantId::Default(),
                                          slice_length, config);
    EXPECT_TRUE(put_start_result.has_value());
    replica_list = put_start_result.value();
    EXPECT_EQ(replica_list.size(), kReplicaCnt);
    for (size_t i = 0; i < kReplicaCnt; i++) {
        EXPECT_EQ(ReplicaStatus::PROCESSING, replica_list[i].status);
    }

    // Complete key_1.
    auto put_end_result = service_->PutEnd(
        client_id, key_1, TenantId::Default(), ReplicaType::MEMORY);
    EXPECT_TRUE(put_end_result.has_value());

    // Protect key_1 from eviction.
    auto get_result = service_->GetReplicaList(key_1, TenantId::Default());
    EXPECT_TRUE(get_result.has_value());

    // Put key_2, should fail because key_1 occupies 12MB (6MB completed, 6MB
    // discarded but not yet released) on each segment. Even a BatchEvict pass
    // cannot release the discarded replicas before their release timeout.
    put_start_result = service_->PutStart(client_id, key_2, TenantId::Default(),
                                          slice_length, config);
    EXPECT_FALSE(put_start_result.has_value());
    EXPECT_EQ(put_start_result.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    peer.RunBatchEvictForTesting(0.05, 0.025);
    put_start_result = service_->PutStart(client_id, key_2, TenantId::Default(),
                                          slice_length, config);
    EXPECT_FALSE(put_start_result.has_value());
    EXPECT_EQ(put_start_result.error(), ErrorCode::NO_AVAILABLE_HANDLE);

    // Advance past the release timeout and release the discarded replicas.
    EXPECT_GT(peer.ReleaseExpiredDiscardedReplicas(
                  std::chrono::system_clock::now() +
                  std::chrono::seconds(
                      master_config.put_start_release_timeout_sec + 5)),
              0u);

    // Put key_2 again, should success because the discarded replica has been
    // released.
    put_start_result = service_->PutStart(client_id, key_2, TenantId::Default(),
                                          slice_length, config);
    EXPECT_TRUE(put_start_result.has_value());
    replica_list = put_start_result.value();
    EXPECT_EQ(replica_list.size(), kReplicaCnt);
    for (size_t i = 0; i < kReplicaCnt; i++) {
        EXPECT_EQ(ReplicaStatus::PROCESSING, replica_list[i].status);
    }

    // Backdate key_2 past the release timeout, then restart the eviction thread
    // so the failing PutStart below exercises the asynchronous BatchEvict path
    // without racing the periodic DiscardExpiredProcessingReplicas pass.
    ASSERT_TRUE(peer.SetPutStartTimeForTesting(
        TenantId::Default(), key_2,
        std::chrono::system_clock::now() -
            std::chrono::seconds(master_config.put_start_release_timeout_sec +
                                 5)));
    MasterServiceTestPeer::NeedMemEviction(*service_).store(
        false, std::memory_order_relaxed);
    MasterServiceTestPeer::StartEvictionForTesting(*service_);

    // Put key_2 again, should fail because eviction has not been triggered. And
    // this PutStart should trigger the eviction. Only BatchEvict moves the
    // eviction attempt counter, so take the baseline before the trigger: the
    // eviction thread polls every 10 ms, and sampling after the failing
    // PutStart could race a completed BatchEvict and wait for a second one
    // that never comes.
    const int64_t eviction_attempts_before =
        MasterMetricManager::instance().get_mem_eviction_attempts();
    put_start_result = service_->PutStart(client_id, key_2, TenantId::Default(),
                                          slice_length, config);
    EXPECT_FALSE(put_start_result.has_value());
    EXPECT_EQ(put_start_result.error(), ErrorCode::NO_AVAILABLE_HANDLE);

    // The failed PutStart above sets need_mem_eviction_, and the eviction
    // thread answers with an asynchronous BatchEvict. Polling PutStart alone
    // cannot distinguish that path from the periodic fallback, whereas the
    // periodic path never touches the attempt counter.
    WaitUntil([&] {
        return MasterMetricManager::instance().get_mem_eviction_attempts() >
               eviction_attempts_before;
    });
    put_start_result = service_->PutStart(client_id, key_2, TenantId::Default(),
                                          slice_length, config);
    ASSERT_TRUE(put_start_result.has_value())
        << toString(put_start_result.error());
    replica_list = put_start_result.value();
    EXPECT_EQ(replica_list.size(), kReplicaCnt);
    for (size_t i = 0; i < kReplicaCnt; i++) {
        EXPECT_EQ(ReplicaStatus::PROCESSING, replica_list[i].status);
    }

    // Complete key_2.
    put_end_result = service_->PutEnd(client_id, key_2, TenantId::Default(),
                                      ReplicaType::MEMORY);
    EXPECT_TRUE(put_end_result.has_value());
}

TEST_F(MasterServiceTest, TenantTasksCarryTenantInPayload) {
    const TenantId tenant_id("tenant_for_async_task");
    auto service = std::make_unique<MasterService>(
        MakeStrictTenantConfig({tenant_id.value()}));
    const auto ctx0 = PrepareSimpleSegment(*service, "segment_0", 0x300000000,
                                           kDefaultSegmentSize);
    [[maybe_unused]] const auto ctx1 = PrepareSimpleSegment(
        *service, "segment_1", 0x400000000, kDefaultSegmentSize);

    const UUID put_client_id = generate_uuid();
    const std::string key = "tenant_task_key";

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_0";

    ASSERT_TRUE(service
                    ->PutStart(put_client_id, key, tenant_id,
                               /*slice_length=*/1024, config)
                    .has_value());
    ASSERT_TRUE(
        service->PutEnd(put_client_id, key, tenant_id, ReplicaType::MEMORY)
            .has_value());

    auto copy_task_id = service->CreateCopyTask(key, tenant_id, {"segment_1"});
    ASSERT_TRUE(copy_task_id.has_value());
    auto move_task_id =
        service->CreateMoveTask(key, tenant_id, "segment_0", "segment_1");
    ASSERT_TRUE(move_task_id.has_value());

    auto fetched = service->FetchTasks(ctx0.client_id, /*batch_size=*/16);
    ASSERT_TRUE(fetched.has_value());
    ASSERT_EQ(fetched->size(), 2u);

    bool saw_copy = false;
    bool saw_move = false;
    for (const auto& assignment : *fetched) {
        if (assignment.id == copy_task_id.value()) {
            ReplicaCopyPayload payload;
            struct_json::from_json(payload, assignment.payload);
            EXPECT_EQ(payload.tenant_id, tenant_id.value());
            EXPECT_EQ(payload.key, key);
            saw_copy = true;
        } else if (assignment.id == move_task_id.value()) {
            ReplicaMovePayload payload;
            struct_json::from_json(payload, assignment.payload);
            EXPECT_EQ(payload.tenant_id, tenant_id.value());
            EXPECT_EQ(payload.key, key);
            saw_move = true;
        }
    }
    EXPECT_TRUE(saw_copy);
    EXPECT_TRUE(saw_move);
}

TEST_F(MasterServiceTest, LegacyTaskPayloadDefaultsTenant) {
    ReplicaCopyPayload copy_payload;
    struct_json::from_json(
        copy_payload,
        R"({"key":"legacy_copy_key","source":"segment_0","targets":["segment_1"]})");
    EXPECT_EQ(copy_payload.tenant_id, TenantId::kDefaultValue);
    EXPECT_EQ(copy_payload.key, "legacy_copy_key");
    EXPECT_EQ(copy_payload.source, "segment_0");
    ASSERT_EQ(copy_payload.targets.size(), 1u);
    EXPECT_EQ(copy_payload.targets[0], "segment_1");

    ReplicaMovePayload move_payload;
    struct_json::from_json(
        move_payload,
        R"({"key":"legacy_move_key","source":"segment_0","target":"segment_1"})");
    EXPECT_EQ(move_payload.tenant_id, TenantId::kDefaultValue);
    EXPECT_EQ(move_payload.key, "legacy_move_key");
    EXPECT_EQ(move_payload.source, "segment_0");
    EXPECT_EQ(move_payload.target, "segment_1");
}

TEST_F(MasterServiceTest, DrainCapacityRetryFieldsAreWireCompatible) {
    struct LegacyAssignment {
        UUID id;
        TaskType type;
        std::string payload;
        int64_t created_at_ms_epoch;
        uint32_t max_retry_attempts;
    };
    struct LegacyCompletion {
        UUID id;
        TaskStatus status;
        std::string message;
    };

    const UUID id = generate_uuid();
    const std::vector<LegacyAssignment> legacy_assignments{
        {id, TaskType::REPLICA_MOVE, "{}", 0, 10}};
    auto assignments = struct_pack::deserialize<std::vector<TaskAssignment>>(
        struct_pack::serialize(legacy_assignments));
    ASSERT_TRUE(assignments);
    ASSERT_EQ(assignments->size(), 1u);
    EXPECT_FALSE(assignments->front().retry_capacity_on_master);
    assignments->front().retry_capacity_on_master = true;
    auto old_assignments =
        struct_pack::deserialize<std::vector<LegacyAssignment>>(
            struct_pack::serialize(*assignments));
    ASSERT_TRUE(old_assignments);
    ASSERT_EQ(old_assignments->size(), 1u);
    EXPECT_EQ(old_assignments->front().id, id);
    EXPECT_EQ(old_assignments->front().max_retry_attempts, 10u);

    const LegacyCompletion legacy_completion{id, TaskStatus::FAILED,
                                             "allocation failed"};
    auto completion = struct_pack::deserialize<TaskCompleteRequest>(
        struct_pack::serialize(legacy_completion));
    ASSERT_TRUE(completion);
    EXPECT_FALSE(completion->target_allocation_failed);
    completion->target_allocation_failed = true;
    auto old_completion = struct_pack::deserialize<LegacyCompletion>(
        struct_pack::serialize(*completion));
    ASSERT_TRUE(old_completion);
    EXPECT_EQ(old_completion->id, id);
    EXPECT_EQ(old_completion->status, TaskStatus::FAILED);
    EXPECT_EQ(old_completion->message, legacy_completion.message);
}

TEST_F(MasterServiceTest,
       CreateDrainJobMarksSegmentDrainingAndSkipsAllocation) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service_ = std::make_unique<MasterService>(service_config);

    const auto ctx0 = PrepareSimpleSegment(*service_, "segment_0", 0x300000000,
                                           kDefaultSegmentSize);
    [[maybe_unused]] const auto ctx1 = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);

    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    request.max_concurrency = 1;

    auto job_id = service_->CreateDrainJob(request);
    ASSERT_TRUE(job_id.has_value());

    auto segment_status = service_->QuerySegmentStatus("segment_0");
    ASSERT_TRUE(segment_status.has_value());
    EXPECT_EQ(segment_status.value(), SegmentStatus::DRAINING);

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "segment_0";

    auto put_result =
        service_->PutStart(ctx0.client_id, "drain_skip_allocation_key",
                           TenantId::Default(), 1024, config);
    ASSERT_TRUE(put_result.has_value());
    ASSERT_EQ(put_result->size(), 1u);
    EXPECT_EQ(put_result->front()
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "segment_1");
    ASSERT_TRUE(service_
                    ->PutEnd(ctx0.client_id, "drain_skip_allocation_key",
                             TenantId::Default(), ReplicaType::MEMORY)
                    .has_value());
}

TEST_F(MasterServiceTest, DrainJobMovesHardPinnedObjectAndConvergesToDrained) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service_ = std::make_unique<MasterService>(service_config);

    const auto ctx0 = PrepareSimpleSegment(*service_, "segment_0", 0x300000000,
                                           kDefaultSegmentSize);
    [[maybe_unused]] const auto ctx1 = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);

    const std::string key = "hard-pinned-drain-key";
    ReplicateConfig replica_config;
    replica_config.replica_num = 1;
    replica_config.preferred_segments = {"segment_0"};
    replica_config.with_hard_pin = true;
    PutCompletedObject(*service_, generate_uuid(), key, replica_config);

    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    request.max_concurrency = 1;

    auto job_id = service_->CreateDrainJob(request);
    ASSERT_TRUE(job_id.has_value());

    WaitUntil(
        [&] { return ExecutePendingMoveTasks(*service_, ctx0.client_id); });

    WaitUntil([&] {
        auto query = service_->QueryDrainJob(job_id.value());
        return query.has_value() && query->status == JobStatus::SUCCEEDED;
    });

    auto query = service_->QueryDrainJob(job_id.value());
    ASSERT_TRUE(query.has_value());
    EXPECT_EQ(query->status, JobStatus::SUCCEEDED);
    EXPECT_EQ(query->active_units, 0u);
    EXPECT_EQ(query->succeeded_units, 1u);

    auto segment_status = service_->QuerySegmentStatus("segment_0");
    ASSERT_TRUE(segment_status.has_value());
    EXPECT_EQ(segment_status.value(), SegmentStatus::DRAINED);

    auto replicas = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(replicas.has_value());
    ASSERT_EQ(replicas->replicas.size(), 1u);
    EXPECT_EQ(replicas->replicas.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "segment_1");

    MasterServiceTestPeer::MetadataAccessorRO accessor(
        service_.get(),
        MasterServiceTestPeer::ObjectIdentity{TenantId::Default(), key});
    ASSERT_TRUE(accessor.Exists());
    EXPECT_TRUE(accessor.Get().IsHardPinned());
}

TEST_F(MasterServiceTest, FailedMoveKeepsTheSourceAndSerializesUpsert) {
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(10000).build();
    auto service = std::make_unique<MasterService>(config);
    const auto source = PrepareSimpleSegment(*service, "move_source");
    PrepareSimpleSegment(*service, "move_target",
                         kDefaultSegmentBase + kDefaultSegmentSize);
    const auto tenant = TenantId::Default();
    const auto key =
        PutObjectOnSegment(*service, source.client_id, "move_source");
    ReplicateConfig placement;
    placement.replica_num = 1;
    placement.preferred_segment = "move_source";

    auto upsert =
        service->UpsertStart(source.client_id, key, tenant, 1024, placement);
    ASSERT_TRUE(upsert);
    auto premature_move = service->MoveStart(source.client_id, key, tenant,
                                             "move_source", "move_target");
    ASSERT_FALSE(premature_move);
    EXPECT_EQ(premature_move.error(), ErrorCode::REPLICA_NOT_FOUND);
    ASSERT_TRUE(
        service->UpsertEnd(source.client_id, key, tenant, ReplicaType::MEMORY));

    auto before = service->GetReplicaList(key, tenant);
    ASSERT_TRUE(before);
    ASSERT_EQ(before->replicas.size(), 1u);
    const auto source_id = before->replicas.front().id;
    auto move = service->MoveStart(source.client_id, key, tenant, "move_source",
                                   "move_target");
    ASSERT_TRUE(move);
    ASSERT_TRUE(move->target);

    auto concurrent_upsert =
        service->UpsertStart(source.client_id, key, tenant, 1024, placement);
    ASSERT_FALSE(concurrent_upsert);
    EXPECT_EQ(concurrent_upsert.error(),
              ErrorCode::OBJECT_HAS_REPLICATION_TASK);

    auto during = service->GetReplicaList(key, tenant);
    ASSERT_TRUE(during);
    ASSERT_EQ(during->replicas.size(), 1u);
    EXPECT_EQ(during->replicas.front().id, source_id);
    ASSERT_TRUE(service->MoveRevoke(source.client_id, key, tenant));

    auto after = service->GetReplicaList(key, tenant);
    ASSERT_TRUE(after);
    ASSERT_EQ(after->replicas.size(), 1u);
    EXPECT_EQ(after->replicas.front().id, source_id);
    MasterMetricManager::instance().project_storage_usage(
        service->GetStorageUsageSnapshot());
    EXPECT_GT(MasterMetricManager::instance().get_segment_allocated_mem_size(
                  "move_source"),
              0);
    EXPECT_EQ(MasterMetricManager::instance().get_segment_allocated_mem_size(
                  "move_target"),
              0);
}

TEST_F(MasterServiceTest, DrainJobRechecksCandidatesAndDiscoversLateReplica) {
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    MasterService service(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);
    const auto source = PrepareSimpleSegment(service, "source", 0x300000000);
    const auto target = PrepareSimpleSegment(service, "target", 0x400000000);
    const auto first = PutObjectOnSegment(service, source.client_id, "source");
    const auto second = PutObjectOnSegment(service, source.client_id, "source");
    CreateDrainJobRequest request;
    request.segments = {"source"};
    request.target_segments = {"target"};
    request.max_concurrency = 1;
    auto job_id = service.CreateDrainJob(request);
    ASSERT_TRUE(job_id);
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    ASSERT_TRUE(ExecutePendingMoveTasks(service, source.client_id));

    const auto tenant = TenantId::Default();
    auto replica = service.GetReplicaList(first, tenant);
    ASSERT_TRUE(replica);
    ASSERT_EQ(replica->replicas.size(), 1u);
    const auto& endpoint = replica->replicas.front()
                               .get_memory_descriptor()
                               .buffer_descriptor.transport_endpoint_;
    const auto& queued = endpoint == "source" ? first : second;
    ASSERT_TRUE(service.Remove(queued, tenant, /*force=*/true));
    ReplicateConfig placement;
    placement.preferred_segments = {"target"};
    PutCompletedObject(service, target.client_id, queued, placement);

    // Model a source replica published after the discovery walk.
    {
        auto segments =
            MasterServiceTestPeer::GetSegmentPool(service).AcquireWriteAccess();
        ASSERT_EQ(segments.SetSegmentStatusByName("source", SegmentStatus::OK),
                  ErrorCode::OK);
    }
    const auto late = PutObjectOnSegment(service, source.client_id, "source");
    {
        auto segments =
            MasterServiceTestPeer::GetSegmentPool(service).AcquireWriteAccess();
        ASSERT_EQ(
            segments.SetSegmentStatusByName("source", SegmentStatus::DRAINING),
            ErrorCode::OK);
    }

    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    auto job = service.QueryDrainJob(*job_id);
    ASSERT_TRUE(job);
    EXPECT_EQ(job->active_units, 0);
    EXPECT_EQ(job->succeeded_units, 1);

    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    ASSERT_TRUE(ExecutePendingMoveTasks(service, source.client_id));
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    job = service.QueryDrainJob(*job_id);
    ASSERT_TRUE(job);
    EXPECT_EQ(job->status, JobStatus::SUCCEEDED);
    EXPECT_EQ(job->succeeded_units, 2);
    EXPECT_EQ(job->failed_units, 0);
    auto late_replica = service.GetReplicaList(late, tenant);
    ASSERT_TRUE(late_replica);
    ASSERT_EQ(late_replica->replicas.size(), 1u);
    EXPECT_EQ(late_replica->replicas.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "target");
}

TEST_F(MasterServiceTest, DrainJobRetriesCandidateAfterPutEnd) {
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    MasterService service(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);
    const auto source = PrepareSimpleSegment(service, "source", 0x300000000);
    PrepareSimpleSegment(service, "target", 0x400000000);
    const auto tenant = TenantId::Default();
    ReplicateConfig placement;
    placement.preferred_segments = {"source"};
    ASSERT_TRUE(
        service.PutStart(source.client_id, "writing", tenant, 1024, placement));

    CreateDrainJobRequest request;
    request.segments = {"source"};
    request.target_segments = {"target"};
    auto job_id = service.CreateDrainJob(request);
    ASSERT_TRUE(job_id);
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    auto job = service.QueryDrainJob(*job_id);
    ASSERT_TRUE(job);
    EXPECT_EQ(job->active_units, 0);
    EXPECT_EQ(job->blocked_units, 1);

    ASSERT_TRUE(service.PutEnd(source.client_id, "writing", tenant,
                               ReplicaType::MEMORY));
    WaitUntil([&] {
        MasterServiceTestPeer::RunDrainRoundForTesting(service);
        return ExecutePendingMoveTasks(service, source.client_id);
    });
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    job = service.QueryDrainJob(*job_id);
    ASSERT_TRUE(job);
    EXPECT_EQ(job->status, JobStatus::SUCCEEDED);
    EXPECT_EQ(job->succeeded_units, 1);
    EXPECT_EQ(job->blocked_units, 0);
}

TEST_F(MasterServiceTest, DrainJobFencesSameNameMountsUntilTheJobFinishes) {
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    MasterService service(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);
    const auto source_a = PrepareSimpleSegment(service, "a", 0x300000000);
    const auto source_b = PrepareSimpleSegment(service, "b", 0x400000000);
    PrepareSimpleSegment(service, "target", 0x500000000);
    PutObjectOnSegment(service, source_b.client_id, "b");

    CreateDrainJobRequest request;
    request.segments = {"a", "b"};
    request.target_segments = {"target"};
    request.max_concurrency = 1;
    auto job_id = service.CreateDrainJob(request);
    ASSERT_TRUE(job_id);

    const auto replacement = MakeSegment("a", 0x600000000);
    const auto replacement_client = generate_uuid();
    auto expect_mount_rejected = [&] {
        const auto mount =
            service.MountSegment(replacement, replacement_client);
        ASSERT_FALSE(mount);
        EXPECT_EQ(mount.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    };

    ASSERT_EQ(service.QuerySegmentStatus("a").value(), SegmentStatus::DRAINING);
    ASSERT_NO_FATAL_FAILURE(expect_mount_rejected());
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    ASSERT_EQ(service.QuerySegmentStatus("a").value(), SegmentStatus::DRAINED);
    ASSERT_NO_FATAL_FAILURE(expect_mount_rejected());

    ASSERT_TRUE(
        service.UnmountSegment(source_a.segment_id, source_a.client_id));
    ASSERT_NO_FATAL_FAILURE(expect_mount_rejected());
    const auto change_status = service.SetSegmentStatus("a", SegmentStatus::OK);
    ASSERT_FALSE(change_status);
    EXPECT_EQ(change_status.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    auto overlapping = request;
    overlapping.segments = {"a"};
    const auto duplicate = service.CreateDrainJob(overlapping);
    ASSERT_FALSE(duplicate);
    EXPECT_EQ(duplicate.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    ASSERT_TRUE(ExecutePendingMoveTasks(service, source_b.client_id));
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    ASSERT_EQ(service.QueryDrainJob(*job_id).value().status,
              JobStatus::SUCCEEDED);
    EXPECT_TRUE(service.MountSegment(replacement, replacement_client));
    EXPECT_EQ(service.QuerySegmentStatus("a").value(), SegmentStatus::OK);
}

TEST_F(MasterServiceTest,
       DrainJobReusesCandidatesForPreexistingSameNameMounts) {
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    MasterService service(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);
    const auto first = PrepareSimpleSegment(service, "source", 0x300000000);
    PutObjectOnSegment(service, first.client_id, "source");
    PutObjectOnSegment(service, first.client_id, "source");
    // Update the name index after both objects have been allocated on first.
    const auto second = PrepareSimpleSegment(service, "source", 0x400000000);
    PrepareSimpleSegment(service, "target", 0x500000000);

    CreateDrainJobRequest request;
    request.segments = {"source"};
    request.target_segments = {"target"};
    request.max_concurrency = 1;
    auto job_id = service.CreateDrainJob(request);
    ASSERT_TRUE(job_id);

    auto& unrelated = MasterServiceTestPeer::Namespaces(service).GetOrCreate(
        TenantId("unrelated-tenant"));
    const auto run_with_busy_key = [&](std::chrono::milliseconds timeout) {
        std::promise<void> round_started;
        auto started = round_started.get_future();
        std::future<void> round;
        std::future_status status;
        {
            auto write = unrelated.objects.WriteKey("unpublished");
            round = std::async(std::launch::async, [&] {
                round_started.set_value();
                MasterServiceTestPeer::RunDrainRoundForTesting(service);
            });
            started.get();
            status = round.wait_for(timeout);
        }
        round.get();
        return status;
    };

    // Discovery includes a first write that has not published an object.
    EXPECT_EQ(run_with_busy_key(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    ASSERT_TRUE(ExecutePendingMoveTasks(service, first.client_id));

    // With a ready candidate and a free slot, the round skips discovery.
    EXPECT_EQ(run_with_busy_key(std::chrono::seconds(2)),
              std::future_status::ready);
    ASSERT_TRUE(ExecutePendingMoveTasks(service, first.client_id));
    MasterServiceTestPeer::RunDrainRoundForTesting(service);

    auto job = service.QueryDrainJob(*job_id);
    ASSERT_TRUE(job);
    EXPECT_EQ(job->status, JobStatus::SUCCEEDED);
    EXPECT_EQ(job->succeeded_units, 2u);
    {
        auto segments =
            MasterServiceTestPeer::GetSegmentPool(service).AcquireReadAccess();
        for (const auto& id : {first.segment_id, second.segment_id}) {
            const auto* mounted = segments.Catalog().Find(id);
            ASSERT_NE(mounted, nullptr);
            EXPECT_EQ(mounted->status, SegmentStatus::DRAINED);
        }
    }
}

TEST_F(MasterServiceTest, DrainJobWaitsForReclamationOnEarlierRegistration) {
    MasterService service;
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);
    const auto first = PrepareSimpleSegment(service, "source", 0x300000000);
    PrepareSimpleSegment(service, "source", 0x400000000);
    PrepareSimpleSegment(service, "target", 0x500000000);

    // An earlier mount can still hold a detached buffer with no metadata.
    std::unique_ptr<AllocatedBuffer> buffer;
    {
        auto segments =
            MasterServiceTestPeer::GetSegmentPool(service).AcquireReadAccess();
        auto allocator = segments.GetAllocator(first.segment_id);
        ASSERT_TRUE(allocator);
        buffer = allocator->allocate(1024);
        ASSERT_TRUE(buffer);
    }

    CreateDrainJobRequest request;
    request.segments = {"source"};
    request.target_segments = {"target"};
    auto job_id = service.CreateDrainJob(request);
    ASSERT_TRUE(job_id);
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    EXPECT_EQ(service.QueryDrainJob(*job_id).value().status,
              JobStatus::RUNNING);
    EXPECT_EQ(service.QuerySegmentStatus("source").value(),
              SegmentStatus::DRAINING);

    buffer.reset();
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    EXPECT_EQ(service.QueryDrainJob(*job_id).value().status,
              JobStatus::SUCCEEDED);
    EXPECT_EQ(service.QuerySegmentStatus("source").value(),
              SegmentStatus::DRAINED);
}

TEST_F(MasterServiceTest, DrainJobFinishesSourceWhileOtherTaskIsOutstanding) {
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    MasterService service(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);
    const auto source_a = PrepareSimpleSegment(service, "a", 0x300000000);
    const auto source_b = PrepareSimpleSegment(service, "b", 0x400000000);
    PrepareSimpleSegment(service, "target", 0x500000000);
    PutObjectOnSegment(service, source_a.client_id, "a");
    PutObjectOnSegment(service, source_b.client_id, "b");

    CreateDrainJobRequest request;
    request.segments = {"a", "b"};
    request.target_segments = {"target"};
    request.max_concurrency = 2;
    auto job_id = service.CreateDrainJob(request);
    ASSERT_TRUE(job_id);
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    ASSERT_TRUE(ExecutePendingMoveTasks(service, source_a.client_id));
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    EXPECT_EQ(service.QuerySegmentStatus("a").value(), SegmentStatus::DRAINED);
    EXPECT_EQ(service.QuerySegmentStatus("b").value(), SegmentStatus::DRAINING);
    auto job = service.QueryDrainJob(*job_id);
    ASSERT_TRUE(job);
    EXPECT_EQ(job->active_units, 1);

    ASSERT_TRUE(ExecutePendingMoveTasks(service, source_b.client_id));
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    job = service.QueryDrainJob(*job_id);
    ASSERT_TRUE(job);
    EXPECT_EQ(job->status, JobStatus::SUCCEEDED);
    EXPECT_EQ(job->succeeded_units, 2);
}

// Drain plans and completes one tenant at a time: the segment counts as
// drained only once every tenant's object under the same user key has left
// it.
TEST_F(MasterServiceTest, DrainJobSkipsTargetWithInsufficientFreeBytes) {
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    MasterService service(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);

    constexpr size_t kSmallCapacity = 4 * 1024 * 1024;
    constexpr size_t kObjectSize = 2 * kSmallCapacity;
    const auto source = PrepareSimpleSegment(service, "source", 0x300000000);
    PrepareSimpleSegment(service, "small", 0x400000000, kSmallCapacity);
    const auto target = PrepareSimpleSegment(service, "large", 0x500000000,
                                             kSmallCapacity + kObjectSize);
    const auto key =
        PutObjectOnSegment(service, source.client_id, "source", kObjectSize);
    PutObjectOnSegment(service, target.client_id, "large", kSmallCapacity);
    const auto usage = service.QuerySegments("large");
    ASSERT_TRUE(usage);
    ASSERT_EQ(usage->first, kSmallCapacity);
    ASSERT_EQ(usage->second - usage->first, kObjectSize);

    CreateDrainJobRequest request;
    request.segments = {"source"};
    request.target_segments = {"small", "large"};
    request.max_concurrency = 1;
    ASSERT_TRUE(service.CreateDrainJob(request));
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    ASSERT_TRUE(ExecutePendingMoveTasks(service, source.client_id));

    const auto replicas = service.GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(replicas);
    ASSERT_EQ(replicas->replicas.size(), 1u);
    EXPECT_EQ(replicas->replicas.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "large");
}

TEST_F(MasterServiceTest, DrainJobRetriesAfterTargetCapacityIsFreed) {
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    MasterService service(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);

    constexpr size_t kTargetCapacity = 4 * 1024 * 1024;
    const auto source = PrepareSimpleSegment(service, "source", 0x300000000);
    const auto target =
        PrepareSimpleSegment(service, "target", 0x400000000, kTargetCapacity);
    PutObjectOnSegment(service, source.client_id, "source");
    const auto filler = PutObjectOnSegment(service, target.client_id, "target",
                                           kTargetCapacity);

    CreateDrainJobRequest request;
    request.segments = {"source"};
    request.target_segments = {"target"};
    request.max_concurrency = 1;
    const auto job_id = service.CreateDrainJob(request);
    ASSERT_TRUE(job_id);
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    const auto job = service.QueryDrainJob(*job_id);
    ASSERT_TRUE(job);
    EXPECT_EQ(job->blocked_units, 1u);
    EXPECT_EQ(job->active_units, 0u);
    EXPECT_EQ(job->failed_units, 0u);

    ASSERT_TRUE(service.Remove(filler, TenantId::Default(), /*force=*/true));
    WaitUntil([&] {
        MasterServiceTestPeer::RunDrainRoundForTesting(service);
        return ExecutePendingMoveTasks(service, source.client_id);
    });
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    const auto finished = service.QueryDrainJob(*job_id);
    ASSERT_TRUE(finished);
    EXPECT_EQ(finished->status, JobStatus::SUCCEEDED);
    EXPECT_EQ(finished->succeeded_units, 1u);
}

TEST_F(MasterServiceTest, DrainJobTriesOtherTargetsBeforeWaitingForCapacity) {
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    MasterService service(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);

    constexpr size_t kTargetCapacity = 4 * 1024 * 1024;
    const auto source = PrepareSimpleSegment(service, "source", 0x300000000);
    const auto target_a =
        PrepareSimpleSegment(service, "target_a", 0x400000000, kTargetCapacity);
    const auto target_b =
        PrepareSimpleSegment(service, "target_b", 0x500000000, kTargetCapacity);
    const auto key = PutObjectOnSegment(service, source.client_id, "source");
    const auto tenant = TenantId::Default();

    CreateDrainJobRequest request;
    request.segments = {"source"};
    request.target_segments = {"target_a", "target_b"};
    request.max_concurrency = 1;
    const auto job_id = service.CreateDrainJob(request);
    ASSERT_TRUE(job_id);

    const auto fail_move = [&](const std::string& target, const UUID& owner) {
        MasterServiceTestPeer::RunDrainRoundForTesting(service);
        auto assignments = service.FetchTasks(source.client_id, 1);
        ASSERT_TRUE(assignments);
        ASSERT_EQ(assignments->size(), 1u);
        const auto& assignment = assignments->front();
        ASSERT_TRUE(assignment.retry_capacity_on_master.value_or(false));
        ReplicaMovePayload payload;
        struct_json::from_json(payload, assignment.payload);
        ASSERT_EQ(payload.key, key);
        ASSERT_EQ(payload.target, target);

        const auto filler =
            PutObjectOnSegment(service, owner, target, kTargetCapacity);
        const auto move =
            service.MoveStart(source.client_id, key, tenant, "source", target);
        ASSERT_FALSE(move);
        ASSERT_EQ(move.error(), ErrorCode::NO_AVAILABLE_HANDLE);
        TaskCompleteRequest completion;
        completion.id = assignment.id;
        completion.status = TaskStatus::FAILED;
        completion.target_allocation_failed = true;
        ASSERT_TRUE(service.MarkTaskToComplete(source.client_id, completion));
        // Make the failed target eligible again in the capacity snapshot.
        ASSERT_TRUE(service.Remove(filler, tenant, /*force=*/true));
    };
    ASSERT_NO_FATAL_FAILURE(fail_move("target_a", target_a.client_id));
    ASSERT_NO_FATAL_FAILURE(fail_move("target_b", target_b.client_id));

    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    const auto blocked = service.QueryDrainJob(*job_id);
    ASSERT_TRUE(blocked);
    EXPECT_EQ(blocked->status, JobStatus::RUNNING);
    EXPECT_EQ(blocked->active_units, 0u);
    EXPECT_EQ(blocked->blocked_units, 1u);
    EXPECT_EQ(blocked->failed_units, 0u);

    const auto replicas = service.GetReplicaList(key, tenant);
    ASSERT_TRUE(replicas);
    ASSERT_EQ(replicas->replicas.size(), 1u);
    EXPECT_EQ(replicas->replicas.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "source");

    WaitUntil([&] {
        MasterServiceTestPeer::RunDrainRoundForTesting(service);
        return ExecutePendingMoveTasks(service, source.client_id);
    });
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    const auto finished = service.QueryDrainJob(*job_id);
    ASSERT_TRUE(finished);
    EXPECT_EQ(finished->status, JobStatus::SUCCEEDED);
    EXPECT_EQ(finished->succeeded_units, 1u);
    EXPECT_EQ(finished->failed_units, 0u);
}

TEST_F(MasterServiceTest, DrainJobMovesObjectsOfEveryTenant) {
    const TenantId tenant_a("drain_tenant_a");
    const TenantId tenant_b("drain_tenant_b");
    auto service_config =
        MakeStrictTenantConfig({tenant_a.value(), tenant_b.value()});
    service_config.default_kv_lease_ttl = 0;
    auto service_ = std::make_unique<MasterService>(service_config);

    const auto ctx0 = PrepareSimpleSegment(*service_, "segment_0", 0x300000000,
                                           kDefaultSegmentSize);
    [[maybe_unused]] const auto ctx1 = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {"segment_0"};
    const std::string key = "drain_shared_key";
    for (const auto& tenant_id : {tenant_a, tenant_b}) {
        PutCompletedObject(*service_, generate_uuid(), key, tenant_id, config);
    }

    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    request.max_concurrency = 2;

    auto job_id = service_->CreateDrainJob(request);
    ASSERT_TRUE(job_id.has_value());

    WaitUntil(
        [&] {
            (void)ExecutePendingMoveTasks(*service_, ctx0.client_id);
            auto query = service_->QueryDrainJob(job_id.value());
            return query.has_value() && query->status == JobStatus::SUCCEEDED;
        },
        std::chrono::seconds(10));

    auto query = service_->QueryDrainJob(job_id.value());
    ASSERT_TRUE(query.has_value());
    EXPECT_EQ(query->succeeded_units, 2u);

    auto segment_status = service_->QuerySegmentStatus("segment_0");
    ASSERT_TRUE(segment_status.has_value());
    EXPECT_EQ(segment_status.value(), SegmentStatus::DRAINED);

    for (const auto& tenant_id : {tenant_a, tenant_b}) {
        auto replicas = service_->GetReplicaList(key, tenant_id);
        ASSERT_TRUE(replicas.has_value()) << "tenant=" << tenant_id;
        ASSERT_EQ(1u, replicas->replicas.size()) << "tenant=" << tenant_id;
        EXPECT_EQ("segment_1", replicas->replicas[0]
                                   .get_memory_descriptor()
                                   .buffer_descriptor.transport_endpoint_)
            << "tenant=" << tenant_id;
    }
}

TEST_F(MasterServiceTest, MnnvlDrainSelectsOnlySameFabricAndConverges) {
    for (bool explicit_targets : {true, false}) {
        SCOPED_TRACE(explicit_targets);
        MasterServiceConfig service_config;
        service_config.memory_allocator = BufferAllocatorType::OFFSET;
        service_config.default_kv_lease_ttl = 0;
        MasterService service(service_config);
        const auto client_id = generate_uuid();
        size_t index = 0;
        auto mount = [&](const std::string& name, const std::string& domain,
                         const std::string& protocol) {
            auto segment = MakeSegment(
                name, kDefaultSegmentBase + index * kDefaultSegmentSize);
            segment.te_endpoint =
                "10.0.0." + std::to_string(++index) + ":18060";
            segment.protocol = protocol;
            if (protocol == "mnnvl")
                segment.physical_placement =
                    PhysicalPlacement{domain, "rack1", name, 3, 0};
            EXPECT_TRUE(service.MountSegment(segment, client_id));
        };
        mount("source", "fabric-a", "mnnvl");
        mount("target", "fabric-a", "mnnvl");
        mount("foreign", "fabric-b", "mnnvl");
        mount("tcp", "", "tcp");
        ReplicateConfig config;
        config.fabric_domain = "fabric-a";
        config.preferred_segments = {"source"};
        const std::string key = "fabric-drain-key";
        ASSERT_NO_FATAL_FAILURE(
            PutCompletedObject(service, client_id, key, config));
        // Make the compatible target busier than the incompatible candidates.
        // Automatic selection must filter by fabric before comparing load.
        config.preferred_segments = {"target"};
        ASSERT_NO_FATAL_FAILURE(
            PutCompletedObject(service, client_id, "target-load", config));

        CreateDrainJobRequest request;
        request.segments = {"source"};
        if (explicit_targets)
            request.target_segments = {"foreign", "tcp", "target"};
        request.max_concurrency = 1;
        auto job_id = service.CreateDrainJob(request);
        ASSERT_TRUE(job_id);
        {
            auto access = MasterServiceTestPeer::GetSegmentPool(service)
                              .AcquireReadAccess();
            EXPECT_FALSE(access.IsMemorySegmentAllocatable("source"));
        }

        auto fetched = service.FetchTasks(client_id, 16);
        WaitUntil([&] {
            if (fetched && !fetched->empty()) return true;
            fetched = service.FetchTasks(client_id, 16);
            return fetched && !fetched->empty();
        });
        ASSERT_TRUE(fetched);
        ASSERT_EQ(fetched->size(), 1u);
        const auto& assignment = fetched->front();
        ASSERT_EQ(assignment.type, TaskType::REPLICA_MOVE);
        ReplicaMovePayload payload;
        struct_json::from_json(payload, assignment.payload);
        EXPECT_EQ(payload.key, key);
        EXPECT_EQ(payload.source, "source");
        ASSERT_EQ(payload.target, "target");
        const TenantId tenant_id(payload.tenant_id);
        ASSERT_TRUE(tenant_id.IsValid());
        ASSERT_TRUE(service.MoveStart(client_id, payload.key, tenant_id,
                                      payload.source, payload.target));
        ASSERT_TRUE(service.MoveEnd(client_id, payload.key, tenant_id));
        TaskCompleteRequest complete;
        complete.id = assignment.id;
        complete.status = TaskStatus::SUCCESS;
        complete.message = "move_done";
        ASSERT_TRUE(service.MarkTaskToComplete(client_id, complete));
        WaitUntil([&] {
            auto job = service.QueryDrainJob(*job_id);
            return job && job->status == JobStatus::SUCCEEDED;
        });
        auto job = service.QueryDrainJob(*job_id);
        ASSERT_TRUE(job);
        EXPECT_EQ(job->status, JobStatus::SUCCEEDED);
        EXPECT_EQ(job->active_units, 0u);
        EXPECT_EQ(job->succeeded_units, 1u);
        auto status = service.QuerySegmentStatus("source");
        ASSERT_TRUE(status);
        EXPECT_EQ(*status, SegmentStatus::DRAINED);
        auto replicas = service.GetReplicaList(key, TenantId::Default());
        ASSERT_TRUE(replicas);
        ASSERT_EQ(replicas->replicas.size(), 1u);
        EXPECT_EQ(replicas->replicas.front()
                      .get_memory_descriptor()
                      .buffer_descriptor.transport_endpoint_,
                  "10.0.0.2:18060");
    }
}

TEST_F(MasterServiceTest, CancelDrainJobRestoresSegmentStatus) {
    auto service_ = std::make_unique<MasterService>();

    [[maybe_unused]] const auto ctx0 = PrepareSimpleSegment(
        *service_, "segment_0", 0x300000000, kDefaultSegmentSize);
    [[maybe_unused]] const auto ctx1 = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);

    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    request.max_concurrency = 1;

    auto job_id = service_->CreateDrainJob(request);
    ASSERT_TRUE(job_id.has_value());

    auto draining_status = service_->QuerySegmentStatus("segment_0");
    ASSERT_TRUE(draining_status.has_value());
    EXPECT_EQ(draining_status.value(), SegmentStatus::DRAINING);

    auto cancel_result = service_->CancelDrainJob(job_id.value());
    ASSERT_TRUE(cancel_result.has_value());

    auto job = service_->QueryDrainJob(job_id.value());
    ASSERT_TRUE(job.has_value());
    EXPECT_EQ(job->status, JobStatus::CANCELED);

    auto restored_status = service_->QuerySegmentStatus("segment_0");
    ASSERT_TRUE(restored_status.has_value());
    EXPECT_EQ(restored_status.value(), SegmentStatus::OK);
}

TEST_F(MasterServiceTest, DrainJobTimeoutWaitsForMoveAndCanResume) {
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service_ = std::make_unique<MasterService>(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(*service_);
    const auto source = PrepareSimpleSegment(*service_, "segment_0",
                                             0x300000000, kDefaultSegmentSize);
    [[maybe_unused]] const auto target = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);
    std::vector<std::string> keys;
    for (int i = 0; i < 3; ++i) {
        keys.push_back(
            PutObjectOnSegment(*service_, generate_uuid(), "segment_0"));
    }
    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    request.max_concurrency = 2;
    auto first = service_->CreateTimedDrainJob(request, 60000);
    ASSERT_TRUE(first);

    MasterServiceTestPeer::RunDrainRoundForTesting(*service_);
    auto job = service_->QueryDrainJob(*first);
    ASSERT_TRUE(job);
    ASSERT_EQ(job->active_units, 2u);
    auto fetched = service_->FetchTasks(source.client_id, 1);
    ASSERT_TRUE(fetched);
    ASSERT_EQ(fetched->size(), 1u);
    const auto assignment = fetched->front();
    ReplicaMovePayload payload;
    struct_json::from_json(payload, assignment.payload);
    ASSERT_TRUE(service_->MoveStart(source.client_id, payload.key,
                                    TenantId(payload.tenant_id), payload.source,
                                    payload.target));

    MasterServiceTestPeer::TriggerDrainJobTimeoutForTesting(*service_, *first);
    job = service_->QueryDrainJob(*first);
    ASSERT_TRUE(job);
    EXPECT_EQ(job->status, JobStatus::CANCELING);
    EXPECT_EQ(job->active_units, 1u);  // The other pending task was canceled.
    EXPECT_EQ(service_->QuerySegmentStatus("segment_0").value(),
              SegmentStatus::DRAINING);
    auto cancellation =
        service_->IsTaskCancellationRequested(source.client_id, assignment.id);
    ASSERT_TRUE(cancellation);
    EXPECT_TRUE(*cancellation);
    auto overlapping = service_->CreateDrainJob(request);
    ASSERT_FALSE(overlapping);
    EXPECT_EQ(overlapping.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    // A user cancellation after the deadline must not overwrite the reason.
    ASSERT_TRUE(service_->CancelDrainJob(*first));

    // A move that committed concurrently with the deadline stays successful.
    ASSERT_TRUE(service_->MoveEnd(source.client_id, payload.key,
                                  TenantId(payload.tenant_id)));
    TaskCompleteRequest completion;
    completion.id = assignment.id;
    completion.status = TaskStatus::SUCCESS;
    ASSERT_TRUE(service_->MarkTaskToComplete(source.client_id, completion));
    MasterServiceTestPeer::RunDrainRoundForTesting(*service_);
    job = service_->QueryDrainJob(*first);
    ASSERT_TRUE(job);
    EXPECT_EQ(job->status, JobStatus::TIMED_OUT);
    EXPECT_EQ(job->active_units, 0u);
    EXPECT_EQ(job->succeeded_units, 1u);
    EXPECT_EQ(service_->QuerySegmentStatus("segment_0").value(),
              SegmentStatus::DRAINING);
    DrainJobListRequest filter;
    filter.status = JobStatus::TIMED_OUT;
    auto page = service_->ListDrainJobs(filter);
    ASSERT_TRUE(page);
    ASSERT_EQ(page->jobs.size(), 1u);
    EXPECT_EQ(page->jobs.front().id, *first);

    auto retry = service_->CreateDrainJob(request);
    ASSERT_TRUE(retry);
    EXPECT_NE(*retry, *first);
    for (int round = 0; round < 8; ++round) {
        MasterServiceTestPeer::RunDrainRoundForTesting(*service_);
        auto result = service_->QueryDrainJob(*retry);
        if (result && result->status == JobStatus::SUCCEEDED) {
            break;
        }
        (void)ExecutePendingMoveTasks(*service_, source.client_id);
    }
    EXPECT_EQ(service_->QueryDrainJob(*retry)->status, JobStatus::SUCCEEDED);
    EXPECT_EQ(service_->QueryDrainJob(*first)->status, JobStatus::TIMED_OUT);
    EXPECT_EQ(service_->QueryDrainJob(*retry)->succeeded_units, 2u);
    EXPECT_EQ(service_->QuerySegmentStatus("segment_0").value(),
              SegmentStatus::DRAINED);
    for (const auto& key : keys) {
        auto replicas = service_->GetReplicaList(key, TenantId::Default());
        ASSERT_TRUE(replicas);
        ASSERT_EQ(replicas->replicas.size(), 1u);
        EXPECT_EQ(replicas->replicas.front()
                      .get_memory_descriptor()
                      .buffer_descriptor.transport_endpoint_,
                  "segment_1");
    }
}

TEST_F(MasterServiceTest, DrainJobTimeoutPreservesPartiallyDrainedSources) {
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service_ = std::make_unique<MasterService>(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(*service_);
    [[maybe_unused]] const auto source_a = PrepareSimpleSegment(
        *service_, "segment_0", 0x300000000, kDefaultSegmentSize);
    [[maybe_unused]] const auto source_b = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);
    [[maybe_unused]] const auto target = PrepareSimpleSegment(
        *service_, "segment_2", 0x500000000, kDefaultSegmentSize);
    // Leave the move pending so segment_1 still has data at the deadline.
    PutObjectOnSegment(*service_, generate_uuid(), "segment_1");
    CreateDrainJobRequest request;
    request.segments = {"segment_0", "segment_1"};
    request.target_segments = {"segment_2"};
    auto job_id = service_->CreateTimedDrainJob(request, 60000);
    ASSERT_TRUE(job_id);
    MasterServiceTestPeer::RunDrainRoundForTesting(*service_);
    MasterServiceTestPeer::TriggerDrainJobTimeoutForTesting(*service_, *job_id);
    EXPECT_EQ(service_->QueryDrainJob(*job_id)->status, JobStatus::TIMED_OUT);
    EXPECT_EQ(service_->QuerySegmentStatus("segment_0").value(),
              SegmentStatus::DRAINED);
    EXPECT_EQ(service_->QuerySegmentStatus("segment_1").value(),
              SegmentStatus::DRAINING);

    // Reusing the original source list preserves the already drained segment.
    auto retry = service_->CreateDrainJob(request);
    ASSERT_TRUE(retry);
    EXPECT_EQ(service_->QuerySegmentStatus("segment_0").value(),
              SegmentStatus::DRAINED);
    EXPECT_EQ(service_->QuerySegmentStatus("segment_1").value(),
              SegmentStatus::DRAINING);
    ASSERT_TRUE(service_->CancelDrainJob(*retry));
}

TEST_F(MasterServiceTest, DrainJobUserCancelBeforeDeadlineRemainsCanceled) {
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service_ = std::make_unique<MasterService>(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(*service_);
    const auto source = PrepareSimpleSegment(*service_, "segment_0",
                                             0x300000000, kDefaultSegmentSize);
    [[maybe_unused]] const auto target = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);
    PutObjectOnSegment(*service_, generate_uuid(), "segment_0");
    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    auto job_id = service_->CreateTimedDrainJob(request, 60000);
    ASSERT_TRUE(job_id);
    MasterServiceTestPeer::RunDrainRoundForTesting(*service_);
    auto tasks = service_->FetchTasks(source.client_id, 1);
    ASSERT_TRUE(tasks);
    ASSERT_EQ(tasks->size(), 1u);
    ASSERT_TRUE(service_->CancelDrainJob(*job_id));
    EXPECT_EQ(service_->QueryDrainJob(*job_id)->status, JobStatus::CANCELING);
    MasterServiceTestPeer::TriggerDrainJobTimeoutForTesting(*service_, *job_id);
    EXPECT_EQ(service_->QueryDrainJob(*job_id)->status, JobStatus::CANCELING);
    TaskCompleteRequest completion;
    completion.id = tasks->front().id;
    completion.status = TaskStatus::CANCELED;
    ASSERT_TRUE(service_->MarkTaskToComplete(source.client_id, completion));
    MasterServiceTestPeer::RunDrainRoundForTesting(*service_);
    EXPECT_EQ(service_->QueryDrainJob(*job_id)->status, JobStatus::CANCELED);
    EXPECT_EQ(service_->QuerySegmentStatus("segment_0").value(),
              SegmentStatus::OK);
}

TEST_F(MasterServiceTest, DrainJobDeadlineDoesNotWaitForAnotherJobLock) {
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service_ = std::make_unique<MasterService>(config);
    [[maybe_unused]] const auto source_a = PrepareSimpleSegment(
        *service_, "segment_0", 0x300000000, kDefaultSegmentSize);
    [[maybe_unused]] const auto source_b = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);
    [[maybe_unused]] const auto target = PrepareSimpleSegment(
        *service_, "segment_2", 0x500000000, kDefaultSegmentSize);
    ReplicateConfig replica_config;
    replica_config.replica_num = 1;
    replica_config.with_hard_pin = true;
    for (const auto& name : {"segment_0", "segment_1"}) {
        replica_config.preferred_segments = {name};
        PutCompletedObject(*service_, generate_uuid(),
                           std::string("pinned-") + name, replica_config);
    }
    CreateDrainJobRequest first_request;
    first_request.segments = {"segment_0"};
    first_request.target_segments = {"segment_2"};
    CreateDrainJobRequest second_request;
    second_request.segments = {"segment_1"};
    second_request.target_segments = {"segment_2"};
    auto first = service_->CreateTimedDrainJob(first_request, 60000);
    auto second = service_->CreateTimedDrainJob(second_request, 60000);
    ASSERT_TRUE(first);
    ASSERT_TRUE(second);
    auto held =
        MasterServiceTestPeer::LockDrainJobForTesting(*service_, *first);
    ASSERT_TRUE(held.owns_lock());
    const auto now = std::chrono::steady_clock::now();
    MasterServiceTestPeer::RescheduleDrainJobDeadlineForTesting(*service_,
                                                                *first, now);
    MasterServiceTestPeer::RescheduleDrainJobDeadlineForTesting(
        *service_, *second, now + std::chrono::milliseconds(10));
    WaitUntil(
        [&] {
            auto job = service_->QueryDrainJob(*second);
            return job && job->status == JobStatus::TIMED_OUT;
        },
        std::chrono::seconds(5));
    EXPECT_EQ(service_->QueryDrainJob(*second)->status, JobStatus::TIMED_OUT);
    held.unlock();
    WaitUntil([&] {
        auto job = service_->QueryDrainJob(*first);
        return job && job->status == JobStatus::TIMED_OUT;
    });
    EXPECT_EQ(service_->QueryDrainJob(*first)->status, JobStatus::TIMED_OUT);
}

TEST_F(MasterServiceTest, DrainJobDeadlineDoesNotOverwriteSuccess) {
    auto service_ = std::make_unique<MasterService>();
    MasterServiceTestPeer::StopDrainDispatchForTesting(*service_);
    [[maybe_unused]] const auto source = PrepareSimpleSegment(
        *service_, "segment_0", 0x300000000, kDefaultSegmentSize);
    [[maybe_unused]] const auto target = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);
    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    auto job_id = service_->CreateTimedDrainJob(request, 60000);
    ASSERT_TRUE(job_id);
    MasterServiceTestPeer::RunDrainRoundForTesting(*service_);
    ASSERT_EQ(service_->QueryDrainJob(*job_id)->status, JobStatus::SUCCEEDED);
    MasterServiceTestPeer::TriggerDrainJobTimeoutForTesting(*service_, *job_id);
    EXPECT_EQ(service_->QueryDrainJob(*job_id)->status, JobStatus::SUCCEEDED);
    EXPECT_EQ(service_->QuerySegmentStatus("segment_0").value(),
              SegmentStatus::DRAINED);
}

TEST_F(MasterServiceTest, DrainJobRejectsTimeoutOverflowWithoutDraining) {
    auto service_ = std::make_unique<MasterService>();
    [[maybe_unused]] const auto source = PrepareSimpleSegment(
        *service_, "segment_0", 0x300000000, kDefaultSegmentSize);
    [[maybe_unused]] const auto target = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);
    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    auto job_id = service_->CreateTimedDrainJob(
        request, std::numeric_limits<uint64_t>::max());
    ASSERT_FALSE(job_id);
    EXPECT_EQ(job_id.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(service_->QuerySegmentStatus("segment_0").value(),
              SegmentStatus::OK);
}

TEST_F(MasterServiceTest, CancelDrainJobCancelsPendingTasks) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service_ = std::make_unique<MasterService>(service_config);
    const auto source = PrepareSimpleSegment(*service_, "segment_0",
                                             0x300000000, kDefaultSegmentSize);
    [[maybe_unused]] const auto target = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);
    const auto key =
        PutObjectOnSegment(*service_, generate_uuid(), "segment_0");
    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    request.max_concurrency = 1;
    auto job_id = service_->CreateDrainJob(request);
    ASSERT_TRUE(job_id);
    WaitUntil([&] {
        auto job = service_->QueryDrainJob(*job_id);
        return job && job->active_units == 1;
    });

    ASSERT_TRUE(service_->CancelDrainJob(*job_id));
    ASSERT_TRUE(service_->CancelDrainJob(*job_id));
    EXPECT_EQ(service_->QueryDrainJob(*job_id)->status, JobStatus::CANCELED);
    EXPECT_EQ(service_->QuerySegmentStatus("segment_0").value(),
              SegmentStatus::OK);
    EXPECT_TRUE(service_->FetchTasks(source.client_id, 16)->empty());
    TaskListRequest task_filter;
    task_filter.key = key;
    auto tasks = service_->ListTasks(task_filter);
    ASSERT_TRUE(tasks);
    ASSERT_EQ(tasks->tasks.size(), 1u);
    EXPECT_EQ(tasks->tasks.front().status, TaskStatus::CANCELED);
    auto replicas = service_->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(replicas);
    ASSERT_EQ(replicas->replicas.size(), 1u);
    EXPECT_EQ(replicas->replicas.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "segment_0");
}

TEST_F(MasterServiceTest, CancelDrainJobCancelsTasksAcrossTenants) {
    const TenantId tenant_a("drain_cancel_a");
    const TenantId tenant_b("drain_cancel_b");
    auto service_config =
        MakeStrictTenantConfig({tenant_a.value(), tenant_b.value()});
    service_config.default_kv_lease_ttl = 0;
    auto service_ = std::make_unique<MasterService>(service_config);
    const auto source = PrepareSimpleSegment(*service_, "segment_0",
                                             0x300000000, kDefaultSegmentSize);
    [[maybe_unused]] const auto target = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {"segment_0"};
    for (const auto& tenant : {tenant_a, tenant_b}) {
        PutCompletedObject(*service_, generate_uuid(), "same-key", tenant,
                           config);
    }
    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    request.max_concurrency = 2;
    auto job_id = service_->CreateDrainJob(request);
    ASSERT_TRUE(job_id);
    WaitUntil([&] {
        auto job = service_->QueryDrainJob(*job_id);
        return job && job->active_units == 2;
    });
    ASSERT_TRUE(service_->CancelDrainJob(*job_id));
    EXPECT_EQ(service_->QueryDrainJob(*job_id)->status, JobStatus::CANCELED);
    EXPECT_TRUE(service_->FetchTasks(source.client_id, 16)->empty());
    for (const auto& tenant : {tenant_a, tenant_b}) {
        TaskListRequest filter;
        filter.tenant_id = tenant.value();
        filter.key = "same-key";
        auto tasks = service_->ListTasks(filter);
        ASSERT_TRUE(tasks);
        ASSERT_EQ(tasks->tasks.size(), 1u);
        EXPECT_EQ(tasks->tasks.front().status, TaskStatus::CANCELED);
        auto replicas = service_->GetReplicaList("same-key", tenant);
        ASSERT_TRUE(replicas);
        ASSERT_EQ(replicas->replicas.size(), 1u);
        EXPECT_EQ(replicas->replicas.front()
                      .get_memory_descriptor()
                      .buffer_descriptor.transport_endpoint_,
                  "segment_0");
    }
}

TEST_F(MasterServiceTest, CancelDrainJobWaitsForProcessingTaskAndCleanup) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service_ = std::make_unique<MasterService>(service_config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(*service_);

    const auto ctx0 = PrepareSimpleSegment(*service_, "segment_0", 0x300000000,
                                           kDefaultSegmentSize);
    [[maybe_unused]] const auto ctx1 = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);

    const UUID put_client_id = generate_uuid();
    PutObjectOnSegment(*service_, put_client_id, "segment_0");
    PutObjectOnSegment(*service_, put_client_id, "segment_0");
    PutObjectOnSegment(*service_, put_client_id, "segment_0");

    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    request.max_concurrency = 2;

    auto job_id = service_->CreateDrainJob(request);
    ASSERT_TRUE(job_id.has_value());

    MasterServiceTestPeer::RunDrainRoundForTesting(*service_);
    auto job = service_->QueryDrainJob(*job_id);
    ASSERT_TRUE(job);
    ASSERT_EQ(job->active_units, 2u);
    auto fetched = service_->FetchTasks(ctx0.client_id, 1);
    ASSERT_TRUE(fetched);
    ASSERT_EQ(fetched->size(), 1u);
    const auto assignment = fetched->front();
    ReplicaMovePayload payload;
    struct_json::from_json(payload, assignment.payload);
    ASSERT_TRUE(service_->MoveStart(ctx0.client_id, payload.key,
                                    TenantId(payload.tenant_id), payload.source,
                                    payload.target));

    ASSERT_TRUE(service_->CancelDrainJob(*job_id));
    ASSERT_TRUE(service_->CancelDrainJob(*job_id));
    job = service_->QueryDrainJob(*job_id);
    ASSERT_TRUE(job);
    EXPECT_EQ(job->status, JobStatus::CANCELING);
    EXPECT_EQ(job->active_units, 1u);
    EXPECT_EQ(service_->QuerySegmentStatus("segment_0").value(),
              SegmentStatus::DRAINING);
    auto requested =
        service_->IsTaskCancellationRequested(ctx0.client_id, assignment.id);
    ASSERT_TRUE(requested);
    EXPECT_TRUE(*requested);
    EXPECT_TRUE(service_->FetchTasks(ctx0.client_id, 16)->empty());
    DrainJobListRequest filter;
    filter.status = JobStatus::CANCELING;
    auto canceling = service_->ListDrainJobs(filter);
    ASSERT_TRUE(canceling);
    ASSERT_EQ(canceling->jobs.size(), 1u);
    EXPECT_EQ(canceling->jobs.front().id, *job_id);

    // Even a terminal report is insufficient while a failed revoke has left
    // an ongoing replication task. Cleanup must precede segment restoration.
    TaskCompleteRequest completion;
    completion.id = assignment.id;
    completion.status = TaskStatus::FAILED;
    completion.message = "revoke failed";
    ASSERT_TRUE(service_->MarkTaskToComplete(ctx0.client_id, completion));
    MasterServiceTestPeer::RunDrainRoundForTesting(*service_);
    MasterServiceTestPeer::RunDrainRoundForTesting(*service_);
    EXPECT_EQ(service_->QueryDrainJob(*job_id)->status, JobStatus::CANCELING);
    EXPECT_EQ(service_->QuerySegmentStatus("segment_0").value(),
              SegmentStatus::DRAINING);
    EXPECT_TRUE(service_->FetchTasks(ctx0.client_id, 16)->empty());

    ASSERT_TRUE(service_->MoveRevoke(ctx0.client_id, payload.key,
                                     TenantId(payload.tenant_id)));
    MasterServiceTestPeer::RunDrainRoundForTesting(*service_);
    EXPECT_EQ(service_->QueryDrainJob(*job_id)->status, JobStatus::CANCELED);
    EXPECT_EQ(service_->QuerySegmentStatus("segment_0").value(),
              SegmentStatus::OK);
    auto replicas = service_->GetReplicaList(payload.key, TenantId::Default());
    ASSERT_TRUE(replicas);
    ASSERT_EQ(replicas->replicas.size(), 1u);
    EXPECT_EQ(replicas->replicas.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "segment_0");
}

TEST_F(MasterServiceTest, CancelDrainJobKeepsMoveCommittedDuringCancellation) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service_ = std::make_unique<MasterService>(service_config);
    const auto source = PrepareSimpleSegment(*service_, "segment_0",
                                             0x300000000, kDefaultSegmentSize);
    [[maybe_unused]] const auto target = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);
    PutObjectOnSegment(*service_, generate_uuid(), "segment_0");
    PutObjectOnSegment(*service_, generate_uuid(), "segment_0");
    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    request.max_concurrency = 1;
    auto job_id = service_->CreateDrainJob(request);
    ASSERT_TRUE(job_id);
    std::vector<TaskAssignment> assignments;
    WaitUntil([&] {
        auto tasks = service_->FetchTasks(source.client_id, 1);
        if (!tasks || tasks->empty()) return false;
        assignments = std::move(*tasks);
        return true;
    });
    ASSERT_EQ(assignments.size(), 1u);
    ReplicaMovePayload payload;
    struct_json::from_json(payload, assignments.front().payload);
    ASSERT_TRUE(service_->MoveStart(source.client_id, payload.key,
                                    TenantId(payload.tenant_id), payload.source,
                                    payload.target));
    ASSERT_TRUE(service_->CancelDrainJob(*job_id));
    ASSERT_TRUE(service_->MoveEnd(source.client_id, payload.key,
                                  TenantId(payload.tenant_id)));
    TaskCompleteRequest completion;
    completion.id = assignments.front().id;
    completion.status = TaskStatus::SUCCESS;
    completion.message = "committed before cancellation";
    ASSERT_TRUE(service_->MarkTaskToComplete(source.client_id, completion));
    WaitUntil([&] {
        auto result = service_->QueryDrainJob(*job_id);
        return result && result->status == JobStatus::CANCELED;
    });
    EXPECT_EQ(service_->QueryDrainJob(*job_id)->succeeded_units, 1u);
    auto replicas = service_->GetReplicaList(payload.key, TenantId::Default());
    ASSERT_TRUE(replicas);
    ASSERT_EQ(replicas->replicas.size(), 1u);
    EXPECT_EQ(replicas->replicas.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "segment_1");
    EXPECT_TRUE(service_->FetchTasks(source.client_id, 16)->empty());
}

TEST_F(MasterServiceTest, DrainJobRetriesTimedOutMovesAfterAcknowledgment) {
    auto config = MasterServiceConfig::builder()
                      .set_default_kv_lease_ttl(0)
                      .set_processing_task_timeout_sec(1)
                      .build();
    auto service_ = std::make_unique<MasterService>(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(*service_);
    const auto source = PrepareSimpleSegment(*service_, "segment_0",
                                             0x300000000, kDefaultSegmentSize);
    [[maybe_unused]] const auto target = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);
    PutObjectOnSegment(*service_, generate_uuid(), "segment_0");
    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    request.max_concurrency = 1;
    auto job_id = service_->CreateDrainJob(request);
    ASSERT_TRUE(job_id);

    for (int attempt = 0; attempt < 3; ++attempt) {
        MasterServiceTestPeer::RunDrainRoundForTesting(*service_);
        auto tasks = service_->FetchTasks(source.client_id, 1);
        ASSERT_TRUE(tasks);
        ASSERT_EQ(tasks->size(), 1u);
        MasterServiceTestPeer::TaskManager(*service_)
            .get_write_access()
            .prune_expired_tasks(std::chrono::system_clock::now() +
                                 std::chrono::seconds(2));
        auto cancellation = service_->IsTaskCancellationRequested(
            source.client_id, tasks->front().id);
        ASSERT_TRUE(cancellation);
        EXPECT_TRUE(*cancellation);
        EXPECT_EQ(service_->QueryTask(tasks->front().id)->status,
                  TaskStatus::PROCESSING);
        TaskCompleteRequest completion;
        completion.id = tasks->front().id;
        completion.status = TaskStatus::CANCELED;
        ASSERT_TRUE(service_->MarkTaskToComplete(source.client_id, completion));
    }
    MasterServiceTestPeer::RunDrainRoundForTesting(*service_);
    EXPECT_EQ(service_->QueryDrainJob(*job_id)->status, JobStatus::FAILED);
    EXPECT_EQ(service_->QueryDrainJob(*job_id)->failed_units, 3u);
    EXPECT_EQ(service_->QuerySegmentStatus("segment_0").value(),
              SegmentStatus::OK);
}

TEST_F(MasterServiceTest, DrainJobFailsAfterRetryBudgetExhausted) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service_ = std::make_unique<MasterService>(service_config);

    const auto ctx0 = PrepareSimpleSegment(*service_, "segment_0", 0x300000000,
                                           kDefaultSegmentSize);
    [[maybe_unused]] const auto ctx1 = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);

    const UUID put_client_id = generate_uuid();
    PutObjectOnSegment(*service_, put_client_id, "segment_0");

    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    request.max_concurrency = 1;

    auto job_id = service_->CreateDrainJob(request);
    ASSERT_TRUE(job_id.has_value());

    for (int attempt = 0; attempt < 3; ++attempt) {
        WaitUntil(
            [&] { return FailPendingMoveTasks(*service_, ctx0.client_id); });
    }

    WaitUntil([&] {
        auto query = service_->QueryDrainJob(job_id.value());
        return query.has_value() && query->status == JobStatus::FAILED;
    });

    auto query = service_->QueryDrainJob(job_id.value());
    ASSERT_TRUE(query.has_value());
    EXPECT_EQ(query->status, JobStatus::FAILED);
    EXPECT_EQ(query->active_units, 0u);
    EXPECT_GE(query->failed_units, 3u);

    auto segment_status = service_->QuerySegmentStatus("segment_0");
    ASSERT_TRUE(segment_status.has_value());
    EXPECT_EQ(segment_status.value(), SegmentStatus::OK);
}

TEST_F(MasterServiceTest, DrainJobRechecksExhaustedSourceOnFinalScan) {
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    MasterService service(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);
    const auto source_a = PrepareSimpleSegment(service, "a", 0x300000000);
    const auto source_b = PrepareSimpleSegment(service, "b", 0x400000000);
    PrepareSimpleSegment(service, "target", 0x500000000);
    const auto key = PutObjectOnSegment(service, source_a.client_id, "a");
    PutObjectOnSegment(service, source_b.client_id, "b");

    CreateDrainJobRequest request;
    request.segments = {"a", "b"};
    request.target_segments = {"target"};
    request.max_concurrency = 2;
    auto job_id = service.CreateDrainJob(request);
    ASSERT_TRUE(job_id);
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    for (int attempt = 0; attempt < 3; ++attempt) {
        ASSERT_TRUE(FailPendingMoveTasks(service, source_a.client_id));
        MasterServiceTestPeer::RunDrainRoundForTesting(service);
    }
    auto job = service.QueryDrainJob(*job_id);
    ASSERT_TRUE(job);
    ASSERT_EQ(job->status, JobStatus::RUNNING);
    ASSERT_EQ(job->active_units, 1u);
    ASSERT_EQ(job->failed_units, 3u);

    ASSERT_TRUE(service.Remove(key, TenantId::Default(), /*force=*/true));
    ASSERT_TRUE(ExecutePendingMoveTasks(service, source_b.client_id));
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    EXPECT_EQ(service.QueryDrainJob(*job_id).value().status,
              JobStatus::SUCCEEDED);
    EXPECT_EQ(service.QuerySegmentStatus("a").value(), SegmentStatus::DRAINED);
    EXPECT_EQ(service.QuerySegmentStatus("b").value(), SegmentStatus::DRAINED);
}

TEST_F(MasterServiceTest, DrainJobWaitsForBusyKeyWhenConfirmingFailure) {
    const TenantId unrelated_tenant("unrelated-tenant");
    auto config = MakeStrictTenantConfig(
        {TenantId::Default().value(), unrelated_tenant.value()});
    config.default_kv_lease_ttl = 0;
    MasterService service(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);
    const auto source = PrepareSimpleSegment(service, "source", 0x300000000);
    const auto target = PrepareSimpleSegment(service, "target", 0x400000000);
    PutObjectOnSegment(service, source.client_id, "source");

    const std::string busy_key = "unrelated";
    ReplicateConfig placement;
    placement.preferred_segments = {"target"};
    PutCompletedObject(service, target.client_id, busy_key, unrelated_tenant,
                       placement);
    auto* other_namespace =
        MasterServiceTestPeer::Namespaces(service).Lookup(unrelated_tenant);
    ASSERT_NE(other_namespace, nullptr);

    CreateDrainJobRequest request;
    request.segments = {"source"};
    request.target_segments = {"target"};
    request.max_concurrency = 1;
    auto job_id = service.CreateDrainJob(request);
    ASSERT_TRUE(job_id);
    for (int attempt = 0; attempt < 3; ++attempt) {
        MasterServiceTestPeer::RunDrainRoundForTesting(service);
        ASSERT_TRUE(FailPendingMoveTasks(service, source.client_id));
    }

    std::promise<void> round_started;
    auto started = round_started.get_future();
    std::future<void> round;
    {
        auto write = other_namespace->objects.Write(busy_key);
        ASSERT_TRUE(write);
        round = std::async(std::launch::async, [&] {
            round_started.set_value();
            MasterServiceTestPeer::RunDrainRoundForTesting(service);
        });
        started.get();
        EXPECT_EQ(round.wait_for(std::chrono::milliseconds(100)),
                  std::future_status::timeout);
    }
    round.get();

    auto job = service.QueryDrainJob(*job_id);
    ASSERT_TRUE(job);
    EXPECT_EQ(job->status, JobStatus::FAILED);
    EXPECT_EQ(job->active_units, 0u);
    EXPECT_EQ(job->failed_units, 3u);
    EXPECT_EQ(service.QuerySegmentStatus("source").value(), SegmentStatus::OK);
}

namespace {

// Runs fetched moves the way the client does: a failed MoveStart fails the
// task.
std::vector<std::string> RunPendingMoveTasks(MasterService& service,
                                             const UUID& client_id) {
    std::vector<std::string> targets;
    auto fetched = service.FetchTasks(client_id, /*batch_size=*/16);
    if (!fetched.has_value()) {
        return targets;
    }
    for (const auto& assignment : *fetched) {
        ReplicaMovePayload payload;
        struct_json::from_json(payload, assignment.payload);
        targets.push_back(payload.target);
        TaskCompleteRequest done;
        done.id = assignment.id;
        done.status = TaskStatus::FAILED;
        if (service.MoveStart(client_id, payload.key, TenantId::Default(),
                              payload.source, payload.target) &&
            service.MoveEnd(client_id, payload.key, TenantId::Default())) {
            done.status = TaskStatus::SUCCESS;
        }
        EXPECT_TRUE(service.MarkTaskToComplete(client_id, done).has_value());
    }
    return targets;
}

}  // namespace

TEST_F(MasterServiceTest, DrainDoesNotEvictItsOwnSourceByDefault) {
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    MasterService service(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);
    constexpr size_t size = 64 * 1024;
    const auto source = PrepareSimpleSegment(service, "source", 0x300000000);
    PrepareSimpleSegment(service, "target", 0x400000000, size);
    ReplicateConfig pinned;
    pinned.preferred_segment = "target";
    pinned.with_hard_pin = true;
    PutCompletedObject(service, source.client_id, "full", pinned, size);
    const auto key =
        PutObjectOnSegment(service, source.client_id, "source", size);
    CreateDrainJobRequest request;
    request.segments = {"source"};
    const auto job = service.CreateDrainJob(request);
    ASSERT_TRUE(job);
    const auto evictions =
        MasterMetricManager::instance().get_mem_eviction_attempts();
    for (int i = 0; i < 4; ++i) {
        MasterServiceTestPeer::MakeDrainRetriesDueForTesting(service, *job);
        MasterServiceTestPeer::RunDrainRoundForTesting(service);
    }
    const auto result = service.QueryDrainJob(*job);
    ASSERT_TRUE(result);
    EXPECT_EQ(result->status, JobStatus::FAILED);
    EXPECT_EQ(result->migrated_bytes, 0u);
    EXPECT_TRUE(service.GetReplicaList(key, TenantId::Default()));
    EXPECT_EQ(MasterMetricManager::instance().get_mem_eviction_attempts(),
              evictions);
}

TEST_F(MasterServiceTest, FirstCapacityWaiterGetsTheNextFreeSlot) {
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    MasterService service(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);
    constexpr size_t size = 64 * 1024;
    const auto source = PrepareSimpleSegment(service, "source", 0x300000000);
    const auto target =
        PrepareSimpleSegment(service, "target", 0x400000000, size);
    const auto filler =
        PutObjectOnSegment(service, target.client_id, "target", size);
    PutObjectOnSegment(service, source.client_id, "source", size);
    PutObjectOnSegment(service, source.client_id, "source", size);
    CreateDrainJobRequest request;
    request.segments = {"source"};
    request.max_concurrency = 1;
    const auto job = service.CreateDrainJob(request);
    ASSERT_TRUE(job);
    const auto start = std::chrono::steady_clock::now();
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    std::chrono::steady_clock::time_point retry_at;
    const auto first = MasterServiceTestPeer::FirstCapacityWaiterForTesting(
        service, *job, &retry_at);
    ASSERT_FALSE(first.empty());
    EXPECT_GE(retry_at, start + std::chrono::seconds(1));

    ASSERT_TRUE(service.Remove(filler, TenantId::Default(), /*force=*/true));
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    ASSERT_TRUE(ExecutePendingMoveTasks(service, source.client_id));
    const auto moved = service.GetReplicaList(first, TenantId::Default());
    ASSERT_TRUE(moved);
    ASSERT_EQ(moved->replicas.size(), 1u);
    EXPECT_EQ(moved->replicas.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "target");
}

TEST_F(MasterServiceTest, CapacityMissLeavesTheSlotForASmallerObject) {
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    MasterService service(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);
    constexpr size_t unit = 64 * 1024;
    const auto source = PrepareSimpleSegment(service, "source", 0x300000000);
    const auto target =
        PrepareSimpleSegment(service, "target", 0x400000000, 2 * unit);
    PutObjectOnSegment(service, target.client_id, "target", unit);
    const auto large =
        PutObjectOnSegment(service, source.client_id, "source", 2 * unit);
    ReplicateConfig placement;
    placement.preferred_segment = "source";
    const auto tenant = TenantId::Default();
    ASSERT_TRUE(
        service.PutStart(source.client_id, "small", tenant, unit, placement));

    CreateDrainJobRequest request;
    request.segments = {"source"};
    request.max_concurrency = 1;
    const auto job = service.CreateDrainJob(request);
    ASSERT_TRUE(job);
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    ASSERT_EQ(
        MasterServiceTestPeer::FirstCapacityWaiterForTesting(service, *job),
        large);

    // The smaller object becomes movable while the larger one still waits.
    ASSERT_TRUE(
        service.PutEnd(source.client_id, "small", tenant, ReplicaType::MEMORY));
    MasterServiceTestPeer::MakeDrainRetriesDueForTesting(service, *job);
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    ASSERT_TRUE(ExecutePendingMoveTasks(service, source.client_id));
    const auto moved = service.GetReplicaList("small", tenant);
    ASSERT_TRUE(moved);
    ASSERT_EQ(moved->replicas.size(), 1u);
    EXPECT_EQ(moved->replicas.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "target");
}

TEST_F(MasterServiceTest, CapacityWaitersLeaveProbeBudgetForReadyObjects) {
    MasterService service(
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build());
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);
    constexpr size_t unit = 64 * 1024;
    const auto source = PrepareSimpleSegment(service, "source", 0x300000000);
    PrepareSimpleSegment(service, "target", 0x400000000, 3 * unit);
    for (int i = 0; i < 70; ++i) {
        PutObjectOnSegment(service, source.client_id, "source", 2 * unit);
    }
    const auto small =
        PutObjectOnSegment(service, source.client_id, "source", unit);
    CreateDrainJobRequest request;
    request.segments = {"source"};
    request.max_concurrency = 2;
    const auto job = service.CreateDrainJob(request);
    ASSERT_TRUE(job);
    MasterServiceTestPeer::QueueLargeWaitersForTesting(service, *job, small);
    const auto first =
        MasterServiceTestPeer::FirstCapacityWaiterForTesting(service, *job);
    // The first reservation leaves one unit. None of the other 69 large
    // objects fit, but the ready object does.
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    auto tasks = service.FetchTasks(source.client_id, 2);
    ASSERT_TRUE(tasks);
    ASSERT_EQ(tasks->size(), 2u);
    ReplicaMovePayload payload;
    struct_json::from_json(payload, tasks->front().payload);
    EXPECT_EQ(payload.key, first);
    struct_json::from_json(payload, tasks->back().payload);
    EXPECT_EQ(payload.key, small);
    EXPECT_EQ(service.QueryDrainJob(*job)->blocked_units, 69u);
}

TEST_F(MasterServiceTest, DrainReservationsCannotShareOneLargeAllocator) {
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    MasterService service(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);
    constexpr size_t unit = 64 * 1024;
    const auto source = PrepareSimpleSegment(service, "source", 0x300000000);
    PrepareSimpleSegment(service, "target", 0x400000000, 10 * unit);
    PrepareSimpleSegment(service, "target", 0x500000000, 6 * unit);
    PutObjectOnSegment(service, source.client_id, "source", 9 * unit);
    PutObjectOnSegment(service, source.client_id, "source", 7 * unit);
    CreateDrainJobRequest request;
    request.segments = {"source"};
    request.max_concurrency = 2;
    const auto job = service.CreateDrainJob(request);
    ASSERT_TRUE(job);
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    const auto status = service.QueryDrainJob(*job);
    ASSERT_TRUE(status);
    EXPECT_EQ(status->active_units, 1u);
    EXPECT_EQ(status->blocked_units, 1u);
    EXPECT_EQ(status->failed_units, 0u);
}

TEST_F(MasterServiceTest, DrainStopsRetryingRemovedExplicitTarget) {
    MasterService service(
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build());
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);
    const auto source = PrepareSimpleSegment(service, "source", 0x300000000);
    const auto target = PrepareSimpleSegment(service, "target", 0x400000000);
    PutObjectOnSegment(service, source.client_id, "source");
    const auto job = service.CreateDrainJob(
        {.segments = {"source"}, .target_segments = {"target"}});
    ASSERT_TRUE(job);
    ASSERT_TRUE(service.UnmountSegment(target.segment_id, target.client_id));
    for (int i = 0; i < 4; ++i) {
        MasterServiceTestPeer::MakeDrainRetriesDueForTesting(service, *job);
        MasterServiceTestPeer::RunDrainRoundForTesting(service);
    }
    const auto result = service.QueryDrainJob(*job);
    ASSERT_TRUE(result);
    EXPECT_EQ(result->status, JobStatus::FAILED);
    EXPECT_EQ(result->failed_units, 1u);
}

TEST_F(MasterServiceTest, DrainIntoFullTargetEvictsInsteadOfFailingMoves) {
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(0)
                              .set_drain_allow_eviction(true)
                              .build();
    auto service = std::make_unique<MasterService>(service_config);
    constexpr size_t kTargetSize = 1024 * 1024;
    constexpr size_t kObjectSize = 64 * 1024;
    const auto source = PrepareSimpleSegment(*service, "segment_0", 0x300000000,
                                             kDefaultSegmentSize);
    PrepareSimpleSegment(*service, "segment_1", 0x400000000, kTargetSize);

    const UUID writer = generate_uuid();
    for (size_t i = 0; i < kTargetSize / kObjectSize; ++i) {
        PutObjectOnSegment(*service, writer, "segment_1", kObjectSize);
    }
    ASSERT_EQ(service->QuerySegments("segment_1")->first, kTargetSize);
    ReplicateConfig pinned;
    pinned.preferred_segment = "segment_0";
    pinned.soft_pin_action = SoftPinAction::ENABLE;
    const std::string key = "drain_full_target_key";
    PutCompletedObject(*service, writer, key, pinned, kObjectSize);

    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.max_concurrency = 1;
    auto job_id = service->CreateDrainJob(request);
    ASSERT_TRUE(job_id.has_value());

    WaitUntil([&] {
        RunPendingMoveTasks(*service, source.client_id);
        auto query = service->QueryDrainJob(job_id.value());
        return query.has_value() && query->status == JobStatus::SUCCEEDED;
    });
    auto query = service->QueryDrainJob(job_id.value());
    ASSERT_TRUE(query.has_value());
    EXPECT_EQ(query->failed_units, 0u);
    auto replicas = service->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(replicas.has_value());
    ASSERT_EQ(replicas->replicas.size(), 1u);
    EXPECT_EQ(replicas->replicas[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "segment_1");
}

TEST_F(MasterServiceTest, DrainIntoRequestedFullTargetFailsWithoutEvicting) {
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(0)
                              .set_drain_allow_eviction(true)
                              .build();
    auto service = std::make_unique<MasterService>(service_config);
    constexpr size_t kTargetSize = 1024 * 1024;
    constexpr size_t kObjectSize = 64 * 1024;
    const auto source = PrepareSimpleSegment(*service, "segment_0", 0x300000000,
                                             kDefaultSegmentSize);
    PrepareSimpleSegment(*service, "segment_1", 0x400000000, kTargetSize);
    PrepareSimpleSegment(*service, "segment_2", 0x500000000, kTargetSize);

    const UUID writer = generate_uuid();
    for (size_t i = 0; i < kTargetSize / kObjectSize; ++i) {
        PutObjectOnSegment(*service, writer, "segment_1", kObjectSize);
    }
    ASSERT_EQ(service->QuerySegments("segment_1")->first, kTargetSize);
    const std::string key =
        PutObjectOnSegment(*service, writer, "segment_0", kObjectSize);
    const int64_t eviction_attempts =
        MasterMetricManager::instance().get_mem_eviction_attempts();

    // No deadline: the job must still end and give the source back.
    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    auto job_id = service->CreateDrainJob(request);
    ASSERT_TRUE(job_id.has_value());
    WaitUntil(
        [&] {
            auto query = service->QueryDrainJob(job_id.value());
            return query.has_value() && query->status == JobStatus::FAILED;
        },
        std::chrono::seconds(8));
    auto query = service->QueryDrainJob(job_id.value());
    ASSERT_TRUE(query.has_value());
    EXPECT_EQ(query->failed_units, 1u);
    EXPECT_EQ(MasterMetricManager::instance().get_mem_eviction_attempts(),
              eviction_attempts);
    EXPECT_EQ(service->QuerySegments("segment_1")->first, kTargetSize);
    EXPECT_EQ(service->QuerySegmentStatusById(source.segment_id).value(),
              SegmentStatus::OK);
    auto replicas = service->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(replicas.has_value());
    ASSERT_EQ(replicas->replicas.size(), 1u);
    EXPECT_EQ(replicas->replicas[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "segment_0");
}

TEST_F(MasterServiceTest, DrainIntoFullSameFabricTargetFailsWithoutEvicting) {
    MasterServiceConfig service_config;
    service_config.memory_allocator = BufferAllocatorType::OFFSET;
    service_config.default_kv_lease_ttl = 0;
    service_config.drain_allow_eviction = true;
    MasterService service(service_config);
    constexpr size_t kTargetSize = 1024 * 1024;
    constexpr size_t kObjectSize = 64 * 1024;
    const auto client_id = generate_uuid();
    size_t index = 0;
    auto mount = [&](const std::string& name, const std::string& protocol,
                     size_t size) {
        auto segment = MakeSegment(
            name, kDefaultSegmentBase + index * kDefaultSegmentSize, size);
        segment.te_endpoint = "10.0.0." + std::to_string(++index) + ":18060";
        segment.protocol = protocol;
        if (protocol == "mnnvl")
            segment.physical_placement =
                PhysicalPlacement{"fabric-a", "rack1", name, 3, 0};
        EXPECT_TRUE(service.MountSegment(segment, client_id));
        return segment;
    };
    const auto source = mount("source", "mnnvl", kDefaultSegmentSize);
    mount("target", "mnnvl", kTargetSize);
    // Has room, but the source cannot copy to it.
    mount("tcp", "tcp", kTargetSize);

    ReplicateConfig config;
    config.fabric_domain = "fabric-a";
    config.preferred_segments = {"target"};
    for (size_t i = 0; i < kTargetSize / kObjectSize; ++i) {
        ASSERT_NO_FATAL_FAILURE(PutCompletedObject(service, client_id,
                                                   "fill-" + std::to_string(i),
                                                   config, kObjectSize));
    }
    ASSERT_EQ(service.QuerySegments("target")->first, kTargetSize);
    config.preferred_segments = {"source"};
    const std::string key = "fabric-full-key";
    ASSERT_NO_FATAL_FAILURE(
        PutCompletedObject(service, client_id, key, config, kObjectSize));
    const int64_t eviction_attempts =
        MasterMetricManager::instance().get_mem_eviction_attempts();

    // No target segments, but only "target" shares the source's fabric.
    CreateDrainJobRequest request;
    request.segments = {"source"};
    auto job_id = service.CreateDrainJob(request);
    ASSERT_TRUE(job_id.has_value());
    WaitUntil(
        [&] {
            auto query = service.QueryDrainJob(job_id.value());
            return query.has_value() && query->status == JobStatus::FAILED;
        },
        std::chrono::seconds(8));
    auto query = service.QueryDrainJob(job_id.value());
    ASSERT_TRUE(query.has_value());
    EXPECT_EQ(query->status, JobStatus::FAILED);
    EXPECT_EQ(MasterMetricManager::instance().get_mem_eviction_attempts(),
              eviction_attempts);
    EXPECT_EQ(service.QuerySegments("target")->first, kTargetSize);
    EXPECT_EQ(service.QuerySegmentStatusById(source.id).value(),
              SegmentStatus::OK);
}

TEST_F(MasterServiceTest, DrainSpreadsOneRoundAcrossTargets) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service = std::make_unique<MasterService>(service_config);
    constexpr size_t kTargetSize = 1024 * 1024;
    constexpr size_t kObjectSize = 64 * 1024;
    const auto source = PrepareSimpleSegment(*service, "segment_0", 0x300000000,
                                             kDefaultSegmentSize);
    PrepareSimpleSegment(*service, "segment_1", 0x400000000, kTargetSize);
    PrepareSimpleSegment(*service, "segment_2", 0x500000000, kTargetSize);

    const UUID writer = generate_uuid();
    PutObjectOnSegment(*service, writer, "segment_0", kObjectSize);
    PutObjectOnSegment(*service, writer, "segment_0", kObjectSize);

    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.max_concurrency = 2;
    auto job_id = service->CreateDrainJob(request);
    ASSERT_TRUE(job_id.has_value());

    std::multiset<std::string> targets;
    WaitUntil([&] {
        for (auto& target : RunPendingMoveTasks(*service, source.client_id)) {
            targets.insert(std::move(target));
        }
        return targets.size() >= 2;
    });
    EXPECT_EQ(targets, (std::multiset<std::string>{"segment_1", "segment_2"}));
    WaitUntil([&] {
        auto query = service->QueryDrainJob(job_id.value());
        return query.has_value() && query->status == JobStatus::SUCCEEDED;
    });
    auto query = service->QueryDrainJob(job_id.value());
    ASSERT_TRUE(query.has_value());
    EXPECT_EQ(query->failed_units, 0u);
}

TEST_F(MasterServiceTest, DrainCountsUnfinishedTasksAgainstTargetRoom) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service = std::make_unique<MasterService>(service_config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(*service);
    constexpr size_t kObjectSize = 64 * 1024;
    PrepareSimpleSegment(*service, "segment_0", 0x300000000,
                         kDefaultSegmentSize);
    PrepareSimpleSegment(*service, "segment_1", 0x400000000, kObjectSize);
    PrepareSimpleSegment(*service, "segment_2", 0x500000000, kObjectSize / 2);

    const UUID writer = generate_uuid();
    PutObjectOnSegment(*service, writer, "segment_0", kObjectSize);
    // Not completed yet, so the first round plans only the other object.
    ReplicateConfig config;
    config.preferred_segment = "segment_0";
    const std::string late_key = "drain_late_key";
    ASSERT_TRUE(service->PutStart(writer, late_key, TenantId::Default(),
                                  kObjectSize, config));

    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.max_concurrency = 2;
    auto job_id = service->CreateDrainJob(request);
    ASSERT_TRUE(job_id.has_value());
    MasterServiceTestPeer::RunDrainRoundForTesting(*service);
    ASSERT_EQ(service->QueryDrainJob(*job_id)->active_units, 1u);
    ASSERT_TRUE(service->PutEnd(writer, late_key, TenantId::Default(),
                                ReplicaType::MEMORY));
    for (int round = 0; round < 2; ++round) {
        MasterServiceTestPeer::MakeDrainRetriesDueForTesting(*service, *job_id);
        MasterServiceTestPeer::RunDrainRoundForTesting(*service);
    }

    auto query = service->QueryDrainJob(job_id.value());
    ASSERT_TRUE(query.has_value());
    EXPECT_EQ(query->active_units, 1u);
    EXPECT_EQ(query->blocked_units, 1u);
    EXPECT_EQ(query->failed_units, 0u);
}

TEST_F(MasterServiceTest, DrainWaitsForStartedMovesWithoutEvicting) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service = std::make_unique<MasterService>(service_config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(*service);
    constexpr size_t kObjectSize = 64 * 1024;
    const auto source = PrepareSimpleSegment(*service, "segment_0", 0x300000000,
                                             kDefaultSegmentSize);
    PrepareSimpleSegment(*service, "segment_1", 0x400000000, 2 * kObjectSize);
    PrepareSimpleSegment(*service, "segment_2", 0x500000000, kObjectSize);

    const UUID writer = generate_uuid();
    PutObjectOnSegment(*service, writer, "segment_2", kObjectSize);
    PutObjectOnSegment(*service, writer, "segment_0", kObjectSize);
    ReplicateConfig config;
    config.preferred_segment = "segment_0";
    const std::string late_key = "drain_late_key";
    ASSERT_TRUE(service->PutStart(writer, late_key, TenantId::Default(),
                                  kObjectSize, config));
    const int64_t eviction_attempts =
        MasterMetricManager::instance().get_mem_eviction_attempts();

    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.max_concurrency = 2;
    auto job_id = service->CreateDrainJob(request);
    ASSERT_TRUE(job_id.has_value());
    MasterServiceTestPeer::RunDrainRoundForTesting(*service);
    ASSERT_EQ(service->QueryDrainJob(*job_id)->active_units, 1u);
    auto fetched = service->FetchTasks(source.client_id, /*batch_size=*/1);
    ASSERT_TRUE(fetched.has_value());
    ASSERT_EQ(fetched->size(), 1u);
    ReplicaMovePayload payload;
    struct_json::from_json(payload, fetched->front().payload);
    ASSERT_TRUE(service->MoveStart(source.client_id, payload.key,
                                   TenantId::Default(), payload.source,
                                   payload.target));
    ASSERT_TRUE(service->PutEnd(writer, late_key, TenantId::Default(),
                                ReplicaType::MEMORY));
    for (int round = 0; round < 2; ++round) {
        MasterServiceTestPeer::MakeDrainRetriesDueForTesting(*service, *job_id);
        MasterServiceTestPeer::RunDrainRoundForTesting(*service);
    }

    ASSERT_TRUE(
        service->MoveEnd(source.client_id, payload.key, TenantId::Default()));
    TaskCompleteRequest done;
    done.id = fetched->front().id;
    done.status = TaskStatus::SUCCESS;
    ASSERT_TRUE(service->MarkTaskToComplete(source.client_id, done));
    WaitUntil([&] {
        MasterServiceTestPeer::MakeDrainRetriesDueForTesting(*service, *job_id);
        MasterServiceTestPeer::RunDrainRoundForTesting(*service);
        RunPendingMoveTasks(*service, source.client_id);
        auto query = service->QueryDrainJob(job_id.value());
        return query.has_value() && query->status == JobStatus::SUCCEEDED;
    });
    EXPECT_EQ(MasterMetricManager::instance().get_mem_eviction_attempts(),
              eviction_attempts);
    auto replicas = service->GetReplicaList(late_key, TenantId::Default());
    ASSERT_TRUE(replicas.has_value());
    ASSERT_EQ(replicas->replicas.size(), 1u);
    EXPECT_EQ(replicas->replicas[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "segment_1");
}

TEST_F(MasterServiceTest, DrainFailsObjectLargerThanEveryTarget) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service = std::make_unique<MasterService>(service_config);
    constexpr size_t kTargetSize = 64 * 1024;
    PrepareSimpleSegment(*service, "segment_0", 0x300000000,
                         kDefaultSegmentSize);
    PrepareSimpleSegment(*service, "segment_1", 0x400000000, kTargetSize);
    // Equal combined capacity, but neither allocation can hold this object.
    ASSERT_TRUE(service->MountSegment(
        MakeSegment("segment_1", 0x500000000, kTargetSize), generate_uuid()));
    const std::string key = PutObjectOnSegment(*service, generate_uuid(),
                                               "segment_0", 2 * kTargetSize);
    const int64_t eviction_attempts =
        MasterMetricManager::instance().get_mem_eviction_attempts();

    MasterServiceTestPeer::StopDrainDispatchForTesting(*service);
    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    auto job_id = service->CreateDrainJob(request);
    ASSERT_TRUE(job_id.has_value());
    // Back-to-back rounds, so a retry delayed by 500 ms never comes due.
    for (int round = 0; round < 3; ++round) {
        MasterServiceTestPeer::RunDrainRoundForTesting(*service);
    }
    auto query = service->QueryDrainJob(job_id.value());
    ASSERT_TRUE(query.has_value());
    EXPECT_EQ(query->status, JobStatus::FAILED);
    EXPECT_EQ(query->failed_units, 1u);
    EXPECT_EQ(MasterMetricManager::instance().get_mem_eviction_attempts(),
              eviction_attempts);
    auto replicas = service->GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(replicas.has_value());
    ASSERT_EQ(replicas->replicas.size(), 1u);
    EXPECT_EQ(replicas->replicas[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "segment_0");
}

TEST_F(MasterServiceTest,
       DrainFailsObjectWhenEveryTargetKeepsFailingAllocation) {
    auto config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    MasterService service(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);
    const auto source = PrepareSimpleSegment(service, "source", 0x300000000);
    PrepareSimpleSegment(service, "target_a", 0x400000000);
    PrepareSimpleSegment(service, "target_b", 0x500000000);
    const auto key = PutObjectOnSegment(service, source.client_id, "source");

    // No deadline: the job must still end and give the source back.
    CreateDrainJobRequest request;
    request.segments = {"source"};
    request.target_segments = {"target_a", "target_b"};
    request.max_concurrency = 1;
    const auto job_id = service.CreateDrainJob(request);
    ASSERT_TRUE(job_id);
    WaitUntil(
        [&] {
            MasterServiceTestPeer::RunDrainRoundForTesting(service);
            auto assignments = service.FetchTasks(source.client_id, 1);
            if (assignments && !assignments->empty()) {
                TaskCompleteRequest completion;
                completion.id = assignments->front().id;
                completion.status = TaskStatus::FAILED;
                completion.target_allocation_failed = true;
                EXPECT_TRUE(
                    service.MarkTaskToComplete(source.client_id, completion));
            }
            auto query = service.QueryDrainJob(*job_id);
            return query && query->status == JobStatus::FAILED;
        },
        std::chrono::seconds(8));
    const auto query = service.QueryDrainJob(*job_id);
    ASSERT_TRUE(query);
    EXPECT_EQ(query->status, JobStatus::FAILED);
    EXPECT_EQ(query->failed_units, 1u);
    EXPECT_EQ(service.QuerySegmentStatusById(source.segment_id).value(),
              SegmentStatus::OK);
    const auto replicas = service.GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(replicas);
    ASSERT_EQ(replicas->replicas.size(), 1u);
    EXPECT_EQ(replicas->replicas.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              "source");
}

TEST_F(MasterServiceTest, DrainKeepsFailedTargetOutWhileOtherTargetsAreFull) {
    auto config = MasterServiceConfig::builder()
                      .set_default_kv_lease_ttl(0)
                      .set_eviction_ratio(0.0)
                      .build();
    MasterService service(config);
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);
    constexpr size_t kObjectSize = 64 * 1024;
    const auto source = PrepareSimpleSegment(service, "source", 0x300000000);
    PrepareSimpleSegment(service, "target_a", 0x400000000);
    PrepareSimpleSegment(service, "target_b", 0x500000000, kObjectSize);
    PutObjectOnSegment(service, source.client_id, "target_b", kObjectSize);
    ASSERT_EQ(service.QuerySegments("target_b")->first, kObjectSize);
    PutObjectOnSegment(service, source.client_id, "source", kObjectSize);

    CreateDrainJobRequest request;
    request.segments = {"source"};
    request.max_concurrency = 1;
    const auto job_id = service.CreateDrainJob(request);
    ASSERT_TRUE(job_id);
    std::vector<std::string> targets;
    for (int round = 0; round < 3; ++round) {
        MasterServiceTestPeer::MakeDrainRetriesDueForTesting(service, *job_id);
        MasterServiceTestPeer::RunDrainRoundForTesting(service);
        auto assignments = service.FetchTasks(source.client_id, 1);
        ASSERT_TRUE(assignments);
        for (const auto& assignment : *assignments) {
            ReplicaMovePayload payload;
            struct_json::from_json(payload, assignment.payload);
            targets.push_back(payload.target);
            TaskCompleteRequest completion;
            completion.id = assignment.id;
            completion.status = TaskStatus::FAILED;
            completion.target_allocation_failed = true;
            EXPECT_TRUE(
                service.MarkTaskToComplete(source.client_id, completion));
        }
    }
    EXPECT_EQ(targets, std::vector<std::string>{"target_a"});
    const auto query = service.QueryDrainJob(*job_id);
    ASSERT_TRUE(query);
    EXPECT_EQ(query->status, JobStatus::RUNNING);
    EXPECT_EQ(query->blocked_units, 1u);
    MasterServiceTestPeer::MakeDrainRetriesDueForTesting(service, *job_id);
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    MasterServiceTestPeer::RunDrainRoundForTesting(service);
    const auto failed = service.QueryDrainJob(*job_id);
    ASSERT_TRUE(failed);
    EXPECT_EQ(failed->status, JobStatus::FAILED);
    EXPECT_EQ(failed->failed_units, 1u);
    EXPECT_TRUE(service.FetchTasks(source.client_id, 1)->empty());
}

TEST_F(MasterServiceTest, SetSegmentStatusStopsAndRestoresAllocation) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service_ = std::make_unique<MasterService>(service_config);

    const auto ctx0 = PrepareSimpleSegment(*service_, "segment_0", 0x300000000,
                                           kDefaultSegmentSize);
    [[maybe_unused]] const auto ctx1 = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);

    auto replica_endpoints = [&](const std::string& key) {
        std::unordered_set<std::string> endpoints;
        auto replicas = service_->GetReplicaList(key, TenantId::Default());
        EXPECT_TRUE(replicas.has_value());
        if (replicas.has_value()) {
            for (const auto& replica : replicas->replicas) {
                endpoints.insert(replica.get_memory_descriptor()
                                     .buffer_descriptor.transport_endpoint_);
            }
        }
        return endpoints;
    };
    auto put_preferring_segment_0 = [&] {
        return replica_endpoints(
            PutObjectOnSegment(*service_, ctx0.client_id, "segment_0"));
    };

    const std::string existing_key =
        PutObjectOnSegment(*service_, ctx0.client_id, "segment_0");

    ASSERT_TRUE(service_->SetSegmentStatus("segment_0", SegmentStatus::DRAINING)
                    .has_value());
    ASSERT_TRUE(service_->SetSegmentStatus("segment_0", SegmentStatus::DRAINING)
                    .has_value());
    auto status = service_->QuerySegmentStatus("segment_0");
    ASSERT_TRUE(status.has_value());
    EXPECT_EQ(status.value(), SegmentStatus::DRAINING);

    EXPECT_EQ(put_preferring_segment_0(),
              std::unordered_set<std::string>{"segment_1"});
    EXPECT_EQ(replica_endpoints(existing_key),
              std::unordered_set<std::string>{"segment_0"});

    ASSERT_TRUE(
        service_->SetSegmentStatus("segment_0", SegmentStatus::OK).has_value());
    status = service_->QuerySegmentStatus("segment_0");
    ASSERT_TRUE(status.has_value());
    EXPECT_EQ(status.value(), SegmentStatus::OK);

    EXPECT_EQ(put_preferring_segment_0(),
              std::unordered_set<std::string>{"segment_0"});
}

TEST_F(MasterServiceTest, SetSegmentStatusRejectsOtherTargetStatuses) {
    auto service_ = std::make_unique<MasterService>();
    [[maybe_unused]] const auto ctx0 = PrepareSimpleSegment(
        *service_, "segment_0", 0x300000000, kDefaultSegmentSize);

    for (auto target :
         {SegmentStatus::UNDEFINED, SegmentStatus::DRAINED,
          SegmentStatus::GRACEFULLY_UNMOUNTING, SegmentStatus::UNMOUNTING}) {
        auto result = service_->SetSegmentStatus("segment_0", target);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }

    auto status = service_->QuerySegmentStatus("segment_0");
    ASSERT_TRUE(status.has_value());
    EXPECT_EQ(status.value(), SegmentStatus::OK);
}

TEST_F(MasterServiceTest, SetSegmentStatusRejectsUnknownSegment) {
    auto service_ = std::make_unique<MasterService>();

    auto result =
        service_->SetSegmentStatus("no_such_segment", SegmentStatus::DRAINING);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::SEGMENT_NOT_FOUND);
}

TEST_F(MasterServiceTest, SetSegmentStatusRejectsSegmentUnderDrainJob) {
    auto service_config =
        MasterServiceConfig::builder().set_default_kv_lease_ttl(0).build();
    auto service_ = std::make_unique<MasterService>(service_config);

    const auto ctx0 = PrepareSimpleSegment(*service_, "segment_0", 0x300000000,
                                           kDefaultSegmentSize);
    [[maybe_unused]] const auto ctx1 = PrepareSimpleSegment(
        *service_, "segment_1", 0x400000000, kDefaultSegmentSize);

    // The object keeps the job unfinished because no one runs its move task.
    PutObjectOnSegment(*service_, ctx0.client_id, "segment_0");

    CreateDrainJobRequest request;
    request.segments = {"segment_0"};
    request.target_segments = {"segment_1"};
    request.max_concurrency = 1;
    auto job_id = service_->CreateDrainJob(request);
    ASSERT_TRUE(job_id.has_value());

    for (auto target : {SegmentStatus::OK, SegmentStatus::DRAINING}) {
        auto result = service_->SetSegmentStatus("segment_0", target);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    auto status = service_->QuerySegmentStatus("segment_0");
    ASSERT_TRUE(status.has_value());
    EXPECT_EQ(status.value(), SegmentStatus::DRAINING);
}

TEST_F(MasterServiceTest, DrainSourceOperationsDoNotWaitForJobLock) {
    MasterService service;
    MasterServiceTestPeer::StopDrainDispatchForTesting(service);
    PrepareSimpleSegment(service, "source", 0x300000000);
    PrepareSimpleSegment(service, "other", 0x400000000);
    PrepareSimpleSegment(service, "target", 0x500000000);
    CreateDrainJobRequest request;
    request.segments = {"source"};
    request.target_segments = {"target"};
    auto job_id = service.CreateDrainJob(request);
    ASSERT_TRUE(job_id);
    auto held = MasterServiceTestPeer::LockDrainJobForTesting(service, *job_id);
    ASSERT_TRUE(held.owns_lock());

    auto operations = std::async(std::launch::async, [&] {
        EXPECT_TRUE(service.SetSegmentStatus("other", SegmentStatus::DRAINING));
        const auto change_status =
            service.SetSegmentStatus("source", SegmentStatus::OK);
        ASSERT_FALSE(change_status);
        EXPECT_EQ(change_status.error(),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

        const auto duplicate = service.CreateDrainJob(request);
        ASSERT_FALSE(duplicate);
        EXPECT_EQ(duplicate.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

        auto disjoint = request;
        disjoint.segments = {"other"};
        EXPECT_TRUE(service.CreateDrainJob(disjoint));
    });
    const auto completion = operations.wait_for(std::chrono::seconds(2));
    held.unlock();
    EXPECT_EQ(completion, std::future_status::ready);
    operations.get();
}

// ===================== Client Offboarding Tests =====================

TEST_F(MasterServiceTest, ClientOffboardingRetryPolicy) {
    EXPECT_EQ(ClientOffboardingRetryDelayForTest(1), std::chrono::seconds(1));
    EXPECT_EQ(ClientOffboardingRetryDelayForTest(2), std::chrono::seconds(2));
    EXPECT_EQ(ClientOffboardingRetryDelayForTest(3), std::chrono::seconds(4));
    EXPECT_EQ(ClientOffboardingRetryDelayForTest(4), std::chrono::seconds(8));
    EXPECT_EQ(ClientOffboardingRetryDelayForTest(5), std::chrono::seconds(16));
    EXPECT_EQ(ClientOffboardingRetryDelayForTest(6), std::chrono::seconds(30));
    EXPECT_EQ(ClientOffboardingRetryDelayForTest(100),
              std::chrono::seconds(30));
    EXPECT_FALSE(ClientOffboardingShouldAlertForTest(9));
    EXPECT_TRUE(ClientOffboardingShouldAlertForTest(10));
    EXPECT_TRUE(ClientOffboardingShouldAlertForTest(11));
}

TEST_F(MasterServiceTest,
       UnmountInvalidatesRetainedSnapshotWithSameNameSurvivor) {
    MasterService service(MasterServiceConfig::builder()
                              .set_memory_allocator(BufferAllocatorType::OFFSET)
                              .build());
    const auto owner = generate_uuid();
    auto retired = MakeSegment("retained_same_name_unmount");
    retired.protocol = "tcp";
    ASSERT_TRUE(service.MountSegment(retired, owner));
    std::vector<std::string> keys;
    for (size_t i = 0; i < 4; ++i) {
        keys.push_back(PutObjectOnSegment(service, owner, retired.name));
    }
    auto survivor = retired;
    survivor.id = generate_uuid();
    survivor.base += 2 * survivor.size;
    ASSERT_TRUE(service.MountSegment(survivor, owner));
    PauseReplicaCleanup(service);

    std::unique_ptr<AllocatedBuffer> old_buffer;
    {
        auto access =
            MasterServiceTestPeer::GetSegmentPool(service).AcquireReadAccess();
        auto retired_allocator = access.GetAllocator(retired.id);
        ASSERT_NE(retired_allocator, nullptr);
        const auto* entry = access.Placement().Find(
            retired.name, AllocationCandidateKind::NATIVE);
        ASSERT_NE(entry, nullptr);
        EXPECT_EQ(entry->candidates.size(), 2u);
        const auto found = std::find_if(
            entry->candidates.begin(), entry->candidates.end(),
            [&](const AllocationCandidate* candidate) {
                return candidate->allocator_handle() == retired_allocator;
            });
        ASSERT_NE(found, entry->candidates.end());
        old_buffer = (*found)->Allocate(1024);
    }
    ASSERT_NE(old_buffer, nullptr);
    ASSERT_TRUE(old_buffer->isAvailable());
    ASSERT_TRUE(service.UnmountSegment(retired.id, owner));
    // Retirement invalidates allocated buffers immediately before metadata
    // cleanup.
    EXPECT_EQ(service.GetKeyCount(), keys.size());
    EXPECT_FALSE(old_buffer->isAvailable());
    EXPECT_FALSE(old_buffer->isAllocatorValid());
    for (const auto& key : keys) {
        const auto read = service.GetReplicaList(key, TenantId::Default());
        ASSERT_FALSE(read);
        EXPECT_EQ(read.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
    auto& pool = MasterServiceTestPeer::GetSegmentPool(service);
    const auto allocated = pool.AllocateInSegment(
        retired.name, AllocationCandidateKind::NATIVE, 1024);
    ASSERT_TRUE(allocated);
    const auto descriptor = allocated->get_descriptor();
    const auto& buffer = descriptor.get_memory_descriptor().buffer_descriptor;
    EXPECT_GE(buffer.buffer_address_, survivor.base);
    EXPECT_LE(buffer.buffer_address_ + buffer.size_,
              survivor.base + survivor.size);
    {
        auto access = pool.AcquireReadAccess();
        const auto* entry = access.Placement().Find(
            retired.name, AllocationCandidateKind::NATIVE);
        ASSERT_NE(entry, nullptr);
        EXPECT_EQ(entry->candidates.size(), 1u);
        EXPECT_EQ(access.Placement()
                      .active_entries(AllocationCandidateKind::NATIVE)
                      .size(),
                  1u);
    }
    const auto new_key = PutObjectOnSegment(service, owner, survivor.name);
    const auto read = service.GetReplicaList(new_key, TenantId::Default());
    ASSERT_TRUE(read);
    ASSERT_EQ(read->replicas.size(), 1u);
    const auto& fresh =
        read->replicas.front().get_memory_descriptor().buffer_descriptor;
    EXPECT_GE(fresh.buffer_address_, survivor.base);
    EXPECT_LE(fresh.buffer_address_ + fresh.size_,
              survivor.base + survivor.size);

    ASSERT_TRUE(service.UnmountSegment(survivor.id, owner));
    {
        auto access = pool.AcquireReadAccess();
        EXPECT_EQ(access.Placement().Find(retired.name,
                                          AllocationCandidateKind::NATIVE),
                  nullptr);
        EXPECT_TRUE(access.Placement()
                        .active_entries(AllocationCandidateKind::NATIVE)
                        .empty());
    }
}

TEST_F(MasterServiceTest, ReMountDoesNotRecoverSuspectedClient) {
    MasterService service;
    auto segment = MakeSegment("suspected_remount_segment");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());

    const auto liveness = FindClientLivenessForTest(service, client_id);
    ASSERT_TRUE(liveness);
    ASSERT_EQ(
        liveness->Evaluate(ClientLivenessRecord::Clock::now(),
                           std::chrono::seconds::zero(), std::chrono::hours(1)),
        ClientLivenessTransition::BECAME_SUSPECTED);

    ASSERT_TRUE(service.ReMountSegment({segment}, client_id).has_value());
    EXPECT_EQ(liveness->state(), ClientLivenessState::SUSPECTED);
    EXPECT_EQ(service.Ping(client_id)->client_status, ClientStatus::OK);
    EXPECT_EQ(liveness->state(), ClientLivenessState::ACTIVE);
}

TEST_F(MasterServiceTest, FailedRemountPreservesCommittedClientHostId) {
    MasterService service(
        MasterServiceConfig::builder()
            .set_memory_allocator(BufferAllocatorType::OFFSET)
            .set_allocation_strategy_type(AllocationStrategyType::LOCAL_FIRST)
            .build());
    const UUID local_owner = generate_uuid();
    const UUID remote_owner = generate_uuid();

    auto local_seg = MakeSegment("local_host_seg", /*base=*/0x100000000);
    local_seg.host_id = "host-a";
    auto remote_seg = MakeSegment("remote_host_seg", /*base=*/0x200000000);
    remote_seg.host_id = "host-b";
    ASSERT_TRUE(service.MountSegment(local_seg, local_owner).has_value());
    ASSERT_TRUE(service.MountSegment(remote_seg, remote_owner).has_value());

    auto invalid_remount = local_seg;
    invalid_remount.size *= 2;
    invalid_remount.host_id = "host-b";
    auto remount = service.ReMountSegment({invalid_remount}, local_owner);
    ASSERT_FALSE(remount.has_value());
    EXPECT_EQ(remount.error(), ErrorCode::INVALID_PARAMS);

    ReplicateConfig config;
    config.replica_num = 1;
    auto put = service.PutStart(local_owner, "local_after_failed_remount",
                                TenantId::Default(), 1024, config);
    ASSERT_TRUE(put.has_value()) << toString(put.error());
    ASSERT_EQ(put->size(), 1u);
    const auto addr =
        (*put)[0].get_memory_descriptor().buffer_descriptor.buffer_address_;
    EXPECT_GE(addr, local_seg.base);
    EXPECT_LT(addr, local_seg.base + local_seg.size);
}

TEST_F(MasterServiceTest,
       InPlaceUpsertRejectsSuspectedTargetWithoutChangingMetadata) {
    MasterService service;
    auto segment = MakeSegment("suspected_upsert_segment");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());

    const auto key = PutObjectOnSegment(service, client_id, segment.name);
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = segment.name;

    const auto liveness = FindClientLivenessForTest(service, client_id);
    ASSERT_TRUE(liveness);
    ASSERT_EQ(
        liveness->Evaluate(ClientLivenessRecord::Clock::now(),
                           std::chrono::seconds::zero(), std::chrono::hours(1)),
        ClientLivenessTransition::BECAME_SUSPECTED);

    auto upsert =
        service.UpsertStart(client_id, key, TenantId::Default(), 1024, config);
    ASSERT_FALSE(upsert.has_value());
    EXPECT_EQ(upsert.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    ASSERT_TRUE(service.Ping(client_id).has_value());
    auto get = service.GetReplicaList(key, TenantId::Default());
    ASSERT_TRUE(get.has_value()) << toString(get.error());
    ASSERT_EQ(get->replicas.size(), 1u);
    EXPECT_EQ(get->replicas.front().status, ReplicaStatus::COMPLETE);
}

TEST_F(MasterServiceTest,
       ClientOffboardingProcessesRealSegmentAndMetadataResiduals) {
    MasterService service;
    auto segment = MakeSegment("offboarding_segment");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());

    const std::string key =
        PutObjectOnSegment(service, client_id, segment.name);
    const auto liveness = FindClientLivenessForTest(service, client_id);
    ASSERT_TRUE(liveness);

    ClientOffboardingJob job;
    job.client_id = client_id;
    job.retired_session = liveness;

    ASSERT_TRUE(ProcessClientOffboardingForTest(service, job));
    EXPECT_TRUE(job.prepared_segments.empty());
    EXPECT_TRUE(job.metadata_cleanup_accepted);
    EXPECT_TRUE(job.local_ssd_unregistered);
    EXPECT_FALSE(FindClientLivenessForTest(service, client_id));
    EXPECT_FALSE(service.QuerySegmentStatusById(segment.id).has_value());

    auto exists = service.ExistKey(key, TenantId::Default());
    ASSERT_TRUE(exists.has_value());
    EXPECT_FALSE(*exists);
}

TEST_F(MasterServiceTest,
       ClientOffboardingKeepsPreparedResidualWithoutRepreparingIt) {
    MasterService service;
    const UUID client_id = generate_uuid();
    auto prepared_segment = MakeSegment("offboarding_prepared_segment");
    auto blocked_segment =
        MakeSegment("offboarding_blocked_segment", /*base=*/0x400000000);
    ASSERT_TRUE(service.MountSegment(prepared_segment, client_id).has_value());
    ASSERT_TRUE(service.MountSegment(blocked_segment, client_id).has_value());
    size_t blocked_metrics_dec_capacity = 0;
    ASSERT_EQ(ErrorCode::OK,
              PrepareUnmountSegmentForTest(service, blocked_segment.id,
                                           blocked_metrics_dec_capacity));

    ClientOffboardingJob job;
    job.client_id = client_id;
    job.retired_session = FindClientLivenessForTest(service, client_id);
    ASSERT_TRUE(job.retired_session);

    // The job names only the incarnation; each attempt finds the segments the
    // client still owns. One of them is held by another unmount, so the job
    // prepares the other and waits.
    ASSERT_FALSE(ProcessClientOffboardingForTest(service, job));
    ASSERT_EQ(job.prepared_segments.size(), 1u);
    EXPECT_EQ(job.prepared_segments.front().segment_id, prepared_segment.id);
    EXPECT_FALSE(job.metadata_cleanup_accepted);
    const auto retained_segment_id = job.prepared_segments.front().segment_id;

    // Its own prepared segment is still mounted, but must not be prepared, or
    // mistaken for another unmount's, a second time.
    ASSERT_FALSE(ProcessClientOffboardingForTest(service, job));
    ASSERT_EQ(job.prepared_segments.size(), 1u);
    EXPECT_EQ(job.prepared_segments.front().segment_id, retained_segment_id);

    ASSERT_EQ(ErrorCode::OK, CommitUnmountSegmentForTest(
                                 service, blocked_segment.id, client_id,
                                 blocked_metrics_dec_capacity));
    ASSERT_TRUE(ProcessClientOffboardingForTest(service, job));
    EXPECT_TRUE(job.prepared_segments.empty());
    EXPECT_FALSE(FindClientLivenessForTest(service, client_id));
}

TEST_F(MasterServiceTest, SessionManagerOwnsOffboardingShutdown) {
    for (bool finish_cleanup : {false, true}) {
        SCOPED_TRACE(finish_cleanup);
        MasterServiceConfig config;
        config.client_active_ttl_sec = 1;
        config.client_suspicion_ttl_sec = 1;
        MasterService service(config);
        const UUID client_id = generate_uuid();
        auto segment = MakeSegment("session_shutdown_segment");
        ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());
        size_t capacity = 0;
        ASSERT_EQ(ErrorCode::OK,
                  PrepareUnmountSegmentForTest(service, segment.id, capacity));

        // UNMOUNTING keeps the automatically scheduled cleanup retrying.
        WaitUntil([&] { return HasPendingOffboardingForTest(service); },
                  std::chrono::seconds(10));
        QuiesceClientSessionsForTest(service);
        ASSERT_TRUE(HasPendingOffboardingForTest(service));
        if (finish_cleanup) {
            ASSERT_EQ(ErrorCode::OK,
                      CommitUnmountSegmentForTest(service, segment.id,
                                                  client_id, capacity));
            // Quiesce stops monitoring, not the cleanup worker or barrier.
            WaitUntil([&] { return !HasPendingOffboardingForTest(service); },
                      std::chrono::seconds(10));
            EXPECT_FALSE(FindClientLivenessForTest(service, client_id));
        }
        StopClientSessionsForTest(service);
        // A job dropped at shutdown leaves its OFFLINE session registered, so
        // the barrier outlives the worker instead of lifting over a partial
        // cleanup.
        EXPECT_EQ(HasPendingOffboardingForTest(service), !finish_cleanup);
        if (!finish_cleanup) {
            ASSERT_EQ(ErrorCode::OK,
                      CommitUnmountSegmentForTest(service, segment.id,
                                                  client_id, capacity));
        }
    }
}

// Localhost-only HTTP server that records DELETE request lines. A test picks
// which requests (by 1-based arrival number) the server holds before it
// answers, and releases them one by one, so the cleanup worker can be stopped
// while a chosen DELETE is in flight.
class RecordingDeleteServer {
   public:
    RecordingDeleteServer() {
        listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        EXPECT_GE(listen_fd_, 0) << "socket() failed";
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        addr.sin_port = 0;
        EXPECT_EQ(0, ::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr),
                            sizeof(addr)))
            << "bind() failed";
        EXPECT_EQ(0, ::listen(listen_fd_, 16)) << "listen() failed";
        socklen_t len = sizeof(addr);
        ::getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr), &len);
        port_ = ntohs(addr.sin_port);
        thread_ = std::thread([this] { Serve(); });
    }

    ~RecordingDeleteServer() {
        {
            std::lock_guard<std::mutex> lk(mutex_);
            stopping_ = true;
        }
        cv_.notify_all();
        thread_.join();
        ::close(listen_fd_);
    }

    std::string Url() const {
        return "http://127.0.0.1:" + std::to_string(port_) + "/metadata";
    }

    // Hold the answer to the request_number-th DELETE until it is released.
    // Call before that request can arrive.
    void HoldRequest(size_t request_number) {
        std::lock_guard<std::mutex> lk(mutex_);
        held_.insert(request_number);
    }

    void ReleaseRequest(size_t request_number) {
        {
            std::lock_guard<std::mutex> lk(mutex_);
            released_.insert(request_number);
        }
        cv_.notify_all();
    }

    size_t DeleteCount() {
        std::lock_guard<std::mutex> lk(mutex_);
        return requests_.size();
    }

    // Blocks until at least count DELETE requests have arrived.
    bool WaitForDeleteCount(size_t count, std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lk(mutex_);
        return cv_.wait_for(lk, timeout,
                            [&] { return requests_.size() >= count; });
    }

    std::vector<std::string> Requests() {
        std::lock_guard<std::mutex> lk(mutex_);
        return requests_;
    }

   private:
    void Serve() {
        while (!stopping_) {
            pollfd pfd{listen_fd_, POLLIN, 0};
            if (::poll(&pfd, 1, 20) <= 0) {
                continue;
            }
            const int fd = ::accept(listen_fd_, nullptr, nullptr);
            if (fd < 0) {
                continue;
            }
            Handle(fd);
            ::close(fd);
        }
    }

    void Handle(int fd) {
        std::string request;
        char buf[1024];
        while (request.find("\r\n\r\n") == std::string::npos) {
            pollfd pfd{fd, POLLIN, 0};
            if (::poll(&pfd, 1, 2000) <= 0) {
                return;
            }
            const ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
            if (n <= 0) {
                return;
            }
            request.append(buf, static_cast<size_t>(n));
        }
        {
            std::unique_lock<std::mutex> lk(mutex_);
            requests_.push_back(request.substr(0, request.find("\r\n")));
            const size_t request_number = requests_.size();
            cv_.notify_all();
            if (held_.count(request_number) != 0) {
                cv_.wait(lk, [&] {
                    return stopping_ || released_.count(request_number) != 0;
                });
            }
        }
        static constexpr char kOk[] =
            "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n"
            "Connection: close\r\n\r\n";
        (void)::send(fd, kOk, sizeof(kOk) - 1, MSG_NOSIGNAL);
    }

    int listen_fd_ = -1;
    uint16_t port_ = 0;
    std::atomic<bool> stopping_{false};
    std::thread thread_;
    std::mutex mutex_;
    std::condition_variable cv_;
    std::vector<std::string> requests_;
    std::set<size_t> held_;
    std::set<size_t> released_;
};

// Drives one deterministic sequence against a held request:
//  1. The server holds DELETE #1 (segment_a, ram key). segment_b and
//     segment_c queue behind it as one batch.
//  2. Releasing #1 lets the worker send segment_a's rpc key (#2), then take
//     [segment_b, segment_c].
//  3. The server holds DELETE #3 (segment_b, ram key); segment_d is queued and
//     stop starts on another thread.
//  4. While #3 is held, stop has not returned (it joins the worker) and the
//     queue is empty.
//  5. Releasing #3 ends the worker without segment_b's rpc key and without
//     segment_c; stop returns.
//  6. A cleanup request after stop is dropped.
TEST_F(MasterServiceTest, StopHttpMetadataCleanupWaitsForInFlightDelete) {
    RecordingDeleteServer server;
    server.HoldRequest(1);
    server.HoldRequest(3);

    MasterService service;
    service.setHttpMetadataRemoteUrl(server.Url());
    MasterServiceTestPeer peer(service);

    std::thread stop_thread;
    // Never leave a held request or the stop thread behind on an early
    // assertion failure.
    auto cleanup = [&] {
        server.ReleaseRequest(1);
        server.ReleaseRequest(3);
        if (stop_thread.joinable()) {
            stop_thread.join();
        }
    };

    // 1. The worker takes [segment_a] and blocks inside DELETE #1.
    peer.CleanupHttpMetadataForTesting("segment_a");
    if (!server.WaitForDeleteCount(1, std::chrono::seconds(5))) {
        cleanup();
        FAIL() << "the cleanup worker never sent its first DELETE";
    }
    peer.CleanupHttpMetadataForTesting("segment_b");
    peer.CleanupHttpMetadataForTesting("segment_c");
    EXPECT_EQ(2u, peer.HttpMetadataCleanupQueueSizeForTesting());

    // 2. Release #1: the worker sends segment_a's rpc key, then takes the
    // [segment_b, segment_c] batch and blocks inside DELETE #3.
    server.ReleaseRequest(1);
    if (!server.WaitForDeleteCount(3, std::chrono::seconds(5))) {
        cleanup();
        FAIL() << "the worker did not reach DELETE #3";
    }
    EXPECT_EQ(0u, peer.HttpMetadataCleanupQueueSizeForTesting());

    // 3. Queue one more segment, then stop while #3 is in flight.
    peer.CleanupHttpMetadataForTesting("segment_d");
    EXPECT_EQ(1u, peer.HttpMetadataCleanupQueueSizeForTesting());
    // The packaged task sets the future inside the thread runtime, which
    // removes the user-code window after Stop returns. A scheduler pause of
    // more than 150 ms after the queue clear is the only residual window;
    // the queue gate above is bounded at 5 s, and a stall past the HTTP
    // client's request timeout can make a correct run finish early.
    std::packaged_task<void()> stop_task(
        [&] { service.StopHttpMetadataCleanup(); });
    auto stop_done = stop_task.get_future();
    stop_thread = std::thread(std::move(stop_task));

    // 4. Stop drops the queue at once but keeps joining the held worker.
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (peer.HttpMetadataCleanupQueueSizeForTesting() != 0 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    EXPECT_EQ(0u, peer.HttpMetadataCleanupQueueSizeForTesting())
        << "stop did not drop the queued segment";
    EXPECT_EQ(std::future_status::timeout,
              stop_done.wait_for(std::chrono::milliseconds(150)))
        << "StopHttpMetadataCleanup returned while a DELETE was in flight";

    // 5. Release #3: the worker skips segment_b's rpc key and the rest of the
    // batch, and stop returns.
    server.ReleaseRequest(3);
    stop_thread.join();
    EXPECT_EQ(std::future_status::ready,
              stop_done.wait_for(std::chrono::milliseconds(0)));
    EXPECT_EQ(3u, server.DeleteCount())
        << "the second key or the rest of the batch was sent after stop";
    const auto requests = server.Requests();
    ASSERT_EQ(3u, requests.size());
    for (const auto& request : requests) {
        EXPECT_NE(std::string::npos, request.find("DELETE "));
    }
    EXPECT_NE(std::string::npos, requests[0].find("ram"));
    EXPECT_NE(std::string::npos, requests[0].find("segment_a"));
    EXPECT_NE(std::string::npos, requests[1].find("rpc_meta"));
    EXPECT_NE(std::string::npos, requests[1].find("segment_a"));
    EXPECT_NE(std::string::npos, requests[2].find("ram"));
    EXPECT_NE(std::string::npos, requests[2].find("segment_b"));

    // 6. A late client-monitor callback must not grow the queue or send.
    peer.CleanupHttpMetadataForTesting("segment_e");
    EXPECT_EQ(0u, peer.HttpMetadataCleanupQueueSizeForTesting())
        << "a cleanup request was queued after stop";
    EXPECT_FALSE(server.WaitForDeleteCount(4, std::chrono::milliseconds(300)))
        << "a DELETE arrived after StopHttpMetadataCleanup returned";
}

TEST_F(MasterServiceTest, StopHttpMetadataCleanupIsNoOpWhenNeverStarted) {
    MasterService service;
    service.StopHttpMetadataCleanup();
    service.StopHttpMetadataCleanup();

    // Cleanup stays disabled: neither a co-located server nor a remote URL.
    MasterServiceTestPeer(service).CleanupHttpMetadataForTesting("segment_a");
    service.StopHttpMetadataCleanup();
}

TEST_F(MasterServiceTest,
       ConcurrentCopyEndAndCopyRevokeOnSameClientSerializeCleanly) {
    auto service_config =
        MasterServiceConfig::builder().set_client_live_ttl_sec(600).build();
    auto service = std::make_unique<MasterService>(service_config);
    const auto source = PrepareSimpleSegment(*service, "concurrent_copy_source",
                                             kDefaultSegmentBase);
    PrepareSimpleSegment(*service, "concurrent_copy_target",
                         kDefaultSegmentBase + kDefaultSegmentSize);

    const UUID client_id = source.client_id;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "concurrent_copy_source";

    constexpr int kNumKeys = 16;
    for (int i = 0; i < kNumKeys; ++i) {
        const std::string key = "concurrent_copy_key_" + std::to_string(i);
        PutCompletedObject(*service, client_id, key, config);
        ASSERT_TRUE(service
                        ->CopyStart(client_id, key, TenantId::Default(),
                                    "concurrent_copy_source",
                                    {"concurrent_copy_target"})
                        .has_value());

        std::promise<void> go;
        std::shared_future<void> start = go.get_future().share();
        auto end_future = std::async(std::launch::async, [&] {
            start.wait();
            return service->CopyEnd(client_id, key, TenantId::Default());
        });
        auto revoke_future = std::async(std::launch::async, [&] {
            start.wait();
            return service->CopyRevoke(client_id, key, TenantId::Default());
        });
        go.set_value();

        const auto end_res = end_future.get();
        const auto revoke_res = revoke_future.get();
        ASSERT_NE(end_res.has_value(), revoke_res.has_value());
        const auto& loser = end_res.has_value() ? revoke_res : end_res;
        EXPECT_EQ(loser.error(), ErrorCode::OBJECT_NO_REPLICATION_TASK);

        auto replicas = service->GetReplicaList(key, TenantId::Default());
        ASSERT_TRUE(replicas.has_value());
        EXPECT_EQ(replicas->replicas.size(), end_res.has_value() ? 2u : 1u);
    }
}

TEST_F(MasterServiceTest,
       ConcurrentFetchTasksOnSameClientDispatchesEachTaskOnce) {
    auto service_config =
        MasterServiceConfig::builder().set_client_live_ttl_sec(600).build();
    auto service = std::make_unique<MasterService>(service_config);
    const auto source = PrepareSimpleSegment(*service, "concurrent_task_source",
                                             kDefaultSegmentBase);
    PrepareSimpleSegment(*service, "concurrent_task_target",
                         kDefaultSegmentBase + kDefaultSegmentSize);

    const UUID client_id = source.client_id;
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = "concurrent_task_source";

    constexpr int kNumTasks = 16;
    std::set<UUID> expected_ids;
    for (int i = 0; i < kNumTasks; ++i) {
        const std::string key = "concurrent_task_key_" + std::to_string(i);
        PutCompletedObject(*service, client_id, key, config);
        auto task_id = service->CreateCopyTask(key, TenantId::Default(),
                                               {"concurrent_task_target"});
        ASSERT_TRUE(task_id.has_value());
        EXPECT_TRUE(expected_ids.insert(*task_id).second);
    }

    constexpr int kWorkers = 4;
    std::barrier sync_point(kWorkers);
    std::vector<std::future<std::vector<UUID>>> workers;
    workers.reserve(kWorkers);
    for (int w = 0; w < kWorkers; ++w) {
        workers.push_back(std::async(std::launch::async, [&] {
            std::vector<UUID> popped;
            sync_point.arrive_and_wait();
            for (;;) {
                auto batch = service->FetchTasks(client_id, /*batch_size=*/2);
                EXPECT_TRUE(batch.has_value());
                if (!batch.has_value() || batch->empty()) {
                    break;
                }
                for (const auto& assignment : *batch) {
                    popped.push_back(assignment.id);
                }
            }
            return popped;
        }));
    }

    std::vector<UUID> all_popped;
    for (auto& worker : workers) {
        auto part = worker.get();
        all_popped.insert(all_popped.end(), part.begin(), part.end());
    }
    EXPECT_EQ(all_popped.size(), static_cast<size_t>(kNumTasks));
    std::set<UUID> unique_popped(all_popped.begin(), all_popped.end());
    EXPECT_EQ(unique_popped, expected_ids);
}

TEST_F(MasterServiceTest,
       GracefulUnmountStaleTimerDoesNotUnmountRemountedSegment) {
    auto service_config =
        MasterServiceConfig::builder().set_client_live_ttl_sec(600).build();
    auto service = std::make_unique<MasterService>(service_config);
    const UUID client_id = generate_uuid();

    const Segment seg_a =
        MakeSegment("graceful_remount_a", kDefaultSegmentBase);
    const Segment seg_sentinel1 = MakeSegment(
        "graceful_sentinel_1", kDefaultSegmentBase + kDefaultSegmentSize);
    const Segment seg_sentinel2 = MakeSegment(
        "graceful_sentinel_2", kDefaultSegmentBase + 2 * kDefaultSegmentSize);

    ASSERT_TRUE(service->MountSegment(seg_a, client_id).has_value());
    ASSERT_TRUE(service->MountSegment(seg_sentinel1, client_id).has_value());
    ASSERT_TRUE(service->MountSegment(seg_sentinel2, client_id).has_value());

    auto wait_until_unmounted = [&](const UUID& target_id) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (std::chrono::steady_clock::now() < deadline) {
            {
                auto read = MasterServiceTestPeer::GetSegmentPool(*service)
                                .AcquireReadAccess();
                if (read.Catalog().Find(target_id) == nullptr) {
                    return true;
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        return false;
    };

    // Case 1: Graceful unmount scheduled -> explicitly unmounted -> remounted
    // with the same segment ID. The stale deadline must not unmount the new
    // mount.
    ASSERT_TRUE(
        service->GracefulUnmountSegment(seg_a.id, client_id, 150).has_value());
    ASSERT_TRUE(service->UnmountSegment(seg_a.id, client_id).has_value());
    ASSERT_TRUE(service->MountSegment(seg_a, client_id).has_value());

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = seg_a.name;
    PutCompletedObject(*service, client_id, "key_after_remount_1", config);

    ASSERT_TRUE(
        service->GracefulUnmountSegment(seg_sentinel1.id, client_id, 250)
            .has_value());
    ASSERT_TRUE(wait_until_unmounted(seg_sentinel1.id));

    {
        auto read =
            MasterServiceTestPeer::GetSegmentPool(*service).AcquireReadAccess();
        const auto* mounted = read.Catalog().Find(seg_a.id);
        ASSERT_NE(mounted, nullptr);
        EXPECT_EQ(mounted->status, SegmentStatus::OK);
    }
    EXPECT_TRUE(
        service->GetReplicaList("key_after_remount_1", TenantId::Default())
            .has_value());
    PutCompletedObject(*service, client_id, "key_after_stale_timer", config);

    // Case 2: Graceful unmount scheduled -> explicitly unmounted -> remounted
    // with the same segment ID -> new graceful unmount scheduled with a long
    // deadline. The stale timer must not unmount the new graceful generation.
    ASSERT_TRUE(
        service->GracefulUnmountSegment(seg_a.id, client_id, 150).has_value());
    ASSERT_TRUE(service->UnmountSegment(seg_a.id, client_id).has_value());
    ASSERT_TRUE(service->MountSegment(seg_a, client_id).has_value());
    PutCompletedObject(*service, client_id, "key_before_second_graceful",
                       config);

    ASSERT_TRUE(service->GracefulUnmountSegment(seg_a.id, client_id, 30000)
                    .has_value());
    ASSERT_TRUE(
        service->GracefulUnmountSegment(seg_sentinel2.id, client_id, 250)
            .has_value());
    ASSERT_TRUE(wait_until_unmounted(seg_sentinel2.id));

    {
        auto read =
            MasterServiceTestPeer::GetSegmentPool(*service).AcquireReadAccess();
        const auto* mounted = read.Catalog().Find(seg_a.id);
        ASSERT_NE(mounted, nullptr);
        EXPECT_EQ(mounted->status, SegmentStatus::GRACEFULLY_UNMOUNTING);
    }
    EXPECT_TRUE(
        service
            ->GetReplicaList("key_before_second_graceful", TenantId::Default())
            .has_value());

    ASSERT_TRUE(service->UnmountSegment(seg_a.id, client_id).has_value());
}

TEST_F(MasterServiceTest, SameSizeInPlaceUpsertSucceedsOnCxlReplica) {
    MasterService service(MasterServiceConfig::builder()
                              .set_enable_cxl(true)
                              .set_cxl_path("cxl-upsert-test")
                              .set_cxl_size(16 * 1024 * 1024)
                              .build());
    const UUID client_id = generate_uuid();
    Segment cxl_seg;
    cxl_seg.id = generate_uuid();
    cxl_seg.name = "cxl-client-node";
    cxl_seg.base = DEFAULT_CXL_BASE;
    cxl_seg.size = 16 * 1024 * 1024;
    cxl_seg.te_endpoint = cxl_seg.name;
    cxl_seg.protocol = "cxl";
    ASSERT_TRUE(service.MountSegment(cxl_seg, client_id));

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segment = cxl_seg.name;
    auto put_start = service.PutStart(client_id, "cxl-upsert-key",
                                      TenantId::Default(), 4096, config);
    ASSERT_TRUE(put_start.has_value());
    ASSERT_EQ(put_start->size(), 1U);
    const auto& put_desc = (*put_start)[0].get_memory_descriptor();
    EXPECT_EQ(put_desc.buffer_descriptor.protocol_, "cxl");
    EXPECT_EQ(put_desc.buffer_descriptor.transport_endpoint_, cxl_seg.name);
    const auto original_address = put_desc.buffer_descriptor.buffer_address_;
    ASSERT_TRUE(service.PutEnd(client_id, "cxl-upsert-key", TenantId::Default(),
                               ReplicaType::MEMORY));

    ReplicateConfig foreign;
    foreign.replica_num = 1;
    foreign.preferred_segment = cxl_seg.name;
    foreign.fabric_domain = "fabric-a";
    auto rejected = service.UpsertStart(client_id, "cxl-upsert-key",
                                        TenantId::Default(), 4096, foreign);
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(rejected.error(), ErrorCode::INVALID_PARAMS);

    // Same-size in-place upsert must accept the CXL replica whose
    // getSegmentName() resolves to config.cxl_path rather than cxl_seg.name.
    auto reused = service.UpsertStart(client_id, "cxl-upsert-key",
                                      TenantId::Default(), 4096, config);
    ASSERT_TRUE(reused.has_value());
    ASSERT_EQ(reused->size(), 1U);
    EXPECT_EQ(
        (*reused)[0].get_memory_descriptor().buffer_descriptor.buffer_address_,
        original_address);
    ASSERT_TRUE(service.UpsertEnd(client_id, "cxl-upsert-key",
                                  TenantId::Default(), ReplicaType::MEMORY));

    ASSERT_TRUE(service.UnmountSegment(cxl_seg.id, client_id));
    auto after_unmount_get =
        service.GetReplicaList("cxl-upsert-key", TenantId::Default());
    ASSERT_FALSE(after_unmount_get.has_value());
    EXPECT_EQ(after_unmount_get.error(), ErrorCode::OBJECT_NOT_FOUND);
    auto after_unmount = service.UpsertStart(client_id, "cxl-upsert-key",
                                             TenantId::Default(), 4096, config);
    ASSERT_FALSE(after_unmount.has_value());
    EXPECT_EQ(after_unmount.error(), ErrorCode::NO_AVAILABLE_HANDLE);
}

#ifdef USE_NOF
TEST_F(MasterServiceTest, CrossMediaUnmountLeavesOtherTierIntact) {
    auto service_config =
        MasterServiceConfig::builder().set_client_live_ttl_sec(600).build();
    auto service = std::make_unique<MasterService>(service_config);
    const UUID client_id = generate_uuid();

    const Segment mem_seg = MakeSegment("cross_media_mem", kDefaultSegmentBase);
    const NoFSegment nof_seg =
        MakeNoFSegment("cross_media_nof", "cross_media_nof_endpoint");
    ASSERT_TRUE(service->MountSegment(mem_seg, client_id).has_value());
    ASSERT_TRUE(service->MountNoFSegment(nof_seg, client_id).has_value());

    ReplicateConfig mem_cfg;
    mem_cfg.replica_num = 1;
    mem_cfg.preferred_segment = mem_seg.name;
    PutCompletedObject(*service, client_id, "cross_media_mem_key", mem_cfg);

    // Passing a memory segment ID to UnmountNoFSegment must be a no-op.
    ASSERT_TRUE(service->UnmountNoFSegment(mem_seg.id, client_id).has_value());
    {
        auto read =
            MasterServiceTestPeer::GetSegmentPool(*service).AcquireReadAccess();
        const auto* mounted_mem = read.Catalog().Find(mem_seg.id);
        ASSERT_NE(mounted_mem, nullptr);
        EXPECT_EQ(mounted_mem->status, SegmentStatus::OK);
    }
    EXPECT_TRUE(
        service->GetReplicaList("cross_media_mem_key", TenantId::Default())
            .has_value());

    // Passing an NoF segment ID to memory unmount RPCs must be a no-op.
    ASSERT_TRUE(service->UnmountSegment(nof_seg.id, client_id).has_value());
    ASSERT_TRUE(
        service->GracefulUnmountSegment(nof_seg.id, client_id, 50).has_value());
    {
        auto read =
            MasterServiceTestPeer::GetSegmentPool(*service).AcquireReadAccess();
        const auto* mounted_nof = read.Catalog().Find(nof_seg.id);
        ASSERT_NE(mounted_nof, nullptr);
        EXPECT_EQ(mounted_nof->status, SegmentStatus::OK);
    }

    ReplicateConfig nof_cfg;
    nof_cfg.replica_num = 0;
    nof_cfg.nof_replica_num = 1;
    auto put_start = service->PutStart(client_id, "cross_media_nof_key",
                                       TenantId::Default(), 1024, nof_cfg);
    ASSERT_TRUE(put_start.has_value());
    ASSERT_TRUE(service
                    ->PutEnd(client_id, "cross_media_nof_key",
                             TenantId::Default(), ReplicaType::NOF_SSD)
                    .has_value());

    ASSERT_TRUE(service->UnmountSegment(mem_seg.id, client_id).has_value());
    ASSERT_TRUE(service->UnmountNoFSegment(nof_seg.id, client_id).has_value());
}
#endif

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
