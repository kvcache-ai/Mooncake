#include "offload_storage_key.h"
#include "master_service.h"
#include "master_service/master_service_test_peer.h"
#include "object_test_helpers.h"

#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <future>
#include <limits>
#include <map>
#include <optional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <unistd.h>

#include "hot_standby_service.h"
#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/mock_metadata_store.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_storage.h"
#include "ha/oplog/oplog_batch_standby_reader.h"
#include "ha/oplog/oplog_batch_types.h"
#include "ha/oplog/oplog_applier.h"
#include "ha/oplog/ordered_oplog_writer.h"
#include "types.h"
#include "../master_service/primary_write_grants_for_testing.h"

namespace mooncake::test {

class FakeBatchHaKvBackend : public HaKvBackend {
   public:
    ErrorCode DeleteRange(std::string_view, std::string_view) override {
        return ErrorCode::INVALID_PARAMS;
    }

    ErrorCode Get(std::string_view key, std::string& value) override {
        std::lock_guard<std::mutex> lock(kvs_mutex_);
        auto it = kvs_.find(std::string(key));
        if (it == kvs_.end()) {
            return ErrorCode::ETCD_KEY_NOT_EXIST;
        }
        value = it->second;
        return ErrorCode::OK;
    }

    ErrorCode Put(std::string_view key, std::string_view value) override {
        std::lock_guard<std::mutex> lock(kvs_mutex_);
        kvs_[std::string(key)] = std::string(value);
        return ErrorCode::OK;
    }

    ErrorCode Range(std::string_view begin_key, std::string_view end_key,
                    size_t limit, std::vector<KvPair>& kvs) override {
        std::lock_guard<std::mutex> lock(kvs_mutex_);
        kvs.clear();
        for (auto it = kvs_.lower_bound(std::string(begin_key));
             it != kvs_.end() && it->first < end_key; ++it) {
            kvs.push_back({.key = it->first, .value = it->second});
            if (limit != 0 && kvs.size() >= limit) {
                break;
            }
        }
        return ErrorCode::OK;
    }

    bool SupportsTxn() const override { return true; }

    ErrorCode Txn(const KvTxn& txn) override {
        std::lock_guard<std::mutex> lock(kvs_mutex_);
        for (const auto& compare : txn.compares) {
            auto it = kvs_.find(compare.key);
            if (compare.kind == KvCompareKind::kKeyNotExists) {
                if (it != kvs_.end()) {
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
                }
            } else if (it == kvs_.end() ||
                       it->second != compare.expected_value) {
                return ErrorCode::ETCD_TRANSACTION_FAIL;
            }
        }
        for (const auto& put : txn.puts) {
            kvs_[put.key] = put.value;
        }
        return ErrorCode::OK;
    }

   private:
    std::mutex kvs_mutex_;
    std::map<std::string, std::string> kvs_;
};

class BlockingBatchHaKvBackend : public FakeBatchHaKvBackend {
   public:
    void BlockTxn() {
        std::lock_guard<std::mutex> lock(mutex_);
        blocked_ = true;
        txn_entered_ = false;
    }

    bool WaitForBlockedTxn(
        std::chrono::seconds timeout = std::chrono::seconds(2)) {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, timeout, [&] { return txn_entered_; });
    }

    void AllowTxn() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            blocked_ = false;
        }
        cv_.notify_all();
    }

    ErrorCode Txn(const KvTxn& txn) override {
        {
            std::unique_lock<std::mutex> lock(mutex_);
            txn_entered_ = true;
            cv_.notify_all();
            cv_.wait(lock, [this] { return !blocked_; });
        }
        return FakeBatchHaKvBackend::Txn(txn);
    }

   private:
    std::mutex mutex_;
    std::condition_variable cv_;
    bool blocked_{false};
    bool txn_entered_{false};
};

class FailingBatchHaKvBackend : public FakeBatchHaKvBackend {
   public:
    void SetTxnError(ErrorCode error) {
        std::lock_guard<std::mutex> lock(mutex_);
        txn_error_ = error;
        txn_calls_ = 0;
    }

    bool WaitForTxnCalls(size_t count, std::chrono::milliseconds timeout =
                                           std::chrono::milliseconds(1000)) {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, timeout, [&] { return txn_calls_ >= count; });
    }

    ErrorCode Txn(const KvTxn& txn) override {
        ErrorCode txn_error;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ++txn_calls_;
            txn_error = txn_error_;
        }
        cv_.notify_all();
        if (txn_error != ErrorCode::OK) {
            return txn_error;
        }
        return FakeBatchHaKvBackend::Txn(txn);
    }

   private:
    std::mutex mutex_;
    std::condition_variable cv_;
    ErrorCode txn_error_{ErrorCode::OK};
    size_t txn_calls_{0};
};

class GatedOrderedOpLogWriter : public OrderedOpLogWriter {
   public:
    GatedOrderedOpLogWriter(OrderedOpLogWriterConfig config,
                            WriteBatchFn write_batch)
        : OrderedOpLogWriter(std::move(config), std::move(write_batch)) {}

    ~GatedOrderedOpLogWriter() override { Stop(); }

    tl::expected<PendingHandle, ErrorCode> Commit(
        Reservation&& reservation, OpLogEntry entry,
        DurableCallback callback) override {
        if (reject_next_.exchange(false)) {
            return tl::make_unexpected(ErrorCode::PERSISTENT_FAIL);
        }
        auto result = OrderedOpLogWriter::Commit(
            std::move(reservation), std::move(entry),
            [this, callback = std::move(callback)](const OpLogEntry& durable) {
                {
                    std::unique_lock<std::mutex> lock(mutex_);
                    cv_.wait(lock, [&] {
                        return stopping_ ||
                               durable.sequence_id <= released_through_;
                    });
                }
                if (callback) {
                    callback(durable);
                }
                {
                    std::lock_guard<std::mutex> lock(mutex_);
                    completed_through_ = durable.sequence_id;
                }
                cv_.notify_all();
            });
        if (result) {
            std::lock_guard<std::mutex> lock(mutex_);
            ++submitted_count_;
            cv_.notify_all();
        }
        return result;
    }

    void RejectNextCommit() { reject_next_.store(true); }

    bool WaitForSubmittedCount(size_t count,
                               std::chrono::milliseconds timeout) {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, timeout,
                            [&] { return submitted_count_ >= count; });
    }

    tl::expected<std::vector<PendingHandle>, ErrorCode> CommitBatch(
        Reservation&& reservation, std::vector<OpLogEntry> entries,
        DurableCallback callback) override {
        if (reject_next_.exchange(false)) {
            return tl::make_unexpected(ErrorCode::PERSISTENT_FAIL);
        }
        return OrderedOpLogWriter::CommitBatch(
            std::move(reservation), std::move(entries),
            [this, callback = std::move(callback)](const OpLogEntry& durable) {
                {
                    std::unique_lock<std::mutex> lock(mutex_);
                    cv_.wait(lock, [&] {
                        return stopping_ ||
                               durable.sequence_id <= released_through_;
                    });
                }
                if (callback) {
                    callback(durable);
                }
                {
                    std::lock_guard<std::mutex> lock(mutex_);
                    completed_through_ = durable.sequence_id;
                }
                cv_.notify_all();
            });
    }

    bool PauseCallbacksAfter(
        uint64_t sequence_id,
        std::chrono::milliseconds timeout = std::chrono::seconds(1)) {
        std::unique_lock<std::mutex> lock(mutex_);
        released_through_ = sequence_id;
        return cv_.wait_for(lock, timeout,
                            [&] { return completed_through_ >= sequence_id; });
    }

    bool RunCallbacksThrough(
        uint64_t sequence_id,
        std::chrono::milliseconds timeout = std::chrono::seconds(1)) {
        std::unique_lock<std::mutex> lock(mutex_);
        released_through_ = std::max(released_through_, sequence_id);
        cv_.notify_all();
        return cv_.wait_for(lock, timeout,
                            [&] { return completed_through_ >= sequence_id; });
    }

    void Stop() override {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopping_ = true;
        }
        cv_.notify_all();
        OrderedOpLogWriter::Stop();
    }

    void ResumeCallbacks() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            released_through_ = UINT64_MAX;
        }
        cv_.notify_all();
    }

    void HoldCallbacks() {
        std::lock_guard<std::mutex> lock(mutex_);
        released_through_ = 0;
    }

   private:
    std::mutex mutex_;
    std::condition_variable cv_;
    uint64_t released_through_{UINT64_MAX};
    uint64_t completed_through_{0};
    size_t submitted_count_{0};
    std::atomic<bool> reject_next_{false};
    bool stopping_{false};
};

class RejectingOrderedOpLogWriter : public OrderedOpLogWriter {
   public:
    RejectingOrderedOpLogWriter(OrderedOpLogWriterConfig config,
                                WriteBatchFn write_batch)
        : OrderedOpLogWriter(std::move(config), std::move(write_batch)) {}

    tl::expected<PendingHandle, ErrorCode> Commit(
        Reservation&& reservation, OpLogEntry entry,
        DurableCallback callback) override {
        if (commit_error_ != ErrorCode::OK) {
            ++rejected_commits_;
            return tl::make_unexpected(commit_error_);
        }
        return OrderedOpLogWriter::Commit(
            std::move(reservation), std::move(entry), std::move(callback));
    }

    tl::expected<std::vector<PendingHandle>, ErrorCode> CommitBatch(
        Reservation&& reservation, std::vector<OpLogEntry> entries,
        DurableCallback callback) override {
        if (commit_error_ != ErrorCode::OK) {
            ++rejected_commits_;
            return tl::make_unexpected(commit_error_);
        }
        return OrderedOpLogWriter::CommitBatch(
            std::move(reservation), std::move(entries), std::move(callback));
    }

    void RejectCommitsWith(ErrorCode error) { commit_error_ = error; }

    size_t rejected_commits() const { return rejected_commits_; }

   private:
    ErrorCode commit_error_{ErrorCode::OK};
    size_t rejected_commits_{0};
};

class RejectOnceOrderedOpLogWriter : public OrderedOpLogWriter {
   public:
    RejectOnceOrderedOpLogWriter(OrderedOpLogWriterConfig config,
                                 WriteBatchFn write_batch)
        : OrderedOpLogWriter(std::move(config), std::move(write_batch)) {}

    void RejectNextCommit() { reject_next_.store(true); }

    void RejectNextSegmentUnmount() {
        reject_next_segment_unmount_.store(true);
    }

    tl::expected<PendingHandle, ErrorCode> Commit(
        Reservation&& reservation, OpLogEntry entry,
        DurableCallback callback) override {
        if (reject_next_.exchange(false)) {
            return tl::make_unexpected(ErrorCode::PERSISTENT_FAIL);
        }
        if (entry.op_type == OpType::SEGMENT_UNMOUNT &&
            reject_next_segment_unmount_.exchange(false)) {
            return tl::make_unexpected(ErrorCode::PERSISTENT_FAIL);
        }
        return OrderedOpLogWriter::Commit(
            std::move(reservation), std::move(entry), std::move(callback));
    }

    tl::expected<std::vector<PendingHandle>, ErrorCode> CommitBatch(
        Reservation&& reservation, std::vector<OpLogEntry> entries,
        DurableCallback callback) override {
        if (reject_next_.exchange(false)) {
            return tl::make_unexpected(ErrorCode::PERSISTENT_FAIL);
        }
        return OrderedOpLogWriter::CommitBatch(
            std::move(reservation), std::move(entries), std::move(callback));
    }

   private:
    std::atomic<bool> reject_next_{false};
    std::atomic<bool> reject_next_segment_unmount_{false};
};

class MasterServiceHATest : public ::testing::Test {
   protected:
    // Tests retain the exact authority returned by Start. This cache never
    // looks at current metadata to manufacture a write-completion token.
    inline static std::mutex grant_mutex;
    inline static std::map<std::pair<MasterService*, std::string>, std::string>
        write_grants;
    static void RememberGrant(
        MasterService& service, const std::string& key, const TenantId& tenant,
        const tl::expected<std::vector<Replica::Descriptor>, ErrorCode>&
            result) {
        if (!result) return;
        const auto generation = GetPrimaryWriteGeneration(*result);
        EXPECT_TRUE(generation);
        if (!generation) return;
        std::lock_guard lock(grant_mutex);
        write_grants[{&service, tenant.MakeScopedKey(key)}] = *generation;
    }
    static ObjectMeta WriteGrant(MasterService& service, const std::string& key,
                                 const TenantId& tenant) {
        std::lock_guard lock(grant_mutex);
        auto found = write_grants.find({&service, tenant.MakeScopedKey(key)});
        return {key, std::nullopt,
                found == write_grants.end() ? "" : found->second};
    }
    static auto PutStartWithGrant(MasterService& service, const UUID& client,
                                  const std::string& key,
                                  const TenantId& tenant, uint64_t size,
                                  const ReplicateConfig& config) {
        auto result = service.PutStart(client, key, tenant, size, config);
        RememberGrant(service, key, tenant, result);
        return result;
    }
    static auto UpsertStartWithGrant(MasterService& service, const UUID& client,
                                     const std::string& key,
                                     const TenantId& tenant, uint64_t size,
                                     const ReplicateConfig& config) {
        auto result = service.UpsertStart(client, key, tenant, size, config);
        RememberGrant(service, key, tenant, result);
        return result;
    }
    static auto PutEndWithGrant(MasterService& service, const UUID& client,
                                const std::string& key, const TenantId& tenant,
                                ReplicaType type) {
        return service.PutEnd(client, WriteGrant(service, key, tenant), tenant,
                              type);
    }
    static auto PutEndWithGrant(MasterService& service, const UUID& client,
                                ObjectMeta metadata, const TenantId& tenant,
                                ReplicaType type) {
        if (metadata.write_generation.value_or("").empty())
            metadata.write_generation =
                WriteGrant(service, metadata.key, tenant).write_generation;
        return service.PutEnd(client, metadata, tenant, type);
    }
    static auto UpsertEndWithGrant(MasterService& service, const UUID& client,
                                   const std::string& key,
                                   const TenantId& tenant, ReplicaType type) {
        return service.UpsertEnd(client, WriteGrant(service, key, tenant),
                                 tenant, type);
    }
    static auto UpsertEndWithGrant(MasterService& service, const UUID& client,
                                   ObjectMeta metadata, const TenantId& tenant,
                                   ReplicaType type) {
        if (metadata.write_generation.value_or("").empty())
            metadata.write_generation =
                WriteGrant(service, metadata.key, tenant).write_generation;
        return service.UpsertEnd(client, metadata, tenant, type);
    }
    static auto PutRevokeWithGrant(MasterService& service, const UUID& client,
                                   const std::string& key,
                                   const TenantId& tenant, ReplicaType type) {
        return service.PutRevoke(client, WriteGrant(service, key, tenant),
                                 tenant, type);
    }
    static auto PutRevokeWithGrant(MasterService& service, const UUID& client,
                                   ObjectMeta metadata, const TenantId& tenant,
                                   ReplicaType type) {
        if (metadata.write_generation.value_or("").empty())
            metadata.write_generation =
                WriteGrant(service, metadata.key, tenant).write_generation;
        return service.PutRevoke(client, metadata, tenant, type);
    }
    static auto UpsertRevokeWithGrant(MasterService& service,
                                      const UUID& client,
                                      const std::string& key,
                                      const TenantId& tenant,
                                      ReplicaType type) {
        return service.UpsertRevoke(client, WriteGrant(service, key, tenant),
                                    tenant, type);
    }
    static auto UpsertRevokeWithGrant(MasterService& service,
                                      const UUID& client, ObjectMeta metadata,
                                      const TenantId& tenant,
                                      ReplicaType type) {
        if (metadata.write_generation.value_or("").empty())
            metadata.write_generation =
                WriteGrant(service, metadata.key, tenant).write_generation;
        return service.UpsertRevoke(client, metadata, tenant, type);
    }
    static auto BatchPutEndWithGrant(MasterService& service, const UUID& client,
                                     std::vector<ObjectMeta> objects,
                                     const TenantId& tenant,
                                     ReplicaType type = ReplicaType::ALL) {
        for (auto& object : objects)
            if (object.write_generation.value_or("").empty())
                object.write_generation =
                    WriteGrant(service, object.key, tenant).write_generation;
        return service.BatchPutEnd(client, objects, tenant, type);
    }

    static void EnableDfsForTesting(MasterService& service) {
        MasterServiceTestPeer::EnableDfs(service) = true;
    }

    static WeightMetadataSnapshot ExportWeightMetadata(
        const MasterService& service) {
        return MasterServiceTestPeer::WeightMetadata(service).ExportSnapshot();
    }

    void CheckConcurrentWeightReplay(bool abandoned_import) {
        const std::string cluster_id = abandoned_import
                                           ? "weight_abandon_replay"
                                           : "weight_reconcile_replay";
        auto backend = std::make_shared<FakeBatchHaKvBackend>();
        auto config =
            MasterServiceConfig::builder()
                .set_enable_ha(true)
                .set_enable_oplog(true)
                .set_weight_management_oplog_capability_confirmed(true)
                .set_cluster_id(cluster_id)
                .set_oplog_batch_max_entries(1)
                .build();
        MasterService service(config);
        const WeightRevisionIdentity identity{
            .tenant_id = "default",
            .name_space = "production",
            .resource_id = "replay",
            .revision = "step-100",
            .weight_generation = 7,
        };
        const WeightMetadataSnapshot baseline{
            .metadata = {WeightRevisionMetadata{
                .identity = identity,
                .manifest =
                    {
                        .manifest_key = abandoned_import
                                            ? ""
                                            : MakeWeightManifestKey(identity),
                        .manifest_sha256 =
                            abandoned_import ? "" : std::string(64, 'a'),
                        .payload_group_id = MakeWeightPayloadGroupId(identity),
                        .payload_keys_sha256 =
                            abandoned_import ? "" : std::string(64, 'b'),
                        .payload_count = 1,
                        .logical_bytes = 1024,
                    },
                .policy =
                    WeightStoragePolicy{
                        .preferred_residency = WeightResidencyState::HOT,
                        .migration_mode = WeightMigrationMode::MANUAL},
                .availability = abandoned_import
                                    ? WeightAvailabilityState::IMPORTING
                                    : WeightAvailabilityState::READY,
                .residency = abandoned_import ? WeightResidencyState::UNKNOWN
                                              : WeightResidencyState::HOT,
                .affinity_count = 1,
                .affinity_digest = std::string(64, 'c'),
                .observed_hot_ratio = abandoned_import ? 0.0 : 1.0,
                .metadata_generation = abandoned_import ? 1u : 2u,
                .created_at_ms = 100,
                .updated_at_ms = 200,
            }},
            .leases = {},
            .operations = {},
            .next_lease_id = 1,
            .next_operation_id = 1,
        };
        ASSERT_TRUE(service.RestoreFromStandbySnapshot({}, 0, {}, baseline));
        auto* writer = InstallGatedWriter(service, backend);
        ASSERT_TRUE(writer->PauseCallbacksAfter(0));
        std::future<WeightMetadataStore::Result<WeightRevisionMetadata>> first;
        std::future<void> second;
        struct ResumeOnExit {
            GatedOrderedOpLogWriter* writer;
            ~ResumeOnExit() { writer->ResumeCallbacks(); }
        } resume{writer};
        first = std::async(std::launch::async, [&] {
            return abandoned_import ? service.AbortWeightImport({
                                          .identity = identity,
                                          .expected_metadata_generation = 1,
                                      })
                                    : service.ReconcileWeightRevision(
                                          {.identity = identity});
        });
        ASSERT_TRUE(writer->WaitForSubmittedCount(1, std::chrono::seconds(2)));
        const auto now_ms = [] {
            return static_cast<uint64_t>(
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::system_clock::now().time_since_epoch())
                    .count());
        };
        const auto first_submitted_at = now_ms();
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(1);
        // Distinct timestamps make conflicting same-generation records visible.
        while (now_ms() <= first_submitted_at &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::yield();
        }
        ASSERT_GT(now_ms(), first_submitted_at);
        second = std::async(std::launch::async, [&] {
            if (abandoned_import) {
                MasterServiceTestPeer(service)
                    .RunWeightReconciliationForTesting(now_ms(), 1);
            } else {
                (void)service.ReconcileWeightRevision({.identity = identity});
            }
        });
        // A serialized caller cannot submit while the first callback is gated.
        writer->WaitForSubmittedCount(2, std::chrono::milliseconds(150));
        writer->ResumeCallbacks();
        EXPECT_TRUE(first.get());
        second.get();
        service.StopBatchOpLogWriter();

        StandbyMetadataStore standby;
        ASSERT_TRUE(standby.RestoreWeightMetadata(baseline));
        OpLogApplier applier(&standby, cluster_id);
        OpLogBatchStandbyReader reader(cluster_id, *backend, applier);
        const auto replayed = reader.PollOnce();
        EXPECT_EQ(ErrorCode::OK, replayed.error);
        ASSERT_TRUE(replayed.durable_prefix_present);
        EXPECT_EQ(replayed.durable_prefix.last_seq + 1,
                  applier.GetExpectedSequenceId());
        EXPECT_EQ(ExportWeightMetadata(service),
                  standby.SnapshotWeightMetadata());
    }

    static void SetUpTestSuite() {
        google::InitGoogleLogging("MasterServiceHATest");
        FLAGS_logtostderr = 1;
    }

    static void TearDownTestSuite() { google::ShutdownGoogleLogging(); }

    static constexpr size_t kDefaultSegmentBase = 0x300000000;
    static constexpr size_t kDefaultSegmentSize = 1024 * 1024 * 16;
    static constexpr uint64_t kStrictTenantQuotaBytes = 4 * 1024 * 1024;
    inline static const TenantId kDefaultTenant = TenantId::Default();

    void SetUp() override {
        ::setenv("MOONCAKE_SNAPSHOT_LOCAL_PATH", LegacyOpLogRootDir().c_str(),
                 1);
    }

    void TearDown() override {
        for (const auto& path : policy_files_) {
            std::error_code ec;
            std::filesystem::remove(path, ec);
        }
        policy_files_.clear();
        std::error_code ec;
        std::filesystem::remove_all(LegacyOpLogRootDir(), ec);
        ::unsetenv("MOONCAKE_SNAPSHOT_LOCAL_PATH");
    }

    std::string LegacyOpLogRootDir() const {
        return (std::filesystem::temp_directory_path() /
                ("mooncake_master_service_ha_oplog_" +
                 std::to_string(::getpid())))
            .string();
    }

    std::string WriteTenantPolicyFile(
        const std::map<std::string, uint64_t>& tenant_quotas) {
        TenantQuotaPolicySnapshot snapshot;
        snapshot.tenant_quotas = tenant_quotas;
        auto path =
            std::filesystem::temp_directory_path() /
            ("mooncake_master_service_ha_test_" + std::to_string(::getpid()) +
             "_" + std::to_string(next_policy_file_++) + ".yaml");
        std::ofstream out(path);
        out << FormatTenantQuotaPolicyYaml(snapshot);
        out.close();
        policy_files_.push_back(path.string());
        return path.string();
    }

    MasterServiceConfig MakeStrictHAConfig(
        const std::vector<std::string>& tenants = {
            std::string(kDefaultTenant.value()), "tenant_a"}) {
        std::map<std::string, uint64_t> tenant_quotas;
        for (const auto& tenant : tenants) {
            tenant_quotas.emplace(tenant, kStrictTenantQuotaBytes);
        }
        return MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(50)
            .set_enable_ha(true)
            .set_enable_oplog(true)
            .set_cluster_id("test_cluster")
            .set_enable_multi_tenants(true)
            .set_tenant_quota_connector_type("file")
            .set_tenant_quota_connector_uri(
                WriteTenantPolicyFile(tenant_quotas))
            .build();
    }

    static bool HasOpLogWriter(const MasterService& service) {
        return MasterServiceTestPeer::OrderedOplogWriter(service) != nullptr;
    }

    static bool IsOpLogEnabled(const MasterService& service) {
        return MasterServiceTestPeer::EnableOplog(service);
    }

    static bool HasBatchOpLogStorage(const MasterService& service) {
        return MasterServiceTestPeer::BatchOplogStorage(service) != nullptr;
    }

    static std::optional<OrderedOpLogWriterTerminalState>
    GetWriterTerminalStateForTesting(const MasterService& service) {
        return MasterServiceTestPeer::OrderedOplogWriter(service)
                   ? MasterServiceTestPeer::OrderedOplogWriter(service)
                         ->GetTerminalState()
                   : std::nullopt;
    }

    Segment MakeSegment(std::string name = "test_segment",
                        size_t base = kDefaultSegmentBase,
                        size_t size = kDefaultSegmentSize) const {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = std::move(name);
        segment.base = base;
        segment.size = size;
        segment.te_endpoint = segment.name;
        return segment;
    }

#ifdef USE_NOF
    NoFSegment MakeNoFSegment(
        std::string name = "test_nof_segment",
        std::string endpoint = "test_nof_segment_endpoint",
        size_t base = kDefaultSegmentBase + kDefaultSegmentSize,
        size_t size = kDefaultSegmentSize) const {
        NoFSegment segment;
        segment.id = generate_uuid();
        segment.name = std::move(name);
        segment.base = base;
        segment.size = size;
        segment.te_endpoint = std::move(endpoint);
        return segment;
    }
#endif

    struct MountedSegmentContext {
        UUID segment_id;
        UUID client_id;
    };

    MountedSegmentContext PrepareSimpleSegment(
        MasterService& service, std::string name = "test_segment",
        size_t base = kDefaultSegmentBase,
        size_t size = kDefaultSegmentSize) const {
        Segment segment = MakeSegment(std::move(name), base, size);
        UUID client_id = generate_uuid();
        auto mount_result = service.MountSegment(segment, client_id);
        EXPECT_TRUE(mount_result.has_value());
        return {.segment_id = segment.id, .client_id = client_id};
    }

    std::string PutObject(MasterService& service, const UUID& client_id,
                          const std::string& key,
                          size_t slice_length = 1024) const {
        ReplicateConfig config;
        config.replica_num = 1;
        auto put_start = PutStartWithGrant(
            service, client_id, key, kDefaultTenant, slice_length, config);
        EXPECT_TRUE(put_start.has_value());
        EXPECT_TRUE(PutEndWithGrant(service, client_id, key, kDefaultTenant,
                                    ReplicaType::MEMORY)
                        .has_value());
        return key;
    }

    std::string PutObjectOnSegment(MasterService& service,
                                   const UUID& client_id,
                                   const std::string& key,
                                   const std::string& segment_name,
                                   size_t slice_length = 1024) const {
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {segment_name};
        auto put_start = PutStartWithGrant(
            service, client_id, key, kDefaultTenant, slice_length, config);
        EXPECT_TRUE(put_start.has_value());
        EXPECT_TRUE(PutEndWithGrant(service, client_id, key, kDefaultTenant,
                                    ReplicaType::MEMORY)
                        .has_value());
        return key;
    }

    void ReadBatchEventually(OpLogBatchStorage& storage, uint64_t batch_id,
                             OpLogBatchRecord& batch) const {
        ErrorCode read_err = ErrorCode::ETCD_KEY_NOT_EXIST;
        for (int i = 0; i < 50; ++i) {
            read_err = storage.ReadBatch(batch_id, batch);
            if (read_err == ErrorCode::OK) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        ASSERT_EQ(ErrorCode::OK, read_err);
    }

    static GatedOrderedOpLogWriter* InstallGatedWriter(
        MasterService& service, std::shared_ptr<HaKvBackend> backend) {
        MasterServiceTestPeer(service).SetBatchOpLogWriterFactoryForTesting(
            [](OrderedOpLogWriterConfig config,
               OrderedOpLogWriter::WriteBatchFn write_batch) {
                return std::make_unique<GatedOrderedOpLogWriter>(
                    std::move(config), std::move(write_batch));
            });
        EXPECT_EQ(ErrorCode::OK,
                  MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(
                      std::move(backend)));
        return static_cast<GatedOrderedOpLogWriter*>(
            MasterServiceTestPeer::OrderedOplogWriter(service).get());
    }

    static RejectingOrderedOpLogWriter* InstallRejectingWriter(
        MasterService& service, std::shared_ptr<HaKvBackend> backend) {
        MasterServiceTestPeer(service).SetBatchOpLogWriterFactoryForTesting(
            [](OrderedOpLogWriterConfig config,
               OrderedOpLogWriter::WriteBatchFn write_batch) {
                return std::make_unique<RejectingOrderedOpLogWriter>(
                    std::move(config), std::move(write_batch));
            });
        EXPECT_EQ(ErrorCode::OK,
                  MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(
                      std::move(backend)));
        return static_cast<RejectingOrderedOpLogWriter*>(
            MasterServiceTestPeer::OrderedOplogWriter(service).get());
    }

    static RejectOnceOrderedOpLogWriter* InstallRejectOnceWriter(
        MasterService& service, std::shared_ptr<HaKvBackend> backend) {
        MasterServiceTestPeer(service).SetBatchOpLogWriterFactoryForTesting(
            [](OrderedOpLogWriterConfig config,
               OrderedOpLogWriter::WriteBatchFn write_batch) {
                return std::make_unique<RejectOnceOrderedOpLogWriter>(
                    std::move(config), std::move(write_batch));
            });
        EXPECT_EQ(ErrorCode::OK,
                  MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(
                      std::move(backend)));
        return static_cast<RejectOnceOrderedOpLogWriter*>(
            MasterServiceTestPeer::OrderedOplogWriter(service).get());
    }

    static uint64_t TenantUsedBytes(MasterService& service) {
        auto snapshot =
            service.tenant_quota_policy()->GetSnapshot(kDefaultTenant);
        EXPECT_TRUE(snapshot.has_value());
        return snapshot ? snapshot->charged_bytes : 0;
    }

    void ReadRemoveBatchEventually(OpLogBatchStorage& storage,
                                   uint64_t first_batch_id,
                                   const std::string& key,
                                   OpLogBatchRecord& batch) const {
        bool saw_remove = false;
        for (int attempt = 0; attempt < 50 && !saw_remove; ++attempt) {
            for (uint64_t batch_id = first_batch_id;
                 batch_id < first_batch_id + 8 && !saw_remove; ++batch_id) {
                if (storage.ReadBatch(batch_id, batch) != ErrorCode::OK) {
                    continue;
                }
                for (const auto& entry : batch.entries) {
                    if (entry.op_type == OpType::REMOVE &&
                        entry.object_key == key) {
                        saw_remove = true;
                        break;
                    }
                }
            }
            if (!saw_remove) {
                std::this_thread::sleep_for(std::chrono::milliseconds(20));
            }
        }
        ASSERT_TRUE(saw_remove);
    }

    std::string PutObjectWithTenant(MasterService& service,
                                    const UUID& client_id,
                                    const std::string& key,
                                    const std::string& tenant_id,
                                    size_t slice_length = 1024) const {
        ReplicateConfig config;
        config.replica_num = 1;
        const TenantId tenant(tenant_id);
        auto put_start = PutStartWithGrant(service, client_id, key, tenant,
                                           slice_length, config);
        EXPECT_TRUE(put_start.has_value());
        EXPECT_TRUE(PutEndWithGrant(service, client_id, key, tenant,
                                    ReplicaType::MEMORY)
                        .has_value());
        return key;
    }

    std::string PutObjectOnSegmentWithTenant(MasterService& service,
                                             const UUID& client_id,
                                             const std::string& key,
                                             const std::string& segment_name,
                                             const std::string& tenant_id,
                                             size_t slice_length = 1024) const {
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {segment_name};
        const TenantId tenant(tenant_id);
        auto put_start = PutStartWithGrant(service, client_id, key, tenant,
                                           slice_length, config);
        EXPECT_TRUE(put_start.has_value());
        EXPECT_TRUE(PutEndWithGrant(service, client_id, key, tenant,
                                    ReplicaType::MEMORY)
                        .has_value());
        return key;
    }

    Replica::Descriptor MakeStandbyMemoryReplica(const std::string& endpoint,
                                                 size_t size = 1024) const {
        Replica::Descriptor replica;
        replica.id = 1;
        replica.status = ReplicaStatus::COMPLETE;

        MemoryDescriptor mem_desc;
        mem_desc.buffer_descriptor.transport_endpoint_ = endpoint;
        mem_desc.buffer_descriptor.buffer_address_ = 0;
        mem_desc.buffer_descriptor.size_ = size;
        replica.descriptor_variant = std::move(mem_desc);
        return replica;
    }

    Replica::Descriptor MakeStandbyLocalDiskReplica(const UUID& owner,
                                                    const std::string& endpoint,
                                                    size_t size = 1024) const {
        Replica::Descriptor replica;
        replica.id = 1;
        replica.status = ReplicaStatus::COMPLETE;

        LocalDiskDescriptor disk_desc;
        disk_desc.client_id = owner;
        disk_desc.object_size = size;
        disk_desc.transport_endpoint = endpoint;
        replica.descriptor_variant = std::move(disk_desc);
        return replica;
    }

    StandbyObjectEntry MakeStandbyObject(const std::string& key,
                                         const std::string& endpoint,
                                         size_t size = 1024) const {
        StandbyObjectMetadata metadata;
        metadata.client_id = generate_uuid();
        metadata.size = size;
        metadata.replicas.push_back(MakeStandbyMemoryReplica(endpoint, size));
        return StandbyObjectEntry{"default", key, std::move(metadata)};
    }

    StandbySegmentInfo MakeStandbyMemorySegment(
        const std::string& endpoint,
        size_t capacity = kDefaultSegmentSize) const {
        StandbySegmentInfo segment;
        segment.segment_name = endpoint;
        segment.transport_endpoint = endpoint;
        segment.capacity = capacity;
        segment.is_memory_segment = true;
        return segment;
    }

    // Use the test peer to seed an in-flight PromotionTask for a
    // given (tenant, key) so NotifyPromotionSuccess can proceed without
    // going through the on-hit admission gate (which is currently
    // restricted to the "default" tenant). Used only by the non-default
    // tenant promotion tests.
    static void SeedPromotionTaskForTesting(
        MasterService* service, const TenantId& tenant, const std::string& key,
        const UUID& holder_id, ReplicaID alloc_id, uint64_t object_size) {
        auto hold = MasterServiceTestPeer::WriteObject(
            *service, MasterServiceTestPeer::ObjectIdentity{tenant, key});
        ASSERT_TRUE(hold.has_value());
        hold->state().promotion_task = MasterServiceTestPeer::PromotionTask{
            .source_id = 0,
            .alloc_id = alloc_id,
            .object_size = object_size,
            .start_time = std::chrono::system_clock::now(),
            .holder_id = holder_id,
            .task_id = "seeded-promotion-task"};
        hold->state().is_processing = false;
        MasterServiceTestPeer::PromotionInFlight(*service).fetch_add(1);
        MasterMetricManager::instance().inc_promotion_in_flight();
    }

    static bool NeedMemoryEvictionForTesting(const MasterService& service) {
        return MasterServiceTestPeer::NeedMemEviction(service).load(
            std::memory_order_relaxed);
    }

    static tl::expected<uint64_t, ErrorCode> AppendVisibleForTesting(
        MasterService& service, OpType type, const std::string& tenant_id,
        const std::string& key, const std::string& payload) {
        return MasterServiceTestPeer(service).AppendOpLogVisibleBeforeDurable(
            type, tenant_id, key, payload);
    }

    static tl::expected<uint64_t, ErrorCode> AppendVisibleForTesting(
        MasterService& service, OpType type, const TenantId& tenant_id,
        const std::string& key, const std::string& payload) {
        return MasterServiceTestPeer(service).AppendOpLogVisibleBeforeDurable(
            type, tenant_id.value(), key, payload);
    }

    static tl::expected<OpLogEntry, ErrorCode> AppendFinalizeForTesting(
        MasterService& service, OpType type, const std::string& tenant_id,
        const std::string& key, const std::string& payload,
        MasterService::DurableFinalizeCallback callback) {
        return MasterServiceTestPeer(service).AppendOpLogWithDurableFinalize(
            type, tenant_id, key, payload, std::move(callback));
    }

    static tl::expected<OpLogEntry, ErrorCode> AppendFinalizeForTesting(
        MasterService& service, OpType type, const TenantId& tenant_id,
        const std::string& key, const std::string& payload,
        MasterService::DurableFinalizeCallback callback) {
        return MasterServiceTestPeer(service).AppendOpLogWithDurableFinalize(
            type, tenant_id.value(), key, payload, std::move(callback));
    }

    static tl::expected<OrderedOpLogWriter::Reservation, ErrorCode>
    ReserveBatchSlotForTesting(MasterService& service) {
        if (!MasterServiceTestPeer::OrderedOplogWriter(service)) {
            return tl::make_unexpected(ErrorCode::INTERNAL_ERROR);
        }
        return MasterServiceTestPeer::OrderedOplogWriter(service)->Reserve();
    }

    static void SetNeedMemEvictionForTesting(MasterService& service,
                                             bool value) {
        MasterServiceTestPeer::NeedMemEviction(service).store(value);
    }

    static bool NeedMemEvictionForTesting(const MasterService& service) {
        return MasterServiceTestPeer::NeedMemEviction(service).load();
    }

    static void ClearInvalidHandlesForTesting(MasterService& service) {
        MasterServiceTestPeer(service).ClearInvalidHandles();
    }

    static size_t ReplicaCountForTesting(MasterService& service,
                                         const TenantId& tenant_id,
                                         const std::string& key) {
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service, MasterServiceTestPeer::ObjectIdentity{tenant_id, key});
        return accessor.Exists() ? accessor.Get().CountReplicas() : 0;
    }

    static bool IsHardPinnedForTesting(MasterService& service,
                                       const TenantId& tenant_id,
                                       const std::string& key) {
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service, MasterServiceTestPeer::ObjectIdentity{tenant_id, key});
        return accessor.Exists() && accessor.Get().IsHardPinned();
    }

    static std::string GroupIdForTesting(MasterService& service,
                                         const TenantId& tenant_id,
                                         const std::string& key) {
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service, MasterServiceTestPeer::ObjectIdentity{tenant_id, key});
        return accessor.Exists() ? accessor.Get().group_id
                                 : std::string("<absent>");
    }

    static std::vector<Replica::Descriptor> ReplicaDescriptorsForTesting(
        MasterService& service, const TenantId& tenant_id,
        const std::string& key) {
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service, MasterServiceTestPeer::ObjectIdentity{tenant_id, key});
        if (!accessor.Exists()) {
            return {};
        }
        std::vector<Replica::Descriptor> descriptors;
        for (const auto& replica : accessor.Get().GetAllReplicas()) {
            descriptors.push_back(replica.get_descriptor());
        }
        return descriptors;
    }

    static bool HasMetadataEntryForTesting(MasterService& service,
                                           const TenantId& tenant_id,
                                           const std::string& key) {
        return MasterServiceTestPeer::ReadObject(
                   service,
                   MasterServiceTestPeer::ObjectIdentity{tenant_id, key})
            .has_value();
    }

    static bool HasInvalidMemoryHandleForTesting(MasterService& service,
                                                 const TenantId& tenant_id,
                                                 const std::string& key) {
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service, MasterServiceTestPeer::ObjectIdentity{tenant_id, key});
        if (!accessor.Exists()) {
            return true;
        }
        for (const auto& replica : accessor.Get().GetAllReplicas()) {
            if (replica.has_invalid_mem_handle()) {
                return true;
            }
        }
        return false;
    }

    static bool HasReadableReplicaForTesting(MasterService& service,
                                             const TenantId& tenant_id,
                                             const std::string& key) {
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service, MasterServiceTestPeer::ObjectIdentity{tenant_id, key});
        return accessor.Exists() &&
               accessor.Get().HasReplica([&service](const Replica& replica) {
                   return MasterServiceTestPeer(service).IsReplicaReadable(
                       replica);
               });
    }

    static std::shared_ptr<ClientLivenessRecord> ClientRecordForTesting(
        MasterService& service, const UUID& client_id) {
        return ClientSessionRegistryTestPeer::Find(
            MasterServiceTestPeer::ClientSessions(service), client_id);
    }

    static bool BindDiskGenerationForTesting(MasterService& service,
                                             const std::string& key,
                                             const TenantId& tenant,
                                             Replica& replica) {
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service, MasterServiceTestPeer::ObjectIdentity{tenant, key});
        if (!accessor.Exists()) return false;
        const auto disk = replica.get_descriptor().get_local_disk_descriptor();
        replica.update_local_disk_descriptor(
            disk.object_size, disk.transport_endpoint,
            MakeOffloadStorageKey(key, accessor.Get().object_generation),
            accessor.Get().object_generation);
        return true;
    }

    static tl::expected<bool, ErrorCode> AddFencedDiskReplicaForTesting(
        MasterService& service, const UUID& client_id, const std::string& key,
        const TenantId& tenant, Replica& replica) {
        if (!BindDiskGenerationForTesting(service, key, tenant, replica))
            return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        return service.AddReplica(client_id, key, tenant, replica);
    }

    static OffloadTaskItem RestorationTaskForTesting(MasterService& service,
                                                     const std::string& key,
                                                     int64_t size) {
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service,
            MasterServiceTestPeer::ObjectIdentity{kDefaultTenant, key});
        EXPECT_TRUE(accessor.Exists());
        return OffloadTaskItem{
            .tenant_id = kDefaultTenant.value(),
            .key = key,
            .size = size,
            .object_generation = accessor.Get().object_generation,
            .task_id = {},
            .restoring = true};
    }

    static tl::expected<bool, ErrorCode> AddReplicaForRetainedClientForTesting(
        MasterService& service, const UUID& client_id, const std::string& key,
        Replica& replica) {
        if (!BindDiskGenerationForTesting(service, key, kDefaultTenant,
                                          replica))
            return tl::make_unexpected(ErrorCode::OBJECT_NOT_FOUND);
        return MasterServiceTestPeer(service).AddReplicaForRetainedClient(
            client_id, key, kDefaultTenant, replica);
    }

    static bool ProcessClientOffboardingForTesting(MasterService& service,
                                                   ClientOffboardingJob& job) {
        return MasterServiceTestPeer(service).ProcessClientOffboardingJob(job);
    }

    static bool HasCompletedMemoryReplicaForTesting(MasterService& service,
                                                    const TenantId& tenant_id,
                                                    const std::string& key) {
        const auto hold = MasterServiceTestPeer::ReadObject(
            service, MasterServiceTestPeer::ObjectIdentity{tenant_id, key});
        return hold.has_value() &&
               hold->metadata().HasReplica([](const Replica& replica) {
                   return replica.is_memory_replica() && replica.is_completed();
               });
    }

    static bool MemoryReplicaAffiliatedWithForTesting(
        MasterService& service, const TenantId& tenant_id,
        const std::string& key,
        const std::shared_ptr<ClientLivenessRecord>& record) {
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service, MasterServiceTestPeer::ObjectIdentity{tenant_id, key});
        if (!accessor.Exists()) {
            return false;
        }
        return accessor.Get().HasReplica([&](const Replica& replica) {
            return replica.is_memory_replica() &&
                   replica.isAffiliatedWith(record);
        });
    }

    static void SetLeaseDeadlineForTesting(
        MasterService& service, const TenantId& tenant_id,
        const std::string& key,
        std::chrono::system_clock::time_point deadline) {
        MasterServiceTestPeer::MetadataAccessorRW accessor(
            &service, MasterServiceTestPeer::ObjectIdentity{tenant_id, key});
        ASSERT_TRUE(accessor.Exists());
        SpinLocker locker(&accessor.Get().lock);
        accessor.Get().lease_->SetDeadline(deadline);
    }

    static std::chrono::system_clock::time_point LeaseDeadlineForTesting(
        MasterService& service, const TenantId& tenant_id,
        const std::string& key) {
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service, MasterServiceTestPeer::ObjectIdentity{tenant_id, key});
        EXPECT_TRUE(accessor.Exists());
        if (!accessor.Exists()) {
            return {};
        }
        SpinLocker locker(&accessor.Get().lock);
        return accessor.Get().lease_->ExpiresAt();
    }

    static uint64_t EvictNamespaceMemoryForTesting(MasterService& service,
                                                   const TenantId& tenant_id,
                                                   uint64_t target_bytes) {
        return MasterServiceTestPeer(service)
            .EvictNamespaceMemory(tenant_id, target_bytes)
            .freed_bytes;
    }

    static std::unique_lock<std::shared_mutex> LockSnapshotForTesting(
        MasterService& service) {
        return std::unique_lock<std::shared_mutex>(
            MasterServiceTestPeer::MasterStateMutex(service));
    }

    // Holds `key` exclusively, whether or not it holds an object, the way a
    // write path holds it.
    static route::WriteGuard LockKeyForTesting(MasterService& service,
                                               const TenantId& tenant_id,
                                               const std::string& key) {
        return MasterServiceTestPeer(service)
            .GetOrCreateNamespace(tenant_id)
            .objects.WriteKey(key);
    }

    template <typename CreateTask>
    static bool CreateTaskReleasesMetadataBeforeServingGuardForTesting(
        MasterService& service, const UUID& source_client,
        const TenantId& tenant_id, const std::string& key,
        CreateTask create_task) {
        auto serving_guard = MasterServiceTestPeer::ClientSessions(service)
                                 .TryAcquireServingSession(source_client);
        if (!serving_guard) {
            return false;
        }

        auto segment_lock = std::make_unique<ScopedSegmentAccess>(
            MasterServiceTestPeer::SegmentManager(service).getSegmentAccess());
        auto task = std::async(std::launch::async, std::move(create_task));
        const metadata::Namespace* ns =
            MasterServiceTestPeer::Namespaces(service).Lookup(tenant_id);
        if (ns == nullptr) {
            return false;
        }
        const auto wait_for_metadata = [&](bool available, auto timeout) {
            const auto deadline = std::chrono::steady_clock::now() + timeout;
            while (std::chrono::steady_clock::now() < deadline) {
                if (ObjectRouteTestPeer::KeyLockFree(ns->objects, key) ==
                    available) {
                    return true;
                }
                std::this_thread::yield();
            }
            return false;
        };

        const bool reached_discovery =
            wait_for_metadata(false, std::chrono::seconds(5));
        segment_lock.reset();
        const bool metadata_released =
            reached_discovery &&
            wait_for_metadata(true, std::chrono::seconds(1));
        serving_guard.reset();
        return task.get().has_value() && reached_discovery && metadata_released;
    }

    // PutStart is the only caller in this test that holds the snapshot
    // barrier shared. The test holds its key, so an unavailable barrier means
    // PutStart finished the session lookups and is waiting for that key.
    static bool PutStartHoldsSnapshotAfterClientReleaseForTesting(
        MasterService& service) {
        std::unique_lock<std::shared_mutex> snapshot_lock(
            MasterServiceTestPeer::MasterStateMutex(service), std::try_to_lock);
        return !snapshot_lock.owns_lock();
    }

    static void StopClientSessionsForTesting(MasterService& service) {
        // These tests drive residual jobs manually, without live listeners.
        MasterServiceTestPeer::ClientSessions(service).Stop();
    }

    static ClientSessionRegistry::RestoreBatch RestoreClientsForTesting(
        MasterService& service) {
        return MasterServiceTestPeer::ClientSessions(service).BeginRestore();
    }

    static size_t SegmentAllocatedSizeForTesting(MasterService& service,
                                                 const std::string& name) {
        auto access =
            MasterServiceTestPeer::SegmentManager(service).getAllocatorAccess();
        const auto* allocators =
            access.getAllocatorManager().getAllocators(name);
        EXPECT_NE(allocators, nullptr);
        EXPECT_EQ(allocators == nullptr ? 0 : allocators->size(), 1);
        const auto allocator = allocators == nullptr || allocators->empty()
                                   ? nullptr
                                   : allocators->front()->GetAllocator();
        return allocator ? allocator->size() : 0;
    }

    // Allocated gauges are an observability projection, so refresh them from
    // the service snapshot before reading them in assertions.
    static int64_t ProjectedAllocatedMem(MasterService& service) {
        auto& metrics = MasterMetricManager::instance();
        metrics.project_storage_usage(service.GetStorageUsageSnapshot());
        return metrics.get_allocated_mem_size();
    }

    static void EraseObjectForTesting(MasterService& service,
                                      const TenantId& tenant_id,
                                      const std::string& key) {
        MasterServiceTestPeer::MetadataAccessorRW accessor(
            &service, MasterServiceTestPeer::ObjectIdentity{tenant_id, key});
        ASSERT_TRUE(accessor.Exists());
        accessor.Erase();
    }

    static void PrepareUnmountSegmentForTesting(MasterService& service,
                                                const UUID& segment_id) {
        auto segment_access =
            MasterServiceTestPeer::SegmentManager(service).getSegmentAccess();
        size_t metrics_dec_capacity = 0;
        ASSERT_EQ(ErrorCode::OK, segment_access.PrepareUnmountSegment(
                                     segment_id, metrics_dec_capacity));
    }

    static std::vector<ReplicaID> MarkCompletedReplicasRemovedForTesting(
        MasterService& service, const TenantId& tenant_id,
        const std::string& key) {
        MasterServiceTestPeer::MetadataAccessorRW accessor(
            &service, MasterServiceTestPeer::ObjectIdentity{tenant_id, key});
        if (!accessor.Exists()) {
            return {};
        }
        std::vector<ReplicaID> ids;
        accessor.Get().VisitReplicas(&Replica::fn_is_completed,
                                     [&ids](Replica& replica) {
                                         ids.push_back(replica.id());
                                         replica.mark_removed();
                                     });
        return ids;
    }

    static void FinalizeRemovedReplicasForTesting(
        MasterService& service, const OpLogEntry& durable_entry,
        const std::vector<ReplicaID>& replica_ids) {
        MasterServiceTestPeer(service).FinalizeRemovedReplicasAfterDurable(
            durable_entry, replica_ids);
    }

    static void SetLocalDiskUsedBytesForTesting(MasterService& service,
                                                const UUID& client_id,
                                                int64_t used_bytes) {
        auto usage =
            MasterServiceTestPeer::LocalSsdManager(service).GetUsage(client_id);
        ASSERT_TRUE(usage.has_value());
        MasterServiceTestPeer::LocalSsdManager(service).AdjustUsedBytes(
            client_id, used_bytes - usage->used_bytes);
    }

    static int64_t GetLocalDiskUsedBytesForTesting(
        MasterService& service, const std::string& segment_name) {
        auto access =
            MasterServiceTestPeer::SegmentManager(service).getAllocatorAccess();
        auto client_id = access.GetOwnerClientId(segment_name);
        if (!client_id) {
            return 0;
        }
        auto usage = MasterServiceTestPeer::LocalSsdManager(service).GetUsage(
            *client_id);
        return usage ? usage->used_bytes : 0;
    }

    struct OffloadState {
        size_t tasks{0};
        uint32_t memory_refs{0};
        size_t completed_memory{0};
        size_t removed_memory{0};
        size_t completed_disk{0};
        std::vector<std::string> endpoints;
    };

    static OffloadState InspectOffload(MasterService& service,
                                       const std::string& key) {
        OffloadState result;
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service,
            MasterServiceTestPeer::ObjectIdentity{kDefaultTenant, key});
        if (!accessor.Exists()) return result;
        result.tasks = accessor.GetState().offloading_task.has_value();
        for (const auto& replica : accessor.Get().GetAllReplicas()) {
            if (replica.is_memory_replica()) {
                result.memory_refs += replica.get_refcnt();
                result.completed_memory += replica.is_completed();
                result.removed_memory +=
                    replica.status() == ReplicaStatus::REMOVED;
            } else if (replica.is_local_disk_replica() &&
                       replica.is_completed()) {
                ++result.completed_disk;
                result.endpoints.push_back(replica.get_descriptor()
                                               .get_local_disk_descriptor()
                                               .transport_endpoint);
            }
        }
        return result;
    }

    void ReplayThrough(OpLogBatchStorage& storage, uint64_t last_batch,
                       MockMetadataStore& standby,
                       const std::string& cluster_id) {
        OpLogApplier applier(&standby, cluster_id);
        for (uint64_t id = 1; id <= last_batch; ++id) {
            OpLogBatchRecord batch;
            ReadBatchEventually(storage, id, batch);
            ASSERT_EQ(applier.ApplyOpLogEntries(batch.entries),
                      batch.entries.size());
        }
    }

    void PutTwoMemoryReplicas(MasterService& service, const UUID& client,
                              const std::string& key,
                              const std::vector<std::string>& segments) {
        ReplicateConfig config;
        config.replica_num = 2;
        config.preferred_segments = segments;
        auto start = PutStartWithGrant(service, client, key, kDefaultTenant,
                                       1024, config);
        ASSERT_TRUE(start.has_value()) << toString(start.error());
        ASSERT_EQ(start->size(), 2u);
        ASSERT_TRUE(PutEndWithGrant(service, client, key, kDefaultTenant,
                                    ReplicaType::MEMORY)
                        .has_value());
    }

    std::vector<std::string> policy_files_;
    int next_policy_file_{0};
};

class MasterServiceBatchRecordE2ETest : public MasterServiceHATest {};

TEST_F(MasterServiceHATest, PutStartWithoutMemorySegmentsDoesNotArmEviction) {
    MasterService service(MasterServiceConfig::builder()
                              .set_enable_ha(false)
                              .set_eviction_ratio(0.0)
                              .set_eviction_high_watermark_ratio(1.0)
                              .build());
    ReplicateConfig config;
    config.replica_num = 1;

    auto result =
        PutStartWithGrant(service, generate_uuid(), "no_memory_segments",
                          kDefaultTenant, 1024, config);

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_FALSE(NeedMemoryEvictionForTesting(service));
}

TEST_F(MasterServiceHATest,
       PutStartWithFewerMemorySegmentsThanReplicasDoesNotArmEviction) {
    MasterService service(MasterServiceConfig::builder()
                              .set_enable_ha(false)
                              .set_eviction_ratio(0.0)
                              .set_eviction_high_watermark_ratio(1.0)
                              .build());
    const auto mounted =
        PrepareSimpleSegment(service, "insufficient_segment_count");
    ReplicateConfig config;
    config.replica_num = 2;

    auto result = PutStartWithGrant(
        service, mounted.client_id, "insufficient_segment_count",
        kDefaultTenant, 2 * kDefaultSegmentSize, config);

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_FALSE(NeedMemoryEvictionForTesting(service));
}

TEST_F(MasterServiceHATest,
       PutStartAllocationFailureWithEnoughMemorySegmentsArmsEviction) {
    MasterService service(MasterServiceConfig::builder()
                              .set_enable_ha(false)
                              .set_eviction_ratio(0.0)
                              .set_eviction_high_watermark_ratio(1.0)
                              .build());
    const auto first = PrepareSimpleSegment(service, "full_segment_1");
    PrepareSimpleSegment(service, "full_segment_2",
                         kDefaultSegmentBase + kDefaultSegmentSize);
    ReplicateConfig config;
    config.replica_num = 2;

    auto result =
        PutStartWithGrant(service, first.client_id, "enough_full_segments",
                          kDefaultTenant, 2 * kDefaultSegmentSize, config);

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_TRUE(NeedMemoryEvictionForTesting(service));
}

TEST_F(MasterServiceHATest,
       PutStartWithTooFewMemorySegmentsPreservesArmedEviction) {
    MasterService service(MasterServiceConfig::builder()
                              .set_enable_ha(false)
                              .set_eviction_ratio(0.0)
                              .set_eviction_high_watermark_ratio(1.0)
                              .build());
    const auto first = PrepareSimpleSegment(service, "preserve_flag_segment_1");
    const auto second =
        PrepareSimpleSegment(service, "preserve_flag_segment_2",
                             kDefaultSegmentBase + kDefaultSegmentSize);
    ReplicateConfig config;
    config.replica_num = 2;

    auto first_result =
        PutStartWithGrant(service, first.client_id, "arm_eviction",
                          kDefaultTenant, 2 * kDefaultSegmentSize, config);
    ASSERT_FALSE(first_result.has_value());
    ASSERT_TRUE(NeedMemoryEvictionForTesting(service));
    ASSERT_TRUE(service.UnmountSegment(second.segment_id, second.client_id)
                    .has_value());

    auto second_result =
        PutStartWithGrant(service, first.client_id, "preserve_armed_eviction",
                          kDefaultTenant, 2 * kDefaultSegmentSize, config);

    ASSERT_FALSE(second_result.has_value());
    EXPECT_EQ(second_result.error(), ErrorCode::NO_AVAILABLE_HANDLE);
    EXPECT_TRUE(NeedMemoryEvictionForTesting(service));
}

TEST_F(MasterServiceHATest, RestoreFromStandbyPreservesMemoryBufferDescriptor) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "standby_restore_segment";
    const size_t size = 4096;
    const uintptr_t address = 0x12345000;
    auto object = MakeStandbyObject("standby_restore_key", endpoint, size);
    object.metadata.object_generation = "persisted-generation-token";
    auto& descriptor = object.metadata.replicas.front()
                           .get_memory_descriptor()
                           .buffer_descriptor;
    descriptor.buffer_address_ = address;
    descriptor.protocol_ = "tcp";

    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {object}, 7, {MakeStandbyMemorySegment(endpoint)})
                    .has_value());

    auto replicas = ReplicaDescriptorsForTesting(service, kDefaultTenant,
                                                 "standby_restore_key");
    ASSERT_EQ(replicas.size(), 1);
    ASSERT_TRUE(replicas.front().is_memory_replica());
    const auto& restored =
        replicas.front().get_memory_descriptor().buffer_descriptor;
    EXPECT_EQ(restored.size_, size);
    EXPECT_EQ(restored.buffer_address_, address);
    EXPECT_EQ(restored.protocol_, "tcp");
    EXPECT_EQ(restored.transport_endpoint_, endpoint);
    MasterServiceTestPeer::MetadataAccessorRO restored_metadata(
        &service, MasterServiceTestPeer::ObjectIdentity{kDefaultTenant,
                                                        "standby_restore_key"});
    ASSERT_TRUE(restored_metadata.Exists());
    EXPECT_EQ(restored_metadata.Get().object_generation,
              "persisted-generation-token");
}

TEST_F(MasterServiceHATest, PromotionRestoresObjectChecksum) {
    const std::string endpoint = "checksum_restore_segment";
    auto legacy_object = MakeStandbyObject("checksum_legacy_key", endpoint);
    legacy_object.metadata.object_checksum = 0x1234;
    legacy_object.metadata.session_id = "legacy-session";
    legacy_object.metadata.residency_affinity_id = "legacy-affinity";
    auto batch_object = MakeStandbyObject("checksum_batch_key", endpoint);
    batch_object.metadata.object_checksum = 0;
    batch_object.metadata.session_id = "batch-session";
    batch_object.metadata.residency_affinity_id = "batch-affinity";

    MasterService legacy_service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    ASSERT_TRUE(
        legacy_service
            .RestoreFromStandbySnapshot({legacy_object}, 7,
                                        {MakeStandbyMemorySegment(endpoint)})
            .has_value());
    MasterServiceTestPeer::MetadataAccessorRO legacy_accessor(
        &legacy_service, MasterServiceTestPeer::ObjectIdentity{
                             kDefaultTenant, legacy_object.key});
    ASSERT_TRUE(legacy_accessor.Exists());
    EXPECT_EQ(legacy_accessor.Get().GetPart(0).checksum(),
              std::optional<uint64_t>(0x1234));
    EXPECT_EQ("legacy-session", legacy_accessor.Get().session_id);
    EXPECT_EQ("legacy-affinity", legacy_accessor.Get().residency_affinity_id);

    auto source = std::make_unique<StandbyMetadataStore>();
    ASSERT_TRUE(source->PutMetadata(batch_object.tenant_id, batch_object.key,
                                    batch_object.metadata));
    BatchOpLogPromotionHandoff handoff;
    handoff.metadata_store = std::move(source);
    handoff.segments = {MakeStandbyMemorySegment(endpoint)};
    handoff.applied_cursor = {.batch_id = 7, .last_seq = 7};
    handoff.max_replica_id = batch_object.metadata.replicas.front().id;

    MasterService batch_service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    ASSERT_TRUE(
        batch_service.RestoreFromBatchOpLogPromotion(handoff, 1).has_value());
    MasterServiceTestPeer::MetadataAccessorRO batch_accessor(
        &batch_service, MasterServiceTestPeer::ObjectIdentity{
                            kDefaultTenant, batch_object.key});
    ASSERT_TRUE(batch_accessor.Exists());
    EXPECT_EQ(batch_accessor.Get().GetPart(0).checksum(),
              std::optional<uint64_t>(0));
    EXPECT_EQ("batch-session", batch_accessor.Get().session_id);
    EXPECT_EQ("batch-affinity", batch_accessor.Get().residency_affinity_id);
}

TEST_F(MasterServiceHATest, RestoreFromStandbyPreservesReplicaIds) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "standby_replica_id_segment";
    PrepareSimpleSegment(service, endpoint);
    auto object = MakeStandbyObject("standby_replica_id_key", endpoint);
    object.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 4096;
    object.metadata.replicas.front().id = 41;
    auto removed = MakeStandbyMemoryReplica(endpoint);
    removed.id = 42;
    removed.status = ReplicaStatus::REMOVED;
    object.metadata.replicas.push_back(std::move(removed));

    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {object}, 7, {MakeStandbyMemorySegment(endpoint)})
                    .has_value());

    auto replicas = ReplicaDescriptorsForTesting(service, kDefaultTenant,
                                                 "standby_replica_id_key");
    ASSERT_EQ(replicas.size(), 2);
    EXPECT_EQ(replicas[0].id, 41);
    EXPECT_EQ(replicas[1].id, 42);

    const UUID client_id = generate_uuid();
    const std::string new_key = "standby_replica_id_new_key";
    PutObjectOnSegment(service, client_id, new_key, endpoint);
    auto new_replicas =
        ReplicaDescriptorsForTesting(service, kDefaultTenant, new_key);
    ASSERT_EQ(new_replicas.size(), 1);
    EXPECT_GE(new_replicas.front().id, 43);
}

TEST_F(MasterServiceHATest, BatchPromotionCopiesMultipleChunksAndPreservesIds) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    const std::string endpoint = "batch_promotion_segment";

    auto first = MakeStandbyObject("batch_promotion_first", endpoint);
    first.metadata.replicas.front().id = 41;
    first.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    auto second = MakeStandbyObject("batch_promotion_second", endpoint);
    second.tenant_id = "batch-promotion-tenant";
    second.metadata.replicas.front().id = 42;
    second.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 4096;

    auto source = std::make_unique<StandbyMetadataStore>();
    ASSERT_TRUE(
        source->PutMetadata(first.tenant_id, first.key, first.metadata));
    ASSERT_TRUE(
        source->PutMetadata(second.tenant_id, second.key, second.metadata));
    BatchOpLogPromotionHandoff handoff;
    handoff.metadata_store = std::move(source);
    handoff.segments = {MakeStandbyMemorySegment(endpoint)};
    handoff.applied_cursor = {.batch_id = 7, .last_seq = 7};
    handoff.max_replica_id = 42;

    ASSERT_TRUE(service.RestoreFromBatchOpLogPromotion(handoff, 1).has_value());
    ASSERT_TRUE(handoff.metadata_store);
    EXPECT_EQ(2u, handoff.metadata_store->GetKeyCount());
    EXPECT_TRUE(handoff.metadata_store->Exists(first.tenant_id, first.key));
    EXPECT_TRUE(handoff.metadata_store->Exists(second.tenant_id, second.key));
    auto first_descriptors =
        ReplicaDescriptorsForTesting(service, kDefaultTenant, first.key);
    auto second_descriptors = ReplicaDescriptorsForTesting(
        service, TenantId(second.tenant_id), second.key);
    ASSERT_EQ(first_descriptors.size(), 1);
    ASSERT_EQ(second_descriptors.size(), 1);
    EXPECT_EQ(first_descriptors.front().id, 41);
    EXPECT_EQ(second_descriptors.front().id, 42);
}

TEST_F(MasterServiceHATest, BatchPromotionRejectsCrossChunkOverlap) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    const std::string endpoint = "batch_promotion_overlap_segment";
    auto first = MakeStandbyObject("batch_promotion_overlap_first", endpoint);
    first.metadata.replicas.front().id = 51;
    first.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    auto second = MakeStandbyObject("batch_promotion_overlap_second", endpoint);
    second.metadata.replicas.front().id = 52;
    second.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;

    auto source = std::make_unique<StandbyMetadataStore>();
    ASSERT_TRUE(
        source->PutMetadata(first.tenant_id, first.key, first.metadata));
    ASSERT_TRUE(
        source->PutMetadata(second.tenant_id, second.key, second.metadata));
    BatchOpLogPromotionHandoff handoff;
    handoff.metadata_store = std::move(source);
    handoff.segments = {MakeStandbyMemorySegment(endpoint)};
    handoff.applied_cursor = {.batch_id = 7, .last_seq = 7};
    handoff.max_replica_id = 52;

    auto result = service.RestoreFromBatchOpLogPromotion(handoff, 1);

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, result.error());
    ASSERT_TRUE(handoff.metadata_store);
    EXPECT_EQ(2u, handoff.metadata_store->GetKeyCount());
    EXPECT_TRUE(handoff.metadata_store->Exists(first.tenant_id, first.key));
    EXPECT_TRUE(handoff.metadata_store->Exists(second.tenant_id, second.key));
    EXPECT_EQ(
        HasMetadataEntryForTesting(service, kDefaultTenant, first.key) +
            HasMetadataEntryForTesting(service, kDefaultTenant, second.key),
        1);
}

TEST_F(MasterServiceHATest,
       BatchPromotionRestoreLeavesHandoffIntactForPreserve) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    const std::string endpoint = "batch_promotion_preserve_segment";
    auto object = MakeStandbyObject("batch_promotion_preserve_key", endpoint);
    object.metadata.replicas.front().id = 61;
    object.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;

    auto source = std::make_unique<StandbyMetadataStore>();
    ASSERT_TRUE(
        source->PutMetadata(object.tenant_id, object.key, object.metadata));
    BatchOpLogPromotionHandoff handoff;
    handoff.metadata_store = std::move(source);
    handoff.segments = {MakeStandbyMemorySegment(endpoint)};
    handoff.applied_cursor = {.batch_id = 11, .last_seq = 11};
    handoff.max_replica_id = 61;

    ASSERT_TRUE(service.RestoreFromBatchOpLogPromotion(handoff, 1).has_value());
    ASSERT_TRUE(handoff.metadata_store);
    EXPECT_EQ(1u, handoff.metadata_store->GetKeyCount());
    EXPECT_TRUE(handoff.metadata_store->Exists(object.tenant_id, object.key));
    auto replicas =
        ReplicaDescriptorsForTesting(service, kDefaultTenant, object.key);
    ASSERT_EQ(replicas.size(), 1);
    EXPECT_EQ(replicas.front().id, 61);

    HotStandbyConfig config;
    config.enable_verification = false;
    HotStandbyService standby(config);
    ASSERT_EQ(ErrorCode::OK,
              standby.PreservePromotionBaseline(
                  std::move(handoff.metadata_store), handoff.applied_cursor,
                  /*producer_view_version=*/7, handoff.segments));
    EXPECT_EQ(11u, standby.GetSyncStatus().applied_seq_id);
    EXPECT_EQ(1u, standby.GetMetadataCount());
}

TEST_F(MasterServiceHATest, RestoreRejectsInvalidReplicaIds) {
    const std::string endpoint = "standby_invalid_replica_id_segment";
    for (const ReplicaID id :
         {ReplicaID{0}, std::numeric_limits<ReplicaID>::max()}) {
        MasterService service(
            MasterServiceConfig::builder().set_enable_ha(false).build());
        auto object = MakeStandbyObject("standby_invalid_replica_id", endpoint);
        object.metadata.replicas.front().id = id;

        auto result = service.RestoreFromStandbySnapshot(
            {object}, 7, {MakeStandbyMemorySegment(endpoint)});
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    }

    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    auto object = MakeStandbyObject("standby_duplicate_replica_id", endpoint);
    auto duplicate = MakeStandbyMemoryReplica(endpoint);
    duplicate.id = object.metadata.replicas.front().id;
    duplicate.status = ReplicaStatus::REMOVED;
    object.metadata.replicas.push_back(std::move(duplicate));

    auto result = service.RestoreFromStandbySnapshot(
        {object}, 7, {MakeStandbyMemorySegment(endpoint)});
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);

    auto first = MakeStandbyObject("standby_cross_object_id_first", endpoint);
    auto second = MakeStandbyObject("standby_cross_object_id_second", endpoint);
    first.metadata.replicas.front().id = 73;
    second.metadata.replicas.front().id = 73;
    second.metadata.replicas.front().status = ReplicaStatus::REMOVED;
    ASSERT_TRUE(
        service
            .RestoreFromStandbySnapshot({first, second}, 7,
                                        {MakeStandbyMemorySegment(endpoint)})
            .has_value());
}

TEST_F(MasterServiceHATest, FailedRestoreDoesNotAdvanceReplicaIdCounter) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    PrepareSimpleSegment(service, "replica_id_counter");
    const UUID first_client = generate_uuid();
    const std::string first_key = "replica_id_counter_first";
    PutObjectOnSegment(service, first_client, first_key, "replica_id_counter");
    const auto first =
        ReplicaDescriptorsForTesting(service, kDefaultTenant, first_key);
    ASSERT_EQ(first.size(), 1);

    // With the tolerant restore, a whole-restore failure only happens when
    // nothing lands at all. Give both entries unknown endpoints so neither
    // can land, then the counter must stay exactly where it was.
    auto valid = MakeStandbyObject("replica_id_counter_valid",
                                   "unknown_replica_id_endpoint_a");
    valid.metadata.replicas.front().id = first.front().id + 1000;
    valid.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 4096;
    auto invalid = MakeStandbyObject("replica_id_counter_invalid",
                                     "unknown_replica_id_endpoint_b");
    invalid.metadata.replicas.front().id = first.front().id + 2000;
    auto result = service.RestoreFromStandbySnapshot(
        {valid, invalid}, 7, {MakeStandbyMemorySegment("replica_id_counter")});
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "replica_id_counter_valid"),
              0);

    const UUID second_client = generate_uuid();
    const std::string second_key = "replica_id_counter_second";
    PutObjectOnSegment(service, second_client, second_key,
                       "replica_id_counter");
    const auto second =
        ReplicaDescriptorsForTesting(service, kDefaultTenant, second_key);
    ASSERT_EQ(second.size(), 1);
    EXPECT_EQ(second.front().id, first.front().id + 1);
}

TEST_F(MasterServiceHATest,
       StandbyMemoryRemainsUnaffiliatedUntilActualOwnerRemounts) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string key = "standby_unaffiliated_key";
    const std::string endpoint = "standby_unaffiliated_segment";
    auto object = MakeStandbyObject(key, endpoint);
    const UUID writer_id = object.metadata.client_id;
    object.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;

    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {object}, 7, {MakeStandbyMemorySegment(endpoint)})
                    .has_value());
    EXPECT_FALSE(ClientRecordForTesting(service, writer_id));
    auto before_remount = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_FALSE(before_remount.has_value());
    EXPECT_EQ(before_remount.error(), ErrorCode::REPLICA_IS_NOT_READY);

    const UUID actual_owner = generate_uuid();
    ASSERT_TRUE(service.ReMountSegment({MakeSegment(endpoint)}, actual_owner)
                    .has_value());
    const auto actual_record = ClientRecordForTesting(service, actual_owner);
    ASSERT_TRUE(actual_record);
    EXPECT_FALSE(ClientRecordForTesting(service, writer_id));
    EXPECT_TRUE(MemoryReplicaAffiliatedWithForTesting(service, kDefaultTenant,
                                                      key, actual_record));
}

TEST_F(MasterServiceHATest, RestoreFromStandbyPreservesHardPinned) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string key = "standby_restore_hard_pinned";
    const std::string endpoint = "standby_restore_hard_pinned_segment";
    auto object = MakeStandbyObject(key, endpoint);
    object.metadata.hard_pinned = true;

    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {object}, 7, {MakeStandbyMemorySegment(endpoint)})
                    .has_value());
    EXPECT_TRUE(IsHardPinnedForTesting(service, kDefaultTenant, key));
}

TEST_F(MasterServiceHATest, BatchPromotionDropsReplicasOnUnloadedSegments) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "batch_drop_live_segment";
    const std::string stale_endpoint = "batch_drop_unloaded_segment";
    auto object = MakeStandbyObject("batch_drop_key", endpoint);
    object.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    // A replica on a segment that was unloaded before the handoff must not
    // fail the promotion; it is simply gone.
    auto stale = MakeStandbyMemoryReplica(stale_endpoint);
    stale.id = 2;
    stale.get_memory_descriptor().buffer_descriptor.buffer_address_ =
        kDefaultSegmentBase + 4096;
    object.metadata.replicas.push_back(std::move(stale));
    auto stale_tombstone = MakeStandbyMemoryReplica(stale_endpoint);
    stale_tombstone.id = 3;
    stale_tombstone.status = ReplicaStatus::REMOVED;
    object.metadata.replicas.push_back(std::move(stale_tombstone));

    auto source = std::make_unique<StandbyMetadataStore>();
    ASSERT_TRUE(
        source->PutMetadata(object.tenant_id, object.key, object.metadata));
    BatchOpLogPromotionHandoff handoff;
    handoff.metadata_store = std::move(source);
    handoff.segments = {MakeStandbyMemorySegment(endpoint)};
    handoff.applied_cursor = {.batch_id = 7, .last_seq = 7};
    handoff.max_replica_id = 3;

    ASSERT_TRUE(service.RestoreFromBatchOpLogPromotion(std::move(handoff), 1)
                    .has_value());

    auto replicas =
        ReplicaDescriptorsForTesting(service, kDefaultTenant, "batch_drop_key");
    ASSERT_EQ(replicas.size(), 1);
    EXPECT_EQ(replicas.front().id, 1);
    EXPECT_EQ(replicas.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              endpoint);
}

TEST_F(MasterServiceHATest, BatchPromotionSkipsObjectWhenAllReplicasAreStale) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "batch_skip_live_segment";
    auto good = MakeStandbyObject("batch_skip_good", endpoint);
    good.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    auto stale_only =
        MakeStandbyObject("batch_skip_stale", "batch_skip_unloaded_segment");
    stale_only.metadata.replicas.front().id = 2;
    auto empty = MakeStandbyObject("batch_skip_empty", endpoint);
    empty.metadata.replicas.clear();

    auto source = std::make_unique<StandbyMetadataStore>();
    ASSERT_TRUE(source->PutMetadata(good.tenant_id, good.key, good.metadata));
    ASSERT_TRUE(source->PutMetadata(stale_only.tenant_id, stale_only.key,
                                    stale_only.metadata));
    ASSERT_TRUE(
        source->PutMetadata(empty.tenant_id, empty.key, empty.metadata));
    BatchOpLogPromotionHandoff handoff;
    handoff.metadata_store = std::move(source);
    handoff.segments = {MakeStandbyMemorySegment(endpoint)};
    handoff.applied_cursor = {.batch_id = 7, .last_seq = 7};
    handoff.max_replica_id = 2;

    ASSERT_TRUE(service.RestoreFromBatchOpLogPromotion(std::move(handoff), 1)
                    .has_value());

    EXPECT_EQ(
        ReplicaCountForTesting(service, kDefaultTenant, "batch_skip_good"), 1);
    EXPECT_FALSE(HasMetadataEntryForTesting(service, kDefaultTenant,
                                            "batch_skip_stale"));
    EXPECT_TRUE(HasMetadataEntryForTesting(service, kDefaultTenant,
                                           "batch_skip_empty"));
}

TEST_F(MasterServiceHATest, RestoreSkipsBadObjectAndKeepsExistingState) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "standby_restore_existing_segment";
    auto existing = MakeStandbyObject("standby_restore_existing", endpoint);
    existing.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {existing}, 7, {MakeStandbyMemorySegment(endpoint)})
                    .has_value());

    // #3760: a bad entry is skipped and the previously restored state is
    // untouched, but a snapshot in which nothing lands at all is a failed
    // restore, not a successful empty one.
    auto invalid =
        MakeStandbyObject("standby_restore_invalid", "unknown_endpoint");
    auto result = service.RestoreFromStandbySnapshot(
        {invalid}, 7, {MakeStandbyMemorySegment(endpoint)});

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_restore_existing"),
              1);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_restore_invalid"),
              0);
    ASSERT_TRUE(service.ReMountSegment({MakeSegment(endpoint)}, generate_uuid())
                    .has_value());
}

TEST_F(MasterServiceHATest, RestoreToleratesBadObjectAlongsideGoodOnes) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "standby_mixed_segment";
    auto good = MakeStandbyObject("standby_mixed_good", endpoint);
    good.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    auto bad = MakeStandbyObject("standby_mixed_bad", "unknown_endpoint");

    // Per-object tolerance holds for a mixed snapshot: the good entry lands,
    // the bad one is skipped, and the restore succeeds because something
    // actually restored.
    auto result = service.RestoreFromStandbySnapshot(
        {good, bad}, 7, {MakeStandbyMemorySegment(endpoint)});

    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(
        ReplicaCountForTesting(service, kDefaultTenant, "standby_mixed_good"),
        1);
    EXPECT_EQ(
        ReplicaCountForTesting(service, kDefaultTenant, "standby_mixed_bad"),
        0);
}

TEST_F(MasterServiceHATest, RestoreSkipsUngroupedObjectDuplicatedIntoAGroup) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string key = "standby_cross_shard_duplicate";
    const std::string endpoint = "standby_cross_shard_segment";
    auto existing = MakeStandbyObject(key, endpoint);
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {existing}, 7, {MakeStandbyMemorySegment(endpoint)})
                    .has_value());

    // #3760: the duplicate is skipped and the original entry is kept.
    auto duplicate = MakeStandbyObject(key, endpoint);
    duplicate.metadata.group_id = "duplicate-group";

    auto result = service.RestoreFromStandbySnapshot(
        {duplicate}, 8, {MakeStandbyMemorySegment(endpoint)});

    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant, key), 1);
    EXPECT_TRUE(GroupIdForTesting(service, kDefaultTenant, key).empty());
}

TEST_F(MasterServiceHATest,
       RestoreSkipsGroupedObjectDuplicatedIntoAnotherGroup) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string key = "standby_cross_group_duplicate";
    const std::string endpoint = "standby_cross_group_segment";
    auto existing = MakeStandbyObject(key, endpoint);
    existing.metadata.group_id = "existing-group";
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {existing}, 7, {MakeStandbyMemorySegment(endpoint)})
                    .has_value());

    // #3760: the duplicate is skipped and the original grouping is kept.
    auto duplicate = MakeStandbyObject(key, endpoint);
    duplicate.metadata.group_id = "replacement-group";

    auto result = service.RestoreFromStandbySnapshot(
        {duplicate}, 8, {MakeStandbyMemorySegment(endpoint)});

    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant, key), 1);
    EXPECT_EQ(GroupIdForTesting(service, kDefaultTenant, key),
              "existing-group");
}

TEST_F(MasterServiceHATest, RestoreSkipsDescriptorSizeMismatch) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "standby_descriptor_mismatch_segment";
    auto object = MakeStandbyObject("standby_descriptor_mismatch", endpoint);
    object.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.size_ = object.metadata.size + 1;

    // #3760: the mismatched entry is skipped, and since nothing lands from
    // this snapshot the restore reports failure instead of an empty success.
    auto result = service.RestoreFromStandbySnapshot(
        {object}, 7, {MakeStandbyMemorySegment(endpoint)});

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_descriptor_mismatch"),
              0);
}

TEST_F(MasterServiceHATest, RestoreSkipsDescriptorsBeyondSegmentCapacity) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "standby_capacity_segment";
    auto first = MakeStandbyObject("standby_capacity_first", endpoint);
    auto second = MakeStandbyObject("standby_capacity_second", endpoint);
    first.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    second.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 4096;

    // #3760: the first entry fills the segment exactly and survives; the
    // second would push past capacity and is skipped on its own.
    auto result = service.RestoreFromStandbySnapshot(
        {first, second}, 7, {MakeStandbyMemorySegment(endpoint, 1024)});

    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_capacity_first"),
              1);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_capacity_second"),
              0);
}

TEST_F(MasterServiceHATest, RestoreWithChangedEndpointGetsFreshAllocator) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    // The same segment name returns under a new endpoint in the next
    // snapshot. Reusing the first endpoint's allocator through the name
    // alias would make the new replica report the stale endpoint and look
    // readable before the new endpoint remounts.
    const std::string name = "standby_rebind_segment";
    const std::string endpoint_v1 = "standby_rebind_endpoint_v1";
    const std::string endpoint_v2 = "standby_rebind_endpoint_v2";

    auto segment_v1 = MakeStandbyMemorySegment(endpoint_v1);
    segment_v1.segment_name = name;
    auto first = MakeStandbyObject("standby_rebind_first", endpoint_v1);
    first.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    ASSERT_TRUE(service.RestoreFromStandbySnapshot({first}, 7, {segment_v1})
                    .has_value());

    auto segment_v2 = MakeStandbyMemorySegment(endpoint_v2);
    segment_v2.segment_name = name;
    auto second = MakeStandbyObject("standby_rebind_second", endpoint_v2);
    second.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    ASSERT_TRUE(service.RestoreFromStandbySnapshot({second}, 7, {segment_v2})
                    .has_value());

    auto replicas = ReplicaDescriptorsForTesting(service, kDefaultTenant,
                                                 "standby_rebind_second");
    ASSERT_EQ(replicas.size(), 1);
    EXPECT_EQ(replicas.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              endpoint_v2);
    EXPECT_FALSE(HasReadableReplicaForTesting(service, kDefaultTenant,
                                              "standby_rebind_second"));

    Segment segment_v2_live;
    segment_v2_live.id = generate_uuid();
    segment_v2_live.name = name;
    segment_v2_live.te_endpoint = endpoint_v2;
    segment_v2_live.base = kDefaultSegmentBase;
    segment_v2_live.size = kDefaultSegmentSize;
    ASSERT_TRUE(
        service.ReMountSegment({segment_v2_live}, generate_uuid()).has_value());
    EXPECT_TRUE(HasReadableReplicaForTesting(service, kDefaultTenant,
                                             "standby_rebind_second"));
}

TEST_F(MasterServiceHATest, RestoreRejectsDfsMode) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    EnableDfsForTesting(service);

    auto result = service.RestoreFromStandbySnapshot({}, 0, {});

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::DFS_SERVICE_UNAVAILABLE);
}

TEST_F(MasterServiceHATest, RestoreFromStandbyRebuildsTenantQuotaAccounting) {
    const TenantId tenant_id("tenant_a");
    constexpr uint64_t object_size = 1024;
    auto config = MasterServiceConfig::builder()
                      .set_enable_multi_tenants(true)
                      .set_tenant_quota_connector_type("file")
                      .set_tenant_quota_connector_uri(WriteTenantPolicyFile(
                          {{tenant_id.value(), object_size}}))
                      .build();
    MasterService service(config);

    const std::string key = "standby_quota_key";
    const std::string endpoint = "standby_quota_segment";
    auto object = MakeStandbyObject(key, endpoint, object_size);
    object.tenant_id = tenant_id.value();

    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {object}, 7, {MakeStandbyMemorySegment(endpoint)})
                    .has_value());

    auto snapshot = service.tenant_quota_policy()->GetSnapshot(tenant_id);
    ASSERT_TRUE(snapshot.has_value());
    EXPECT_EQ(snapshot->charged_bytes, object_size);
    ASSERT_TRUE(service.Remove(key, tenant_id, /*force=*/true).has_value());
    EXPECT_EQ(
        service.tenant_quota_policy()->GetSnapshot(tenant_id)->charged_bytes,
        0);
}

TEST_F(MasterServiceHATest, UnreadableRestoredMemoryReplicaIsNotEvictable) {
    constexpr uint64_t object_size = 1024;
    auto config = MasterServiceConfig::builder()
                      .set_default_kv_lease_ttl(10000)
                      .set_enable_multi_tenants(true)
                      .set_tenant_quota_connector_type("file")
                      .set_tenant_quota_connector_uri(WriteTenantPolicyFile(
                          {{kDefaultTenant.value(), object_size}}))
                      .build();
    MasterService service(config);
    const std::string key = "unreadable_restored_evict_key";
    const std::string endpoint = "unreadable_restored_evict_segment";
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {MakeStandbyObject(key, endpoint, object_size)}, 7,
                        {MakeStandbyMemorySegment(endpoint)})
                    .has_value());
    SetLeaseDeadlineForTesting(service, kDefaultTenant, key,
                               std::chrono::system_clock::time_point{});

    MasterServiceTestPeer(service).RunBatchEvictForTesting(
        /*evict_ratio_target=*/1.0,
        /*evict_ratio_lowerbound=*/1.0);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant, key), 1);
    EXPECT_EQ(
        EvictNamespaceMemoryForTesting(service, kDefaultTenant, object_size),
        0);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant, key), 1);
    EXPECT_FALSE(HasReadableReplicaForTesting(service, kDefaultTenant, key));
    auto get = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_FALSE(get.has_value());
    EXPECT_EQ(get.error(), ErrorCode::REPLICA_IS_NOT_READY);
}

TEST_F(MasterServiceHATest, SuccessfulRemountGrantsEvictionLease) {
    MasterService service(MasterServiceConfig::builder()
                              .set_enable_ha(false)
                              .set_default_kv_lease_ttl(10000)
                              .build());
    const std::string key = "remount_lease_key";
    const std::string endpoint = "remount_lease_segment";
    auto object = MakeStandbyObject(key, endpoint);
    object.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {object}, 7, {MakeStandbyMemorySegment(endpoint)})
                    .has_value());
    SetLeaseDeadlineForTesting(service, kDefaultTenant, key,
                               std::chrono::system_clock::time_point{});

    ASSERT_TRUE(service.ReMountSegment({MakeSegment(endpoint)}, generate_uuid())
                    .has_value());
    EXPECT_TRUE(HasReadableReplicaForTesting(service, kDefaultTenant, key));
    EXPECT_GT(LeaseDeadlineForTesting(service, kDefaultTenant, key),
              std::chrono::system_clock::now());
    MasterServiceTestPeer(service).RunBatchEvictForTesting(
        /*evict_ratio_target=*/1.0,
        /*evict_ratio_lowerbound=*/1.0);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant, key), 1);

    SetLeaseDeadlineForTesting(service, kDefaultTenant, key,
                               std::chrono::system_clock::time_point{});
    MasterServiceTestPeer(service).RunBatchEvictForTesting(
        /*evict_ratio_target=*/1.0,
        /*evict_ratio_lowerbound=*/1.0);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant, key), 0);
}

TEST_F(MasterServiceHATest, RemountRefreshesLeaseWhenAnotherReplicaIsReadable) {
    MasterService service(MasterServiceConfig::builder()
                              .set_enable_ha(false)
                              .set_default_kv_lease_ttl(10000)
                              .build());
    const std::string key = "remount_existing_readable_key";
    const std::string recovered_endpoint = "remount_recovered_segment";
    const std::string readable_endpoint = "remount_readable_segment";
    Segment readable_segment = MakeSegment(
        readable_endpoint, kDefaultSegmentBase + kDefaultSegmentSize);
    ASSERT_TRUE(
        service.MountSegment(readable_segment, generate_uuid()).has_value());

    auto object = MakeStandbyObject(key, recovered_endpoint);
    object.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    auto readable_replica = MakeStandbyMemoryReplica(readable_endpoint);
    readable_replica.id = 2;
    readable_replica.get_memory_descriptor().buffer_descriptor.buffer_address_ =
        kDefaultSegmentBase + kDefaultSegmentSize;
    object.metadata.replicas.push_back(std::move(readable_replica));
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {object}, 7,
                        {MakeStandbyMemorySegment(recovered_endpoint),
                         MakeStandbyMemorySegment(readable_endpoint)})
                    .has_value());
    ASSERT_TRUE(HasReadableReplicaForTesting(service, kDefaultTenant, key));
    SetLeaseDeadlineForTesting(service, kDefaultTenant, key,
                               std::chrono::system_clock::time_point{});

    ASSERT_TRUE(
        service
            .ReMountSegment({MakeSegment(recovered_endpoint)}, generate_uuid())
            .has_value());
    EXPECT_GT(LeaseDeadlineForTesting(service, kDefaultTenant, key),
              std::chrono::system_clock::now());
}

TEST_F(MasterServiceHATest,
       LocalFirstAllocationDoesNotReacquireClientLockUnderSnapshotBarrier) {
    MasterService service(
        MasterServiceConfig::builder()
            .set_allocation_strategy_type(AllocationStrategyType::LOCAL_FIRST)
            .build());
    const UUID client_id = generate_uuid();
    const std::string key = "local_first_lock_order_key";
    Segment segment = MakeSegment("local_first_lock_order_segment");
    segment.host_id = "writer-host";
    ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());

    ReplicateConfig config;
    config.replica_num = 1;
    std::optional<route::WriteGuard> key_lock(
        LockKeyForTesting(service, kDefaultTenant, key));
    auto put = std::async(std::launch::async, [&] {
        return PutStartWithGrant(service, client_id, key, kDefaultTenant, 1024,
                                 config);
    });

    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    bool reached_snapshot = false;
    while (std::chrono::steady_clock::now() < deadline) {
        if (PutStartHoldsSnapshotAfterClientReleaseForTesting(service)) {
            reached_snapshot = true;
            break;
        }
        std::this_thread::yield();
    }
    if (!reached_snapshot) {
        key_lock.reset();
        EXPECT_EQ(put.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        if (put.wait_for(std::chrono::seconds(0)) ==
            std::future_status::ready) {
            (void)put.get();
        }
        FAIL() << "PutStart did not reach the snapshot barrier";
    }

    // Restore holds the session lifecycle barrier. PutStart must not need a
    // registration scope while it holds the snapshot barrier.
    bool completed_while_client_locked = false;
    {
        auto restore = RestoreClientsForTesting(service);
        key_lock.reset();
        completed_while_client_locked =
            put.wait_for(std::chrono::seconds(1)) == std::future_status::ready;
    }

    ASSERT_EQ(put.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    auto result = put.get();
    ASSERT_TRUE(result.has_value()) << toString(result.error());
    EXPECT_TRUE(completed_while_client_locked);
}

TEST_F(MasterServiceHATest,
       CopyAndMoveTaskCreationReleaseMetadataBeforeServingGuard) {
    for (const bool move : {false, true}) {
        SCOPED_TRACE(move ? "move" : "copy");
        MasterService service(MasterServiceConfig::builder().build());
        const std::string suffix = move ? "move" : "copy";
        const std::string source_name = "task_lock_order_" + suffix + "_src";
        const std::string target_name = "task_lock_order_" + suffix + "_dst";
        const std::string key = "task_lock_order_" + suffix + "_key";
        auto source = PrepareSimpleSegment(service, source_name);
        PrepareSimpleSegment(service, target_name,
                             kDefaultSegmentBase + kDefaultSegmentSize);
        PutObjectOnSegment(service, source.client_id, key, source_name);

        EXPECT_TRUE(CreateTaskReleasesMetadataBeforeServingGuardForTesting(
            service, source.client_id, kDefaultTenant, key,
            [&service, move, &key, &source_name, &target_name] {
                if (move) {
                    return service.CreateMoveTask(key, kDefaultTenant,
                                                  source_name, target_name);
                }
                return service.CreateCopyTask(key, kDefaultTenant,
                                              {target_name});
            }));
    }
}

TEST_F(MasterServiceHATest,
       RetainedAddReplicaDoesNotReacquireClientRegistryLock) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_offload(true).build());
    auto mounted =
        PrepareSimpleSegment(service, "retained_add_replica_segment");
    ASSERT_TRUE(service
                    .MountLocalDiskSegment(mounted.client_id,
                                           /*enable_offloading=*/false)
                    .has_value());
    PutObjectOnSegment(service, mounted.client_id, "retained_add_replica_key",
                       "retained_add_replica_segment");
    const auto record = ClientRecordForTesting(service, mounted.client_id);
    ASSERT_TRUE(record);
    auto retaining_guard = MasterServiceTestPeer::ClientSessions(service)
                               .TryAcquireRetainingSession(mounted.client_id);
    ASSERT_TRUE(retaining_guard);

    Replica replica(mounted.client_id, 1024, "retained_add_replica_endpoint",
                    ReplicaStatus::COMPLETE, record);
    ASSERT_TRUE(BindDiskGenerationForTesting(
        service, "retained_add_replica_key", kDefaultTenant, replica));
    std::future<tl::expected<bool, ErrorCode>> add;
    bool completed_while_client_locked = false;
    {
        auto restore = RestoreClientsForTesting(service);
        add = std::async(std::launch::async, [&] {
            return MasterServiceTestPeer(service).AddReplicaForRetainedClient(
                mounted.client_id, "retained_add_replica_key", kDefaultTenant,
                replica);
        });
        completed_while_client_locked =
            add.wait_for(std::chrono::seconds(1)) == std::future_status::ready;
    }

    ASSERT_EQ(add.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    auto result = add.get();
    ASSERT_TRUE(result.has_value()) << toString(result.error());
    EXPECT_TRUE(completed_while_client_locked);
}

TEST_F(MasterServiceHATest,
       ClientOffboardingRetriesRejectedMetadataOpLogBeforeSegmentCommit) {
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_cluster_id("offboarding_retry_oplog")
                      .build();
    MasterService service(config);
    auto writer = InstallRejectOnceWriter(
        service, std::make_shared<FakeBatchHaKvBackend>());
    ASSERT_NE(writer, nullptr);

    auto segment = MakeSegment("offboarding_retry_oplog_segment");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());
    const std::string key = "offboarding_retry_oplog_key";
    PutObjectOnSegment(service, client_id, key, segment.name);

    const auto liveness = ClientRecordForTesting(service, client_id);
    ASSERT_TRUE(liveness);
    StopClientSessionsForTesting(service);
    const auto now = ClientLivenessRecord::Clock::now();
    ASSERT_EQ(liveness->Evaluate(now, std::chrono::seconds::zero(),
                                 std::chrono::seconds::zero()),
              ClientLivenessTransition::BECAME_SUSPECTED);
    ASSERT_EQ(liveness->Evaluate(now, std::chrono::seconds::zero(),
                                 std::chrono::seconds::zero()),
              ClientLivenessTransition::BECAME_OFFLINE);

    ClientOffboardingJob job;
    job.client_id = client_id;
    job.retired_session = liveness;

    writer->RejectNextCommit();
    ASSERT_FALSE(ProcessClientOffboardingForTesting(service, job));
    EXPECT_FALSE(job.metadata_cleanup_accepted);
    ASSERT_EQ(job.prepared_segments.size(), 1u);
    EXPECT_TRUE(
        HasCompletedMemoryReplicaForTesting(service, kDefaultTenant, key));
    EXPECT_TRUE(service.QuerySegmentStatusById(segment.id).has_value());

    ASSERT_TRUE(ProcessClientOffboardingForTesting(service, job));
    EXPECT_TRUE(job.prepared_segments.empty());
    EXPECT_FALSE(service.QuerySegmentStatusById(segment.id).has_value());
    EXPECT_FALSE(ClientRecordForTesting(service, client_id));
}

TEST_F(MasterServiceHATest,
       ClientOffboardingRetainsNameAcrossRejectedUnmountOpLog) {
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_cluster_id("offboarding_retry_unmount_oplog")
                      .build();
    MasterService service(config);
    auto writer = InstallRejectOnceWriter(
        service, std::make_shared<FakeBatchHaKvBackend>());
    ASSERT_NE(writer, nullptr);

    auto& metrics = MasterMetricManager::instance();
    const auto baseline_capacity = metrics.get_total_mem_capacity();
    auto segment = MakeSegment("offboarding_reserved_segment_name");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());
    ASSERT_EQ(metrics.get_total_mem_capacity(),
              baseline_capacity + static_cast<int64_t>(segment.size));

    const auto liveness = ClientRecordForTesting(service, client_id);
    ASSERT_TRUE(liveness);
    StopClientSessionsForTesting(service);
    const auto now = ClientLivenessRecord::Clock::now();
    ASSERT_EQ(liveness->Evaluate(now, std::chrono::seconds::zero(),
                                 std::chrono::seconds::zero()),
              ClientLivenessTransition::BECAME_SUSPECTED);
    ASSERT_EQ(liveness->Evaluate(now, std::chrono::seconds::zero(),
                                 std::chrono::seconds::zero()),
              ClientLivenessTransition::BECAME_OFFLINE);

    ClientOffboardingJob job;
    job.client_id = client_id;
    job.retired_session = liveness;

    writer->RejectNextSegmentUnmount();
    ASSERT_FALSE(ProcessClientOffboardingForTesting(service, job));
    EXPECT_FALSE(service.QuerySegmentStatusById(segment.id).has_value());
    EXPECT_EQ(metrics.get_total_mem_capacity(), baseline_capacity);

    auto replacement = MakeSegment(segment.name, /*base=*/0x400000000);
    const UUID replacement_client = generate_uuid();
    auto blocked_mount = service.MountSegment(replacement, replacement_client);
    ASSERT_FALSE(blocked_mount.has_value());
    EXPECT_EQ(blocked_mount.error(), ErrorCode::INVALID_PARAMS);

    ASSERT_TRUE(ProcessClientOffboardingForTesting(service, job));
    EXPECT_EQ(metrics.get_total_mem_capacity(), baseline_capacity);
    ASSERT_TRUE(
        service.MountSegment(replacement, replacement_client).has_value());
}

TEST_F(MasterServiceHATest, NoFBatchEvictWaitsForSnapshotBarrier) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    auto snapshot_lock = LockSnapshotForTesting(service);
    std::promise<void> started;
    auto started_future = started.get_future();
    auto eviction = std::async(std::launch::async, [&] {
        started.set_value();
        MasterServiceTestPeer(service).RunNoFBatchEvictForTesting(
            /*evict_ratio_target=*/1.0,
            /*evict_ratio_lowerbound=*/1.0);
    });
    started_future.wait();
    EXPECT_EQ(eviction.wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    snapshot_lock.unlock();
    ASSERT_EQ(eviction.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    eviction.get();
}

TEST_F(MasterServiceHATest, InvalidHandleCleanupWaitsForSnapshotBarrier) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    auto snapshot_lock = LockSnapshotForTesting(service);
    std::promise<void> started;
    auto started_future = started.get_future();
    auto cleanup = std::async(std::launch::async, [&] {
        started.set_value();
        ClearInvalidHandlesForTesting(service);
    });
    started_future.wait();
    EXPECT_EQ(cleanup.wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    snapshot_lock.unlock();
    ASSERT_EQ(cleanup.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    cleanup.get();
}

TEST_F(MasterServiceHATest, RemountDoesNotVisitUnrelatedObjects) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    const std::string endpoint = "indexed_remount";
    auto restored = MakeStandbyObject("indexed_restored_key", endpoint);
    restored.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    ASSERT_TRUE(service.RestoreFromStandbySnapshot(
        {restored}, 1, {MakeStandbyMemorySegment(endpoint)}));
    const auto live =
        PrepareSimpleSegment(service, "indexed_live", 0x400000000);
    const std::string unrelated = "indexed_unrelated_key";
    PutObjectOnSegment(service, live.client_id, unrelated, "indexed_live");

    using Access = MasterServiceTestPeer::MetadataAccessorRW;
    auto held = std::make_unique<Access>(
        &service,
        MasterServiceTestPeer::ObjectIdentity{kDefaultTenant, unrelated},
        Access::AsIs{});
    ASSERT_TRUE(held->IsPublished());
    auto remount = std::async(std::launch::async, [&] {
        return service.ReMountSegment({MakeSegment(endpoint)}, generate_uuid());
    });
    const auto status = remount.wait_for(std::chrono::seconds(1));
    held.reset();
    EXPECT_EQ(status, std::future_status::ready);
    ASSERT_TRUE(remount.get());
}

TEST_F(MasterServiceHATest, RemountReadoptsAnEarlierRestoreOnTheSameEndpoint) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "standby_restored_twice_segment";
    const std::string first_key = "standby_restored_twice_first_key";
    const std::string second_key = "standby_restored_twice_second_key";
    auto first_object = MakeStandbyObject(first_key, endpoint);
    first_object.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {first_object}, 7, {MakeStandbyMemorySegment(endpoint)})
                    .has_value());
    auto second_object = MakeStandbyObject(second_key, endpoint);
    second_object.metadata.replicas.front().id = 2;
    second_object.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 4096;
    ASSERT_TRUE(
        service
            .RestoreFromStandbySnapshot({second_object}, 8,
                                        {MakeStandbyMemorySegment(endpoint)})
            .has_value());
    EXPECT_EQ(service.GetStorageUsageSnapshot()
                  .memory.segments.at(endpoint)
                  .used_bytes,
              2048u);

    // The second restore took over the orphan, so the replica the first one
    // put there is re-adopted too, not left on the placeholder allocator.
    ASSERT_TRUE(service.ReMountSegment({MakeSegment(endpoint)}, generate_uuid())
                    .has_value());

    EXPECT_EQ(SegmentAllocatedSizeForTesting(service, endpoint), 2048);
    EXPECT_EQ(service.GetStorageUsageSnapshot()
                  .memory.segments.at(endpoint)
                  .used_bytes,
              2048u);
    EXPECT_FALSE(
        HasInvalidMemoryHandleForTesting(service, kDefaultTenant, first_key));
    EXPECT_FALSE(
        HasInvalidMemoryHandleForTesting(service, kDefaultTenant, second_key));
}

TEST_F(MasterServiceHATest, NonOrphanRemountRunsUnderSharedStateLock) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    std::shared_lock<std::shared_mutex> shared_lock(
        MasterServiceTestPeer::MasterStateMutex(service));

    auto remount = std::async(std::launch::async, [&] {
        return service.ReMountSegment({MakeSegment("non_orphan_shared_seg")},
                                      generate_uuid());
    });
    const auto status = remount.wait_for(std::chrono::seconds(2));
    shared_lock.unlock();
    ASSERT_EQ(status, std::future_status::ready);
    ASSERT_TRUE(remount.get().has_value());
}

TEST_F(MasterServiceHATest,
       RemountImportsOutsideExclusiveLockAndReclaimsConcurrentlyErasedReplica) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    const std::string endpoint = "two_phase_remount_erase_segment";
    const std::string kept_key = "two_phase_remount_kept_key";
    const std::string erased_key = "two_phase_remount_erased_key";

    auto kept = MakeStandbyObject(kept_key, endpoint);
    kept.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    auto erased = MakeStandbyObject(erased_key, endpoint);
    erased.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 4096;
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {kept, erased}, 7, {MakeStandbyMemorySegment(endpoint)})
                    .has_value());
    ASSERT_EQ(service.GetStorageUsageSnapshot()
                  .memory.segments.at(endpoint)
                  .used_bytes,
              2048u);

    // Hold master_state_mutex_ shared across Phase 1 (shared read) and Phase 2
    // (lock-free allocator import), then erase one imported replica and drop
    // the shared lock right before Phase 3 commits.
    std::shared_lock<std::shared_mutex> shared_lock(
        MasterServiceTestPeer::MasterStateMutex(service));
    auto res = MasterServiceTestPeer(service).RunTwoPhaseRemountForTesting(
        {MakeSegment(endpoint)}, generate_uuid(), [&] {
            EraseObjectForTesting(service, kDefaultTenant, erased_key);
            shared_lock.unlock();
        });
    ASSERT_TRUE(res.has_value());

    EXPECT_TRUE(service.GetReplicaList(kept_key, kDefaultTenant).has_value());
    EXPECT_FALSE(
        service.GetReplicaList(erased_key, kDefaultTenant).has_value());
    EXPECT_EQ(SegmentAllocatedSizeForTesting(service, endpoint), 1024);
    EXPECT_EQ(service.GetStorageUsageSnapshot()
                  .memory.segments.at(endpoint)
                  .used_bytes,
              1024u);

    // The freed region is reusable for fresh allocations.
    PutObjectOnSegment(service, generate_uuid(), "two_phase_remount_new_key",
                       endpoint);
    EXPECT_EQ(SegmentAllocatedSizeForTesting(service, endpoint), 2048);
    EXPECT_EQ(service.GetStorageUsageSnapshot()
                  .memory.segments.at(endpoint)
                  .used_bytes,
              2048u);
}

TEST_F(MasterServiceHATest, RemountRepointsOnlyTheReplicaOnItsOwnSegment) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string remounted = "standby_same_region_remounted";
    const std::string other = "standby_same_region_other";
    const std::string key = "standby_same_region_key";
    // Address spaces are per segment, so the key's replica on `other` can sit
    // at the same address and size as the one on `remounted`, and here it
    // comes first. The remount has to re-point the replica it restored.
    auto object = MakeStandbyObject(key, other);
    object.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    auto on_remounted = MakeStandbyMemoryReplica(remounted);
    on_remounted.id = 2;
    on_remounted.get_memory_descriptor().buffer_descriptor.buffer_address_ =
        kDefaultSegmentBase;
    object.metadata.replicas.push_back(std::move(on_remounted));
    ASSERT_TRUE(
        service
            .RestoreFromStandbySnapshot({object}, 7,
                                        {MakeStandbyMemorySegment(other),
                                         MakeStandbyMemorySegment(remounted)})
            .has_value());

    ASSERT_TRUE(
        service.ReMountSegment({MakeSegment(remounted)}, generate_uuid())
            .has_value());

    auto replicas = ReplicaDescriptorsForTesting(service, kDefaultTenant, key);
    ASSERT_EQ(replicas.size(), 2);
    EXPECT_EQ(replicas[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              other);
    EXPECT_EQ(replicas[1]
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              remounted);
    EXPECT_FALSE(
        HasInvalidMemoryHandleForTesting(service, kDefaultTenant, key));
}

TEST_F(MasterServiceHATest, RemountMakesRestoredMemoryReplicaReady) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "standby_remount_segment";
    const auto metric_before = ProjectedAllocatedMem(service);
    const std::string first_key = "standby_remount_first_key";
    const std::string second_key = "standby_remount_second_key";
    auto first_object = MakeStandbyObject(first_key, endpoint);
    first_object.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    auto second_object = MakeStandbyObject(second_key, endpoint);
    second_object.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 4096;
    ASSERT_TRUE(
        service
            .RestoreFromStandbySnapshot({first_object, second_object}, 7,
                                        {MakeStandbyMemorySegment(endpoint)})
            .has_value());
    // The standby bytes are visible through the snapshot before any remount,
    // and projecting twice must not clear or double-count them.
    const auto restored_usage = service.GetStorageUsageSnapshot();
    EXPECT_EQ(restored_usage.memory.used_bytes, 2048u);
    ASSERT_EQ(restored_usage.memory.segments.count(endpoint), 1u);
    EXPECT_EQ(restored_usage.memory.segments.at(endpoint).used_bytes, 2048u);
    EXPECT_EQ(restored_usage.memory.segments.at(endpoint).capacity_bytes, 0u);
    EXPECT_EQ(ProjectedAllocatedMem(service) - metric_before, 2048);
    EXPECT_EQ(ProjectedAllocatedMem(service) - metric_before, 2048);

    auto before = service.GetReplicaList(first_key, kDefaultTenant);
    ASSERT_FALSE(before.has_value());
    EXPECT_EQ(before.error(), ErrorCode::REPLICA_IS_NOT_READY);
    auto batch_before =
        service.BatchGetReplicaList({first_key, second_key}, kDefaultTenant);
    ASSERT_EQ(batch_before.size(), 2);
    for (const auto& result : batch_before) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::REPLICA_IS_NOT_READY);
    }

    Segment segment = MakeSegment(endpoint);
    ASSERT_TRUE(service.ReMountSegment({segment}, generate_uuid()).has_value());

    auto after = service.GetReplicaList(first_key, kDefaultTenant);
    ASSERT_TRUE(after.has_value()) << toString(after.error());
    ASSERT_EQ(after->replicas.size(), 1);
    EXPECT_TRUE(after->replicas.front().is_memory_replica());
    EXPECT_FALSE(
        HasInvalidMemoryHandleForTesting(service, kDefaultTenant, first_key));
    EXPECT_FALSE(
        HasInvalidMemoryHandleForTesting(service, kDefaultTenant, second_key));
    auto batch_after =
        service.BatchGetReplicaList({first_key, second_key}, kDefaultTenant);
    ASSERT_EQ(batch_after.size(), 2);
    ASSERT_TRUE(batch_after[0].has_value());
    ASSERT_TRUE(batch_after[1].has_value());
    EXPECT_EQ(batch_after[0]
                  ->replicas.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_,
              kDefaultSegmentBase);
    EXPECT_EQ(batch_after[1]
                  ->replicas.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_,
              kDefaultSegmentBase + 4096);
    EXPECT_EQ(SegmentAllocatedSizeForTesting(service, endpoint), 2048);
    // The remount folds the standby bytes into the mounted allocator without
    // counting them twice or going negative.
    const auto remounted_usage = service.GetStorageUsageSnapshot();
    EXPECT_EQ(remounted_usage.memory.used_bytes, 2048u);
    ASSERT_EQ(remounted_usage.memory.segments.count(endpoint), 1u);
    EXPECT_EQ(remounted_usage.memory.segments.at(endpoint).used_bytes, 2048u);
    EXPECT_EQ(remounted_usage.memory.segments.at(endpoint).capacity_bytes,
              kDefaultSegmentSize);
    EXPECT_EQ(ProjectedAllocatedMem(service) - metric_before, 2048);

    const std::string new_key = "post_remount_allocation";
    PutObjectOnSegment(service, generate_uuid(), new_key, endpoint);
    auto new_replicas =
        ReplicaDescriptorsForTesting(service, kDefaultTenant, new_key);
    ASSERT_EQ(new_replicas.size(), 1);
    EXPECT_GE(new_replicas.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_,
              kDefaultSegmentBase + 1024);
    EXPECT_EQ(ProjectedAllocatedMem(service) - metric_before, 3072);

    EraseObjectForTesting(service, kDefaultTenant, first_key);
    EXPECT_EQ(ProjectedAllocatedMem(service) - metric_before, 2048);
    const std::string replacement_key = "post_remount_replacement";
    PutObjectOnSegment(service, generate_uuid(), replacement_key, endpoint);
    auto replacement =
        ReplicaDescriptorsForTesting(service, kDefaultTenant, replacement_key);
    ASSERT_EQ(replacement.size(), 1);
    EXPECT_EQ(replacement.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_,
              kDefaultSegmentBase);
    EXPECT_EQ(ProjectedAllocatedMem(service) - metric_before, 3072);
}

TEST_F(MasterServiceHATest, RemountMatchesSharedEndpointRangesByAddress) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    const std::string endpoint = "shared_endpoint_numa_ranges";
    const size_t range_size = 4096;
    const size_t second_range_base = kDefaultSegmentBase + range_size;
    auto first_object = MakeStandbyObject("shared_range_first", endpoint);
    first_object.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 128;
    auto second_object = MakeStandbyObject("shared_range_second", endpoint);
    second_object.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = second_range_base + 128;
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {first_object, second_object}, 7,
                        {MakeStandbyMemorySegment(endpoint, range_size)})
                    .has_value());

    Segment first_segment =
        MakeSegment(endpoint, kDefaultSegmentBase, range_size);
    Segment second_segment =
        MakeSegment(endpoint, second_range_base, range_size);
    ASSERT_TRUE(
        service.ReMountSegment({first_segment, second_segment}, generate_uuid())
            .has_value());

    for (const auto& [key, expected_address] :
         std::vector<std::pair<std::string, uintptr_t>>{
             {"shared_range_first", kDefaultSegmentBase + 128},
             {"shared_range_second", second_range_base + 128}}) {
        auto replicas = service.GetReplicaList(key, kDefaultTenant);
        ASSERT_TRUE(replicas.has_value()) << toString(replicas.error());
        ASSERT_EQ(replicas->replicas.size(), 1);
        EXPECT_EQ(replicas->replicas.front()
                      .get_memory_descriptor()
                      .buffer_descriptor.buffer_address_,
                  expected_address);
    }
}

TEST_F(MasterServiceHATest, RemountRestoresCachelibMemoryReplica) {
    MasterService service(
        MasterServiceConfig::builder()
            .set_enable_ha(false)
            .set_memory_allocator(BufferAllocatorType::CACHELIB)
            .build());

    const std::string endpoint = "standby_cachelib_remount_segment";
    const auto metric_before = ProjectedAllocatedMem(service);
    const std::string key = "standby_cachelib_remount_key";
    auto object = MakeStandbyObject(key, endpoint, 64);
    object.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    object.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.protocol_ = "rdma";
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {object}, 7, {MakeStandbyMemorySegment(endpoint)})
                    .has_value());
    EXPECT_EQ(service.GetStorageUsageSnapshot().memory.used_bytes, 64u);
    EXPECT_EQ(ProjectedAllocatedMem(service) - metric_before, 64);

    auto single_before = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_FALSE(single_before.has_value());
    EXPECT_EQ(single_before.error(), ErrorCode::REPLICA_IS_NOT_READY);
    auto batch_before = service.BatchGetReplicaList({key}, kDefaultTenant);
    ASSERT_EQ(batch_before.size(), 1);
    ASSERT_FALSE(batch_before[0].has_value());
    EXPECT_EQ(batch_before[0].error(), ErrorCode::REPLICA_IS_NOT_READY);
    Segment segment = MakeSegment(endpoint);
    segment.protocol = "rdma";
    ASSERT_TRUE(service.ReMountSegment({segment}, generate_uuid()).has_value());
    ASSERT_TRUE(service.GetReplicaList(key, kDefaultTenant).has_value());
    auto batch_after = service.BatchGetReplicaList({key}, kDefaultTenant);
    ASSERT_EQ(batch_after.size(), 1);
    ASSERT_TRUE(batch_after[0].has_value());
    EXPECT_FALSE(
        HasInvalidMemoryHandleForTesting(service, kDefaultTenant, key));
    EXPECT_EQ(batch_after[0]
                  ->replicas.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.protocol_,
              "rdma");
    EXPECT_EQ(SegmentAllocatedSizeForTesting(service, endpoint), 64);
    EXPECT_EQ(service.GetStorageUsageSnapshot().memory.used_bytes, 64u);
    EXPECT_EQ(ProjectedAllocatedMem(service) - metric_before, 64);

    PutObjectOnSegment(service, generate_uuid(), "cachelib_after_remount",
                       endpoint, 64);
    const auto old_descriptor =
        ReplicaDescriptorsForTesting(service, kDefaultTenant, key)[0]
            .get_memory_descriptor()
            .buffer_descriptor;
    const auto new_descriptor =
        ReplicaDescriptorsForTesting(service, kDefaultTenant,
                                     "cachelib_after_remount")[0]
            .get_memory_descriptor()
            .buffer_descriptor;
    EXPECT_NE(new_descriptor.buffer_address_, old_descriptor.buffer_address_);
}

TEST_F(MasterServiceHATest, RestoreDiscardsAmbiguousOverlap) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "standby_retry_remount_segment";
    auto first = MakeStandbyObject("standby_overlap_first", endpoint);
    auto conflicting = MakeStandbyObject("standby_overlap_second", endpoint);
    first.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    conflicting.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;

    // #3760: eviction freed and reallocated the buffer, so the standby can
    // replay two live-looking replicas at one address. The promotion context
    // carries no replay order, so neither side can prove it is newer: both
    // descriptors are discarded, and with nothing restored the restore
    // reports failure instead of an empty-cluster success.
    auto result = service.RestoreFromStandbySnapshot(
        {first, conflicting}, 7, {MakeStandbyMemorySegment(endpoint)});

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_overlap_first"),
              0);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_overlap_second"),
              0);
}

TEST_F(MasterServiceHATest, RestoreKeepsIndependentReplicaOfConflictedObject) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "standby_partial_overlap_segment";
    auto survivor = MakeStandbyObject("standby_overlap_survivor", endpoint);
    auto conflicting = MakeStandbyObject("standby_overlap_lost", endpoint);
    // The survivor carries two memory replicas: one collides with the other
    // object's only replica, the second is independent of the conflict.
    survivor.metadata.replicas.push_back(MakeStandbyMemoryReplica(endpoint));
    survivor.metadata.replicas[1].id = 2;
    survivor.metadata.replicas[0]
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    survivor.metadata.replicas[1]
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 8192;
    conflicting.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;

    // Only the ambiguous descriptors are discarded. The survivor keeps its
    // independent replica and stays servable; the other object has no
    // reliable replica left and is dropped.
    auto result = service.RestoreFromStandbySnapshot(
        {survivor, conflicting}, 7, {MakeStandbyMemorySegment(endpoint)});

    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_overlap_survivor"),
              1);
    EXPECT_EQ(
        ReplicaCountForTesting(service, kDefaultTenant, "standby_overlap_lost"),
        0);
    auto restored = ReplicaDescriptorsForTesting(service, kDefaultTenant,
                                                 "standby_overlap_survivor");
    ASSERT_EQ(restored.size(), 1);
    EXPECT_EQ(restored.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_,
              kDefaultSegmentBase + 8192);
}

TEST_F(MasterServiceHATest, RestoreDiscardsTransitivelyOverlappingGroup) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "standby_transitive_overlap_segment";
    auto chain_a = MakeStandbyObject("standby_overlap_chain_a", endpoint);
    auto chain_b = MakeStandbyObject("standby_overlap_chain_b", endpoint);
    auto chain_c = MakeStandbyObject("standby_overlap_chain_c", endpoint);
    auto independent =
        MakeStandbyObject("standby_overlap_independent", endpoint);
    chain_a.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    chain_b.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 512;
    chain_c.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 1024;
    independent.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 8192;

    // A overlaps B and B overlaps C, so the chain is one ambiguous group even
    // though A and C never touch. All three conflicted objects are dropped;
    // the one outside the group restores normally.
    auto result = service.RestoreFromStandbySnapshot(
        {chain_a, chain_b, chain_c, independent}, 7,
        {MakeStandbyMemorySegment(endpoint)});

    ASSERT_TRUE(result.has_value());
    for (const char* key :
         {"standby_overlap_chain_a", "standby_overlap_chain_b",
          "standby_overlap_chain_c"}) {
        EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant, key), 0)
            << key;
    }
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_overlap_independent"),
              1);
}

TEST_F(MasterServiceHATest, RestoreDropsObjectWithOnlyTerminalReplicas) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "standby_terminal_replica_segment";
    auto dead_removed = MakeStandbyObject("standby_terminal_removed", endpoint);
    dead_removed.metadata.replicas.front().status = ReplicaStatus::REMOVED;
    dead_removed.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    auto dead_failed = MakeStandbyObject("standby_terminal_failed", endpoint);
    dead_failed.metadata.replicas.front().status = ReplicaStatus::FAILED;
    dead_failed.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 2048;
    auto clean = MakeStandbyObject("standby_terminal_clean", endpoint);
    clean.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 4096;

    // An object whose replicas are all REMOVED/FAILED has no readable copy:
    // restore drops it explicitly (same durable REMOVE path as overlap
    // casualties) instead of retaining metadata with zero servable replicas.
    auto result = service.RestoreFromStandbySnapshot(
        {dead_removed, dead_failed, clean}, 7,
        {MakeStandbyMemorySegment(endpoint)});

    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_terminal_removed"),
              0);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_terminal_failed"),
              0);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_terminal_clean"),
              1);
}

TEST_F(MasterServiceHATest, RestoreDiscardRepairWritesDurableRecords) {
    const std::string cluster_id = "test_restore_repair_durable";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(2)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));
    ASSERT_TRUE(HasOpLogWriter(service));

    const std::string endpoint = "standby_repair_durable_segment";
    auto survivor = MakeStandbyObject("standby_repair_survivor", endpoint);
    auto lost = MakeStandbyObject("standby_repair_lost", endpoint);
    survivor.metadata.replicas.push_back(MakeStandbyMemoryReplica(endpoint));
    survivor.metadata.replicas[1].id = 2;
    survivor.metadata.replicas[0]
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    survivor.metadata.replicas[1]
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 8192;
    lost.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;

    auto result = service.RestoreFromStandbySnapshot(
        {survivor, lost}, 7, {MakeStandbyMemorySegment(endpoint)});
    ASSERT_TRUE(result.has_value());

    // The dropped object must leave a durable REMOVE so a later promotion
    // cannot replay its discarded descriptor; the partial survivor gets a
    // canonical PUT_END. Both land in ONE batch record: the repair set is an
    // indivisible group, so no durable prefix can capture a proper subset
    // and leave one side of the conflict able to survive a replay alone.
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord repair_batch;
    ReadBatchEventually(storage, 1, repair_batch);
    ASSERT_EQ(2u, repair_batch.entries.size());
    EXPECT_EQ(OpType::REMOVE, repair_batch.entries[0].op_type);
    EXPECT_EQ("standby_repair_lost", repair_batch.entries[0].object_key);
    EXPECT_EQ(1u, repair_batch.entries[0].sequence_id);
    EXPECT_EQ(OpType::PUT_END, repair_batch.entries[1].op_type);
    EXPECT_EQ("standby_repair_survivor", repair_batch.entries[1].object_key);
    EXPECT_EQ(2u, repair_batch.entries[1].sequence_id);

    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    EXPECT_EQ(1u, prefix.batch_id);
    EXPECT_EQ(2u, prefix.last_seq);
}

TEST_F(MasterServiceHATest, RestoreDiscardRepairFailureFailsRestore) {
    const std::string cluster_id = "test_restore_repair_rejected";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(2)
                              .build();
    MasterService service(service_config);
    auto* writer = InstallRejectOnceWriter(service, backend);
    writer->RejectNextCommit();

    const std::string endpoint = "standby_repair_reject_segment";
    auto survivor =
        MakeStandbyObject("standby_repair_reject_survivor", endpoint);
    auto lost = MakeStandbyObject("standby_repair_reject_lost", endpoint);
    survivor.metadata.replicas.push_back(MakeStandbyMemoryReplica(endpoint));
    survivor.metadata.replicas[1].id = 2;
    survivor.metadata.replicas[0]
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    survivor.metadata.replicas[1]
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 8192;
    lost.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;

    // The projected accounting must not move on a failed restore: the failed
    // attempt and the successful retry together should look like exactly one
    // clean restore.
    const auto metric_before = ProjectedAllocatedMem(service);

    // Fail-closed: when the repair records cannot be made durable, the
    // restore must not complete with an index whose discards could replay.
    auto result = service.RestoreFromStandbySnapshot(
        {survivor, lost}, 7, {MakeStandbyMemorySegment(endpoint)});

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::PERSISTENT_FAIL, result.error());
    EXPECT_EQ(ProjectedAllocatedMem(service), metric_before);
    EXPECT_EQ(service.GetStorageUsageSnapshot().memory.used_bytes,
              static_cast<size_t>(metric_before));

    // Rollback leaves nothing behind: no metadata, no client sessions. A
    // retry must see an empty index rather than already-existing objects.
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_repair_reject_survivor"),
              0);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_repair_reject_lost"),
              0);
    EXPECT_TRUE(MasterServiceTestPeer::ClientSessionRecords(service).empty());

    // Retry: the writer accepts now, and the same restore lands cleanly.
    auto retry = service.RestoreFromStandbySnapshot(
        {survivor, lost}, 7, {MakeStandbyMemorySegment(endpoint)});
    ASSERT_TRUE(retry.has_value());
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_repair_reject_survivor"),
              1);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_repair_reject_lost"),
              0);
    // Only the survivor's non-overlapping replica is accounted; its twin at
    // the same address as the discarded object is conflict-dropped, and the
    // discarded object contributes nothing.
    EXPECT_EQ(ProjectedAllocatedMem(service), metric_before + 1024);
}

TEST_F(MasterServiceHATest,
       RestoreDiscardRepairFailureWithLocalDiskReplicaRollsBack) {
    const std::string cluster_id = "test_restore_repair_reject_local_disk";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(2)
                              .build();
    MasterService service(service_config);
    auto* writer = InstallRejectOnceWriter(service, backend);
    writer->RejectNextCommit();

    const std::string endpoint = "standby_repair_reject_ld_segment";
    // The survivor carries a local-disk replica owned by a client that never
    // mounted, so construction registers a NEW liveness record for it. The
    // memory replica at kDefaultSegmentBase overlaps the lost object's twin
    // and is conflict-dropped, which is what puts the repair set on the
    // durable path at all.
    const UUID disk_owner = generate_uuid();
    const std::string survivor_key = "standby_repair_reject_ld_survivor";
    const std::string survivor_gen = "gen-repair-survivor-1";
    StandbyObjectMetadata survivor_meta;
    survivor_meta.client_id = generate_uuid();
    survivor_meta.size = 1024;
    survivor_meta.object_generation = survivor_gen;
    auto fenced_disk = MakeStandbyLocalDiskReplica(disk_owner, endpoint);
    fenced_disk.get_local_disk_descriptor().object_generation = survivor_gen;
    fenced_disk.get_local_disk_descriptor().storage_key =
        MakeOffloadStorageKey(survivor_key, survivor_gen);
    survivor_meta.replicas.push_back(std::move(fenced_disk));
    auto survivor_conflict = MakeStandbyMemoryReplica(endpoint);
    survivor_conflict.id = 2;
    survivor_conflict.get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    survivor_meta.replicas.push_back(std::move(survivor_conflict));
    StandbyObjectEntry survivor{"default", survivor_key,
                                std::move(survivor_meta)};
    auto lost = MakeStandbyObject("standby_repair_reject_ld_lost", endpoint);
    lost.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;

    // With the liveness record moved out before the repair commit, this
    // rollback used to dereference the null shared_ptr instead of returning
    // the error.
    auto result = service.RestoreFromStandbySnapshot(
        {survivor, lost}, 7, {MakeStandbyMemorySegment(endpoint)});

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::PERSISTENT_FAIL, result.error());
    // Rollback leaves nothing behind: no metadata, and the freshly created
    // liveness record for the disk owner goes back out with its counter.
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_repair_reject_ld_survivor"),
              0);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_repair_reject_ld_lost"),
              0);
    EXPECT_TRUE(MasterServiceTestPeer::ClientSessionRecords(service).empty());

    // Retry with the writer accepting: the restore lands, and the disk
    // owner's record is installed for real this time.
    auto retry = service.RestoreFromStandbySnapshot(
        {survivor, lost}, 7, {MakeStandbyMemorySegment(endpoint)});
    ASSERT_TRUE(retry.has_value());
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_repair_reject_ld_survivor"),
              1);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_repair_reject_ld_lost"),
              0);
    EXPECT_TRUE(MasterServiceTestPeer::ClientSessionRecords(service).contains(
        disk_owner));
}

TEST_F(MasterServiceHATest, RestoreDiscardRepairTimeoutThenRetrySucceeds) {
    const std::string cluster_id = "test_restore_repair_timeout_retry";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(2)
                              .set_restore_repair_durable_timeout_ms(50)
                              .build();
    MasterService service(service_config);
    auto* writer = InstallGatedWriter(service, backend);
    writer->HoldCallbacks();

    const std::string endpoint = "standby_repair_timeout_segment";
    auto survivor =
        MakeStandbyObject("standby_repair_timeout_survivor", endpoint);
    auto lost = MakeStandbyObject("standby_repair_timeout_lost", endpoint);
    survivor.metadata.replicas.push_back(MakeStandbyMemoryReplica(endpoint));
    survivor.metadata.replicas[1].id = 2;
    survivor.metadata.replicas[0]
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    survivor.metadata.replicas[1]
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 8192;
    lost.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;

    const auto metric_before = ProjectedAllocatedMem(service);

    auto result = service.RestoreFromStandbySnapshot(
        {survivor, lost}, 7, {MakeStandbyMemorySegment(endpoint)});

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, result.error());
    EXPECT_EQ(ProjectedAllocatedMem(service), metric_before);
    EXPECT_EQ(service.GetStorageUsageSnapshot().memory.used_bytes,
              static_cast<size_t>(metric_before));
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_repair_timeout_survivor"),
              0);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_repair_timeout_lost"),
              0);
    EXPECT_TRUE(MasterServiceTestPeer::ClientSessionRecords(service).empty());

    // The first repair may still become durable after the local restore
    // has rolled back. Resume the writer, then retry the same snapshot.
    writer->ResumeCallbacks();
    auto retry = service.RestoreFromStandbySnapshot(
        {survivor, lost}, 7, {MakeStandbyMemorySegment(endpoint)});
    ASSERT_TRUE(retry.has_value());
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_repair_timeout_survivor"),
              1);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_repair_timeout_lost"),
              0);
    EXPECT_EQ(ProjectedAllocatedMem(service), metric_before + 1024);
}

TEST_F(MasterServiceHATest, PruningWorkerStopBeforeStartRemainsLatched) {
    const std::string cluster_id = "test_pruner_stop_before_start";
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .build();
    MasterService service(service_config);
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    service.RequestStopBatchOpLogPruningWorker();

    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS,
              service.StartBatchOpLogPruningWorker(10, 50));
}

TEST_F(MasterServiceHATest, PruningWorkerStartRacesStopRequestSafely) {
    const std::string cluster_id = "test_pruner_start_stop_race";
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .build();
    MasterService service(service_config);
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    std::promise<void> start_calls;
    const auto start_calls_future = start_calls.get_future().share();
    auto start = std::async(std::launch::async, [&] {
        start_calls_future.wait();
        return service.StartBatchOpLogPruningWorker(10, 50);
    });
    auto stop = std::async(std::launch::async, [&] {
        start_calls_future.wait();
        service.RequestStopBatchOpLogPruningWorker();
    });
    start_calls.set_value();

    const ErrorCode start_result = start.get();
    stop.get();
    EXPECT_TRUE(start_result == ErrorCode::OK ||
                start_result == ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    service.StopBatchOpLogPruningWorker();
}

TEST_F(MasterServiceHATest, RestoreDiscardRepairWithoutWriterFailsRestore) {
    const std::string cluster_id = "test_restore_repair_no_writer";
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .build();
    MasterService service(service_config);
    // OpLog is enabled but no HA backend connection string configured, so
    // the constructor leaves the writer unset. A filtered discard cannot
    // become a durable repair record, and the restore must say so loudly
    // instead of succeeding with an unrepaired drop.
    ASSERT_FALSE(HasOpLogWriter(service));

    const std::string endpoint = "standby_repair_nowriter_segment";
    auto survivor =
        MakeStandbyObject("standby_repair_nowriter_survivor", endpoint);
    auto lost = MakeStandbyObject("standby_repair_nowriter_lost", endpoint);
    survivor.metadata.replicas.push_back(MakeStandbyMemoryReplica(endpoint));
    survivor.metadata.replicas[1].id = 2;
    survivor.metadata.replicas[0]
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    survivor.metadata.replicas[1]
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 8192;
    lost.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;

    const auto metric_before = ProjectedAllocatedMem(service);

    auto result = service.RestoreFromStandbySnapshot(
        {survivor, lost}, 7, {MakeStandbyMemorySegment(endpoint)});

    ASSERT_FALSE(result.has_value());
    // A restore that failed closed must not have published any accounting:
    // the service snapshot and the gauge projected from it stay exactly where
    // they were.
    EXPECT_EQ(ProjectedAllocatedMem(service), metric_before);
    EXPECT_EQ(service.GetStorageUsageSnapshot().memory.used_bytes,
              static_cast<size_t>(metric_before));
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_repair_nowriter_survivor"),
              0);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_repair_nowriter_lost"),
              0);
    EXPECT_TRUE(MasterServiceTestPeer::ClientSessionRecords(service).empty());
}

TEST_F(MasterServiceHATest, FailedRepairRestoreKeepsReplicaIdCounterAdvanced) {
    // The restore advances the process-wide replica id counter past the max
    // restored id before the durable repair runs, and a failed repair must
    // not roll it back: ids are never reused, so a replica created after the
    // failure still lands above everything the snapshot carried.
    const std::string cluster_id = "test_restore_repair_id_counter";
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .build();
    MasterService service(service_config);
    // Same fail-closed setup as the no-writer case above.
    ASSERT_FALSE(HasOpLogWriter(service));

    const ReplicaID base_id = ReplicaID{1} << 40;
    const std::string endpoint = "standby_repair_id_counter_segment";
    auto survivor =
        MakeStandbyObject("standby_repair_id_counter_survivor", endpoint);
    auto lost = MakeStandbyObject("standby_repair_id_counter_lost", endpoint);
    survivor.metadata.replicas.push_back(MakeStandbyMemoryReplica(endpoint));
    survivor.metadata.replicas[0].id = base_id;
    survivor.metadata.replicas[1].id = base_id + 1;
    lost.metadata.replicas.front().id = base_id;
    survivor.metadata.replicas[0]
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    survivor.metadata.replicas[1]
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 8192;
    lost.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;

    auto result = service.RestoreFromStandbySnapshot(
        {survivor, lost}, 7, {MakeStandbyMemorySegment(endpoint)});
    ASSERT_FALSE(result.has_value());

    ASSERT_TRUE(service.ReMountSegment({MakeSegment(endpoint)}, generate_uuid())
                    .has_value());
    ReplicateConfig placement;
    placement.preferred_segments = {endpoint};
    auto started = PutStartWithGrant(service, generate_uuid(),
                                     "standby_repair_id_counter_new",
                                     kDefaultTenant, 1024, placement);
    ASSERT_TRUE(started);
    const auto fresh = ReplicaDescriptorsForTesting(
        service, kDefaultTenant, "standby_repair_id_counter_new");
    ASSERT_EQ(fresh.size(), 1);
    EXPECT_GE(fresh.front().id, base_id + 2);
}

TEST_F(MasterServiceBatchRecordE2ETest,
       RestoreRepairSecondPromotionDoesNotResurrect) {
    const std::string cluster_id = "test_restore_repair_replay_no_revive";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(2)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    const std::string endpoint = "standby_repair_replay_segment";
    auto survivor =
        MakeStandbyObject("standby_repair_replay_survivor", endpoint);
    auto lost = MakeStandbyObject("standby_repair_replay_lost", endpoint);
    survivor.metadata.replicas.push_back(MakeStandbyMemoryReplica(endpoint));
    survivor.metadata.replicas[1].id = 2;
    survivor.metadata.replicas[0]
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    survivor.metadata.replicas[1]
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 8192;
    lost.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;

    auto result = service.RestoreFromStandbySnapshot(
        {survivor, lost}, 7, {MakeStandbyMemorySegment(endpoint)});
    ASSERT_TRUE(result.has_value());

    // A standby that trusted the unfiltered snapshot still carries both
    // conflicting objects. Replaying the durable suffix into it must remove
    // the discard and leave only the survivor's canonical replica. The
    // repair went out as one batch record, so no durable prefix can replay
    // a proper subset that keeps one side of the conflict alive.
    MockMetadataStore standby_metadata;
    standby_metadata.PutMetadata(kDefaultTenant.value(),
                                 "standby_repair_replay_survivor",
                                 survivor.metadata);
    standby_metadata.PutMetadata(kDefaultTenant.value(),
                                 "standby_repair_replay_lost", lost.metadata);
    OpLogApplier applier(&standby_metadata, cluster_id);
    OpLogBatchStandbyReader reader(cluster_id, *backend, applier);

    OpLogBatchStorage storage(cluster_id, *backend);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    ASSERT_EQ(2u, prefix.last_seq);

    size_t applied = 0;
    for (int i = 0; i < 50 && applied < prefix.last_seq; ++i) {
        auto poll = reader.PollOnce();
        ASSERT_EQ(ErrorCode::OK, poll.error);
        applied += poll.applied_entries;
        if (applied < prefix.last_seq) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    }
    ASSERT_EQ(prefix.last_seq, applied);

    EXPECT_FALSE(standby_metadata.Exists(kDefaultTenant.value(),
                                         "standby_repair_replay_lost"));
    auto canonical = standby_metadata.GetMetadata(kDefaultTenant.value(),
                                                  "standby_repair_replay_"
                                                  "survivor");
    ASSERT_TRUE(canonical.has_value());
    ASSERT_EQ(1u, canonical->replicas.size());
    EXPECT_EQ(kDefaultSegmentBase + 8192,
              canonical->replicas.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_);
}

TEST_F(MasterServiceBatchRecordE2ETest,
       RestoreRepairAddressReuseDoesNotServeOldKey) {
    const std::string cluster_id = "test_restore_repair_addr_reuse";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(2)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    const std::string endpoint = "standby_repair_reuse_segment";
    auto survivor =
        MakeStandbyObject("standby_repair_reuse_survivor", endpoint);
    auto lost = MakeStandbyObject("standby_repair_reuse_lost", endpoint);
    survivor.metadata.replicas.push_back(MakeStandbyMemoryReplica(endpoint));
    survivor.metadata.replicas[1].id = 2;
    survivor.metadata.replicas[0]
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    survivor.metadata.replicas[1]
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 8192;
    lost.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;

    auto result = service.RestoreFromStandbySnapshot(
        {survivor, lost}, 7, {MakeStandbyMemorySegment(endpoint)});
    ASSERT_TRUE(result.has_value());

    // Both descriptors at the conflicting address were dropped, so the
    // block is free again; the next allocation on the remounted segment
    // reuses it for a new object.
    ASSERT_TRUE(service.ReMountSegment({MakeSegment(endpoint)}, generate_uuid())
                    .has_value());
    PutObjectOnSegment(service, generate_uuid(), "standby_repair_reuse_new",
                       endpoint);
    const auto fresh = ReplicaDescriptorsForTesting(service, kDefaultTenant,
                                                    "standby_repair_reuse_"
                                                    "new");
    ASSERT_EQ(1u, fresh.size());
    const uint64_t reused_address =
        fresh.front().get_memory_descriptor().buffer_descriptor.buffer_address_;
    EXPECT_EQ(kDefaultSegmentBase, reused_address);

    // Replay the whole log into a standby that trusted the snapshot. The
    // old key must stay gone, so a stale read can never resolve to the
    // address the new object now owns. PutEnd returns before its record is
    // durable, so wait until the new object's PUT_END is inside the durable
    // prefix before replaying.
    OpLogBatchStorage storage(cluster_id, *backend);
    DurablePrefix prefix;
    bool new_key_durable = false;
    for (int i = 0; i < 50 && !new_key_durable; ++i) {
        if (storage.ReadDurablePrefix(prefix) == ErrorCode::OK) {
            for (uint64_t batch_id = 1;
                 batch_id <= prefix.batch_id && !new_key_durable; ++batch_id) {
                OpLogBatchRecord batch;
                if (storage.ReadBatch(batch_id, batch) != ErrorCode::OK) {
                    continue;
                }
                for (const auto& entry : batch.entries) {
                    if (entry.op_type == OpType::PUT_END &&
                        entry.object_key == "standby_repair_reuse_new") {
                        new_key_durable = true;
                        break;
                    }
                }
            }
        }
        if (!new_key_durable) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    }
    ASSERT_TRUE(new_key_durable);

    MockMetadataStore standby_metadata;
    standby_metadata.PutMetadata(kDefaultTenant.value(),
                                 "standby_repair_reuse_survivor",
                                 survivor.metadata);
    standby_metadata.PutMetadata(kDefaultTenant.value(),
                                 "standby_repair_reuse_lost", lost.metadata);
    OpLogApplier applier(&standby_metadata, cluster_id);
    OpLogBatchStandbyReader reader(cluster_id, *backend, applier);

    size_t applied = 0;
    for (int i = 0; i < 50 && applied < prefix.last_seq; ++i) {
        auto poll = reader.PollOnce();
        ASSERT_EQ(ErrorCode::OK, poll.error);
        applied += poll.applied_entries;
        if (applied < prefix.last_seq) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    }
    ASSERT_EQ(prefix.last_seq, applied);

    EXPECT_FALSE(standby_metadata.Exists(kDefaultTenant.value(),
                                         "standby_repair_reuse_lost"));
    auto reused = standby_metadata.GetMetadata(kDefaultTenant.value(),
                                               "standby_repair_reuse_new");
    ASSERT_TRUE(reused.has_value());
    ASSERT_EQ(1u, reused->replicas.size());
    EXPECT_EQ(reused_address, reused->replicas.front()
                                  .get_memory_descriptor()
                                  .buffer_descriptor.buffer_address_);
    auto canonical = standby_metadata.GetMetadata(kDefaultTenant.value(),
                                                  "standby_repair_reuse_"
                                                  "survivor");
    ASSERT_TRUE(canonical.has_value());
    EXPECT_EQ(1u, canonical->replicas.size());
}

TEST_F(MasterServiceHATest, RestoreRejectionLeavesNoStaleRange) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "standby_stale_range_segment";
    auto rejected = MakeStandbyObject("standby_stale_range_rejected", endpoint);
    rejected.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    // The first replica records a valid range, then the second descriptor
    // fails validation and the object is rejected mid-loop.
    auto stale_unknown = MakeStandbyMemoryReplica("unknown_endpoint");
    stale_unknown.id = 2;
    rejected.metadata.replicas.push_back(std::move(stale_unknown));
    auto clean = MakeStandbyObject("standby_stale_range_clean", endpoint);
    clean.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 512;

    // The rejected object must leave no range behind: a stale range would
    // alias the owner index of the next accepted object and drag it into a
    // phantom overlap. The clean object restores even where it overlaps the
    // rejected one's recorded address.
    auto result = service.RestoreFromStandbySnapshot(
        {rejected, clean}, 7, {MakeStandbyMemorySegment(endpoint)});

    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_stale_range_rejected"),
              0);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_stale_range_clean"),
              1);
}

TEST_F(MasterServiceHATest, RestoreRollsBackAccountingOfRejectedObject) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "standby_accounting_rollback_segment";
    const size_t capacity = 2048;
    auto rejected = MakeStandbyObject("standby_accounting_rejected", endpoint);
    // Three full-size replicas: the third trips the capacity check during
    // construction, after the first two have already accumulated bytes.
    rejected.metadata.replicas.push_back(MakeStandbyMemoryReplica(endpoint));
    rejected.metadata.replicas.push_back(MakeStandbyMemoryReplica(endpoint));
    rejected.metadata.replicas[1].id = 2;
    rejected.metadata.replicas[2].id = 3;
    rejected.metadata.replicas[0]
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    rejected.metadata.replicas[1]
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 1024;
    rejected.metadata.replicas[2]
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 2048;
    auto clean = MakeStandbyObject("standby_accounting_clean", endpoint);
    clean.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 4096;

    // The rejected object's bytes roll back with it: the clean object sees
    // the real free capacity and restores. With phantom accounting it would
    // be rejected on capacity it never used.
    auto result = service.RestoreFromStandbySnapshot(
        {rejected, clean}, 7, {MakeStandbyMemorySegment(endpoint, capacity)});

    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_accounting_rejected"),
              0);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_accounting_clean"),
              1);
}

TEST_F(MasterServiceHATest, FailedRemountKeepsReplicaInvalidAndCanBeRetried) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "standby_retry_remount_segment";
    auto first = MakeStandbyObject("standby_retry_first", endpoint);
    auto out_of_range =
        MakeStandbyObject("standby_retry_out_of_range", endpoint);
    first.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    out_of_range.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ =
        kDefaultSegmentBase + kDefaultSegmentSize - 1;
    ASSERT_TRUE(
        service
            .RestoreFromStandbySnapshot({first, out_of_range}, 7,
                                        {MakeStandbyMemorySegment(endpoint)})
            .has_value());
    SetLeaseDeadlineForTesting(service, kDefaultTenant, "standby_retry_first",
                               std::chrono::system_clock::time_point{});

    Segment segment = MakeSegment(endpoint);
    auto failed = service.ReMountSegment({segment}, generate_uuid());
    ASSERT_FALSE(failed.has_value());
    EXPECT_EQ(failed.error(), ErrorCode::INVALID_PARAMS);
    auto get_after_failure =
        service.GetReplicaList("standby_retry_first", kDefaultTenant);
    ASSERT_FALSE(get_after_failure.has_value());
    EXPECT_EQ(get_after_failure.error(), ErrorCode::REPLICA_IS_NOT_READY);
    auto batch_after_failure =
        service.BatchGetReplicaList({"standby_retry_first"}, kDefaultTenant);
    ASSERT_EQ(batch_after_failure.size(), 1);
    ASSERT_FALSE(batch_after_failure[0].has_value());
    EXPECT_EQ(batch_after_failure[0].error(), ErrorCode::REPLICA_IS_NOT_READY);
    EXPECT_EQ(
        LeaseDeadlineForTesting(service, kDefaultTenant, "standby_retry_first"),
        std::chrono::system_clock::time_point{});
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {endpoint};
    auto allocation =
        PutStartWithGrant(service, generate_uuid(), "must_not_allocate",
                          kDefaultTenant, 1024, config);
    EXPECT_FALSE(allocation.has_value());

    EraseObjectForTesting(service, kDefaultTenant,
                          "standby_retry_out_of_range");
    ASSERT_TRUE(service.ReMountSegment({segment}, generate_uuid()).has_value());
    EXPECT_FALSE(HasInvalidMemoryHandleForTesting(service, kDefaultTenant,
                                                  "standby_retry_first"));
    EXPECT_GT(
        LeaseDeadlineForTesting(service, kDefaultTenant, "standby_retry_first"),
        std::chrono::system_clock::now());
    EXPECT_TRUE(service.GetReplicaList("standby_retry_first", kDefaultTenant)
                    .has_value());
    // Erasing "standby_retry_out_of_range" before remount must not leave
    // residual standby-accounted bytes on top of the remounted allocator.
    const auto snapshot = service.GetStorageUsageSnapshot();
    EXPECT_EQ(snapshot.memory.used_bytes, 1024u);
    ASSERT_TRUE(snapshot.memory.segments.contains(endpoint));
    EXPECT_EQ(snapshot.memory.segments.at(endpoint).used_bytes, 1024u);
}

TEST_F(MasterServiceHATest, MultiSegmentRemountFailurePublishesNeitherSegment) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string good_endpoint = "standby_atomic_good_segment";
    const std::string bad_endpoint = "standby_atomic_bad_segment";
    auto good = MakeStandbyObject("standby_atomic_good", good_endpoint);
    good.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    auto bad_first =
        MakeStandbyObject("standby_atomic_bad_first", bad_endpoint);
    auto bad_second =
        MakeStandbyObject("standby_atomic_bad_second", bad_endpoint);
    for (auto* object : {&bad_first, &bad_second}) {
        object->metadata.replicas.front()
            .get_memory_descriptor()
            .buffer_descriptor.buffer_address_ =
            &bad_first == object
                ? kDefaultSegmentBase + kDefaultSegmentSize - 1
                : kDefaultSegmentBase + kDefaultSegmentSize + 4096;
    }
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {good, bad_first, bad_second}, 7,
                        {MakeStandbyMemorySegment(good_endpoint),
                         MakeStandbyMemorySegment(bad_endpoint)})
                    .has_value());

    Segment good_segment = MakeSegment(good_endpoint);
    Segment bad_segment =
        MakeSegment(bad_endpoint, kDefaultSegmentBase + kDefaultSegmentSize);
    auto remount =
        service.ReMountSegment({good_segment, bad_segment}, generate_uuid());
    ASSERT_FALSE(remount.has_value());
    auto good_get =
        service.GetReplicaList("standby_atomic_good", kDefaultTenant);
    ASSERT_FALSE(good_get.has_value());
    EXPECT_EQ(good_get.error(), ErrorCode::REPLICA_IS_NOT_READY);
    auto bad_batch = service.BatchGetReplicaList({"standby_atomic_bad_first"},
                                                 kDefaultTenant);
    ASSERT_EQ(bad_batch.size(), 1);
    ASSERT_FALSE(bad_batch[0].has_value());
    EXPECT_EQ(bad_batch[0].error(), ErrorCode::REPLICA_IS_NOT_READY);

    for (const auto& endpoint : {good_endpoint, bad_endpoint}) {
        ReplicateConfig config;
        config.replica_num = 1;
        config.preferred_segments = {endpoint};
        auto allocation = PutStartWithGrant(service, generate_uuid(),
                                            "must_not_allocate_" + endpoint,
                                            kDefaultTenant, 1024, config);
        EXPECT_FALSE(allocation.has_value());
    }
}

TEST_F(MasterServiceHATest, EmptyStandbySegmentCanRemount) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    const std::string endpoint = "standby_empty_segment";
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {}, 7, {MakeStandbyMemorySegment(endpoint)})
                    .has_value());

    Segment segment = MakeSegment(endpoint);
    ASSERT_TRUE(service.ReMountSegment({segment}, generate_uuid()).has_value());
    PutObjectOnSegment(service, generate_uuid(), "empty_segment_new_object",
                       endpoint);
    EXPECT_EQ(SegmentAllocatedSizeForTesting(service, endpoint), 1024);
}

TEST_F(MasterServiceHATest, RemountRejectsStandbySegmentNameMismatch) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    const std::string name = "standby_identity_name";
    const std::string endpoint = "standby_identity_endpoint";
    StandbySegmentInfo standby = MakeStandbyMemorySegment(endpoint);
    standby.segment_name = name;
    ASSERT_TRUE(
        service.RestoreFromStandbySnapshot({}, 7, {standby}).has_value());

    Segment mismatched = MakeSegment("wrong_name");
    mismatched.te_endpoint = endpoint;
    auto failed = service.ReMountSegment({mismatched}, generate_uuid());
    ASSERT_FALSE(failed.has_value());
    EXPECT_EQ(failed.error(), ErrorCode::INVALID_PARAMS);

    Segment correct = MakeSegment(name);
    correct.te_endpoint = endpoint;
    ASSERT_TRUE(service.ReMountSegment({correct}, generate_uuid()).has_value());
}

TEST_F(MasterServiceHATest, RemountRejectsStandbySegmentEndpointMismatch) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    const std::string name = "standby_endpoint_name";
    const std::string endpoint = "standby_endpoint_value";
    StandbySegmentInfo standby = MakeStandbyMemorySegment(endpoint);
    standby.segment_name = name;
    ASSERT_TRUE(
        service.RestoreFromStandbySnapshot({}, 7, {standby}).has_value());

    Segment mismatched = MakeSegment(name);
    mismatched.te_endpoint = "wrong_endpoint";
    auto failed = service.ReMountSegment({mismatched}, generate_uuid());
    ASSERT_FALSE(failed.has_value());
    EXPECT_EQ(failed.error(), ErrorCode::INVALID_PARAMS);

    Segment correct = MakeSegment(name);
    correct.te_endpoint = endpoint;
    ASSERT_TRUE(service.ReMountSegment({correct}, generate_uuid()).has_value());
}

TEST_F(MasterServiceHATest, RemountRejectsCxlForStandbyMemorySegment) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    const std::string endpoint = "standby_protocol_segment";
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {}, 7, {MakeStandbyMemorySegment(endpoint)})
                    .has_value());

    Segment mismatched = MakeSegment(endpoint);
    mismatched.protocol = "cxl";
    auto failed = service.ReMountSegment({mismatched}, generate_uuid());
    ASSERT_FALSE(failed.has_value());
    EXPECT_EQ(failed.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);

    Segment correct = MakeSegment(endpoint);
    correct.protocol = "tcp";
    ASSERT_TRUE(service.ReMountSegment({correct}, generate_uuid()).has_value());
}

TEST_F(MasterServiceHATest, RestoreFromStandbyPreservesCxlBufferDescriptor) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string segment_name = "standby_restore_cxl_segment";
    const std::string transport_endpoint = "standby_restore_tcp_endpoint";
    const size_t size = 4096;
    const uintptr_t address = 0x12345000;
    auto object =
        MakeStandbyObject("standby_restore_cxl_key", segment_name, size);
    auto& descriptor = object.metadata.replicas.front()
                           .get_memory_descriptor()
                           .buffer_descriptor;
    descriptor.buffer_address_ = address;
    descriptor.protocol_ = "cxl";

    StandbySegmentInfo segment = MakeStandbyMemorySegment(transport_endpoint);
    segment.segment_name = segment_name;
    ASSERT_TRUE(
        service.RestoreFromStandbySnapshot({object}, 7, {segment}).has_value());

    auto replicas = ReplicaDescriptorsForTesting(service, kDefaultTenant,
                                                 "standby_restore_cxl_key");
    ASSERT_EQ(replicas.size(), 1);
    ASSERT_TRUE(replicas.front().is_memory_replica());
    const auto& restored =
        replicas.front().get_memory_descriptor().buffer_descriptor;
    EXPECT_EQ(restored.size_, size);
    EXPECT_EQ(restored.buffer_address_, address);
    EXPECT_EQ(restored.protocol_, "cxl");
    EXPECT_EQ(restored.transport_endpoint_, segment_name);

    auto public_replicas =
        service.GetReplicaList("standby_restore_cxl_key", kDefaultTenant);
    ASSERT_FALSE(public_replicas.has_value());
    EXPECT_EQ(public_replicas.error(), ErrorCode::REPLICA_IS_NOT_READY);

    Segment remount = MakeSegment(segment_name);
    remount.te_endpoint = transport_endpoint;
    auto remount_result = service.ReMountSegment({remount}, generate_uuid());
    ASSERT_FALSE(remount_result.has_value());
    EXPECT_EQ(remount_result.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_MODE);
    auto single_after =
        service.GetReplicaList("standby_restore_cxl_key", kDefaultTenant);
    ASSERT_FALSE(single_after.has_value());
    EXPECT_EQ(single_after.error(), ErrorCode::REPLICA_IS_NOT_READY);
    auto batch_after = service.BatchGetReplicaList({"standby_restore_cxl_key"},
                                                   kDefaultTenant);
    ASSERT_EQ(batch_after.size(), 1);
    ASSERT_FALSE(batch_after[0].has_value());
    EXPECT_EQ(batch_after[0].error(), ErrorCode::REPLICA_IS_NOT_READY);
}

TEST_F(MasterServiceHATest, RemountRejectsExistingSegmentFromDifferentClient) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    Segment segment = MakeSegment("remount_owner_segment");
    const UUID owner = generate_uuid();
    ASSERT_TRUE(service.MountSegment(segment, owner).has_value());

    auto result = service.ReMountSegment({segment}, generate_uuid());
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(SegmentAllocatedSizeForTesting(service, segment.name), 0);
}

TEST_F(MasterServiceHATest, RemountRejectsMismatchedExistingSegmentIdentity) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    Segment segment = MakeSegment("remount_identity_segment");
    const UUID owner = generate_uuid();
    ASSERT_TRUE(service.MountSegment(segment, owner).has_value());

    Segment mismatched = segment;
    mismatched.base += 4096;
    auto result = service.ReMountSegment({mismatched}, owner);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(SegmentAllocatedSizeForTesting(service, segment.name), 0);
}

TEST_F(MasterServiceHATest, RestoreFromStandbyPreservesNoFBufferDescriptor) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "standby_restore_nof_endpoint";
    const size_t size = 4096;
    const uintptr_t address = 0x12345000;
    Replica::Descriptor replica;
    replica.id = 1;
    replica.status = ReplicaStatus::COMPLETE;
    NoFDescriptor nof_descriptor;
    nof_descriptor.buffer_descriptor = {static_cast<uint64_t>(size), address,
                                        "nvmeof", endpoint};
    replica.descriptor_variant = std::move(nof_descriptor);
    StandbyObjectMetadata metadata;
    metadata.client_id = generate_uuid();
    metadata.size = size;
    metadata.replicas.push_back(std::move(replica));
    StandbyObjectEntry object{kDefaultTenant.value(), "standby_restore_nof_key",
                              std::move(metadata)};

    ASSERT_TRUE(
        service.RestoreFromStandbySnapshot({object}, 7, {}).has_value());

    auto replicas = ReplicaDescriptorsForTesting(service, kDefaultTenant,
                                                 "standby_restore_nof_key");
    ASSERT_EQ(replicas.size(), 1);
    ASSERT_TRUE(replicas.front().is_nof_replica());
    const auto& restored =
        replicas.front().get_nof_descriptor().buffer_descriptor;
    EXPECT_EQ(restored.size_, size);
    EXPECT_EQ(restored.buffer_address_, address);
    EXPECT_EQ(restored.protocol_, "nvmeof");
    EXPECT_EQ(restored.transport_endpoint_, endpoint);

    auto public_replicas =
        service.GetReplicaList("standby_restore_nof_key", kDefaultTenant);
    ASSERT_TRUE(public_replicas.has_value());
    ASSERT_EQ(public_replicas->replicas.size(), 1);
    EXPECT_TRUE(public_replicas->replicas.front().is_nof_replica());
}

TEST_F(MasterServiceHATest, OplogDisabledByDefaultDoesNotCreateWriter) {
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_cluster_id("oplog_disabled_by_default")
                      .build();

    MasterService service(config);
    EXPECT_FALSE(HasOpLogWriter(service));
}

TEST_F(MasterServiceHATest, OplogExplicitEnableCreatesWriter) {
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_cluster_id("oplog_explicit_enable")
                      .build();

    MasterService service(config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));
    EXPECT_TRUE(IsOpLogEnabled(service));
    EXPECT_TRUE(HasOpLogWriter(service));
    EXPECT_TRUE(HasBatchOpLogStorage(service));
    std::string producer_view;
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST,
              backend->Get(BuildProducerViewKey("oplog_explicit_enable"),
                           producer_view));
}

TEST_F(MasterServiceHATest,
       WeightMutationsRequireCapabilityConfirmationBeforeAppend) {
    const std::string cluster_id = "weight_capability_gate";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_cluster_id(cluster_id)
                      .build();
    MasterService service(config);
    const WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "llama-70b",
        .revision = "step-100",
        .weight_generation = 7,
    };
    WeightMetadataSnapshot snapshot{
        .metadata = {WeightRevisionMetadata{
            .identity = identity,
            .manifest =
                WeightManifestReference{
                    .manifest_key = MakeWeightManifestKey(identity),
                    .manifest_sha256 = std::string(64, 'a'),
                    .payload_group_id = MakeWeightPayloadGroupId(identity),
                    .payload_keys_sha256 = std::string(64, 'b'),
                    .payload_count = 1,
                    .logical_bytes = 1024,
                },
            .policy =
                WeightStoragePolicy{
                    .preferred_residency = WeightResidencyState::HOT,
                    .migration_mode = WeightMigrationMode::MANUAL,
                },
            .availability = WeightAvailabilityState::READY,
            .residency = WeightResidencyState::HOT,
            .affinity_count = 1,
            .affinity_digest = std::string(64, 'c'),
            .observed_hot_ratio = 1.0,
            .metadata_generation = 2,
            .created_at_ms = 100,
            .updated_at_ms = 200,
        }},
        .next_lease_id = 1,
        .next_operation_id = 1,
    };
    ASSERT_TRUE(service.RestoreFromStandbySnapshot({}, 0, {}, snapshot));
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));
    auto new_identity = identity;
    new_identity.revision = "step-101";
    const auto imported = service.BeginWeightImport(BeginWeightImportRequest{
        .identity = new_identity,
        .expected_payload_count = 1,
        .expected_logical_bytes = 1024,
        .policy =
            WeightStoragePolicy{
                .preferred_residency = WeightResidencyState::HOT,
                .migration_mode = WeightMigrationMode::MANUAL,
            },
        .affinity_summary =
            WeightAffinitySummary{
                .affinity_count = 1,
                .affinity_digest = std::string(64, 'c'),
            },
    });
    EXPECT_FALSE(imported.has_value());
    if (!imported) {
        EXPECT_EQ(WeightManagementError::DURABILITY_FAILED, imported.error());
    }
    const auto acquired =
        service.AcquireWeightRevisionLease(AcquireWeightRevisionLeaseRequest{
            .identity = identity,
            .expected_metadata_generation = 2,
            .holder = "worker-0",
            .ttl_ms = 60'000,
        });
    EXPECT_FALSE(acquired.has_value());
    if (!acquired) {
        EXPECT_EQ(WeightManagementError::DURABILITY_FAILED, acquired.error());
    }
    service.StopBatchOpLogWriter();
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST, storage.ReadBatch(1, batch));
    const auto restored = service.GetWeightRevision(
        GetWeightRevisionRequest{.identity = identity});
    ASSERT_TRUE(restored.has_value());
    EXPECT_EQ(snapshot.metadata.front(), restored->metadata);
    const auto after = ExportWeightMetadata(service);
    EXPECT_EQ(snapshot.metadata, after.metadata);
    EXPECT_TRUE(after.leases.empty());
    EXPECT_TRUE(after.operations.empty());
}

TEST_F(MasterServiceHATest,
       WeightMetadataWaitsForDurableCallbackBeyondThirtySeconds) {
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_weight_management_oplog_capability_confirmed(true)
                      .set_cluster_id("weight_metadata_durable_first")
                      .build();
    MasterService service(config);
    auto* writer = InstallGatedWriter(service, backend);
    ASSERT_NE(nullptr, writer);
    ASSERT_TRUE(writer->PauseCallbacksAfter(0));

    WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "llama-70b",
        .revision = "step-100",
        .weight_generation = 7,
    };
    auto accepted = std::async(std::launch::async, [&] {
        return service.BeginWeightImport(BeginWeightImportRequest{
            .identity = identity,
            .payload_group_id = {},
            .expected_payload_count = 2,
            .expected_logical_bytes = 2048,
            .affinity_summary =
                WeightAffinitySummary{
                    .affinity_count = 2,
                    .affinity_digest = std::string(64, 'c'),
                },
        });
    });

    OpLogBatchStorage storage("weight_metadata_durable_first", *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    if (batch.entries.size() != 1) {
        writer->Stop();
        accepted.get();
        FAIL() << "Expected one durable weight metadata entry";
    }
    EXPECT_EQ(OpType::WEIGHT_METADATA_UPSERT, batch.entries.front().op_type);
    const auto pending = accepted.wait_for(std::chrono::seconds(31));
    EXPECT_FALSE(
        service
            .GetWeightRevision(GetWeightRevisionRequest{.identity = identity})
            .has_value());

    const bool callbacks_completed =
        writer->RunCallbacksThrough(batch.entries.front().sequence_id);
    if (!callbacks_completed) {
        writer->Stop();
    }
    auto result = accepted.get();
    EXPECT_TRUE(callbacks_completed);
    EXPECT_EQ(std::future_status::timeout, pending);
    ASSERT_TRUE(result.has_value());
    auto visible = service.GetWeightRevision(
        GetWeightRevisionRequest{.identity = identity});
    ASSERT_TRUE(visible.has_value());
    EXPECT_EQ(*result, visible->metadata);
}

TEST_F(MasterServiceHATest,
       ImportingReconcileDoesNotAppendUnpublishableWeightMutation) {
    const std::string cluster_id = "weight_importing_reconcile_rejected";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_weight_management_oplog_capability_confirmed(true)
                      .set_cluster_id(cluster_id)
                      .set_oplog_batch_max_entries(1)
                      .build();
    MasterService service(config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    const WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "llama-70b",
        .revision = "step-100",
        .weight_generation = 7,
    };
    auto begin = service.BeginWeightImport(BeginWeightImportRequest{
        .identity = identity,
        .payload_group_id = {},
        .expected_payload_count = 1,
        .expected_logical_bytes = 1024,
        .policy =
            WeightStoragePolicy{
                .preferred_residency = WeightResidencyState::HOT,
                .migration_mode = WeightMigrationMode::MANUAL,
            },
        .affinity_summary =
            WeightAffinitySummary{
                .affinity_count = 1,
                .affinity_digest = std::string(64, 'a'),
            },
    });
    ASSERT_TRUE(begin.has_value())
        << "error=" << static_cast<int>(begin.error());

    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    auto reconciled = service.ReconcileWeightRevision(
        ReconcileWeightRevisionRequest{.identity = identity});
    EXPECT_FALSE(reconciled.has_value());
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST, storage.ReadBatch(2, batch));
}

TEST_F(MasterServiceHATest,
       WeightMutationRequiresConfirmedStandbyOpLogCapability) {
    const std::string cluster_id = "weight_metadata_capability_gate";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_cluster_id(cluster_id)
                      .build();
    MasterService service(config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    const WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "llama-70b",
        .revision = "step-100",
        .weight_generation = 7,
    };
    auto rejected = service.BeginWeightImport(BeginWeightImportRequest{
        .identity = identity,
        .payload_group_id = {},
        .expected_payload_count = 2,
        .expected_logical_bytes = 2048,
        .affinity_summary =
            WeightAffinitySummary{
                .affinity_count = 2,
                .affinity_digest = std::string(64, 'c'),
            },
    });
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(WeightManagementError::DURABILITY_FAILED, rejected.error());
    EXPECT_FALSE(
        service
            .GetWeightRevision(GetWeightRevisionRequest{.identity = identity})
            .has_value());

    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST, storage.ReadBatch(1, batch));
}

TEST_F(MasterServiceHATest, WeightMetadataRejectsOpLogSubmissionFailure) {
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_weight_management_oplog_capability_confirmed(true)
                      .set_cluster_id("weight_metadata_rejected")
                      .build();
    MasterService service(config);
    auto* writer = InstallRejectingWriter(service, backend);
    ASSERT_NE(nullptr, writer);
    writer->RejectCommitsWith(ErrorCode::ETCD_TRANSACTION_FAIL);

    WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "llama-70b",
        .revision = "step-100",
        .weight_generation = 7,
    };
    auto rejected = service.BeginWeightImport(BeginWeightImportRequest{
        .identity = identity,
        .payload_group_id = {},
        .expected_payload_count = 2,
        .expected_logical_bytes = 2048,
        .affinity_summary =
            WeightAffinitySummary{
                .affinity_count = 2,
                .affinity_digest = std::string(64, 'c'),
            },
    });
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(WeightManagementError::DURABILITY_FAILED, rejected.error());
    EXPECT_FALSE(
        service
            .GetWeightRevision(GetWeightRevisionRequest{.identity = identity})
            .has_value());
}

TEST_F(MasterServiceHATest,
       WeightMetadataAcceptedTerminalFailureCompletesWithoutPublishTimeout) {
    auto backend = std::make_shared<FailingBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_weight_management_oplog_capability_confirmed(true)
                      .set_cluster_id("weight_metadata_terminal_failure")
                      .build();
    MasterService service(config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));
    backend->SetTxnError(ErrorCode::ETCD_TRANSACTION_FAIL);
    const WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "llama-70b",
        .revision = "step-100",
        .weight_generation = 7,
    };
    ::testing::internal::CaptureStderr();
    auto importing = std::async(std::launch::async, [&] {
        return service.BeginWeightImport(BeginWeightImportRequest{
            .identity = identity,
            .expected_payload_count = 2,
            .expected_logical_bytes = 2048,
            .affinity_summary =
                WeightAffinitySummary{
                    .affinity_count = 2,
                    .affinity_digest = std::string(64, 'c'),
                },
        });
    });
    const bool attempted = backend->WaitForTxnCalls(1);
    const auto completed = importing.wait_for(std::chrono::seconds(2));
    // Stop wakes durability waiters and keeps cleanup safe if an assertion
    // fails.
    MasterServiceTestPeer::OrderedOplogWriter(service)->Stop();
    const auto result = importing.get();
    const auto failure_log = ::testing::internal::GetCapturedStderr();
    EXPECT_NE(std::string::npos,
              failure_log.find("Failed to durably persist weight metadata"));
    EXPECT_NE(std::string::npos,
              failure_log.find(MakeWeightRevisionMetadataKey(identity)));
    EXPECT_TRUE(attempted);
    EXPECT_EQ(std::future_status::ready, completed);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(WeightManagementError::DURABILITY_FAILED, result.error());
    EXPECT_FALSE(
        service
            .GetWeightRevision(GetWeightRevisionRequest{.identity = identity})
            .has_value());
}

TEST_F(MasterServiceHATest, WeightDurabilityWaitDoesNotBlockTaskCleanup) {
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_weight_management_oplog_capability_confirmed(true)
                      .set_cluster_id("weight_cleanup_isolation")
                      .set_weight_import_idle_timeout_ms(1)
                      .set_pending_task_timeout_sec(1)
                      .set_max_retry_attempts(0)
                      .build();
    MasterService service(config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));
    const WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "cleanup",
        .revision = "abandoned",
        .weight_generation = 1,
    };
    ASSERT_TRUE(service.BeginWeightImport({
        .identity = identity,
        .expected_payload_count = 1,
        .expected_logical_bytes = 1024,
        .policy =
            WeightStoragePolicy{
                .preferred_residency = WeightResidencyState::HOT,
                .migration_mode = WeightMigrationMode::MANUAL},
        .affinity_summary = {.affinity_count = 1,
                             .affinity_digest = std::string(64, 'c')},
    }));
    backend->BlockTxn();
    struct ReleaseOnExit {
        BlockingBatchHaKvBackend& backend;
        ~ReleaseOnExit() { backend.AllowTxn(); }
    } release{*backend};
    // Let the real background worker enter the abandoned-import durable wait.
    ASSERT_TRUE(backend->WaitForBlockedTxn(std::chrono::seconds(35)));
    UUID task_id;
    {
        auto tasks =
            MasterServiceTestPeer::TaskManager(service).get_write_access();
        auto submitted = tasks.submit_task_typed<TaskType::REPLICA_COPY>(
            generate_uuid(), ReplicaCopyPayload{});
        ASSERT_TRUE(submitted.has_value());
        task_id = *submitted;
    }
    const auto pending = service.QueryTask(task_id);
    ASSERT_TRUE(pending.has_value());
    ASSERT_EQ(TaskStatus::PENDING, pending->status);
    // Let the real pending timeout expire while weight reconciliation blocks.
    bool cleaned = false;
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(35);
    while (std::chrono::steady_clock::now() < deadline) {
        const auto task = service.QueryTask(task_id);
        if (task && task->status == TaskStatus::FAILED) {
            cleaned = true;
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    backend->AllowTxn();
    EXPECT_TRUE(cleaned);
}

TEST_F(MasterServiceHATest,
       WeightMetadataStopFailureSuppressesLateSuccessfulPublish) {
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_weight_management_oplog_capability_confirmed(true)
                      .set_cluster_id("weight_metadata_stop_race")
                      .build();
    MasterService service(config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));
    backend->BlockTxn();
    const WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "llama-70b",
        .revision = "step-100",
        .weight_generation = 7,
    };
    auto importing = std::async(std::launch::async, [&] {
        return service.BeginWeightImport(BeginWeightImportRequest{
            .identity = identity,
            .expected_payload_count = 2,
            .expected_logical_bytes = 2048,
            .affinity_summary =
                WeightAffinitySummary{
                    .affinity_count = 2,
                    .affinity_digest = std::string(64, 'c'),
                },
        });
    });
    const bool blocked = backend->WaitForBlockedTxn();
    auto stopping = std::async(std::launch::async, [&] {
        MasterServiceTestPeer::OrderedOplogWriter(service)->Stop();
    });
    const auto completed = importing.wait_for(std::chrono::seconds(2));
    // Let the in-flight storage write succeed after Stop notifies its waiters.
    backend->AllowTxn();
    stopping.get();
    const auto result = importing.get();
    EXPECT_TRUE(blocked);
    EXPECT_EQ(std::future_status::ready, completed);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(WeightManagementError::DURABILITY_FAILED, result.error());
    EXPECT_FALSE(
        service
            .GetWeightRevision(GetWeightRevisionRequest{.identity = identity})
            .has_value());
}

TEST_F(MasterServiceHATest,
       ConcurrentWeightMutationDoesNotAppendUnpublishableHistory) {
    const std::string cluster_id = "weight_metadata_concurrent_mutation";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_weight_management_oplog_capability_confirmed(true)
                      .set_cluster_id(cluster_id)
                      .set_oplog_batch_max_entries(1)
                      .build();
    MasterService service(config);
    auto* writer = InstallGatedWriter(service, backend);
    ASSERT_NE(nullptr, writer);
    ASSERT_TRUE(writer->PauseCallbacksAfter(0));

    const WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "llama-70b",
        .revision = "step-100",
        .weight_generation = 7,
    };
    auto begin = [&](uint64_t payload_count, uint64_t logical_bytes) {
        return service.BeginWeightImport(BeginWeightImportRequest{
            .identity = identity,
            .payload_group_id = {},
            .expected_payload_count = payload_count,
            .expected_logical_bytes = logical_bytes,
            .affinity_summary =
                WeightAffinitySummary{
                    .affinity_count = payload_count,
                    .affinity_digest =
                        std::string(64, payload_count == 2 ? 'c' : 'd'),
                },
        });
    };

    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord first_batch;
    auto first = std::async(std::launch::async, [&] { return begin(2, 2048); });
    ReadBatchEventually(storage, 1, first_batch);
    ASSERT_EQ(1u, first_batch.entries.size());

    auto second =
        std::async(std::launch::async, [&] { return begin(3, 3072); });
    OpLogBatchRecord second_batch;
    ErrorCode second_batch_error = ErrorCode::ETCD_KEY_NOT_EXIST;
    for (int attempt = 0; attempt < 50; ++attempt) {
        second_batch_error = storage.ReadBatch(2, second_batch);
        if (second_batch_error == ErrorCode::OK) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST, second_batch_error);

    ASSERT_TRUE(writer->RunCallbacksThrough(
        second_batch_error == ErrorCode::OK ? 2 : 1));
    const auto first_result = first.get();
    const auto second_result = second.get();
    EXPECT_TRUE(first_result.has_value());
    EXPECT_FALSE(second_result.has_value());
}

TEST_F(MasterServiceHATest,
       WeightLeaseWaitsForDurableCallbackBeyondThirtySeconds) {
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_weight_management_oplog_capability_confirmed(true)
                      .set_cluster_id("weight_lease_durable_first")
                      .build();
    MasterService service(config);
    const WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "llama-70b",
        .revision = "step-100",
        .weight_generation = 7,
    };
    WeightMetadataSnapshot snapshot{
        .metadata = {WeightRevisionMetadata{
            .identity = identity,
            .manifest =
                WeightManifestReference{
                    .manifest_key =
                        "weights/production/llama-70b/step-100/7/manifest",
                    .manifest_sha256 = std::string(64, 'a'),
                    .payload_group_id = MakeWeightPayloadGroupId(identity),
                    .payload_keys_sha256 = std::string(64, 'b'),
                    .payload_count = 1,
                    .logical_bytes = 1024,
                },
            .availability = WeightAvailabilityState::READY,
            .residency = WeightResidencyState::HOT,
            .affinity_count = 1,
            .affinity_digest = std::string(64, 'c'),
            .observed_hot_ratio = 1.0,
            .metadata_generation = 2,
            .created_at_ms = 100,
            .updated_at_ms = 200,
        }},
        .leases = {},
        .operations = {},
        .next_lease_id = 1,
        .next_operation_id = 1,
    };
    ASSERT_TRUE(service.RestoreFromStandbySnapshot({}, 0, {}, snapshot));
    auto* writer = InstallGatedWriter(service, backend);
    ASSERT_NE(nullptr, writer);
    ASSERT_TRUE(writer->PauseCallbacksAfter(0));

    auto acquiring = std::async(std::launch::async, [&] {
        return service.AcquireWeightRevisionLease(
            AcquireWeightRevisionLeaseRequest{
                .identity = identity,
                .expected_metadata_generation = 2,
                .holder = "worker-0",
                .ttl_ms = 60'000,
            });
    });
    OpLogBatchStorage storage("weight_lease_durable_first", *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    if (batch.entries.size() != 1) {
        writer->Stop();
        acquiring.get();
        FAIL() << "Expected one durable weight lease entry";
    }
    EXPECT_EQ(OpType::WEIGHT_LEASE_UPSERT, batch.entries.front().op_type);
    auto before = service.GetWeightRevision(
        GetWeightRevisionRequest{.identity = identity});
    EXPECT_TRUE(before.has_value());
    if (before) {
        EXPECT_EQ(0u, before->active_lease_count);
    }
    const auto pending = acquiring.wait_for(std::chrono::seconds(31));

    const bool callbacks_completed =
        writer->RunCallbacksThrough(batch.entries.front().sequence_id);
    if (!callbacks_completed) {
        writer->Stop();
    }
    auto acquired = acquiring.get();
    EXPECT_TRUE(callbacks_completed);
    EXPECT_EQ(std::future_status::timeout, pending);
    ASSERT_TRUE(acquired.has_value());
    auto after = service.GetWeightRevision(
        GetWeightRevisionRequest{.identity = identity});
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(1u, after->active_lease_count);
}

TEST_F(MasterServiceHATest,
       StandbyPromotionRestoresCompleteWeightMetadataStore) {
    const WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "llama-70b",
        .revision = "step-100",
        .weight_generation = 7,
    };
    const WeightMetadataSnapshot snapshot{
        .metadata = {WeightRevisionMetadata{
            .identity = identity,
            .manifest =
                WeightManifestReference{
                    .manifest_key =
                        "weights/production/llama-70b/step-100/7/manifest",
                    .manifest_sha256 = std::string(64, 'a'),
                    .payload_group_id = MakeWeightPayloadGroupId(identity),
                    .payload_keys_sha256 = std::string(64, 'b'),
                    .payload_count = 1,
                    .logical_bytes = 1024,
                },
            .availability = WeightAvailabilityState::READY,
            .residency = WeightResidencyState::HOT,
            .operation_id = 3,
            .affinity_count = 1,
            .affinity_digest = std::string(64, 'c'),
            .observed_hot_ratio = 1.0,
            .metadata_generation = 4,
            .created_at_ms = 100,
            .updated_at_ms = 200,
        }},
        .leases = {WeightRevisionLease{
            .lease_id = 5,
            .identity = identity,
            .holder = "worker-0",
            .expires_at_ms = 300,
            .fenced_metadata_generation = 2,
        }},
        .operations = {WeightResidencyOperation{
            .operation_id = 3,
            .identity = identity,
            .kind = WeightOperationKind::MIGRATING,
            .target_residency = WeightResidencyState::COLD,
            .fenced_metadata_generation = 4,
            .started_at_ms = 150,
            .updated_at_ms = 200,
            .processed_units = 0,
            .total_units = 1,
            .processed_bytes = 0,
            .total_bytes = 1024,
            .cursor = {},
            .message = {},
        }},
        .next_lease_id = 6,
        .next_operation_id = 4,
    };

    MasterService service;
    ASSERT_TRUE(service.RestoreFromStandbySnapshot({}, 7, {}, snapshot));
    EXPECT_EQ(snapshot, ExportWeightMetadata(service));
}

TEST_F(MasterServiceHATest, OldStandbyPromotionClearsWeightMetadata) {
    MasterService service;
    const WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "llama-70b",
        .revision = "step-100",
        .weight_generation = 7,
    };
    ASSERT_TRUE(service.BeginWeightImport(BeginWeightImportRequest{
        .identity = identity,
        .payload_group_id = {},
        .expected_payload_count = 1,
        .expected_logical_bytes = 1024,
        .policy =
            WeightStoragePolicy{
                .preferred_residency = WeightResidencyState::HOT,
                .migration_mode = WeightMigrationMode::MANUAL,
            },
        .affinity_summary =
            WeightAffinitySummary{
                .affinity_count = 1,
                .affinity_digest = std::string(64, 'c'),
            },
    }));

    ASSERT_TRUE(service.RestoreFromStandbySnapshot({}, 7, {}));
    EXPECT_FALSE(
        service
            .GetWeightRevision(GetWeightRevisionRequest{.identity = identity})
            .has_value());
}

TEST_F(MasterServiceHATest, FencedWriterClaimsConfiguredProducerView) {
    constexpr ViewVersionId kProducerView = 7;
    const std::string cluster_id = "fenced_writer_claim";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_view_version(kProducerView)
                      .set_cluster_id(cluster_id)
                      .set_oplog_batch_max_entries(1)
                      .build();

    MasterService service(config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    std::string producer_view;
    ASSERT_EQ(ErrorCode::OK,
              backend->Get(BuildProducerViewKey(cluster_id), producer_view));
    EXPECT_EQ(std::to_string(kProducerView), producer_view);

    ASSERT_TRUE(AppendVisibleForTesting(service, OpType::PUT_END, "default",
                                        "fenced_writer_key", {})
                    .has_value());
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    ASSERT_EQ(ErrorCode::OK,
              backend->Put(BuildProducerViewKey(cluster_id), "8"));
    ASSERT_TRUE(AppendVisibleForTesting(service, OpType::PUT_END, "default",
                                        "stale_writer_key", {})
                    .has_value());
    std::optional<OrderedOpLogWriterTerminalState> terminal_state;
    for (int i = 0; i < 100; ++i) {
        terminal_state = GetWriterTerminalStateForTesting(service);
        if (terminal_state.has_value()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(terminal_state.has_value());
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, terminal_state->error);
    EXPECT_EQ(OrderedOpLogWriterTerminalReason::kFenced,
              terminal_state->reason);
}

TEST_F(MasterServiceHATest, FencedWriterRejectsContendedProducerViewClaim) {
    const std::string cluster_id = "fenced_writer_contention";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    ASSERT_EQ(ErrorCode::OK,
              backend->Put(BuildProducerViewKey(cluster_id), "8"));
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_view_version(7)
                      .set_cluster_id(cluster_id)
                      .build();

    MasterService service(config);
    EXPECT_EQ(
        ErrorCode::ETCD_TRANSACTION_FAIL,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));
    EXPECT_FALSE(HasOpLogWriter(service));
}

TEST_F(MasterServiceHATest, OplogDoesNotStartWithUnsupportedHABackend) {
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_ha_backend_type("k8s")
                      .set_ha_backend_connstring("unused")
                      .set_cluster_id("oplog_unsupported_ha_backend")
                      .build();

    MasterService service(config);
    EXPECT_FALSE(HasOpLogWriter(service));
}

TEST_F(MasterServiceHATest, OplogRedisWithoutConnstringDoesNotCreateWriter) {
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_ha_backend_type("redis")
                      .set_cluster_id("oplog_redis_without_connstring")
                      .build();

    MasterService service(config);
    EXPECT_FALSE(HasOpLogWriter(service));
}

TEST_F(MasterServiceHATest, OplogRedisInvalidConnstringThrows) {
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_ha_backend_type("redis")
                      .set_ha_backend_connstring("redis://")
                      .set_cluster_id("oplog_redis_bad_connstring")
                      .build();

    EXPECT_THROW({ MasterService service(config); }, std::runtime_error);
}

TEST_F(MasterServiceBatchRecordE2ETest,
       BatchRecordConstructorThrowsWhenProductionWriterInitFails) {
    auto service_config =
        MasterServiceConfig::builder()
            .set_enable_ha(true)
            .set_enable_oplog(true)
            .set_cluster_id("test_batch_record_writer_init_fail")
            .set_ha_backend_type("etcd")
            .set_ha_backend_connstring("127.0.0.1:1")
            .build();

    EXPECT_THROW(
        { MasterService service(service_config); }, std::runtime_error);
}

TEST_F(MasterServiceHATest, GetReplicaListClassifiesRemovedReplicaStates) {
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(false)
                              .build();
    MasterService service(service_config);
    auto mounted = PrepareSimpleSegment(service, "get_readiness_segment");

    const std::string complete_key = "get_readiness_complete_key";
    PutObjectOnSegment(service, mounted.client_id, complete_key,
                       "get_readiness_segment");
    EXPECT_TRUE(
        service.GetReplicaList(complete_key, kDefaultTenant).has_value());

    const std::string removed_key = "get_readiness_removed_key";
    PutObjectOnSegment(service, mounted.client_id, removed_key,
                       "get_readiness_segment");
    MarkCompletedReplicasRemovedForTesting(service, kDefaultTenant,
                                           removed_key);
    auto removed = service.GetReplicaList(removed_key, kDefaultTenant);
    ASSERT_FALSE(removed.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, removed.error());

    const std::string processing_key = "get_readiness_processing_key";
    ReplicateConfig config;
    config.replica_num = 1;
    ASSERT_TRUE(PutStartWithGrant(service, mounted.client_id, processing_key,
                                  kDefaultTenant, 1024, config)
                    .has_value());
    auto processing = service.GetReplicaList(processing_key, kDefaultTenant);
    ASSERT_FALSE(processing.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_IS_NOT_READY, processing.error());

    auto missing =
        service.GetReplicaList("get_readiness_missing_key", kDefaultTenant);
    ASSERT_FALSE(missing.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, missing.error());
}

TEST_F(MasterServiceHATest, BatchGetReplicaListClassifiesRemovedReplicaStates) {
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(false)
                              .build();
    MasterService service(service_config);
    auto mounted = PrepareSimpleSegment(service, "batch_get_readiness_segment");

    const std::string complete_key = "batch_get_readiness_complete_key";
    PutObjectOnSegment(service, mounted.client_id, complete_key,
                       "batch_get_readiness_segment");

    const std::string removed_key = "batch_get_readiness_removed_key";
    PutObjectOnSegment(service, mounted.client_id, removed_key,
                       "batch_get_readiness_segment");
    MarkCompletedReplicasRemovedForTesting(service, kDefaultTenant,
                                           removed_key);

    const std::string processing_key = "batch_get_readiness_processing_key";
    ReplicateConfig config;
    config.replica_num = 1;
    ASSERT_TRUE(PutStartWithGrant(service, mounted.client_id, processing_key,
                                  kDefaultTenant, 1024, config)
                    .has_value());

    auto results =
        service.BatchGetReplicaList({complete_key, removed_key, processing_key,
                                     "batch_get_readiness_missing_key"},
                                    kDefaultTenant);
    ASSERT_EQ(4u, results.size());
    EXPECT_TRUE(results[0].has_value());
    ASSERT_FALSE(results[1].has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, results[1].error());
    ASSERT_FALSE(results[2].has_value());
    EXPECT_EQ(ErrorCode::REPLICA_IS_NOT_READY, results[2].error());
    ASSERT_FALSE(results[3].has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, results[3].error());
}

TEST_F(MasterServiceHATest, ExistKeyRequiresCompletedReplica) {
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(false)
                              .build();
    MasterService service(service_config);
    auto mounted = PrepareSimpleSegment(service, "exist_readiness_segment");

    const std::string complete_key = "exist_readiness_complete_key";
    PutObjectOnSegment(service, mounted.client_id, complete_key,
                       "exist_readiness_segment");
    auto complete = service.ExistKey(complete_key, kDefaultTenant);
    ASSERT_TRUE(complete.has_value());
    EXPECT_TRUE(complete.value());

    const std::string removed_key = "exist_readiness_removed_key";
    PutObjectOnSegment(service, mounted.client_id, removed_key,
                       "exist_readiness_segment");
    MarkCompletedReplicasRemovedForTesting(service, kDefaultTenant,
                                           removed_key);
    auto removed = service.ExistKey(removed_key, kDefaultTenant);
    ASSERT_TRUE(removed.has_value());
    EXPECT_FALSE(removed.value());

    const std::string processing_key = "exist_readiness_processing_key";
    ReplicateConfig config;
    config.replica_num = 1;
    ASSERT_TRUE(PutStartWithGrant(service, mounted.client_id, processing_key,
                                  kDefaultTenant, 1024, config)
                    .has_value());
    auto processing = service.ExistKey(processing_key, kDefaultTenant);
    ASSERT_TRUE(processing.has_value());
    EXPECT_FALSE(processing.value());

    auto missing =
        service.ExistKey("exist_readiness_missing_key", kDefaultTenant);
    ASSERT_TRUE(missing.has_value());
    EXPECT_FALSE(missing.value());
}

TEST_F(MasterServiceHATest, BatchExistKeyRequiresCompletedReplica) {
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(false)
                              .build();
    MasterService service(service_config);
    auto mounted =
        PrepareSimpleSegment(service, "batch_exist_readiness_segment");

    const std::string complete_key = "batch_exist_readiness_complete_key";
    PutObjectOnSegment(service, mounted.client_id, complete_key,
                       "batch_exist_readiness_segment");

    const std::string removed_key = "batch_exist_readiness_removed_key";
    PutObjectOnSegment(service, mounted.client_id, removed_key,
                       "batch_exist_readiness_segment");
    MarkCompletedReplicasRemovedForTesting(service, kDefaultTenant,
                                           removed_key);

    const std::string processing_key = "batch_exist_readiness_processing_key";
    ReplicateConfig config;
    config.replica_num = 1;
    ASSERT_TRUE(PutStartWithGrant(service, mounted.client_id, processing_key,
                                  kDefaultTenant, 1024, config)
                    .has_value());

    auto results =
        service.BatchExistKey({complete_key, removed_key, processing_key,
                               "batch_exist_readiness_missing_key"},
                              kDefaultTenant);
    ASSERT_EQ(4u, results.size());
    ASSERT_TRUE(results[0].has_value());
    EXPECT_TRUE(results[0].value());
    ASSERT_TRUE(results[1].has_value());
    EXPECT_FALSE(results[1].value());
    ASSERT_TRUE(results[2].has_value());
    EXPECT_FALSE(results[2].value());
    ASSERT_TRUE(results[3].has_value());
    EXPECT_FALSE(results[3].value());
}

TEST_F(MasterServiceHATest, BatchRecordSubmissionHelpersUseOrderedWriter) {
    const std::string cluster_id = "test_batch_record_helpers_cluster";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto visible = AppendVisibleForTesting(service, OpType::PUT_END, "tenant",
                                           "visible_key", "visible_payload");
    ASSERT_TRUE(visible.has_value());
    EXPECT_EQ(1u, visible.value());

    std::promise<OpLogEntry> finalized_promise;
    auto finalized_future = finalized_promise.get_future();
    auto finalized = AppendFinalizeForTesting(
        service, OpType::REMOVE, "tenant", "remove_key", {},
        [&finalized_promise](const OpLogEntry& durable_entry) {
            finalized_promise.set_value(durable_entry);
        });
    ASSERT_TRUE(finalized.has_value());
    EXPECT_EQ(2u, finalized->sequence_id);

    ASSERT_EQ(std::future_status::ready,
              finalized_future.wait_for(std::chrono::seconds(5)));
    OpLogEntry finalized_entry = finalized_future.get();
    EXPECT_EQ(2u, finalized_entry.sequence_id);
    EXPECT_EQ(OpType::REMOVE, finalized_entry.op_type);
    EXPECT_EQ("remove_key", finalized_entry.object_key);

    OpLogBatchStorage storage(cluster_id, *backend);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    EXPECT_EQ(2u, prefix.batch_id);
    EXPECT_EQ(2u, prefix.last_seq);
}

TEST_F(MasterServiceHATest,
       BatchRecordWriterResolvesEmptyTenantWhenMultiTenantDisabled) {
    const std::string cluster_id = "test_batch_record_default_tenant";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .set_enable_multi_tenants(false)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto appended = AppendFinalizeForTesting(service, OpType::REMOVE, "",
                                             "default_tenant_key", {}, nullptr);
    ASSERT_TRUE(appended.has_value());

    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ("default", batch.entries[0].tenant_id);
}

TEST_F(MasterServiceBatchRecordE2ETest,
       PrimaryWritesBatchRecordAndDurablePrefix) {
    const std::string cluster_id = "test_batch_record_e2e_primary";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_e2e_primary_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::SEGMENT_MOUNT, batch.entries[0].op_type);
    EXPECT_EQ(1u, batch.entries[0].sequence_id);

    const std::string key = "batch_e2e_primary_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_e2e_primary_segment");
    ReadBatchEventually(storage, 2, batch);
    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::PUT_END, batch.entries[0].op_type);
    EXPECT_EQ(kDefaultTenant.value(), batch.entries[0].tenant_id);
    EXPECT_EQ(key, batch.entries[0].object_key);
    EXPECT_EQ(2u, batch.entries[0].sequence_id);
    EXPECT_FALSE(batch.entries[0].payload.empty());

    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    EXPECT_EQ(2u, prefix.batch_id);
    EXPECT_EQ(2u, prefix.last_seq);

    auto replicas = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_TRUE(replicas.has_value()) << toString(replicas.error());
    ASSERT_EQ(1u, replicas->replicas.size());
    EXPECT_TRUE(replicas->replicas.front().is_memory_replica());
}

TEST_F(MasterServiceBatchRecordE2ETest, StandbyAppliesPrimaryBatchRecords) {
    const std::string cluster_id = "test_batch_record_e2e_standby_apply";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_e2e_standby_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_e2e_standby_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_e2e_standby_segment");
    ReadBatchEventually(storage, 2, batch);

    MockMetadataStore standby_metadata;
    OpLogApplier applier(&standby_metadata, cluster_id);
    OpLogBatchStandbyReader reader(cluster_id, *backend, applier);

    auto result = reader.PollOnce();
    ASSERT_EQ(ErrorCode::OK, result.error);
    EXPECT_EQ(2u, result.applied_entries);
    EXPECT_EQ(3u, applier.GetExpectedSequenceId());
    EXPECT_TRUE(standby_metadata.Exists(kDefaultTenant.value(), key));
}

TEST_F(MasterServiceBatchRecordE2ETest, PromotionCatchesUpToDurablePrefix) {
    const std::string cluster_id = "test_batch_record_e2e_promotion_catchup";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_e2e_promotion_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_e2e_promotion_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_e2e_promotion_segment");
    ReadBatchEventually(storage, 2, batch);

    HotStandbyConfig standby_config;
    standby_config.enable_verification = false;
    standby_config.max_replication_lag_entries = 1000;
    standby_config.enable_oplog_following = true;
    standby_config.enable_snapshot_bootstrap = false;
    standby_config.oplog_poll_interval_ms = 50;

    HotStandbyService standby(standby_config);
    standby.SetCatchUpBatchKvBackendForTesting(backend);
    auto start_err = standby.Start("", "", cluster_id);
    ASSERT_EQ(ErrorCode::OK, start_err);
    ASSERT_EQ(StandbyState::WATCHING, standby.GetState());

    StandbySnapshot snapshot;
    ASSERT_EQ(ErrorCode::OK, standby.PromoteAndExportSnapshot(snapshot));
    EXPECT_EQ(2u, snapshot.oplog_sequence_id);

    bool found_key = false;
    for (const auto& object : snapshot.objects) {
        found_key = found_key || object.key == key;
    }
    EXPECT_TRUE(found_key);
}

TEST_F(MasterServiceBatchRecordE2ETest,
       BackendFailureStopsNewBatchReservations) {
    const std::string cluster_id = "test_batch_record_e2e_backend_failure";
    auto backend = std::make_shared<FailingBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    backend->SetTxnError(ErrorCode::PERSISTENT_FAIL);
    auto first = AppendVisibleForTesting(service, OpType::PUT_END,
                                         kDefaultTenant, "failing_key", {});
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(backend->WaitForTxnCalls(1));

    tl::expected<uint64_t, ErrorCode> second;
    for (int i = 0; i < 100; ++i) {
        second = AppendVisibleForTesting(service, OpType::PUT_END,
                                         kDefaultTenant, "rejected_key", {});
        if (!second.has_value()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }

    ASSERT_FALSE(second.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, second.error());
    backend->SetTxnError(ErrorCode::OK);
}

TEST_F(MasterServiceBatchRecordE2ETest,
       RetryRecoveryRestoresBatchWriterAccepting) {
    const std::string cluster_id = "test_batch_record_e2e_retry_recovery";
    auto backend = std::make_shared<FailingBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;

    backend->SetTxnError(ErrorCode::PERSISTENT_FAIL);
    auto first = AppendVisibleForTesting(service, OpType::PUT_END,
                                         kDefaultTenant, "retry_key", {});
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(backend->WaitForTxnCalls(1));

    backend->SetTxnError(ErrorCode::OK);
    ReadBatchEventually(storage, 1, batch);

    auto recovered = AppendVisibleForTesting(
        service, OpType::PUT_END, kDefaultTenant, "recovered_key", {});
    ASSERT_TRUE(recovered.has_value()) << toString(recovered.error());
    ReadBatchEventually(storage, 2, batch);
}

TEST_F(MasterServiceBatchRecordE2ETest,
       RemoveBeforeDurableHidesReplicasButKeepsKvMediaAnnounced) {
    const std::string cluster_id = "test_batch_record_e2e_remove_visibility";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    auto* writer = InstallGatedWriter(service, backend);
    // Exercise the route observer even when built without ZMQ support.
    MasterServiceTestPeer(service).SetKvTenantEpochTrackingForTesting(true);
    struct ReleaseOnExit {
        BlockingBatchHaKvBackend& backend;
        GatedOrderedOpLogWriter& writer;
        ~ReleaseOnExit() {
            backend.AllowTxn();
            writer.ResumeCallbacks();
        }
    } release{*backend, *writer};

    auto mounted = PrepareSimpleSegment(service, "batch_e2e_remove_segment");
    const std::string key = "batch_e2e_remove_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_e2e_remove_segment");
    ASSERT_TRUE(writer->PauseCallbacksAfter(2));

    const MasterServiceTestPeer::ObjectIdentity object_id{kDefaultTenant, key};
    const auto expect_announced = [&] {
        auto guard = MasterServiceTestPeer::ReadObject(service, object_id);
        ASSERT_TRUE(guard.has_value());
        EXPECT_EQ(KvEventPublisher::kMediumCpu,
                  guard->state().announced_kv_media);
    };
    expect_announced();

    backend->BlockTxn();
    auto removing = std::async(std::launch::async, [&] {
        return service.Remove(key, kDefaultTenant, /*force=*/true);
    });
    ASSERT_TRUE(backend->WaitForBlockedTxn());
    EXPECT_FALSE(service.GetReplicaList(key, kDefaultTenant).has_value());
    // The replica is hidden locally, but retracting its announcement now
    // would lose the index entry if the primary failed before durability.
    expect_announced();
    OpLogBatchStorage storage(cluster_id, *backend);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    EXPECT_EQ(2u, prefix.batch_id);
    EXPECT_EQ(2u, prefix.last_seq);

    auto durable = writer->AwaitDurable(3);
    EXPECT_FALSE(durable.hasResult());
    backend->AllowTxn();
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (!durable.hasResult() &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    ASSERT_TRUE(durable.hasResult());
    EXPECT_EQ(ErrorCode::OK, std::move(durable).get());
    OpLogBatchRecord batch;
    ASSERT_EQ(ErrorCode::OK, storage.ReadBatch(3, batch));
    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::REMOVE, batch.entries[0].op_type);
    EXPECT_EQ(key, batch.entries[0].object_key);
    // Even after persistence, the announcement belongs to the resident
    // replica until its durable finalizer actually erases it.
    expect_announced();
    ASSERT_TRUE(writer->RunCallbacksThrough(batch.last_seq));
    EXPECT_TRUE(removing.get());
    EXPECT_FALSE(MasterServiceTestPeer::ReadObject(service, object_id));
}

TEST_F(MasterServiceBatchRecordE2ETest,
       PartialRemovalDoesNotMaskUpsertKvInvalidation) {
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_default_kv_lease_ttl(0)
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_cluster_id("pending_remove_upsert_kv")
                      .set_oplog_batch_max_entries(1)
                      .build();
    MasterService service(config);
    auto* writer = InstallGatedWriter(service, backend);
    MasterServiceTestPeer(service).SetKvTenantEpochTrackingForTesting(true);
    struct ResumeOnExit {
        GatedOrderedOpLogWriter& writer;
        ~ResumeOnExit() { writer.ResumeCallbacks(); }
    } resume{*writer};

    const auto first = PrepareSimpleSegment(service, "upsert_pending_first");
    PrepareSimpleSegment(service, "upsert_pending_second",
                         kDefaultSegmentBase + kDefaultSegmentSize);
    // With oplog_batch_max_entries=1, drain the two async segment-mount
    // appends before PutEnd reserves sequence 3.
    ASSERT_TRUE(writer->WaitUntilDurable(2, std::chrono::seconds(5)));
    const std::string key = "upsert_pending_key";
    ReplicateConfig write_config;
    write_config.replica_num = 2;
    ASSERT_TRUE(PutStartWithGrantForTesting(
        service, first.client_id, key, kDefaultTenant, 1024, write_config));
    ASSERT_TRUE(PutEndWithGrantForTesting(service, first.client_id, key,
                                          kDefaultTenant, ReplicaType::MEMORY));
    ASSERT_TRUE(writer->PauseCallbacksAfter(3));

    auto cleared = service.BatchReplicaClear({key}, first.client_id,
                                             "upsert_pending_first");
    ASSERT_TRUE(cleared);
    ASSERT_EQ(cleared->size(), 1u);
    const MasterServiceTestPeer::ObjectIdentity object_id{kDefaultTenant, key};
    {
        auto guard = MasterServiceTestPeer::ReadObject(service, object_id);
        ASSERT_TRUE(guard);
        ASSERT_EQ(guard->metadata().CountReplicas([](const Replica& replica) {
            return replica.status() == ReplicaStatus::REMOVED;
        }),
                  1u);
        EXPECT_EQ(guard->state().announced_kv_media,
                  KvEventPublisher::kMediumCpu);
    }

    auto blocked = UpsertStartWithGrantForTesting(
        service, first.client_id, key, kDefaultTenant, 1024, write_config);
    EXPECT_FALSE(blocked);
    ASSERT_TRUE(writer->RunCallbacksThrough(4));
    writer->ResumeCallbacks();
    ASSERT_TRUE(UpsertStartWithGrantForTesting(
        service, first.client_id, key, kDefaultTenant, 1024, write_config));
    {
        auto guard = MasterServiceTestPeer::ReadObject(service, object_id);
        ASSERT_TRUE(guard);
        EXPECT_EQ(guard->state().announced_kv_media, 0);
        EXPECT_EQ(guard->state().live_kv_media, 0);
    }
    ASSERT_TRUE(UpsertEndWithGrantForTesting(
        service, first.client_id, key, kDefaultTenant, ReplicaType::MEMORY));
    {
        auto guard = MasterServiceTestPeer::ReadObject(service, object_id);
        ASSERT_TRUE(guard);
        EXPECT_EQ(guard->state().announced_kv_media,
                  KvEventPublisher::kMediumCpu);
    }

    auto guard = MasterServiceTestPeer::ReadObject(service, object_id);
    ASSERT_TRUE(guard);
    EXPECT_EQ(guard->metadata().CountReplicas(), 1u);
    EXPECT_EQ(guard->state().announced_kv_media, KvEventPublisher::kMediumCpu);
}

TEST_F(MasterServiceBatchRecordE2ETest,
       SameTierRecoveryIsOrderedAgainstRemoveAllClear) {
    for (bool global : {false, true}) {
        for (bool recover_before_clear : {false, true}) {
            SCOPED_TRACE(global);
            SCOPED_TRACE(recover_before_clear);
            auto backend = std::make_shared<FakeBatchHaKvBackend>();
            auto config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(0)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id("same_tier_remove_all_kv")
                              .set_oplog_batch_max_entries(1)
                              .build();
            MasterService service(config);
            MasterServiceTestPeer peer(service);
            peer.SetKvTenantEpochTrackingForTesting(true);
            auto* writer = InstallGatedWriter(service, backend);
            struct ResumeOnExit {
                GatedOrderedOpLogWriter& writer;
                ~ResumeOnExit() { writer.ResumeCallbacks(); }
            } resume{*writer};

            const auto mounted = PrepareSimpleSegment(service);
            const std::string key = "same_tier_recovery";
            ASSERT_TRUE(PutStartWithGrantForTesting(service, mounted.client_id,
                                                    key, kDefaultTenant, 1024,
                                                    ReplicateConfig{}));
            auto allocator = std::make_shared<DummyBufferAllocator>(
                "recovery-nof", "recovery-nof");
            const MasterServiceTestPeer::ObjectIdentity object_id{
                kDefaultTenant, key};
            {
                auto guard =
                    MasterServiceTestPeer::WriteObject(service, object_id);
                ASSERT_TRUE(guard);
                std::vector<Replica> replicas;
                replicas.emplace_back(
                    std::make_unique<AllocatedBuffer>(allocator, nullptr, 1024),
                    ReplicaStatus::PROCESSING, ReplicaType::NOF_SSD);
                guard->metadata().AddReplicas(std::move(replicas));
            }
            ASSERT_TRUE(PutEndWithGrantForTesting(service, mounted.client_id,
                                                  key, kDefaultTenant,
                                                  ReplicaType::ALL));
            auto current = service.GetReplicaList(key, kDefaultTenant);
            ASSERT_TRUE(current);
            const auto generation = current->object_generation.value_or("");
            ASSERT_FALSE(generation.empty());

            bool recovered = false;
            const auto recover_disk = [&] {
                Replica disk(mounted.client_id, 1024, "local://recovery",
                             ReplicaStatus::COMPLETE);
                disk.update_local_disk_descriptor(
                    1024, "local://recovery",
                    MakeOffloadStorageKey(key, generation), generation);
                auto added = service.AddReplica(mounted.client_id, key,
                                                kDefaultTenant, disk);
                if (added) recovered = *added;
            };
            if (recover_before_clear) {
                peer.SetRemoveAllTenantHookForTesting(
                    [&](const TenantId&) { recover_disk(); });
            }
            EXPECT_EQ(global ? service.RemoveAll(true)
                             : service.RemoveAll(kDefaultTenant, true),
                      1);
            peer.SetRemoveAllTenantHookForTesting(nullptr);
            if (!recover_before_clear) {
                recover_disk();
                EXPECT_FALSE(recovered);
            }
            EXPECT_FALSE(service.GetReplicaList(key, kDefaultTenant));
        }
    }
}

TEST_F(MasterServiceBatchRecordE2ETest,
       UnwrittenDiskRevokeAllowsImmediateRemoveWhileOpLogIsBlocked) {
    const std::string cluster_id = "batch_disk_reservation_revoke";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    MasterService service(MasterServiceConfig::builder()
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_root_fs_dir("/tmp")
                              .set_oplog_batch_max_entries(4)
                              .build());
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));
    auto mounted = PrepareSimpleSegment(service, "disk_revoke_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "disk_revoke_key";
    auto started = PutStartWithGrant(service, mounted.client_id, key,
                                     kDefaultTenant, 1024, ReplicateConfig{});
    ASSERT_TRUE(started.has_value());
    ASSERT_EQ(started->size(), 2u);
    ASSERT_TRUE(
        std::any_of(started->begin(), started->end(), [](const auto& replica) {
            return replica.is_disk_replica() &&
                   replica.status == ReplicaStatus::PROCESSING;
        }));

    backend->BlockTxn();
    std::future<tl::expected<void, ErrorCode>> putting;
    std::future<tl::expected<void, ErrorCode>> removing;
    {
        struct UnblockOnExit {
            BlockingBatchHaKvBackend& backend;
            ~UnblockOnExit() { backend.AllowTxn(); }
        } unblock{*backend};

        ASSERT_TRUE(PutRevokeWithGrant(service, mounted.client_id, key,
                                       kDefaultTenant, ReplicaType::DISK)
                        .has_value());
        ASSERT_TRUE(backend->WaitForBlockedTxn());
        putting = std::async(std::launch::async, [&] {
            return PutEndWithGrant(service, mounted.client_id, key,
                                   kDefaultTenant, ReplicaType::MEMORY);
        });
        const auto put_deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (!service.GetReplicaList(key, kDefaultTenant).has_value() &&
               std::chrono::steady_clock::now() < put_deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        ASSERT_TRUE(service.GetReplicaList(key, kDefaultTenant).has_value());
        removing = std::async(std::launch::async, [&] {
            return service.Remove(key, kDefaultTenant, /*force=*/true);
        });
        const auto remove_deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (service.GetReplicaList(key, kDefaultTenant).has_value() &&
               std::chrono::steady_clock::now() < remove_deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        EXPECT_FALSE(service.GetReplicaList(key, kDefaultTenant).has_value());
    }
    ASSERT_TRUE(putting.get().has_value());
    auto removed = removing.get();
    EXPECT_TRUE(removed.has_value())
        << (removed ? "" : toString(removed.error()));
    ReadBatchEventually(storage, 2, batch);
    ASSERT_EQ(batch.entries.size(), 1u);
    EXPECT_EQ(batch.entries[0].op_type, OpType::REMOVE);
    ReadBatchEventually(storage, 3, batch);
    ASSERT_EQ(batch.entries.size(), 2u);
    EXPECT_EQ(batch.entries[0].op_type, OpType::PUT_END);
    MetadataPayload payload;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(payload, batch.entries[0].payload));
    ASSERT_EQ(payload.replicas.size(), 1u);
    EXPECT_TRUE(payload.replicas[0].is_memory_replica());
    EXPECT_EQ(payload.replicas[0].status, ReplicaStatus::COMPLETE);
    EXPECT_EQ(batch.entries[1].op_type, OpType::REMOVE);
}

TEST_F(MasterServiceBatchRecordE2ETest, RemoveByRegexWritesBatchRecordOpLog) {
    const std::string cluster_id = "test_batch_record_remove_regex";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_regex_remove_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string removed_key = "batch_regex_remove_key";
    const std::string kept_key = "batch_regex_keep_key";
    PutObjectOnSegment(service, mounted.client_id, removed_key,
                       "batch_regex_remove_segment");
    ReadBatchEventually(storage, 2, batch);
    PutObjectOnSegment(service, mounted.client_id, kept_key,
                       "batch_regex_remove_segment");
    ReadBatchEventually(storage, 3, batch);

    auto removed = service.RemoveByRegex("^batch_regex_remove_", kDefaultTenant,
                                         /*force=*/true);
    ASSERT_TRUE(removed.has_value()) << toString(removed.error());
    EXPECT_EQ(1, removed.value());

    ReadBatchEventually(storage, 4, batch);
    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::REMOVE, batch.entries[0].op_type);
    EXPECT_EQ(removed_key, batch.entries[0].object_key);
    auto removed_exists = service.ExistKey(removed_key, kDefaultTenant);
    ASSERT_TRUE(removed_exists.has_value()) << toString(removed_exists.error());
    EXPECT_FALSE(removed_exists.value());
    auto kept_exists = service.ExistKey(kept_key, kDefaultTenant);
    ASSERT_TRUE(kept_exists.has_value()) << toString(kept_exists.error());
    EXPECT_TRUE(kept_exists.value());
}

TEST_F(MasterServiceBatchRecordE2ETest,
       RemoveFailsBeforeMutationWhenBatchReservationUnavailable) {
    const std::string cluster_id = "test_batch_record_remove_reserve_full";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_remove_reserve_seg");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_remove_reserve_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_remove_reserve_seg");
    ReadBatchEventually(storage, 2, batch);

    auto held_reservation = ReserveBatchSlotForTesting(service);
    ASSERT_TRUE(held_reservation.has_value())
        << toString(held_reservation.error());

    auto removed = service.Remove(key, kDefaultTenant, /*force=*/true);
    ASSERT_FALSE(removed.has_value());
    EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, removed.error());

    auto replicas = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_TRUE(replicas.has_value()) << toString(replicas.error());
    EXPECT_EQ(1u, replicas->replicas.size());
}

TEST_F(MasterServiceBatchRecordE2ETest,
       RemoveDurableCallbackReleasesResources) {
    const std::string cluster_id = "test_batch_record_e2e_remove_finalize";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config =
        MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(50)
            .set_enable_ha(true)
            .set_enable_oplog(true)
            .set_cluster_id(cluster_id)
            .set_oplog_batch_max_entries(1)
            .set_enable_multi_tenants(true)
            .set_tenant_quota_connector_type("file")
            .set_tenant_quota_connector_uri(
                WriteTenantPolicyFile({{kDefaultTenant.value(), 1024}}))
            .build();
    MasterService service(service_config);
    auto* writer = InstallGatedWriter(service, backend);

    auto mounted =
        PrepareSimpleSegment(service, "batch_e2e_remove_finalize_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_e2e_remove_finalize_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_e2e_remove_finalize_segment");
    ReadBatchEventually(storage, 2, batch);
    ASSERT_TRUE(writer->PauseCallbacksAfter(batch.last_seq));

    backend->BlockTxn();
    auto remove_future = std::async(std::launch::async, [&] {
        return service.Remove(key, kDefaultTenant, /*force=*/true);
    });
    ASSERT_TRUE(backend->WaitForBlockedTxn());
    EXPECT_EQ(std::future_status::timeout,
              remove_future.wait_for(std::chrono::milliseconds(20)));

    ReplicateConfig config;
    config.replica_num = 1;
    auto before_finalize = PutStartWithGrant(
        service, mounted.client_id, "batch_e2e_before_remove_finalize_key",
        kDefaultTenant, 1024, config);
    EXPECT_FALSE(before_finalize.has_value());

    backend->AllowTxn();
    ReadBatchEventually(storage, 3, batch);
    EXPECT_EQ(1024, TenantUsedBytes(service));
    EXPECT_EQ(std::future_status::timeout,
              remove_future.wait_for(std::chrono::milliseconds(20)));
    ASSERT_TRUE(writer->RunCallbacksThrough(batch.last_seq));
    ASSERT_TRUE(remove_future.get().has_value());
    EXPECT_EQ(0, TenantUsedBytes(service));

    auto removed = service.ExistKey(key, kDefaultTenant);
    ASSERT_TRUE(removed.has_value());
    EXPECT_FALSE(removed.value());

    auto after_finalize = PutStartWithGrant(
        service, mounted.client_id, "batch_e2e_after_remove_finalize_key",
        kDefaultTenant, 1024, config);
    EXPECT_TRUE(after_finalize.has_value()) << toString(after_finalize.error());
}

TEST_F(MasterServiceBatchRecordE2ETest,
       ClearInvalidHandlesReleasesResourcesAfterDurable) {
    const std::string cluster_id = "test_batch_record_stale_finalize";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config =
        MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(50)
            .set_enable_ha(true)
            .set_enable_oplog(true)
            .set_cluster_id(cluster_id)
            .set_oplog_batch_max_entries(1)
            .set_enable_multi_tenants(true)
            .set_tenant_quota_connector_type("file")
            .set_tenant_quota_connector_uri(
                WriteTenantPolicyFile({{kDefaultTenant.value(), 1024}}))
            .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_stale_finalize_seg");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    auto spare =
        PrepareSimpleSegment(service, "batch_stale_finalize_spare",
                             kDefaultSegmentBase + kDefaultSegmentSize);
    ReadBatchEventually(storage, 2, batch);

    const std::string key = "batch_stale_finalize_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_stale_finalize_seg");
    ReadBatchEventually(storage, 3, batch);

    backend->BlockTxn();
    auto unmounted =
        service.UnmountSegment(mounted.segment_id, mounted.client_id);
    ASSERT_TRUE(unmounted.has_value()) << toString(unmounted.error());

    EXPECT_FALSE(service.GetReplicaList(key, kDefaultTenant).has_value());

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {"batch_stale_finalize_spare"};
    auto before_finalize = PutStartWithGrant(service, spare.client_id,
                                             "batch_stale_before_finalize",
                                             kDefaultTenant, 1024, config);
    EXPECT_FALSE(before_finalize.has_value());

    backend->AllowTxn();
    ReadRemoveBatchEventually(storage, 4, key, batch);

    tl::expected<std::vector<Replica::Descriptor>, ErrorCode> after_finalize =
        tl::make_unexpected(ErrorCode::TENANT_QUOTA_EXCEEDED);
    for (int i = 0; i < 50; ++i) {
        after_finalize = PutStartWithGrant(service, spare.client_id,
                                           "batch_stale_after_finalize",
                                           kDefaultTenant, 1024, config);
        if (after_finalize.has_value()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_TRUE(after_finalize.has_value()) << toString(after_finalize.error());
}

TEST_F(MasterServiceBatchRecordE2ETest,
       StaleCleanupOpLogLeavesOutTheStaleReplica) {
    const std::string cluster_id = "test_batch_record_stale_payload";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    MasterService service(MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build());
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    auto gone = PrepareSimpleSegment(service, "stale_payload_gone");
    ReadBatchEventually(storage, 1, batch);
    PrepareSimpleSegment(service, "stale_payload_kept",
                         kDefaultSegmentBase + kDefaultSegmentSize);
    ReadBatchEventually(storage, 2, batch);
    const std::string key = "stale_payload_key";
    ReplicateConfig config;
    config.replica_num = 2;
    ASSERT_TRUE(PutStartWithGrant(service, gone.client_id, key, kDefaultTenant,
                                  1024, config)
                    .has_value());
    ASSERT_TRUE(PutEndWithGrant(service, gone.client_id, key, kDefaultTenant,
                                ReplicaType::MEMORY)
                    .has_value());
    ReadBatchEventually(storage, 3, batch);

    ASSERT_TRUE(
        service.UnmountSegment(gone.segment_id, gone.client_id).has_value());

    bool found = false;
    for (uint64_t id = 4; id <= 6 && !found; ++id) {
        ReadBatchEventually(storage, id, batch);
        for (const auto& entry : batch.entries) {
            if (entry.op_type != OpType::PUT_END || entry.object_key != key) {
                continue;
            }
            found = true;
            MetadataPayload payload;
            ASSERT_EQ(struct_pack::errc::ok,
                      struct_pack::deserialize_to(payload, entry.payload));
            ASSERT_EQ(1u, payload.replicas.size());
            EXPECT_EQ("stale_payload_kept",
                      payload.replicas[0]
                          .get_memory_descriptor()
                          .buffer_descriptor.transport_endpoint_);
        }
    }
    EXPECT_TRUE(found);
}

TEST_F(MasterServiceBatchRecordE2ETest,
       UpsertStartStaleCleanupReleasesResourcesAfterDurable) {
    const std::string cluster_id = "test_batch_record_upsert_stale_finalize";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config =
        MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(50)
            .set_enable_ha(true)
            .set_enable_oplog(true)
            .set_cluster_id(cluster_id)
            .set_oplog_batch_max_entries(1)
            .set_enable_multi_tenants(true)
            // Keep quota release under the durable callback's control.
            .set_tenant_eviction_high_watermark_ratio(0.0)
            .set_tenant_quota_connector_type("file")
            .set_tenant_quota_connector_uri(
                WriteTenantPolicyFile({{kDefaultTenant.value(), 1024}}))
            .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_upsert_stale_seg");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    auto spare =
        PrepareSimpleSegment(service, "batch_upsert_stale_spare",
                             kDefaultSegmentBase + kDefaultSegmentSize);
    ReadBatchEventually(storage, 2, batch);

    const std::string key = "batch_upsert_stale_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_upsert_stale_seg");
    ReadBatchEventually(storage, 3, batch);

    PrepareUnmountSegmentForTesting(service, mounted.segment_id);
    backend->BlockTxn();

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {"batch_upsert_stale_spare"};
    auto upsert_result = UpsertStartWithGrant(service, spare.client_id, key,
                                              kDefaultTenant, 1024, config);
    EXPECT_FALSE(upsert_result.has_value());
    if (!upsert_result) {
        EXPECT_EQ(ErrorCode::REPLICA_IS_NOT_READY, upsert_result.error());
    }

    auto before_finalize = PutStartWithGrant(
        service, spare.client_id, "batch_upsert_stale_before_finalize",
        kDefaultTenant, 1024, config);
    EXPECT_FALSE(before_finalize.has_value());

    backend->AllowTxn();
    ReadRemoveBatchEventually(storage, 4, key, batch);

    tl::expected<std::vector<Replica::Descriptor>, ErrorCode> after_finalize =
        tl::make_unexpected(ErrorCode::TENANT_QUOTA_EXCEEDED);
    for (int i = 0; i < 50; ++i) {
        after_finalize = PutStartWithGrant(service, spare.client_id,
                                           "batch_upsert_stale_after",
                                           kDefaultTenant, 1024, config);
        if (after_finalize.has_value()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_TRUE(after_finalize.has_value()) << toString(after_finalize.error());
}

TEST_F(MasterServiceBatchRecordE2ETest,
       BatchRemoveStaleCleanupReleasesResourcesAfterDurable) {
    const std::string cluster_id =
        "test_batch_record_batch_remove_stale_finalize";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config =
        MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(50)
            .set_enable_ha(true)
            .set_enable_oplog(true)
            .set_cluster_id(cluster_id)
            .set_oplog_batch_max_entries(1)
            .set_enable_multi_tenants(true)
            .set_tenant_quota_connector_type("file")
            .set_tenant_quota_connector_uri(
                WriteTenantPolicyFile({{kDefaultTenant.value(), 1024}}))
            .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted =
        PrepareSimpleSegment(service, "batch_remove_stale_finalize_seg");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    auto spare =
        PrepareSimpleSegment(service, "batch_remove_stale_finalize_spare",
                             kDefaultSegmentBase + kDefaultSegmentSize);
    ReadBatchEventually(storage, 2, batch);

    const std::string key = "batch_remove_stale_finalize_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_remove_stale_finalize_seg");
    ReadBatchEventually(storage, 3, batch);

    PrepareUnmountSegmentForTesting(service, mounted.segment_id);
    backend->BlockTxn();

    auto remove_result = service.BatchRemove({key}, kDefaultTenant,
                                             /*force=*/true);
    ASSERT_EQ(1u, remove_result.size());
    EXPECT_FALSE(remove_result[0].has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, remove_result[0].error());

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {"batch_remove_stale_finalize_spare"};
    auto before_finalize = PutStartWithGrant(
        service, spare.client_id, "batch_remove_stale_before_finalize",
        kDefaultTenant, 1024, config);
    EXPECT_FALSE(before_finalize.has_value());

    backend->AllowTxn();
    ReadRemoveBatchEventually(storage, 4, key, batch);

    tl::expected<std::vector<Replica::Descriptor>, ErrorCode> after_finalize =
        tl::make_unexpected(ErrorCode::TENANT_QUOTA_EXCEEDED);
    for (int i = 0; i < 50; ++i) {
        after_finalize = PutStartWithGrant(service, spare.client_id,
                                           "batch_remove_stale_after",
                                           kDefaultTenant, 1024, config);
        if (after_finalize.has_value()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_TRUE(after_finalize.has_value()) << toString(after_finalize.error());
}

TEST_F(MasterServiceBatchRecordE2ETest,
       PartialEvictLeavesRemainingCompleteReplicasReadable) {
    const std::string cluster_id = "test_batch_record_e2e_partial_evict";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_e2e_partial_evict_seg");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_e2e_partial_evict_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_e2e_partial_evict_seg");
    ReadBatchEventually(storage, 2, batch);

    auto task = RestorationTaskForTesting(service, key, 1024);
    StorageObjectMetadata metadata;
    metadata.data_size = 1024;
    metadata.transport_endpoint = "batch_e2e_partial_evict_disk";
    ASSERT_TRUE(
        service.NotifyOffloadSuccess(mounted.client_id, {task}, {metadata})
            .has_value());
    ReadBatchEventually(storage, 3, batch);

    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    MasterServiceTestPeer(service).RunBatchEvictForTesting(
        /*evict_ratio_target=*/1.0,
        /*evict_ratio_lowerbound=*/1.0);
    ReadBatchEventually(storage, 4, batch);

    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::PUT_END, batch.entries[0].op_type);
    EXPECT_EQ(key, batch.entries[0].object_key);

    auto replicas = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_TRUE(replicas.has_value()) << toString(replicas.error());
    ASSERT_EQ(1u, replicas->replicas.size());
    EXPECT_TRUE(replicas->replicas.front().is_local_disk_replica());
}

TEST_F(MasterServiceBatchRecordE2ETest,
       EvictAllReadableReplicasReturnsObjectNotFound) {
    const std::string cluster_id = "test_batch_record_e2e_evict_all";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_e2e_evict_all_seg");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_e2e_evict_all_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_e2e_evict_all_seg");
    ReadBatchEventually(storage, 2, batch);

    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    MasterServiceTestPeer(service).RunBatchEvictForTesting(
        /*evict_ratio_target=*/1.0,
        /*evict_ratio_lowerbound=*/1.0);
    ReadBatchEventually(storage, 3, batch);

    auto replicas = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_FALSE(replicas.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, replicas.error());

    auto exists = service.ExistKey(key, kDefaultTenant);
    ASSERT_TRUE(exists.has_value());
    EXPECT_FALSE(exists.value());
}

TEST_F(MasterServiceBatchRecordE2ETest,
       ProcessingOnlyObjectExistKeyReturnsFalse) {
    const std::string cluster_id = "test_batch_record_e2e_processing_only";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_e2e_processing_seg");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {"batch_e2e_processing_seg"};
    const std::string key = "batch_e2e_processing_key";
    ASSERT_TRUE(PutStartWithGrant(service, mounted.client_id, key,
                                  kDefaultTenant, 1024, config)
                    .has_value());

    auto replicas = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_FALSE(replicas.has_value());
    EXPECT_EQ(ErrorCode::REPLICA_IS_NOT_READY, replicas.error());

    auto exists = service.ExistKey(key, kDefaultTenant);
    ASSERT_TRUE(exists.has_value());
    EXPECT_FALSE(exists.value());
}

TEST_F(MasterServiceBatchRecordE2ETest,
       OffloadAndPromotionSuccessRemainFunctional) {
    const std::string cluster_id = "test_batch_record_e2e_offload_promotion";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted =
        PrepareSimpleSegment(service, "batch_e2e_offload_promotion_seg");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string offload_key = "batch_e2e_offload_key";
    PutObjectOnSegment(service, mounted.client_id, offload_key,
                       "batch_e2e_offload_promotion_seg");
    ReadBatchEventually(storage, 2, batch);

    auto task = RestorationTaskForTesting(service, offload_key, 1024);
    StorageObjectMetadata metadata;
    metadata.data_size = 1024;
    metadata.transport_endpoint = "batch_e2e_offload_endpoint";
    ASSERT_TRUE(
        service.NotifyOffloadSuccess(mounted.client_id, {task}, {metadata})
            .has_value());
    ReadBatchEventually(storage, 3, batch);

    auto offload_replicas = service.GetReplicaList(offload_key, kDefaultTenant);
    ASSERT_TRUE(offload_replicas.has_value())
        << toString(offload_replicas.error());
    bool has_local_disk = false;
    for (const auto& replica : offload_replicas->replicas) {
        has_local_disk = has_local_disk || replica.is_local_disk_replica();
    }
    EXPECT_TRUE(has_local_disk);

    const std::string promotion_key = "batch_e2e_promotion_success_key";
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {"batch_e2e_offload_promotion_seg"};
    auto put_start =
        PutStartWithGrant(service, mounted.client_id, promotion_key,
                          kDefaultTenant, 1024, config);
    ASSERT_TRUE(put_start.has_value());
    ASSERT_EQ(1u, put_start->size());
    SeedPromotionTaskForTesting(&service, kDefaultTenant, promotion_key,
                                mounted.client_id, put_start->front().id, 1024);

    ASSERT_TRUE(service
                    .NotifyPromotionSuccess(
                        mounted.client_id, promotion_key, kDefaultTenant,
                        RestorationTaskForTesting(service, promotion_key, 1024)
                            .object_generation.value_or(""),
                        "seeded-promotion-task")
                    .has_value());
    ReadBatchEventually(storage, 4, batch);

    auto promotion_replicas =
        service.GetReplicaList(promotion_key, kDefaultTenant);
    ASSERT_TRUE(promotion_replicas.has_value())
        << toString(promotion_replicas.error());
    ASSERT_EQ(1u, promotion_replicas->replicas.size());
    EXPECT_TRUE(promotion_replicas->replicas.front().is_memory_replica());
}

TEST_F(MasterServiceBatchRecordE2ETest,
       SegmentLifecycleEntriesRemainFunctional) {
    const std::string cluster_id = "test_batch_record_e2e_segment_lifecycle";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    const UUID mount_client = generate_uuid();
    Segment mounted = MakeSegment("batch_e2e_lifecycle_mount");
    ASSERT_TRUE(service.MountSegment(mounted, mount_client).has_value());
    ReadBatchEventually(storage, 1, batch);
    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::SEGMENT_MOUNT, batch.entries[0].op_type);

    const UUID remount_client = generate_uuid();
    Segment remounted = MakeSegment("batch_e2e_lifecycle_remount",
                                    kDefaultSegmentBase + kDefaultSegmentSize);
    ASSERT_TRUE(
        service.ReMountSegment({remounted}, remount_client).has_value());
    ReadBatchEventually(storage, 2, batch);
    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::SEGMENT_MOUNT, batch.entries[0].op_type);

    const std::string key = "batch_e2e_lifecycle_key";
    PutObjectOnSegment(service, remount_client, key,
                       "batch_e2e_lifecycle_remount");
    ReadBatchEventually(storage, 3, batch);
    ASSERT_TRUE(service.GetReplicaList(key, kDefaultTenant).has_value());

    ASSERT_TRUE(service.UnmountSegment(mounted.id, mount_client).has_value());
    bool saw_unmount = false;
    for (uint64_t batch_id = 4; batch_id <= 6 && !saw_unmount; ++batch_id) {
        ReadBatchEventually(storage, batch_id, batch);
        ASSERT_EQ(1u, batch.entries.size());
        saw_unmount = batch.entries[0].op_type == OpType::SEGMENT_UNMOUNT;
    }
    EXPECT_TRUE(saw_unmount);
}

TEST_F(MasterServiceHATest, PutEndWritesBatchRecordOpLog) {
    const std::string cluster_id = "test_batch_record_put_end_cluster";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_put_end_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ErrorCode read_err = ErrorCode::ETCD_KEY_NOT_EXIST;
    for (int i = 0; i < 50; ++i) {
        read_err = storage.ReadBatch(1, batch);
        if (read_err == ErrorCode::OK) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_EQ(ErrorCode::OK, read_err);

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {"batch_put_end_segment"};
    config.with_hard_pin = true;
    const std::string key = "batch_put_end_key";
    auto put_start = PutStartWithGrant(service, mounted.client_id, key,
                                       kDefaultTenant, 1024, config);
    ASSERT_TRUE(put_start.has_value());
    ASSERT_TRUE(PutEndWithGrant(service, mounted.client_id, key, kDefaultTenant,
                                ReplicaType::MEMORY)
                    .has_value());

    for (int i = 0; i < 50; ++i) {
        read_err = storage.ReadBatch(2, batch);
        if (read_err == ErrorCode::OK) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_EQ(ErrorCode::OK, read_err);
    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::PUT_END, batch.entries[0].op_type);
    EXPECT_EQ(kDefaultTenant.value(), batch.entries[0].tenant_id);
    EXPECT_EQ(key, batch.entries[0].object_key);
    MetadataPayload payload;
    ASSERT_EQ(struct_pack::errc::ok,
              struct_pack::deserialize_to(payload, batch.entries[0].payload));
    EXPECT_TRUE(payload.hard_pinned.value_or(false));
    EXPECT_EQ(2u, batch.entries[0].sequence_id);

    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    EXPECT_EQ(2u, prefix.batch_id);
    EXPECT_EQ(2u, prefix.last_seq);
}

TEST_F(MasterServiceHATest, PutEndVisibleBeforeBatchRecordDurable) {
    const std::string cluster_id = "test_batch_record_put_end_visible";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_put_visible_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {"batch_put_visible_segment"};
    const std::string key = "batch_put_visible_key";
    auto put_start = PutStartWithGrant(service, mounted.client_id, key,
                                       kDefaultTenant, 1024, config);
    ASSERT_TRUE(put_start.has_value());

    backend->BlockTxn();
    auto put_end = std::async(std::launch::async, [&] {
        return PutEndWithGrant(service, mounted.client_id, key, kDefaultTenant,
                               ReplicaType::MEMORY);
    });
    EXPECT_TRUE(backend->WaitForBlockedTxn());
    EXPECT_EQ(put_end.wait_for(std::chrono::milliseconds(20)),
              std::future_status::timeout);

    auto replicas = service.GetReplicaList(key, kDefaultTenant);
    EXPECT_TRUE(replicas.has_value());
    if (replicas.has_value()) {
        EXPECT_EQ(1u, replicas->replicas.size());
        if (!replicas->replicas.empty()) {
            EXPECT_TRUE(replicas->replicas.front().is_memory_replica());
        }
    }
    DurablePrefix prefix;
    auto prefix_read = storage.ReadDurablePrefix(prefix);
    EXPECT_EQ(ErrorCode::OK, prefix_read);
    if (prefix_read == ErrorCode::OK) {
        EXPECT_EQ(1u, prefix.batch_id);
        EXPECT_EQ(1u, prefix.last_seq);
    }

    backend->AllowTxn();
    EXPECT_TRUE(put_end.get());
    ReadBatchEventually(storage, 2, batch);
}

TEST_F(MasterServiceHATest, CopyEndVisibleBeforeBatchRecordDurable) {
    const std::string cluster_id = "test_batch_record_copy_end_visible";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto source = PrepareSimpleSegment(service, "batch_copy_visible_src");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_copy_visible_key";
    PutObjectOnSegment(service, source.client_id, key,
                       "batch_copy_visible_src");
    ReadBatchEventually(storage, 2, batch);

    PrepareSimpleSegment(service, "batch_copy_visible_dst",
                         kDefaultSegmentBase + kDefaultSegmentSize);
    ReadBatchEventually(storage, 3, batch);

    ASSERT_TRUE(service
                    .CopyStart(source.client_id, key, kDefaultTenant,
                               "batch_copy_visible_src",
                               {"batch_copy_visible_dst"})
                    .has_value());

    backend->BlockTxn();
    auto copy_future = std::async(std::launch::async, [&] {
        return service.CopyEnd(source.client_id, key, kDefaultTenant);
    });
    const auto status = copy_future.wait_for(std::chrono::milliseconds(200));
    EXPECT_EQ(std::future_status::ready, status)
        << "CopyEnd must queue batch OpLog and return before durable";
    if (status != std::future_status::ready) {
        backend->AllowTxn();
    }
    auto copy_end = copy_future.get();
    ASSERT_TRUE(copy_end.has_value()) << toString(copy_end.error());

    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    EXPECT_EQ(3u, prefix.batch_id);
    EXPECT_EQ(3u, prefix.last_seq);

    auto replicas = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_TRUE(replicas.has_value());
    EXPECT_EQ(2u, replicas->replicas.size());

    backend->AllowTxn();
    ReadBatchEventually(storage, 4, batch);
    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::PUT_END, batch.entries[0].op_type);
    EXPECT_EQ(key, batch.entries[0].object_key);
}

TEST_F(MasterServiceHATest,
       MoveEndHidesSourceBeforeDurableAndReleasesAfterDurable) {
    const std::string cluster_id = "test_batch_record_move_end_visible";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .set_eviction_high_watermark_ratio(1.0)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto source = PrepareSimpleSegment(service, "batch_move_visible_src",
                                       kDefaultSegmentBase, 1024);
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_move_visible_key";
    PutObjectOnSegment(service, source.client_id, key, "batch_move_visible_src",
                       1024);
    ReadBatchEventually(storage, 2, batch);

    PrepareSimpleSegment(service, "batch_move_visible_dst",
                         kDefaultSegmentBase + kDefaultSegmentSize, 1024);
    ReadBatchEventually(storage, 3, batch);

    ASSERT_TRUE(service
                    .MoveStart(source.client_id, key, kDefaultTenant,
                               "batch_move_visible_src",
                               "batch_move_visible_dst")
                    .has_value());

    backend->BlockTxn();
    auto move_future = std::async(std::launch::async, [&] {
        return service.MoveEnd(source.client_id, key, kDefaultTenant);
    });
    const auto status = move_future.wait_for(std::chrono::milliseconds(200));
    EXPECT_EQ(std::future_status::ready, status)
        << "MoveEnd must queue batch OpLog and return before durable";
    if (status != std::future_status::ready) {
        backend->AllowTxn();
    }
    auto move_end = move_future.get();
    ASSERT_TRUE(move_end.has_value()) << toString(move_end.error());

    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    EXPECT_EQ(3u, prefix.batch_id);
    EXPECT_EQ(3u, prefix.last_seq);

    auto replicas = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_TRUE(replicas.has_value());
    EXPECT_EQ(1u, replicas->replicas.size());

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {"batch_move_visible_src"};
    auto before_finalize = PutStartWithGrant(service, source.client_id,
                                             "batch_move_before_finalize",
                                             kDefaultTenant, 1024, config);
    EXPECT_FALSE(before_finalize.has_value());

    backend->AllowTxn();
    ReadBatchEventually(storage, 4, batch);
    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::PUT_END, batch.entries[0].op_type);
    EXPECT_EQ(key, batch.entries[0].object_key);

    tl::expected<std::vector<Replica::Descriptor>, ErrorCode> after_finalize =
        tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    for (int i = 0; i < 50; ++i) {
        after_finalize = PutStartWithGrant(service, source.client_id,
                                           "batch_move_after_finalize",
                                           kDefaultTenant, 1024, config);
        if (after_finalize.has_value()) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    EXPECT_TRUE(after_finalize.has_value()) << toString(after_finalize.error());
}

TEST_F(MasterServiceHATest,
       MoveFinalizeDuringSameSizeUpsertReleasesOnlyRemovedReplicaQuota) {
    const std::string cluster_id = "test_batch_move_upsert_quota";
    constexpr uint64_t object_size = 1024;
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config =
        MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(50)
            .set_enable_ha(true)
            .set_enable_oplog(true)
            .set_cluster_id(cluster_id)
            .set_oplog_batch_max_entries(1)
            .set_eviction_high_watermark_ratio(1.0)
            .set_enable_multi_tenants(true)
            .set_tenant_quota_connector_type("file")
            .set_tenant_quota_connector_uri(WriteTenantPolicyFile(
                {{kDefaultTenant.value(), 2 * object_size}}))
            .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    const std::string source_name = "batch_move_upsert_quota_src";
    const std::string target_name = "batch_move_upsert_quota_dst";
    auto source = PrepareSimpleSegment(service, source_name,
                                       kDefaultSegmentBase, object_size);
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    PrepareSimpleSegment(service, target_name,
                         kDefaultSegmentBase + kDefaultSegmentSize,
                         object_size);
    ReadBatchEventually(storage, 2, batch);

    const std::string key = "batch_move_upsert_quota_key";
    PutObjectOnSegment(service, source.client_id, key, source_name,
                       object_size);
    ReadBatchEventually(storage, 3, batch);
    ASSERT_TRUE(service
                    .MoveStart(source.client_id, key, kDefaultTenant,
                               source_name, target_name)
                    .has_value());

    backend->BlockTxn();
    auto move_future = std::async(std::launch::async, [&] {
        return service.MoveEnd(source.client_id, key, kDefaultTenant);
    });
    const auto status = move_future.wait_for(std::chrono::milliseconds(200));
    EXPECT_EQ(std::future_status::ready, status);
    if (status != std::future_status::ready) {
        backend->AllowTxn();
    }
    auto move_end = move_future.get();
    ASSERT_TRUE(move_end.has_value()) << toString(move_end.error());
    ASSERT_EQ(service.tenant_quota_policy()
                  ->GetSnapshot(kDefaultTenant)
                  ->charged_bytes,
              2 * object_size);

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {target_name};
    auto before_move_durable = UpsertStartWithGrant(
        service, source.client_id, key, kDefaultTenant, object_size, config);
    EXPECT_FALSE(before_move_durable);
    if (!before_move_durable)
        EXPECT_EQ(before_move_durable.error(),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    backend->AllowTxn();
    ReadBatchEventually(storage, 4, batch);
    uint64_t charged_bytes = 2 * object_size;
    for (int i = 0; i < 50 && charged_bytes == 2 * object_size; ++i) {
        charged_bytes = service.tenant_quota_policy()
                            ->GetSnapshot(kDefaultTenant)
                            ->charged_bytes;
        if (charged_bytes == 2 * object_size) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    }
    ASSERT_EQ(charged_bytes, object_size);

    auto upsert = UpsertStartWithGrant(service, source.client_id, key,
                                       kDefaultTenant, object_size, config);
    ASSERT_TRUE(upsert) << toString(upsert.error());
    ASSERT_FALSE(upsert->empty());

    auto upsert_end = UpsertEndWithGrant(service, source.client_id, key,
                                         kDefaultTenant, ReplicaType::MEMORY);
    ASSERT_TRUE(upsert_end.has_value()) << toString(upsert_end.error());
    EXPECT_EQ(service.tenant_quota_policy()
                  ->GetSnapshot(kDefaultTenant)
                  ->charged_bytes,
              object_size);
}

TEST_F(MasterServiceHATest,
       NotifyOffloadSuccessFallbackWritesBatchRecordOpLog) {
    const std::string cluster_id = "test_batch_record_offload_cluster";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_offload_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ErrorCode read_err = ErrorCode::ETCD_KEY_NOT_EXIST;
    for (int i = 0; i < 50; ++i) {
        read_err = storage.ReadBatch(1, batch);
        if (read_err == ErrorCode::OK) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_EQ(ErrorCode::OK, read_err);

    const std::string key = "batch_offload_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_offload_segment");
    for (int i = 0; i < 50; ++i) {
        read_err = storage.ReadBatch(2, batch);
        if (read_err == ErrorCode::OK) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_EQ(ErrorCode::OK, read_err);

    auto current = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_TRUE(current);
    const auto generation = current->object_generation.value_or("");
    ASSERT_FALSE(generation.empty());
    OffloadTaskItem task{.tenant_id = kDefaultTenant.value(),
                         .key = key,
                         .size = 1024,
                         .object_generation = generation,
                         .task_id = {},
                         .restoring = true};
    StorageObjectMetadata metadata;
    metadata.data_size = 1024;
    metadata.transport_endpoint = "local_disk_endpoint";
    ASSERT_TRUE(
        service.NotifyOffloadSuccess(mounted.client_id, {task}, {metadata})
            .has_value());
    auto replicas = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_TRUE(replicas.has_value());
    bool has_local_disk = false;
    for (const auto& replica : replicas->replicas) {
        has_local_disk = has_local_disk || replica.is_local_disk_replica();
    }
    EXPECT_TRUE(has_local_disk);

    for (int i = 0; i < 50; ++i) {
        read_err = storage.ReadBatch(3, batch);
        if (read_err == ErrorCode::OK) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_EQ(ErrorCode::OK, read_err);
    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::PUT_END, batch.entries[0].op_type);
    EXPECT_EQ(kDefaultTenant.value(), batch.entries[0].tenant_id);
    EXPECT_EQ(key, batch.entries[0].object_key);
    EXPECT_EQ(3u, batch.entries[0].sequence_id);
    EXPECT_FALSE(batch.entries[0].payload.empty());
}

TEST_F(MasterServiceHATest,
       NotifyOffloadSuccessFallbackVisibleBeforeBatchRecordDurable) {
    const std::string cluster_id = "test_batch_record_offload_visible";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_offload_visible_seg");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_offload_visible_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_offload_visible_seg");
    ReadBatchEventually(storage, 2, batch);

    auto current = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_TRUE(current);
    const auto generation = current->object_generation.value_or("");
    ASSERT_FALSE(generation.empty());
    OffloadTaskItem task{.tenant_id = kDefaultTenant.value(),
                         .key = key,
                         .size = 1024,
                         .object_generation = generation,
                         .task_id = {},
                         .restoring = true};
    StorageObjectMetadata metadata;
    metadata.data_size = 1024;
    metadata.transport_endpoint = "local_disk_visible_endpoint";

    backend->BlockTxn();
    auto offload =
        service.NotifyOffloadSuccess(mounted.client_id, {task}, {metadata});
    EXPECT_TRUE(offload.has_value());

    auto replicas = service.GetReplicaList(key, kDefaultTenant);
    EXPECT_TRUE(replicas.has_value());
    if (replicas.has_value()) {
        bool has_local_disk = false;
        for (const auto& replica : replicas->replicas) {
            has_local_disk = has_local_disk || replica.is_local_disk_replica();
        }
        EXPECT_TRUE(has_local_disk);
    }
    DurablePrefix prefix;
    auto prefix_read = storage.ReadDurablePrefix(prefix);
    EXPECT_EQ(ErrorCode::OK, prefix_read);
    if (prefix_read == ErrorCode::OK) {
        EXPECT_EQ(2u, prefix.batch_id);
        EXPECT_EQ(2u, prefix.last_seq);
    }

    backend->AllowTxn();
    ReadBatchEventually(storage, 3, batch);
}

TEST_F(MasterServiceHATest, FullWriterMustNotLeaveRetiredOwnerInStandby) {
    // This is not an allocator-overlap test. It reproduces a control-plane
    // disagreement: the primary retires an owner, but a full writer drops its
    // SEGMENT_UNMOUNT event. Reusing the logical name then leaves two endpoints
    // with that name in standby replay, making promotion fail INVALID_PARAMS.
    const std::string cluster_id = "retired_owner_full_writer";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_cluster_id(cluster_id)
                      .set_oplog_batch_max_entries(1)
                      .build();
    MasterService service(config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));
    // ASSERT failures must not strand the writer in the fake transaction and
    // hang service destruction. Declare this after service so it releases
    // first.
    struct ReleaseBlockedBackend {
        std::shared_ptr<BlockingBatchHaKvBackend> backend;
        ~ReleaseBlockedBackend() { backend->AllowTxn(); }
    } release{backend};
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    const UUID old_client = generate_uuid();
    Segment old_owner = MakeSegment("owner-with-stable-name");
    old_owner.te_endpoint = "old-owner-endpoint";
    ASSERT_TRUE(service.MountSegment(old_owner, old_client));
    ReadBatchEventually(storage, 1, batch);

    // Hold batch 2 in flight, then occupy the only waiting slot with batch 3.
    // The unmount below cannot reserve another slot until we release the
    // backend.
    backend->BlockTxn();
    ASSERT_TRUE(service.MountSegment(
        MakeSegment("inflight-owner",
                    kDefaultSegmentBase + kDefaultSegmentSize),
        generate_uuid()));
    ASSERT_TRUE(backend->WaitForBlockedTxn());
    ASSERT_TRUE(service.MountSegment(
        MakeSegment("waiting-owner",
                    kDefaultSegmentBase + 2 * kDefaultSegmentSize),
        generate_uuid()));

    const auto retired = service.UnmountSegment(old_owner.id, old_client);
    // Backpressure may reject an operation before changing primary state.
    // Success, however, must never mean the corresponding replay event was
    // lost.
    if (!retired) {
        EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, retired.error());
    }
    backend->AllowTxn();
    ReadBatchEventually(storage, 3, batch);
    if (!retired) {
        ASSERT_TRUE(service.UnmountSegment(old_owner.id, old_client));
        ReadBatchEventually(storage, 4, batch);
    }

    // Model a new owner incarnation: same name, different endpoint and UUID.
    Segment replacement = MakeSegment(old_owner.name);
    replacement.te_endpoint = "replacement-owner-endpoint";
    ASSERT_TRUE(service.MountSegment(replacement, generate_uuid()));
    ReadBatchEventually(storage, retired ? 4 : 5, batch);

    StandbyMetadataStore standby;
    OpLogApplier applier(&standby, cluster_id);
    OpLogBatchStandbyReader reader(cluster_id, *backend, applier);
    ASSERT_EQ(ErrorCode::OK, reader.PollOnce(10).error);
    const auto& registry = applier.GetSegmentRegistry();
    EXPECT_FALSE(registry.HasSegment(old_owner.te_endpoint))
        << "Primary retired the old endpoint, but standby still owns it";
    EXPECT_TRUE(registry.HasSegment(replacement.te_endpoint));

    // The stale entry is observable as an actual restore failure, not merely a
    // missing log record: two endpoint-keyed entries compete for one name
    // alias.
    MasterService promoted(MasterServiceConfig::builder().build());
    EXPECT_TRUE(promoted.RestoreFromStandbySnapshot({}, batch.last_seq,
                                                    registry.GetAllSegments()))
        << "A successful retirement must not poison standby promotion";
}

TEST_F(MasterServiceHATest, MountAndRemountRejectBeforeChangingStateWhenFull) {
    const std::string cluster_id = "mount_admission_before_mutation";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_cluster_id(cluster_id)
                      .set_oplog_batch_max_entries(2)
                      .build();
    MasterService service(config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));
    struct ReleaseBlockedBackend {
        std::shared_ptr<BlockingBatchHaKvBackend> backend;
        ~ReleaseBlockedBackend() { backend->AllowTxn(); }
    } release{backend};
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ASSERT_TRUE(service.MountSegment(MakeSegment("initial"), generate_uuid()));
    ReadBatchEventually(storage, 1, batch);
    backend->BlockTxn();
    ASSERT_TRUE(service.MountSegment(MakeSegment("inflight"), generate_uuid()));
    ASSERT_TRUE(backend->WaitForBlockedTxn());
    ASSERT_TRUE(
        service.MountSegment(MakeSegment("waiting-one"), generate_uuid()));

    // One of two slots is available, but both remount events must be admitted
    // together. A partial log prefix would leave replay missing a live segment.
    const UUID remount_client = generate_uuid();
    const Segment first = MakeSegment("remount-first");
    const Segment second = MakeSegment("remount-second");
    auto remounted = service.ReMountSegment({first, second}, remount_client);
    EXPECT_FALSE(remounted);
    if (!remounted) {
        EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, remounted.error());
    }
    std::string name, endpoint;
    auto& manager = MasterServiceTestPeer::SegmentManager(service);
    EXPECT_FALSE(manager.GetSegmentBasicInfo(first.id, name, endpoint));
    EXPECT_FALSE(manager.GetSegmentBasicInfo(second.id, name, endpoint));

    ASSERT_TRUE(
        service.MountSegment(MakeSegment("waiting-two"), generate_uuid()));
    const Segment mounted = MakeSegment("rejected-mount");
    const UUID mount_client = generate_uuid();
    auto result = service.MountSegment(mounted, mount_client);
    EXPECT_FALSE(result);
    if (!result) {
        EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, result.error());
    }
    EXPECT_FALSE(manager.GetSegmentBasicInfo(mounted.id, name, endpoint));

    // Rejection left primary state untouched, so normal retries can succeed
    // after the writer drains. The remount is persisted as a complete group.
    backend->AllowTxn();
    ReadBatchEventually(storage, 3, batch);
    ASSERT_TRUE(service.ReMountSegment({first, second}, remount_client));
    ReadBatchEventually(storage, 4, batch);
    EXPECT_EQ(2u, batch.entries.size());
    ASSERT_TRUE(service.MountSegment(mounted, mount_client));
    ReadBatchEventually(storage, 5, batch);
}

TEST_F(MasterServiceHATest, InvalidMountLogEntryLeavesNoSegmentOrClient) {
    const std::string cluster_id = "invalid_mount_log_entry";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    MasterService service(MasterServiceConfig::builder()
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .build());
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));
    Segment segment = MakeSegment("invalid-mount-log-entry");
    const UUID client = generate_uuid();
    // Reserve succeeds, but Commit rejects a key over the writer's size limit.
    // Validating after MountSegment would leave an installed segment despite
    // returning INVALID_PARAMS; its idempotent retry would skip the log.
    segment.te_endpoint = std::string(kMaxOpLogObjectKeySize + 1, 'x');
    for (int attempt = 0; attempt < 2; ++attempt) {
        const auto result = service.MountSegment(segment, client);
        ASSERT_FALSE(result);
        EXPECT_EQ(ErrorCode::INVALID_PARAMS, result.error());
        std::string name, endpoint;
        EXPECT_FALSE(
            MasterServiceTestPeer::SegmentManager(service).GetSegmentBasicInfo(
                segment.id, name, endpoint));
        EXPECT_FALSE(MasterServiceTestPeer(service).FindClientRecord(client));
    }
    // The limit itself is legal. Correcting the request must mount and log it,
    // rather than finding state left behind by the rejected request.
    segment.te_endpoint.resize(kMaxOpLogObjectKeySize);
    ASSERT_TRUE(service.MountSegment(segment, client));
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::SEGMENT_MOUNT, batch.entries.front().op_type);
    EXPECT_EQ(segment.te_endpoint, batch.entries.front().object_key);
}

TEST_F(MasterServiceHATest, InvalidRemountLogEntryRejectsTheWholeGroup) {
    const std::string cluster_id = "invalid_remount_log_entry";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    MasterService service(MasterServiceConfig::builder()
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .build());
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));
    const Segment first = MakeSegment("valid-remount-log-entry");
    Segment second = MakeSegment("invalid-remount-log-entry",
                                 kDefaultSegmentBase + kDefaultSegmentSize);
    second.name = std::string(kMaxOpLogObjectKeySize + 1, 'x');
    const UUID client = generate_uuid();
    // CommitBatch validates every entry before enqueueing any. The primary
    // must do the same before rebinding allocators or marking the client OK.
    const auto result = service.ReMountSegment({first, second}, client);
    ASSERT_FALSE(result);
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, result.error());
    std::string name, endpoint;
    auto& manager = MasterServiceTestPeer::SegmentManager(service);
    EXPECT_FALSE(manager.GetSegmentBasicInfo(first.id, name, endpoint));
    EXPECT_FALSE(manager.GetSegmentBasicInfo(second.id, name, endpoint));
    EXPECT_FALSE(MasterServiceTestPeer(service).FindClientRecord(client));
    second.name.resize(kMaxOpLogObjectKeySize);
    ASSERT_TRUE(service.ReMountSegment({first, second}, client));
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    ASSERT_EQ(2u, batch.entries.size());
    EXPECT_EQ(first.name, batch.entries[0].object_key);
    EXPECT_EQ(second.name, batch.entries[1].object_key);
}

TEST_F(MasterServiceHATest, InvalidUnmountLogEntryKeepsTheAllocatorLive) {
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    MasterService service(MasterServiceConfig::builder()
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id("invalid_unmount_log_entry")
                              .build());
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));
    Segment segment = MakeSegment("invalid-unmount-log-entry");
    segment.te_endpoint = std::string(kMaxOpLogObjectKeySize + 1, 'x');
    const UUID client = generate_uuid();
    auto& manager = MasterServiceTestPeer::SegmentManager(service);
    {
        // Seed the registry directly to represent state admitted by an older
        // master that did not validate its mount record before installing it.
        auto access = manager.getSegmentAccess();
        auto session = std::make_shared<ClientLivenessRecord>(
            client, ClientLivenessRecord::Clock::now());
        ASSERT_EQ(ErrorCode::OK, access.MountSegment(segment, session));
    }
    for (int attempt = 0; attempt < 2; ++attempt) {
        const auto result = service.UnmountSegment(segment.id, client);
        ASSERT_FALSE(result);
        EXPECT_EQ(ErrorCode::INVALID_PARAMS, result.error());
        auto access = manager.getSegmentAccess();
        EXPECT_NE(nullptr, access.GetAllocator(segment.id));
    }
}

TEST_F(MasterServiceHATest, SegmentLifecycleWritesBatchRecordOpLogs) {
    const std::string cluster_id = "test_batch_record_segment_cluster";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));
    OpLogBatchStorage storage(cluster_id, *backend);

    const UUID client_id = generate_uuid();
    Segment mounted = MakeSegment("batch_segment_mount");
    ASSERT_TRUE(service.MountSegment(mounted, client_id).has_value());
    OpLogBatchRecord mount_batch;
    ReadBatchEventually(storage, 1, mount_batch);

    const UUID remount_client_id = generate_uuid();
    Segment remounted = MakeSegment("batch_segment_remount",
                                    kDefaultSegmentBase + kDefaultSegmentSize);
    ASSERT_TRUE(
        service.ReMountSegment({remounted}, remount_client_id).has_value());
    OpLogBatchRecord remount_batch;
    ReadBatchEventually(storage, 2, remount_batch);

    ASSERT_TRUE(service.UnmountSegment(mounted.id, client_id).has_value());
    OpLogBatchRecord unmount_batch;
    ReadBatchEventually(storage, 3, unmount_batch);

    ASSERT_EQ(1u, mount_batch.entries.size());
    EXPECT_EQ(OpType::SEGMENT_MOUNT, mount_batch.entries[0].op_type);
    EXPECT_EQ(1u, mount_batch.entries[0].sequence_id);
    EXPECT_FALSE(mount_batch.entries[0].payload.empty());

    ASSERT_EQ(1u, remount_batch.entries.size());
    EXPECT_EQ(OpType::SEGMENT_MOUNT, remount_batch.entries[0].op_type);
    EXPECT_EQ(2u, remount_batch.entries[0].sequence_id);
    EXPECT_FALSE(remount_batch.entries[0].payload.empty());

    ASSERT_EQ(1u, unmount_batch.entries.size());
    EXPECT_EQ(OpType::SEGMENT_UNMOUNT, unmount_batch.entries[0].op_type);
    EXPECT_EQ(3u, unmount_batch.entries[0].sequence_id);
    EXPECT_FALSE(unmount_batch.entries[0].payload.empty());
}

TEST_F(MasterServiceHATest, NotifyPromotionSuccessWritesBatchRecordOpLog) {
    const std::string cluster_id = "test_batch_record_promotion_cluster";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    const auto mounted = PrepareSimpleSegment(service, "batch_promotion_seg");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ErrorCode read_err = ErrorCode::ETCD_KEY_NOT_EXIST;
    for (int i = 0; i < 50; ++i) {
        read_err = storage.ReadBatch(1, batch);
        if (read_err == ErrorCode::OK) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_EQ(ErrorCode::OK, read_err);

    const std::string key = "batch_promotion_key";
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {"batch_promotion_seg"};
    auto put_start = PutStartWithGrant(service, mounted.client_id, key,
                                       kDefaultTenant, 1024, config);
    ASSERT_TRUE(put_start.has_value());
    ASSERT_EQ(1u, put_start->size());
    SeedPromotionTaskForTesting(&service, kDefaultTenant, key,
                                mounted.client_id, put_start->front().id, 1024);

    auto res = service.NotifyPromotionSuccess(
        mounted.client_id, key, kDefaultTenant,
        RestorationTaskForTesting(service, key, 1024)
            .object_generation.value_or(""),
        "seeded-promotion-task");
    ASSERT_TRUE(res.has_value());

    for (int i = 0; i < 50; ++i) {
        read_err = storage.ReadBatch(2, batch);
        if (read_err == ErrorCode::OK) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_EQ(ErrorCode::OK, read_err);
    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::PUT_END, batch.entries[0].op_type);
    EXPECT_EQ(kDefaultTenant.value(), batch.entries[0].tenant_id);
    EXPECT_EQ(key, batch.entries[0].object_key);
    EXPECT_EQ(2u, batch.entries[0].sequence_id);
    EXPECT_FALSE(batch.entries[0].payload.empty());
}

TEST_F(MasterServiceHATest,
       NotifyPromotionSuccessVisibleBeforeBatchRecordDurable) {
    const std::string cluster_id = "test_batch_record_promotion_visible";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    const auto mounted =
        PrepareSimpleSegment(service, "batch_promotion_visible_seg");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_promotion_visible_key";
    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {"batch_promotion_visible_seg"};
    auto put_start = PutStartWithGrant(service, mounted.client_id, key,
                                       kDefaultTenant, 1024, config);
    ASSERT_TRUE(put_start.has_value());
    ASSERT_EQ(1u, put_start->size());
    SeedPromotionTaskForTesting(&service, kDefaultTenant, key,
                                mounted.client_id, put_start->front().id, 1024);

    backend->BlockTxn();
    auto promotion = service.NotifyPromotionSuccess(
        mounted.client_id, key, kDefaultTenant,
        RestorationTaskForTesting(service, key, 1024)
            .object_generation.value_or(""),
        "seeded-promotion-task");
    EXPECT_TRUE(promotion.has_value());

    auto replicas = service.GetReplicaList(key, kDefaultTenant);
    EXPECT_TRUE(replicas.has_value());
    if (replicas.has_value()) {
        EXPECT_EQ(1u, replicas->replicas.size());
        if (!replicas->replicas.empty()) {
            EXPECT_TRUE(replicas->replicas.front().is_memory_replica());
        }
    }
    DurablePrefix prefix;
    auto prefix_read = storage.ReadDurablePrefix(prefix);
    EXPECT_EQ(ErrorCode::OK, prefix_read);
    if (prefix_read == ErrorCode::OK) {
        EXPECT_EQ(1u, prefix.batch_id);
        EXPECT_EQ(1u, prefix.last_seq);
    }

    backend->AllowTxn();
    ReadBatchEventually(storage, 2, batch);
}

TEST_F(MasterServiceHATest, RemoveWritesBatchRecordOpLog) {
    const std::string cluster_id = "test_batch_record_remove_cluster";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_remove_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_remove_key";
    PutObjectOnSegment(service, mounted.client_id, key, "batch_remove_segment");
    ReadBatchEventually(storage, 2, batch);

    ASSERT_TRUE(
        service.Remove(key, kDefaultTenant, /*force=*/true).has_value());
    ReadBatchEventually(storage, 3, batch);

    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::REMOVE, batch.entries[0].op_type);
    EXPECT_EQ(kDefaultTenant.value(), batch.entries[0].tenant_id);
    EXPECT_EQ(key, batch.entries[0].object_key);
    EXPECT_EQ(3u, batch.entries[0].sequence_id);
}

TEST_F(MasterServiceHATest, RemoveHidesBeforeDurableAndReleasesAfterFinalize) {
    const std::string cluster_id = "test_batch_record_remove_finalize_cluster";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config =
        MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(50)
            .set_enable_ha(true)
            .set_enable_oplog(true)
            .set_cluster_id(cluster_id)
            .set_oplog_batch_max_entries(1)
            .set_enable_multi_tenants(true)
            .set_tenant_quota_connector_type("file")
            .set_tenant_quota_connector_uri(
                WriteTenantPolicyFile({{kDefaultTenant.value(), 1024}}))
            .build();
    MasterService service(service_config);
    auto* writer = InstallGatedWriter(service, backend);

    auto mounted = PrepareSimpleSegment(service, "batch_remove_finalize_seg");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_remove_finalize_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_remove_finalize_seg");
    ReadBatchEventually(storage, 2, batch);
    ASSERT_TRUE(writer->PauseCallbacksAfter(batch.last_seq));

    backend->BlockTxn();
    auto remove_future = std::async(std::launch::async, [&] {
        return service.Remove(key, kDefaultTenant, /*force=*/true);
    });
    ASSERT_TRUE(backend->WaitForBlockedTxn());
    EXPECT_EQ(std::future_status::timeout,
              remove_future.wait_for(std::chrono::milliseconds(20)));
    EXPECT_FALSE(service.GetReplicaList(key, kDefaultTenant).has_value());

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string before_finalize_key = "before_remove_finalize_key";
    auto before_finalize =
        PutStartWithGrant(service, mounted.client_id, before_finalize_key,
                          kDefaultTenant, 1024, config);
    EXPECT_FALSE(before_finalize.has_value());

    backend->AllowTxn();
    ReadBatchEventually(storage, 3, batch);
    EXPECT_EQ(1024, TenantUsedBytes(service));
    EXPECT_EQ(std::future_status::timeout,
              remove_future.wait_for(std::chrono::milliseconds(20)));
    ASSERT_TRUE(writer->RunCallbacksThrough(batch.last_seq));
    ASSERT_TRUE(remove_future.get().has_value());
    EXPECT_EQ(0, TenantUsedBytes(service));

    auto after_finalize = PutStartWithGrant(service, mounted.client_id,
                                            "after_remove_finalize_key",
                                            kDefaultTenant, 1024, config);
    EXPECT_TRUE(after_finalize.has_value()) << toString(after_finalize.error());
}

TEST_F(MasterServiceHATest, BatchRemoveWritesBatchRecordOpLog) {
    const std::string cluster_id = "test_batch_record_batch_remove_cluster";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_remove_many_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_remove_many_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_remove_many_segment");
    ReadBatchEventually(storage, 2, batch);

    auto results = service.BatchRemove({key}, kDefaultTenant, /*force=*/true);
    ASSERT_EQ(1u, results.size());
    ASSERT_TRUE(results[0].has_value());
    ReadBatchEventually(storage, 3, batch);

    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::REMOVE, batch.entries[0].op_type);
    EXPECT_EQ(kDefaultTenant.value(), batch.entries[0].tenant_id);
    EXPECT_EQ(key, batch.entries[0].object_key);
    EXPECT_EQ(3u, batch.entries[0].sequence_id);
}

TEST_F(MasterServiceHATest, BatchRemoveFinalizesEachObjectAfterDurable) {
    const std::string cluster_id = "test_batch_record_batch_remove_finalize";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config =
        MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(50)
            .set_enable_ha(true)
            .set_enable_oplog(true)
            .set_cluster_id(cluster_id)
            .set_oplog_batch_max_entries(1)
            .set_enable_multi_tenants(true)
            .set_tenant_quota_connector_type("file")
            .set_tenant_quota_connector_uri(
                WriteTenantPolicyFile({{kDefaultTenant.value(), 1024}}))
            .build();
    MasterService service(service_config);
    auto* writer = InstallGatedWriter(service, backend);

    auto mounted =
        PrepareSimpleSegment(service, "batch_remove_finalize_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_remove_finalize_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_remove_finalize_segment");
    ReadBatchEventually(storage, 2, batch);
    ASSERT_TRUE(writer->PauseCallbacksAfter(batch.last_seq));

    backend->BlockTxn();
    auto remove_future = std::async(std::launch::async, [&] {
        return service.BatchRemove({key}, kDefaultTenant, /*force=*/true);
    });
    ASSERT_TRUE(backend->WaitForBlockedTxn());
    EXPECT_EQ(std::future_status::timeout,
              remove_future.wait_for(std::chrono::milliseconds(20)));
    EXPECT_FALSE(service.GetReplicaList(key, kDefaultTenant).has_value());

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string before_finalize_key = "before_batch_remove_finalize_key";
    auto before_finalize =
        PutStartWithGrant(service, mounted.client_id, before_finalize_key,
                          kDefaultTenant, 1024, config);
    EXPECT_FALSE(before_finalize.has_value());

    backend->AllowTxn();
    ReadBatchEventually(storage, 3, batch);
    EXPECT_EQ(1024, TenantUsedBytes(service));
    EXPECT_EQ(std::future_status::timeout,
              remove_future.wait_for(std::chrono::milliseconds(20)));
    ASSERT_TRUE(writer->RunCallbacksThrough(batch.last_seq));
    auto results = remove_future.get();
    ASSERT_EQ(1u, results.size());
    ASSERT_TRUE(results[0].has_value());
    EXPECT_EQ(0, TenantUsedBytes(service));

    auto after_finalize = PutStartWithGrant(service, mounted.client_id,
                                            "after_batch_remove_finalize_key",
                                            kDefaultTenant, 1024, config);
    EXPECT_TRUE(after_finalize.has_value()) << toString(after_finalize.error());
}

TEST_F(MasterServiceHATest, RemoveAllWritesBatchRecordOpLog) {
    const std::string cluster_id = "test_batch_record_remove_all_cluster";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_remove_all_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_remove_all_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_remove_all_segment");
    ReadBatchEventually(storage, 2, batch);

    EXPECT_EQ(1, service.RemoveAll(kDefaultTenant, /*force=*/true));
    ReadBatchEventually(storage, 3, batch);

    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::REMOVE, batch.entries[0].op_type);
    EXPECT_EQ(kDefaultTenant.value(), batch.entries[0].tenant_id);
    EXPECT_EQ(key, batch.entries[0].object_key);
    EXPECT_EQ(3u, batch.entries[0].sequence_id);
}

TEST_F(MasterServiceHATest, RemoveAllFinalizesAfterDurable) {
    const std::string cluster_id = "test_batch_record_remove_all_finalize";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config =
        MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(50)
            .set_enable_ha(true)
            .set_enable_oplog(true)
            .set_cluster_id(cluster_id)
            .set_oplog_batch_max_entries(1)
            .set_enable_multi_tenants(true)
            // Keep quota release under the durable callback's control.
            .set_tenant_eviction_high_watermark_ratio(0.0)
            .set_tenant_quota_connector_type("file")
            .set_tenant_quota_connector_uri(
                WriteTenantPolicyFile({{kDefaultTenant.value(), 1024}}))
            .build();
    MasterService service(service_config);
    auto* writer = InstallGatedWriter(service, backend);

    auto mounted = PrepareSimpleSegment(service, "remove_all_finalize_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "remove_all_finalize_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "remove_all_finalize_segment");
    ReadBatchEventually(storage, 2, batch);
    ASSERT_TRUE(writer->PauseCallbacksAfter(batch.last_seq));

    backend->BlockTxn();
    auto remove_future = std::async(std::launch::async, [&] {
        return service.RemoveAll(kDefaultTenant, /*force=*/true);
    });
    ASSERT_TRUE(backend->WaitForBlockedTxn());
    EXPECT_EQ(std::future_status::timeout,
              remove_future.wait_for(std::chrono::milliseconds(20)));
    EXPECT_FALSE(service.GetReplicaList(key, kDefaultTenant).has_value());

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string before_finalize_key = "before_remove_all_finalize_key";
    auto before_finalize =
        PutStartWithGrant(service, mounted.client_id, before_finalize_key,
                          kDefaultTenant, 1024, config);
    EXPECT_FALSE(before_finalize.has_value());

    backend->AllowTxn();
    ReadBatchEventually(storage, 3, batch);
    EXPECT_EQ(1024, TenantUsedBytes(service));
    EXPECT_EQ(std::future_status::timeout,
              remove_future.wait_for(std::chrono::milliseconds(20)));
    ASSERT_TRUE(writer->RunCallbacksThrough(batch.last_seq));
    EXPECT_EQ(1, remove_future.get());
    EXPECT_EQ(0, TenantUsedBytes(service));

    auto after_finalize = PutStartWithGrant(service, mounted.client_id,
                                            "after_remove_all_finalize_key",
                                            kDefaultTenant, 1024, config);
    EXPECT_TRUE(after_finalize.has_value()) << toString(after_finalize.error());
}

TEST_F(MasterServiceHATest, BatchReplicaClearAllWritesBatchRecordOpLog) {
    const std::string cluster_id = "test_batch_record_clear_all_cluster";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_clear_all_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_clear_all_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_clear_all_segment");
    ReadBatchEventually(storage, 2, batch);

    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    auto res = service.BatchReplicaClear({key}, mounted.client_id, "");
    ASSERT_TRUE(res.has_value());
    ASSERT_EQ(1u, res->size());
    EXPECT_EQ(key, (*res)[0]);
    ReadBatchEventually(storage, 3, batch);

    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::REMOVE, batch.entries[0].op_type);
    EXPECT_EQ(kDefaultTenant.value(), batch.entries[0].tenant_id);
    EXPECT_EQ(key, batch.entries[0].object_key);
    EXPECT_EQ(3u, batch.entries[0].sequence_id);
}

TEST_F(MasterServiceHATest, BatchReplicaClearSegmentWritesBatchRecordOpLog) {
    const std::string cluster_id = "test_batch_record_clear_segment_cluster";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_clear_seg1");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_clear_segment_key";
    PutObjectOnSegment(service, mounted.client_id, key, "batch_clear_seg1");
    ReadBatchEventually(storage, 2, batch);

    PrepareSimpleSegment(service, "batch_clear_seg2",
                         kDefaultSegmentBase + kDefaultSegmentSize);
    ReadBatchEventually(storage, 3, batch);

    auto copy_start =
        service.CopyStart(mounted.client_id, key, kDefaultTenant,
                          "batch_clear_seg1", {"batch_clear_seg2"});
    ASSERT_TRUE(copy_start.has_value());
    auto copy_end = service.CopyEnd(mounted.client_id, key, kDefaultTenant);
    ASSERT_TRUE(copy_end.has_value());

    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    auto res =
        service.BatchReplicaClear({key}, mounted.client_id, "batch_clear_seg1");
    ASSERT_TRUE(res.has_value());
    ASSERT_EQ(1u, res->size());
    EXPECT_EQ(key, (*res)[0]);
    ReadBatchEventually(storage, 4, batch);

    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::PUT_END, batch.entries[0].op_type);
    EXPECT_EQ(kDefaultTenant.value(), batch.entries[0].tenant_id);
    EXPECT_EQ(key, batch.entries[0].object_key);
    EXPECT_EQ(4u, batch.entries[0].sequence_id);
    EXPECT_FALSE(batch.entries[0].payload.empty());
}

TEST_F(MasterServiceHATest, BatchReplicaClearAllReleasesAfterDurable) {
    const std::string cluster_id = "test_batch_record_clear_all_finalize";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config =
        MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(50)
            .set_enable_ha(true)
            .set_enable_oplog(true)
            .set_cluster_id(cluster_id)
            .set_oplog_batch_max_entries(1)
            .set_enable_multi_tenants(true)
            .set_tenant_quota_connector_type("file")
            .set_tenant_quota_connector_uri(
                WriteTenantPolicyFile({{kDefaultTenant.value(), 1024}}))
            .build();
    MasterService service(service_config);
    auto* writer = InstallGatedWriter(service, backend);

    auto mounted = PrepareSimpleSegment(service, "clear_all_finalize_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "clear_all_finalize_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "clear_all_finalize_segment");
    ReadBatchEventually(storage, 2, batch);
    ASSERT_TRUE(writer->PauseCallbacksAfter(batch.last_seq));

    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    backend->BlockTxn();
    auto res = service.BatchReplicaClear({key}, mounted.client_id, "");
    ASSERT_TRUE(res.has_value());
    ASSERT_EQ(1u, res->size());
    EXPECT_EQ(key, (*res)[0]);
    EXPECT_FALSE(service.GetReplicaList(key, kDefaultTenant).has_value());

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string before_finalize_key = "before_clear_all_finalize_key";
    auto before_finalize =
        PutStartWithGrant(service, mounted.client_id, before_finalize_key,
                          kDefaultTenant, 1024, config);
    EXPECT_FALSE(before_finalize.has_value());

    backend->AllowTxn();
    ReadBatchEventually(storage, 3, batch);
    EXPECT_EQ(1024, TenantUsedBytes(service));
    ASSERT_TRUE(writer->RunCallbacksThrough(batch.last_seq));
    EXPECT_EQ(0, TenantUsedBytes(service));

    auto after_finalize = PutStartWithGrant(service, mounted.client_id,
                                            "after_clear_all_finalize_key",
                                            kDefaultTenant, 1024, config);
    EXPECT_TRUE(after_finalize.has_value()) << toString(after_finalize.error());
}

TEST_F(MasterServiceHATest, BatchReplicaClearSegmentReleasesAfterDurable) {
    const std::string cluster_id = "test_batch_record_clear_segment_finalize";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config =
        MasterServiceConfig::builder()
            .set_default_kv_lease_ttl(50)
            .set_enable_ha(true)
            .set_enable_oplog(true)
            .set_cluster_id(cluster_id)
            .set_oplog_batch_max_entries(1)
            .set_enable_multi_tenants(true)
            .set_tenant_quota_connector_type("file")
            .set_tenant_quota_connector_uri(
                WriteTenantPolicyFile({{kDefaultTenant.value(), 2048}}))
            .build();
    MasterService service(service_config);
    auto* writer = InstallGatedWriter(service, backend);

    auto mounted = PrepareSimpleSegment(service, "clear_finalize_seg1");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "clear_segment_finalize_key";
    ReplicateConfig pinned_config;
    pinned_config.replica_num = 1;
    pinned_config.preferred_segments = {"clear_finalize_seg1"};
    pinned_config.with_hard_pin = true;
    ASSERT_TRUE(PutStartWithGrant(service, mounted.client_id, key,
                                  kDefaultTenant, 1024, pinned_config)
                    .has_value());
    ASSERT_TRUE(PutEndWithGrant(service, mounted.client_id, key, kDefaultTenant,
                                ReplicaType::MEMORY)
                    .has_value());
    ReadBatchEventually(storage, 2, batch);

    PrepareSimpleSegment(service, "clear_finalize_seg2",
                         kDefaultSegmentBase + kDefaultSegmentSize);
    ReadBatchEventually(storage, 3, batch);

    auto copy_start =
        service.CopyStart(mounted.client_id, key, kDefaultTenant,
                          "clear_finalize_seg1", {"clear_finalize_seg2"});
    ASSERT_TRUE(copy_start.has_value());
    ASSERT_TRUE(
        service.CopyEnd(mounted.client_id, key, kDefaultTenant).has_value());
    ReadBatchEventually(storage, 4, batch);
    ASSERT_TRUE(writer->PauseCallbacksAfter(batch.last_seq));

    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    backend->BlockTxn();
    auto res = service.BatchReplicaClear({key}, mounted.client_id,
                                         "clear_finalize_seg1");
    ASSERT_TRUE(res.has_value());
    ASSERT_EQ(1u, res->size());
    EXPECT_EQ(key, (*res)[0]);

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string before_finalize_key = "before_clear_segment_finalize_key";
    auto before_finalize =
        PutStartWithGrant(service, mounted.client_id, before_finalize_key,
                          kDefaultTenant, 1024, config);
    EXPECT_FALSE(before_finalize.has_value());

    backend->AllowTxn();
    ReadBatchEventually(storage, 5, batch);
    EXPECT_EQ(2048, TenantUsedBytes(service));
    ASSERT_TRUE(writer->RunCallbacksThrough(batch.last_seq));
    EXPECT_EQ(1024, TenantUsedBytes(service));

    auto after_finalize = PutStartWithGrant(service, mounted.client_id,
                                            "after_clear_segment_finalize_key",
                                            kDefaultTenant, 1024, config);
    EXPECT_TRUE(after_finalize.has_value()) << toString(after_finalize.error());
}

TEST_F(MasterServiceHATest, EvictDiskReplicaWritesBatchRecordOpLog) {
    const std::string cluster_id = "test_batch_record_disk_evict_cluster";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_disk_evict_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_disk_evict_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_disk_evict_segment");
    ReadBatchEventually(storage, 2, batch);

    Replica local_disk_replica(mounted.client_id, 1024, "local_disk_endpoint",
                               ReplicaStatus::COMPLETE);
    ASSERT_TRUE(AddFencedDiskReplicaForTesting(service, mounted.client_id, key,
                                               kDefaultTenant,
                                               local_disk_replica)
                    .has_value());
    ReadBatchEventually(storage, 3, batch);

    ASSERT_TRUE(service
                    .EvictDiskReplica(mounted.client_id, key, kDefaultTenant,
                                      ReplicaType::LOCAL_DISK)
                    .has_value());
    ReadBatchEventually(storage, 4, batch);

    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::PUT_END, batch.entries[0].op_type);
    EXPECT_EQ(kDefaultTenant.value(), batch.entries[0].tenant_id);
    EXPECT_EQ(key, batch.entries[0].object_key);
    EXPECT_EQ(4u, batch.entries[0].sequence_id);
    EXPECT_FALSE(batch.entries[0].payload.empty());
}

TEST_F(MasterServiceHATest, EvictDiskReplicaReleasesLocalDiskAfterDurable) {
    const std::string cluster_id =
        "test_batch_record_disk_evict_finalize_cluster";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .set_enable_offload(true)
                              .build();
    MasterService service(service_config);
    auto* writer = InstallGatedWriter(service, backend);

    const std::string segment_name = "batch_disk_evict_finalize_segment";
    auto mounted = PrepareSimpleSegment(service, segment_name);
    ASSERT_TRUE(service
                    .MountLocalDiskSegment(mounted.client_id,
                                           /*enable_offloading=*/false)
                    .has_value());
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_disk_evict_finalize_key";
    PutObjectOnSegment(service, mounted.client_id, key, segment_name);
    ReadBatchEventually(storage, 2, batch);

    Replica local_disk_replica(mounted.client_id, 1024, "local_disk_endpoint",
                               ReplicaStatus::COMPLETE);
    ASSERT_TRUE(AddFencedDiskReplicaForTesting(service, mounted.client_id, key,
                                               kDefaultTenant,
                                               local_disk_replica)
                    .has_value());
    ReadBatchEventually(storage, 3, batch);
    ASSERT_TRUE(writer->PauseCallbacksAfter(batch.last_seq));
    SetLocalDiskUsedBytesForTesting(service, mounted.client_id, 1024);

    backend->BlockTxn();
    ASSERT_TRUE(service
                    .EvictDiskReplica(mounted.client_id, key, kDefaultTenant,
                                      ReplicaType::LOCAL_DISK)
                    .has_value());
    EXPECT_EQ(1024, GetLocalDiskUsedBytesForTesting(service, segment_name));

    auto before_finalize = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_TRUE(before_finalize.has_value());
    EXPECT_FALSE(std::any_of(before_finalize->replicas.begin(),
                             before_finalize->replicas.end(),
                             [](const Replica::Descriptor& desc) {
                                 return desc.is_local_disk_replica();
                             }));

    backend->AllowTxn();
    ReadBatchEventually(storage, 4, batch);
    EXPECT_EQ(1024, GetLocalDiskUsedBytesForTesting(service, segment_name));
    ASSERT_TRUE(writer->RunCallbacksThrough(batch.last_seq));
    EXPECT_EQ(0, GetLocalDiskUsedBytesForTesting(service, segment_name));
}

#ifdef USE_NOF
TEST_F(MasterServiceHATest, NoFBatchEvictWritesBatchRecordOpLog) {
    const std::string cluster_id = "test_batch_record_nof_evict_cluster";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    NoFSegment nof_segment =
        MakeNoFSegment("batch_nof_evict_segment", "batch_nof_evict_endpoint");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service.MountNoFSegment(nof_segment, client_id).has_value());

    const std::string key = "batch_nof_evict_key";
    ReplicateConfig config;
    config.nof_replica_num = 1;
    auto put_start = PutStartWithGrant(service, client_id, key, kDefaultTenant,
                                       1024, config);
    ASSERT_TRUE(put_start.has_value());
    ASSERT_TRUE(PutEndWithGrant(service, client_id, key, kDefaultTenant,
                                ReplicaType::NOF_SSD)
                    .has_value());

    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    MasterServiceTestPeer(service).RunNoFBatchEvictForTesting(
        /*evict_ratio_target=*/1.0,
        /*evict_ratio_lowerbound=*/1.0);
    ReadBatchEventually(storage, 2, batch);

    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::REMOVE, batch.entries[0].op_type);
    EXPECT_EQ(kDefaultTenant.value(), batch.entries[0].tenant_id);
    EXPECT_EQ(key, batch.entries[0].object_key);
    EXPECT_EQ(2u, batch.entries[0].sequence_id);
}

TEST_F(MasterServiceHATest, NoFBatchEvictReleasesNoFSpaceAfterDurable) {
    const std::string cluster_id =
        "test_batch_record_nof_evict_finalize_cluster";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    auto* writer = InstallGatedWriter(service, backend);

    NoFSegment nof_segment = MakeNoFSegment("batch_nof_evict_finalize_segment",
                                            "batch_nof_evict_finalize_endpoint",
                                            kDefaultSegmentBase, 1024);
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service.MountNoFSegment(nof_segment, client_id).has_value());

    ReplicateConfig config;
    config.nof_replica_num = 1;
    const std::string key = "batch_nof_evict_finalize_key";
    ASSERT_TRUE(
        PutStartWithGrant(service, client_id, key, kDefaultTenant, 1024, config)
            .has_value());
    ASSERT_TRUE(PutEndWithGrant(service, client_id, key, kDefaultTenant,
                                ReplicaType::NOF_SSD)
                    .has_value());

    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    ASSERT_TRUE(writer->PauseCallbacksAfter(batch.last_seq));

    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    backend->BlockTxn();
    MasterServiceTestPeer(service).RunNoFBatchEvictForTesting(
        /*evict_ratio_target=*/1.0,
        /*evict_ratio_lowerbound=*/1.0);
    EXPECT_FALSE(service.GetReplicaList(key, kDefaultTenant).has_value());

    const std::string before_finalize_key =
        "before_batch_nof_evict_finalize_key";
    auto before_finalize = PutStartWithGrant(
        service, client_id, before_finalize_key, kDefaultTenant, 1024, config);
    EXPECT_FALSE(before_finalize.has_value());

    backend->AllowTxn();
    ReadBatchEventually(storage, 2, batch);
    ASSERT_TRUE(writer->RunCallbacksThrough(batch.last_seq));

    auto after_finalize = PutStartWithGrant(
        service, client_id, "after_batch_nof_evict_finalize_key",
        kDefaultTenant, 1024, config);
    EXPECT_TRUE(after_finalize.has_value()) << toString(after_finalize.error());
}
#endif

TEST_F(MasterServiceHATest,
       BatchEvictQueueSaturationDoesNotRequestAnotherPass) {
    const std::string cluster_id = "test_batch_evict_reservation_failure";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .set_eviction_ratio(0.0)
                              .build();
    MasterService service(service_config);
    auto* writer = InstallGatedWriter(service, backend);

    auto mounted = PrepareSimpleSegment(service, "batch_evict_reserve_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string first_key = "batch_evict_reserve_first";
    const std::string second_key = "batch_evict_reserve_second";
    PutObjectOnSegment(service, mounted.client_id, first_key,
                       "batch_evict_reserve_segment");
    ReadBatchEventually(storage, 2, batch);
    PutObjectOnSegment(service, mounted.client_id, second_key,
                       "batch_evict_reserve_segment");
    ReadBatchEventually(storage, 3, batch);
    ASSERT_TRUE(writer->PauseCallbacksAfter(batch.last_seq));

    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    {
        auto held_reservation = ReserveBatchSlotForTesting(service);
        ASSERT_TRUE(held_reservation.has_value())
            << toString(held_reservation.error());
        SetNeedMemEvictionForTesting(service, true);

        ::testing::internal::CaptureStderr();
        MasterServiceTestPeer(service).RunBatchEvictForTesting(
            /*evict_ratio_target=*/0.5,
            /*evict_ratio_lowerbound=*/0.5);
        const std::string logs = ::testing::internal::GetCapturedStderr();
        const std::string warning = "OpLog reservation failed";
        const auto first_warning = logs.find(warning);
        ASSERT_NE(std::string::npos, first_warning) << logs;
        EXPECT_EQ(std::string::npos,
                  logs.find(warning, first_warning + warning.size()))
            << logs;
        EXPECT_NE(std::string::npos, logs.find("err=-1401")) << logs;
        EXPECT_FALSE(NeedMemEvictionForTesting(service));
        EXPECT_EQ(1u,
                  ReplicaCountForTesting(service, kDefaultTenant, first_key));
        EXPECT_EQ(1u,
                  ReplicaCountForTesting(service, kDefaultTenant, second_key));
    }

    MasterServiceTestPeer(service).RunBatchEvictForTesting(
        /*evict_ratio_target=*/1.0,
        /*evict_ratio_lowerbound=*/1.0);
    ReadBatchEventually(storage, 4, batch);
    ReadBatchEventually(storage, 5, batch);
    EXPECT_EQ(1u, ReplicaCountForTesting(service, kDefaultTenant, first_key));
    EXPECT_EQ(1u, ReplicaCountForTesting(service, kDefaultTenant, second_key));

    ASSERT_TRUE(writer->RunCallbacksThrough(batch.last_seq));
    EXPECT_EQ(0u, ReplicaCountForTesting(service, kDefaultTenant, first_key));
    EXPECT_EQ(0u, ReplicaCountForTesting(service, kDefaultTenant, second_key));
}

TEST_F(MasterServiceHATest,
       BatchEvictStopsWithoutRetryWhenOpLogWriterIsFenced) {
    const std::string cluster_id = "test_batch_evict_writer_fenced";
    auto backend = std::make_shared<FailingBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .set_eviction_ratio(0.0)
                              .build();
    MasterService service(service_config);
    auto* writer = InstallGatedWriter(service, backend);

    auto mounted = PrepareSimpleSegment(service, "batch_evict_fenced_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    const std::string first_key = "batch_evict_fenced_first";
    const std::string second_key = "batch_evict_fenced_second";
    PutObjectOnSegment(service, mounted.client_id, first_key,
                       "batch_evict_fenced_segment");
    ReadBatchEventually(storage, 2, batch);
    PutObjectOnSegment(service, mounted.client_id, second_key,
                       "batch_evict_fenced_segment");
    ReadBatchEventually(storage, 3, batch);

    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    backend->SetTxnError(ErrorCode::ETCD_TRANSACTION_FAIL);
    ASSERT_TRUE(AppendVisibleForTesting(service, OpType::PUT_END,
                                        kDefaultTenant,
                                        "batch_evict_fence_writer", {})
                    .has_value());
    ASSERT_TRUE(backend->WaitForTxnCalls(1));
    for (int i = 0; i < 100 && !writer->GetTerminalState().has_value(); ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    const auto terminal_state = writer->GetTerminalState();
    ASSERT_TRUE(terminal_state.has_value());
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, terminal_state->error);
    EXPECT_EQ(OrderedOpLogWriterTerminalReason::kFenced,
              terminal_state->reason);

    SetNeedMemEvictionForTesting(service, true);
    ::testing::internal::CaptureStderr();
    MasterServiceTestPeer(service).RunBatchEvictForTesting(
        /*evict_ratio_target=*/1.0,
        /*evict_ratio_lowerbound=*/1.0);
    const std::string logs = ::testing::internal::GetCapturedStderr();
    const std::string warning = "OpLog reservation failed";
    const auto first_warning = logs.find(warning);
    ASSERT_NE(std::string::npos, first_warning) << logs;
    EXPECT_EQ(std::string::npos,
              logs.find(warning, first_warning + warning.size()))
        << logs;
    EXPECT_NE(std::string::npos, logs.find("err=-1002")) << logs;
    EXPECT_FALSE(NeedMemEvictionForTesting(service));
    for (const auto& key : {first_key, second_key}) {
        auto replicas = service.GetReplicaList(key, kDefaultTenant);
        ASSERT_TRUE(replicas.has_value())
            << key << ": " << toString(replicas.error());
        ASSERT_EQ(1u, replicas->replicas.size());
        EXPECT_EQ(ReplicaStatus::COMPLETE, replicas->replicas.front().status);
    }
}

TEST_F(MasterServiceHATest, BatchEvictCommitFailureRestoresRemovedReplicas) {
    const std::string cluster_id = "test_batch_evict_commit_failure";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .set_eviction_ratio(0.0)
                              .build();
    MasterService service(service_config);
    auto* writer = InstallRejectingWriter(service, backend);

    auto mounted =
        PrepareSimpleSegment(service, "batch_evict_commit_failure_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    const std::string first_key = "batch_evict_commit_failure_first";
    const std::string second_key = "batch_evict_commit_failure_second";
    PutObjectOnSegment(service, mounted.client_id, first_key,
                       "batch_evict_commit_failure_segment");
    ReadBatchEventually(storage, 2, batch);
    PutObjectOnSegment(service, mounted.client_id, second_key,
                       "batch_evict_commit_failure_segment");
    ReadBatchEventually(storage, 3, batch);

    std::this_thread::sleep_for(std::chrono::milliseconds(60));
    writer->RejectCommitsWith(ErrorCode::INVALID_PARAMS);
    SetNeedMemEvictionForTesting(service, true);
    ::testing::internal::CaptureStderr();
    MasterServiceTestPeer(service).RunBatchEvictForTesting(
        /*evict_ratio_target=*/1.0,
        /*evict_ratio_lowerbound=*/1.0);
    const std::string logs = ::testing::internal::GetCapturedStderr();

    EXPECT_EQ(1u, writer->rejected_commits());
    EXPECT_NE(std::string::npos, logs.find("OpLog persist failed")) << logs;
    EXPECT_NE(std::string::npos, logs.find("err=-600")) << logs;
    EXPECT_FALSE(NeedMemEvictionForTesting(service));
    for (const auto& key : {first_key, second_key}) {
        auto replicas = service.GetReplicaList(key, kDefaultTenant);
        ASSERT_TRUE(replicas.has_value())
            << key << ": " << toString(replicas.error());
        ASSERT_EQ(1u, replicas->replicas.size());
        EXPECT_EQ(ReplicaStatus::COMPLETE, replicas->replicas.front().status);
    }

    auto released_reservation = ReserveBatchSlotForTesting(service);
    ASSERT_TRUE(released_reservation.has_value())
        << toString(released_reservation.error());
    auto full = ReserveBatchSlotForTesting(service);
    ASSERT_FALSE(full.has_value());
    EXPECT_EQ(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED, full.error());
}

TEST_F(MasterServiceHATest, PutStartExpiredOverwriteWritesBatchRecordOpLog) {
    const std::string cluster_id =
        "test_batch_record_put_start_cleanup_cluster";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .set_put_start_discard_timeout_sec(1)
                              .set_put_start_release_timeout_sec(2)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    [[maybe_unused]] const auto mounted =
        PrepareSimpleSegment(service, "batch_put_start_cleanup_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string key = "batch_put_start_cleanup_key";
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(
        PutStartWithGrant(service, client_id, key, kDefaultTenant, 1024, config)
            .has_value());

    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    const UUID next_client_id = generate_uuid();
    ASSERT_TRUE(PutStartWithGrant(service, next_client_id, key, kDefaultTenant,
                                  1024, config)
                    .has_value());
    ReadBatchEventually(storage, 2, batch);

    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::REMOVE, batch.entries[0].op_type);
    EXPECT_EQ(kDefaultTenant.value(), batch.entries[0].tenant_id);
    EXPECT_EQ(key, batch.entries[0].object_key);
    EXPECT_EQ(2u, batch.entries[0].sequence_id);
}

TEST_F(MasterServiceHATest,
       DiscardExpiredProcessingReplicasWritesBatchRecordOpLog) {
    const std::string cluster_id =
        "test_batch_record_discard_processing_cluster";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .set_put_start_discard_timeout_sec(1)
                              .set_put_start_release_timeout_sec(2)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    const auto mounted =
        PrepareSimpleSegment(service, "batch_discard_processing_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    ReplicateConfig config;
    config.replica_num = 1;
    const UUID client_id = mounted.client_id;
    const std::string key = "batch_discard_processing_key";
    ASSERT_TRUE(
        PutStartWithGrant(service, client_id, key, kDefaultTenant, 1024, config)
            .has_value());

    Replica local_disk_replica(client_id, 1024, "local_disk_endpoint",
                               ReplicaStatus::COMPLETE);
    ASSERT_TRUE(AddFencedDiskReplicaForTesting(
                    service, client_id, key, kDefaultTenant, local_disk_replica)
                    .has_value());
    ReadBatchEventually(storage, 2, batch);

    std::this_thread::sleep_for(std::chrono::milliseconds(2100));
    MasterServiceTestPeer(service).RunBatchEvictForTesting(
        /*evict_ratio_target=*/1.0,
        /*evict_ratio_lowerbound=*/1.0);
    ReadBatchEventually(storage, 3, batch);

    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::PUT_END, batch.entries[0].op_type);
    EXPECT_EQ(kDefaultTenant.value(), batch.entries[0].tenant_id);
    EXPECT_EQ(key, batch.entries[0].object_key);
    EXPECT_EQ(3u, batch.entries[0].sequence_id);
    EXPECT_FALSE(batch.entries[0].payload.empty());
}

TEST_F(MasterServiceHATest,
       DiscardExpiredReplicationTaskWritesBatchRecordOpLog) {
    const std::string cluster_id =
        "test_batch_record_discard_replication_cluster";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .set_put_start_discard_timeout_sec(1)
                              .set_put_start_release_timeout_sec(2)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto src = PrepareSimpleSegment(service, "batch_replication_src");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_discard_replication_key";
    PutObjectOnSegment(service, src.client_id, key, "batch_replication_src");
    ReadBatchEventually(storage, 2, batch);

    [[maybe_unused]] const auto target =
        PrepareSimpleSegment(service, "batch_replication_target",
                             kDefaultSegmentBase + kDefaultSegmentSize);
    ReadBatchEventually(storage, 3, batch);

    ASSERT_TRUE(service
                    .MoveStart(src.client_id, key, kDefaultTenant,
                               "batch_replication_src",
                               "batch_replication_target")
                    .has_value());

    std::this_thread::sleep_for(std::chrono::milliseconds(2100));
    MasterServiceTestPeer(service).RunBatchEvictForTesting(
        /*evict_ratio_target=*/1.0,
        /*evict_ratio_lowerbound=*/1.0);
    ReadBatchEventually(storage, 4, batch);

    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::PUT_END, batch.entries[0].op_type);
    EXPECT_EQ(kDefaultTenant.value(), batch.entries[0].tenant_id);
    EXPECT_EQ(key, batch.entries[0].object_key);
    EXPECT_EQ(4u, batch.entries[0].sequence_id);
    EXPECT_FALSE(batch.entries[0].payload.empty());
}

TEST_F(MasterServiceHATest, WeightLeaseShorterTtlRenewalReplaysThroughReader) {
    const std::string cluster_id = "weight_lease_shorter_ttl_replay";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_weight_management_oplog_capability_confirmed(true)
                      .set_cluster_id(cluster_id)
                      .set_oplog_batch_max_entries(1)
                      .build();
    MasterService service(config);
    const WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "llama-70b",
        .revision = "step-100",
        .weight_generation = 7,
    };
    const WeightMetadataSnapshot baseline{
        .metadata = {WeightRevisionMetadata{
            .identity = identity,
            .manifest =
                WeightManifestReference{
                    .manifest_key = MakeWeightManifestKey(identity),
                    .manifest_sha256 = std::string(64, 'a'),
                    .payload_group_id = MakeWeightPayloadGroupId(identity),
                    .payload_keys_sha256 = std::string(64, 'b'),
                    .payload_count = 1,
                    .logical_bytes = 1024,
                },
            .availability = WeightAvailabilityState::READY,
            .residency = WeightResidencyState::HOT,
            .operation_id = std::nullopt,
            .affinity_count = 1,
            .affinity_digest = std::string(64, 'c'),
            .observed_hot_ratio = 1.0,
            .metadata_generation = 2,
            .created_at_ms = 100,
            .updated_at_ms = 200,
        }},
        .leases = {},
        .operations = {},
        .next_lease_id = 1,
        .next_operation_id = 1,
    };
    ASSERT_TRUE(service.RestoreFromStandbySnapshot({}, 0, {}, baseline));
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto acquired =
        service.AcquireWeightRevisionLease(AcquireWeightRevisionLeaseRequest{
            .identity = identity,
            .expected_metadata_generation = 2,
            .holder = "worker-0",
            .ttl_ms = 60'000,
        });
    ASSERT_TRUE(acquired.has_value());
    auto renewed =
        service.RenewWeightRevisionLease(RenewWeightRevisionLeaseRequest{
            .tenant_id = "default",
            .lease_id = acquired->lease_id,
            .ttl_ms = 1'000,
        });
    ASSERT_TRUE(renewed.has_value());
    service.StopBatchOpLogWriter();

    StandbyMetadataStore standby_metadata;
    ASSERT_TRUE(standby_metadata.RestoreWeightMetadata(baseline));
    OpLogApplier applier(&standby_metadata, cluster_id);
    OpLogBatchStandbyReader reader(cluster_id, *backend, applier);
    const auto replayed = reader.PollOnce();
    EXPECT_EQ(ErrorCode::OK, replayed.error)
        << "acquired expiry=" << acquired->expires_at_ms
        << ", renewed expiry=" << renewed->expires_at_ms;
    EXPECT_EQ(2u, replayed.applied_entries);
    EXPECT_EQ(3u, applier.GetExpectedSequenceId());
    const auto restored = standby_metadata.GetWeightLease(acquired->lease_id);
    ASSERT_TRUE(restored.has_value());
    EXPECT_EQ(*renewed, *restored);
}

TEST_F(MasterServiceHATest, WeightLeaseRenewalRechecksExpiryAfterGroupWait) {
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_weight_management_oplog_capability_confirmed(true)
                      .set_cluster_id("weight_lease_group_wait_expiry")
                      .set_oplog_batch_max_entries(1)
                      .build();
    MasterService service(config);
    const WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "llama-70b",
        .revision = "step-100",
        .weight_generation = 7,
    };
    const WeightMetadataSnapshot baseline{
        .metadata = {WeightRevisionMetadata{
            .identity = identity,
            .manifest =
                WeightManifestReference{
                    .manifest_key = MakeWeightManifestKey(identity),
                    .manifest_sha256 = std::string(64, 'a'),
                    .payload_group_id = MakeWeightPayloadGroupId(identity),
                    .payload_keys_sha256 = std::string(64, 'b'),
                    .payload_count = 1,
                    .logical_bytes = 1024,
                },
            .availability = WeightAvailabilityState::READY,
            .residency = WeightResidencyState::HOT,
            .operation_id = std::nullopt,
            .affinity_count = 1,
            .affinity_digest = std::string(64, 'c'),
            .observed_hot_ratio = 1.0,
            .metadata_generation = 2,
            .created_at_ms = 100,
            .updated_at_ms = 200,
        }},
        .leases = {},
        .operations = {},
        .next_lease_id = 1,
        .next_operation_id = 1,
    };
    ASSERT_TRUE(service.RestoreFromStandbySnapshot({}, 0, {}, baseline));
    auto* writer = InstallGatedWriter(service, backend);
    ASSERT_NE(nullptr, writer);
    auto acquired =
        service.AcquireWeightRevisionLease(AcquireWeightRevisionLeaseRequest{
            .identity = identity,
            .expected_metadata_generation = 2,
            .holder = "worker-a",
            .ttl_ms = 1'000,
        });
    ASSERT_TRUE(acquired.has_value());
    ASSERT_TRUE(writer->PauseCallbacksAfter(1));

    auto blocking_acquire = std::async(std::launch::async, [&] {
        return service.AcquireWeightRevisionLease(
            AcquireWeightRevisionLeaseRequest{
                .identity = identity,
                .expected_metadata_generation = 2,
                .holder = "worker-b",
                .ttl_ms = 60'000,
            });
    });
    auto durable_promise = std::make_shared<std::promise<ErrorCode>>();
    auto durable = durable_promise->get_future();
    [[maybe_unused]] auto notification =
        writer->AwaitDurable(2).thenValue([durable_promise](ErrorCode error) {
            durable_promise->set_value(error);
        });
    if (durable.wait_for(std::chrono::seconds(1)) !=
        std::future_status::ready) {
        writer->Stop();
        blocking_acquire.get();
        FAIL() << "The second acquire did not become durable";
    }
    const auto durable_error = durable.get();
    const auto before_renew_ms = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count());
    if (durable_error != ErrorCode::OK ||
        before_renew_ms >= acquired->expires_at_ms) {
        writer->Stop();
        blocking_acquire.get();
        FAIL() << "The original lease must remain valid before renewal starts";
    }
    EXPECT_EQ(std::future_status::timeout,
              blocking_acquire.wait_for(std::chrono::milliseconds(0)));

    auto renewing = std::async(std::launch::async, [&] {
        return service.RenewWeightRevisionLease(RenewWeightRevisionLeaseRequest{
            .tenant_id = "default",
            .lease_id = acquired->lease_id,
            .ttl_ms = 60'000,
        });
    });
    const auto waiting = renewing.wait_for(std::chrono::seconds(5));
    writer->ResumeCallbacks();
    const auto completed = renewing.wait_for(std::chrono::seconds(2));
    // Stop releases every callback gate before joining asynchronous requests.
    writer->Stop();
    const auto blocker = blocking_acquire.get();
    const auto renewed = renewing.get();
    EXPECT_EQ(std::future_status::timeout, waiting);
    EXPECT_EQ(std::future_status::ready, completed);
    EXPECT_TRUE(blocker.has_value());
    ASSERT_FALSE(renewed.has_value());
    EXPECT_EQ(WeightManagementError::LEASE_EXPIRED, renewed.error());
}

TEST_F(MasterServiceHATest, ConcurrentWeightReconciliationPreservesReplay) {
    CheckConcurrentWeightReplay(false);
}

TEST_F(MasterServiceHATest, AbandonedWeightImportSweepPreservesReplay) {
    CheckConcurrentWeightReplay(true);
}

TEST_F(MasterServiceHATest, PinnedPolicyRetryAndClockRollbackPreserveReplay) {
    const std::string cluster_id = "weight_policy_retry_replay";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_weight_management_oplog_capability_confirmed(true)
                      .set_cluster_id(cluster_id)
                      .set_oplog_batch_max_entries(1)
                      .build();
    MasterService service(config);
    const WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "policy-replay",
        .revision = "step-100",
        .weight_generation = 7,
    };
    const uint64_t previous_time = std::numeric_limits<uint64_t>::max() - 1;
    const WeightMetadataSnapshot baseline{
        .metadata = {WeightRevisionMetadata{
            .identity = identity,
            .manifest = {.manifest_key = MakeWeightManifestKey(identity),
                         .manifest_sha256 = std::string(64, 'a'),
                         .payload_group_id = MakeWeightPayloadGroupId(identity),
                         .payload_keys_sha256 = std::string(64, 'b'),
                         .payload_count = 1,
                         .logical_bytes = 1024},
            .policy = {.preferred_residency = WeightResidencyState::HOT,
                       .migration_mode = WeightMigrationMode::MANUAL},
            .availability = WeightAvailabilityState::READY,
            .residency = WeightResidencyState::HOT,
            .affinity_count = 1,
            .affinity_digest = std::string(64, 'c'),
            .observed_hot_ratio = 1.0,
            .metadata_generation = 2,
            .created_at_ms = 100,
            .updated_at_ms = previous_time,
        }},
    };
    ASSERT_TRUE(service.RestoreFromStandbySnapshot({}, 0, {}, baseline));
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));
    const UpdateWeightPolicyRequest request{
        .identity = identity,
        .expected_metadata_generation = 2,
        .policy = {.preferred_residency = WeightResidencyState::COLD,
                   .migration_mode = WeightMigrationMode::PINNED},
    };
    const auto pinned = service.UpdateWeightPolicy(request);
    ASSERT_TRUE(pinned);
    ASSERT_TRUE(pinned->operation_id.has_value());
    EXPECT_EQ(previous_time, pinned->updated_at_ms);
    const auto pending = ExportWeightMetadata(service);
    const auto retry = service.UpdateWeightPolicy(request);
    EXPECT_TRUE(retry.has_value());
    if (retry) {
        EXPECT_EQ(*pinned, *retry);
    }
    EXPECT_EQ(pending, ExportWeightMetadata(service));
    service.StopBatchOpLogWriter();

    StandbyMetadataStore standby;
    ASSERT_TRUE(standby.RestoreWeightMetadata(baseline));
    OpLogApplier applier(&standby, cluster_id);
    OpLogBatchStandbyReader reader(cluster_id, *backend, applier);
    const auto replayed = reader.PollOnce();
    ASSERT_EQ(ErrorCode::OK, replayed.error);
    EXPECT_EQ(1u, replayed.applied_entries);
    EXPECT_EQ(2u, applier.GetExpectedSequenceId());
    const auto snapshot = standby.SnapshotWeightMetadata();
    EXPECT_EQ(pending, snapshot);
    MasterService restored;
    ASSERT_TRUE(restored.RestoreFromStandbySnapshot(
        {}, replayed.durable_prefix.last_seq, {}, snapshot));
    const auto recovered = restored.GetWeightRevision({.identity = identity});
    ASSERT_TRUE(recovered);
    EXPECT_EQ(*pinned, recovered->metadata);
    const auto operation =
        restored.QueryWeightOperation({.operation_id = *pinned->operation_id});
    ASSERT_TRUE(operation);
    EXPECT_EQ(previous_time, operation->started_at_ms);
    EXPECT_EQ(previous_time, operation->updated_at_ms);
    EXPECT_EQ(WeightResidencyState::COLD, operation->target_residency);
    EXPECT_EQ(pinned->metadata_generation,
              operation->fenced_metadata_generation);
}

TEST_F(MasterServiceHATest,
       WeightOperationReplayRestoresActiveAndCompletedState) {
    const std::string cluster_id = "weight_operation_replay_restore";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_weight_management_oplog_capability_confirmed(true)
                      .set_cluster_id(cluster_id)
                      // UnmountSegment below queues one stale-handle cleanup
                      // per object plus SEGMENT_UNMOUNT back to back, before
                      // the writer thread can take the previous entry. With
                      // a single slot those Reserve() calls race the writer
                      // and fail with TASK_PENDING_LIMIT_EXCEEDED.
                      .set_oplog_batch_max_entries(16)
                      .build();
    MasterService service(config);
    auto* writer = InstallGatedWriter(service, backend);
    ASSERT_NE(nullptr, writer);
    const auto segment = PrepareSimpleSegment(service);
    ASSERT_TRUE(writer->RunCallbacksThrough(1));
    const WeightRevisionIdentity identity{
        .tenant_id = "default",
        .name_space = "production",
        .resource_id = "replay",
        .revision = "step-100",
        .weight_generation = 7,
    };
    const auto importing = service.BeginWeightImport({
        .identity = identity,
        .payload_group_id = {},
        .expected_payload_count = 1,
        .expected_logical_bytes = 1024,
        .policy =
            WeightStoragePolicy{
                .preferred_residency = WeightResidencyState::HOT,
                .migration_mode = WeightMigrationMode::MANUAL},
        .affinity_summary =
            {.affinity_count = 1,
             .affinity_digest = ComputeWeightAffinityMappingSha256(
                 {{"operation-replay-payload", 1024, "affinity-a"}})},
    });
    ASSERT_TRUE(importing);
    const std::string payload_key = "operation-replay-payload";
    const auto manifest_key = MakeWeightManifestKey(identity);
    ReplicateConfig replicate;
    replicate.replica_num = 1;
    replicate.with_hard_pin = true;
    replicate.group_ids =
        std::vector<std::string>{importing->manifest.payload_group_id};
    uint64_t put_sequence = 3;
    for (const auto& key : {payload_key, manifest_key}) {
        replicate.data_type = key == payload_key ? ObjectDataType::WEIGHT
                                                 : ObjectDataType::METADATA;
        if (key == payload_key) {
            replicate.residency_affinity_ids =
                std::vector<std::string>{"affinity-a"};
        } else {
            replicate.residency_affinity_ids.reset();
        }
        ASSERT_TRUE(
            PutStartWithGrant(service, segment.client_id, key, kDefaultTenant,
                              key == payload_key ? 1024 : 128, replicate));
        ASSERT_TRUE(PutEndWithGrant(service, segment.client_id, key,
                                    kDefaultTenant, ReplicaType::MEMORY));
        // PutEnd returns before durability; wait for this entry to land.
        ASSERT_TRUE(writer->RunCallbacksThrough(put_sequence++));
    }
    const auto ready = service.CommitWeightImport({
        .identity = identity,
        .expected_metadata_generation = importing->metadata_generation,
        .manifest =
            {
                .manifest_key = manifest_key,
                .manifest_sha256 = std::string(64, 'a'),
                .payload_group_id = importing->manifest.payload_group_id,
                .payload_keys_sha256 =
                    ComputeWeightPayloadKeysSha256({payload_key}),
                .payload_count = 1,
                .logical_bytes = 1024,
            },
    });
    ASSERT_TRUE(ready);
    const auto before_policy = ExportWeightMetadata(service);
    const UpdateWeightPolicyRequest pinned_request{
        .identity = identity,
        .expected_metadata_generation = ready->metadata_generation,
        .policy = {.preferred_residency = WeightResidencyState::COLD,
                   .migration_mode = WeightMigrationMode::PINNED},
    };
    writer->RejectNextCommit();
    const auto rejected = service.UpdateWeightPolicy(pinned_request);
    ASSERT_FALSE(rejected);
    EXPECT_EQ(WeightManagementError::DURABILITY_FAILED, rejected.error());
    const auto after_rejection = ExportWeightMetadata(service);
    EXPECT_EQ(before_policy.schema_version, after_rejection.schema_version);
    EXPECT_EQ(before_policy.metadata, after_rejection.metadata);
    EXPECT_EQ(before_policy.leases, after_rejection.leases);
    EXPECT_EQ(before_policy.operations, after_rejection.operations);
    EXPECT_EQ(before_policy.next_lease_id, after_rejection.next_lease_id);
    EXPECT_GT(after_rejection.next_operation_id,
              before_policy.next_operation_id);
    const auto unpublished = service.QueryWeightOperation(
        {.operation_id = before_policy.next_operation_id});
    ASSERT_FALSE(unpublished);
    EXPECT_EQ(WeightManagementError::NOT_FOUND, unpublished.error());

    auto satisfied_request = pinned_request;
    satisfied_request.policy.preferred_residency = WeightResidencyState::HOT;
    const auto pinned = service.UpdateWeightPolicy(satisfied_request);
    ASSERT_TRUE(pinned);
    EXPECT_FALSE(pinned->operation_id);
    {
        StandbyMetadataStore policy_standby;
        OpLogApplier policy_applier(&policy_standby, cluster_id);
        OpLogBatchStandbyReader policy_reader(cluster_id, *backend,
                                              policy_applier);
        const auto replayed = policy_reader.PollOnce();
        ASSERT_EQ(ErrorCode::OK, replayed.error);
        ASSERT_TRUE(replayed.durable_prefix_present);
        const auto snapshot = policy_standby.SnapshotWeightMetadata();
        const auto published = ExportWeightMetadata(service);
        EXPECT_EQ(published.schema_version, snapshot.schema_version);
        EXPECT_EQ(published.metadata, snapshot.metadata);
        EXPECT_EQ(published.leases, snapshot.leases);
        EXPECT_EQ(published.operations, snapshot.operations);
        EXPECT_EQ(published.next_lease_id, snapshot.next_lease_id);
        // OpLog replay does not reproduce IDs reserved by rejected mutations.
        EXPECT_EQ(before_policy.next_operation_id, snapshot.next_operation_id);
        MasterService restored;
        ASSERT_TRUE(restored.RestoreFromStandbySnapshot(
            {}, replayed.durable_prefix.last_seq, {}, snapshot));
        const auto recovered =
            restored.GetWeightRevision({.identity = identity});
        ASSERT_TRUE(recovered);
        EXPECT_EQ(*pinned, recovered->metadata);
    }
    const auto pinned_snapshot = ExportWeightMetadata(service);
    const auto blocked = service.StartWeightResidencyOperation({
        .identity = identity,
        .expected_metadata_generation = pinned->metadata_generation,
        .target_residency = WeightResidencyState::COLD,
    });
    ASSERT_FALSE(blocked);
    EXPECT_EQ(WeightManagementError::POLICY_UNSATISFIABLE, blocked.error());
    EXPECT_EQ(pinned_snapshot, ExportWeightMetadata(service));
    const auto manual = service.UpdateWeightPolicy({
        .identity = identity,
        .expected_metadata_generation = pinned->metadata_generation,
        .policy = {.preferred_residency = WeightResidencyState::HOT,
                   .migration_mode = WeightMigrationMode::MANUAL},
    });
    ASSERT_TRUE(manual);
    const auto active = service.StartWeightResidencyOperation({
        .identity = identity,
        .expected_metadata_generation = manual->metadata_generation,
        .target_residency = WeightResidencyState::HOT,
    });
    ASSERT_TRUE(active);
    StandbyMetadataStore standby;
    OpLogApplier applier(&standby, cluster_id);
    OpLogBatchStandbyReader reader(cluster_id, *backend, applier);
    const auto verify_restored =
        [&](const WeightResidencyOperation& operation) {
            const auto replayed = reader.PollOnce();
            ASSERT_EQ(ErrorCode::OK, replayed.error);
            ASSERT_TRUE(replayed.durable_prefix_present);
            EXPECT_EQ(replayed.durable_prefix.last_seq + 1,
                      applier.GetExpectedSequenceId());
            const auto snapshot = standby.SnapshotWeightMetadata();
            EXPECT_EQ(ExportWeightMetadata(service), snapshot);
            MasterService restored;
            ASSERT_TRUE(restored.RestoreFromStandbySnapshot(
                {}, replayed.durable_prefix.last_seq, {}, snapshot));
            EXPECT_EQ(snapshot, ExportWeightMetadata(restored));
            const auto queried = restored.QueryWeightOperation({
                .operation_id = operation.operation_id,
            });
            ASSERT_TRUE(queried);
            EXPECT_EQ(operation, *queried);
        };
    verify_restored(*active);
    const auto finished =
        service.ReconcileWeightRevision({.identity = identity});
    ASSERT_TRUE(finished);
    ASSERT_FALSE(finished->operation_id.has_value());
    const auto completed = service.QueryWeightOperation({
        .operation_id = active->operation_id,
    });
    ASSERT_TRUE(completed);
    ASSERT_EQ("completed", completed->message);
    verify_restored(*completed);

    const auto rehydrating = service.StartWeightResidencyOperation({
        .identity = identity,
        .expected_metadata_generation = finished->metadata_generation,
        .target_residency = WeightResidencyState::HOT,
    });
    ASSERT_TRUE(rehydrating);
    ASSERT_TRUE(service.UnmountSegment(segment.segment_id, segment.client_id));
    for (const auto& key : {payload_key, manifest_key}) {
        const auto readable = service.ExistKey(key, kDefaultTenant);
        ASSERT_TRUE(readable);
        ASSERT_FALSE(*readable);
    }
    const auto degraded =
        service.ReconcileWeightRevision({.identity = identity});
    ASSERT_TRUE(degraded);
    EXPECT_EQ(WeightAvailabilityState::DEGRADED, degraded->availability);
    EXPECT_EQ(WeightResidencyState::ABSENT, degraded->residency);
    EXPECT_TRUE(degraded->operation_id.has_value());
    EXPECT_EQ(rehydrating->operation_id, degraded->operation_id);
    EXPECT_EQ(rehydrating->fenced_metadata_generation + 1,
              degraded->metadata_generation);
    const auto pending = service.QueryWeightOperation({
        .operation_id = rehydrating->operation_id,
    });
    ASSERT_TRUE(pending);
    EXPECT_EQ(degraded->metadata_generation,
              pending->fenced_metadata_generation);
    EXPECT_NE("completed", pending->message);
    service.StopBatchOpLogWriter();
    verify_restored(*pending);
}

TEST_F(MasterServiceHATest, BatchPromotionDrainsMultipleChunksAndPreservesIds) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    const std::string endpoint = "batch_promotion_segment";

    auto first = MakeStandbyObject("batch_promotion_first", endpoint);
    first.metadata.replicas.front().id = 41;
    first.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    auto second = MakeStandbyObject("batch_promotion_second", endpoint);
    second.tenant_id = "batch-promotion-tenant";
    second.metadata.replicas.front().id = 42;
    second.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase + 4096;

    auto source = std::make_unique<StandbyMetadataStore>();
    ASSERT_TRUE(
        source->PutMetadata(first.tenant_id, first.key, first.metadata));
    ASSERT_TRUE(
        source->PutMetadata(second.tenant_id, second.key, second.metadata));
    BatchOpLogPromotionHandoff handoff;
    handoff.metadata_store = std::move(source);
    handoff.segments = {MakeStandbyMemorySegment(endpoint)};
    handoff.applied_cursor = {.batch_id = 7, .last_seq = 7};
    handoff.max_replica_id = 42;

    ASSERT_TRUE(service.RestoreFromBatchOpLogPromotion(std::move(handoff), 1)
                    .has_value());
    auto first_descriptors =
        ReplicaDescriptorsForTesting(service, kDefaultTenant, first.key);
    auto second_descriptors = ReplicaDescriptorsForTesting(
        service, TenantId(second.tenant_id), second.key);
    ASSERT_EQ(first_descriptors.size(), 1);
    ASSERT_EQ(second_descriptors.size(), 1);
    EXPECT_EQ(first_descriptors.front().id, 41);
    EXPECT_EQ(second_descriptors.front().id, 42);
}

TEST_F(MasterServiceHATest, RestoreFailureKeepsExistingState) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "standby_restore_existing_segment";
    auto existing = MakeStandbyObject("standby_restore_existing", endpoint);
    existing.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {existing}, 7, {MakeStandbyMemorySegment(endpoint)})
                    .has_value());
    const auto metric_after_restore =
        MasterMetricManager::instance().get_allocated_mem_size();

    auto invalid =
        MakeStandbyObject("standby_restore_invalid", "unknown_endpoint");
    auto result = service.RestoreFromStandbySnapshot(
        {invalid}, 7, {MakeStandbyMemorySegment(endpoint)});

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_restore_existing"),
              1);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_restore_invalid"),
              0);
    EXPECT_EQ(MasterMetricManager::instance().get_allocated_mem_size(),
              metric_after_restore);
    ASSERT_TRUE(service.ReMountSegment({MakeSegment(endpoint)}, generate_uuid())
                    .has_value());
}

TEST_F(MasterServiceHATest, RestoreRejectsDescriptorSizeMismatch) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "standby_descriptor_mismatch_segment";
    auto object = MakeStandbyObject("standby_descriptor_mismatch", endpoint);
    object.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.size_ = object.metadata.size + 1;

    auto result = service.RestoreFromStandbySnapshot(
        {object}, 7, {MakeStandbyMemorySegment(endpoint)});

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(MasterServiceHATest, RestoreRejectsOverlappingMemoryDescriptors) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());

    const std::string endpoint = "standby_retry_remount_segment";
    auto first = MakeStandbyObject("standby_overlap_first", endpoint);
    auto conflicting = MakeStandbyObject("standby_overlap_second", endpoint);
    first.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    conflicting.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    auto result = service.RestoreFromStandbySnapshot(
        {first, conflicting}, 7, {MakeStandbyMemorySegment(endpoint)});

    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_overlap_first"),
              0);
    EXPECT_EQ(ReplicaCountForTesting(service, kDefaultTenant,
                                     "standby_overlap_second"),
              0);
}

TEST_F(MasterServiceBatchRecordE2ETest,
       RemoveAcknowledgesOnlyAfterBatchRecordIsDurable) {
    const std::string cluster_id = "test_batch_record_e2e_remove_visibility";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_e2e_remove_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_e2e_remove_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_e2e_remove_segment");
    ReadBatchEventually(storage, 2, batch);

    backend->BlockTxn();
    auto remove_future = std::async(std::launch::async, [&] {
        return service.Remove(key, kDefaultTenant, /*force=*/true);
    });
    if (!backend->WaitForBlockedTxn()) {
        backend->AllowTxn();
        FAIL() << "REMOVE OpLog transaction did not reach the backend";
    }
    EXPECT_EQ(std::future_status::timeout,
              remove_future.wait_for(std::chrono::milliseconds(20)));
    EXPECT_FALSE(service.GetReplicaList(key, kDefaultTenant).has_value());
    DurablePrefix prefix;
    auto prefix_read = storage.ReadDurablePrefix(prefix);
    EXPECT_EQ(ErrorCode::OK, prefix_read);
    if (prefix_read == ErrorCode::OK) {
        EXPECT_EQ(2u, prefix.batch_id);
        EXPECT_EQ(2u, prefix.last_seq);
    }

    backend->AllowTxn();
    auto removed = remove_future.get();
    EXPECT_TRUE(removed.has_value());
    ReadBatchEventually(storage, 3, batch);
    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::REMOVE, batch.entries[0].op_type);
    EXPECT_EQ(key, batch.entries[0].object_key);
}

TEST_F(MasterServiceBatchRecordE2ETest,
       RemoveReturnsPersistenceErrorWhenDurableWaitTimesOut) {
    const std::string cluster_id = "test_batch_record_remove_timeout";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "remove_timeout_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    const std::string key = "remove_timeout_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "remove_timeout_segment");
    ReadBatchEventually(storage, 2, batch);

    backend->BlockTxn();
    MasterServiceTestPeer::SetOpLogDurableWaitTimeoutForTesting(
        service, std::chrono::milliseconds(50));
    auto removed = service.Remove(key, kDefaultTenant, /*force=*/true);
    MasterServiceTestPeer::SetOpLogDurableWaitTimeoutForTesting(
        service, std::chrono::seconds(30));
    ASSERT_FALSE(removed.has_value());
    EXPECT_EQ(ErrorCode::RPC_TIMEOUT, removed.error());

    backend->AllowTxn();
    ReadBatchEventually(storage, 3, batch);
}

TEST_F(MasterServiceHATest, PutEndAcknowledgesOnlyAfterBatchRecordDurable) {
    const std::string cluster_id = "test_batch_record_put_end_visible";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_put_visible_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    ReplicateConfig config;
    config.replica_num = 1;
    config.preferred_segments = {"batch_put_visible_segment"};
    const std::string key = "batch_put_visible_key";
    auto put_start = PutStartWithGrant(service, mounted.client_id, key,
                                       kDefaultTenant, 1024, config);
    ASSERT_TRUE(put_start.has_value());

    backend->BlockTxn();
    auto put_end = std::async(std::launch::async, [&] {
        return PutEndWithGrant(service, mounted.client_id, key, kDefaultTenant,
                               ReplicaType::MEMORY);
    });
    EXPECT_TRUE(backend->WaitForBlockedTxn());
    EXPECT_EQ(std::future_status::timeout,
              put_end.wait_for(std::chrono::milliseconds(20)));
    auto duplicate = PutStartWithGrant(service, mounted.client_id, key,
                                       kDefaultTenant, 1024, config);
    EXPECT_FALSE(duplicate.has_value());
    if (!duplicate) {
        EXPECT_EQ(ErrorCode::REPLICA_IS_NOT_READY, duplicate.error());
    }
    auto retry_end = std::async(std::launch::async, [&] {
        return PutEndWithGrant(service, mounted.client_id, key, kDefaultTenant,
                               ReplicaType::MEMORY);
    });
    EXPECT_EQ(std::future_status::timeout,
              retry_end.wait_for(std::chrono::milliseconds(20)));

    auto replicas = service.GetReplicaList(key, kDefaultTenant);
    EXPECT_TRUE(replicas.has_value());
    if (replicas.has_value()) {
        EXPECT_EQ(1u, replicas->replicas.size());
        if (!replicas->replicas.empty()) {
            EXPECT_TRUE(replicas->replicas.front().is_memory_replica());
        }
    }
    DurablePrefix prefix;
    auto prefix_read = storage.ReadDurablePrefix(prefix);
    EXPECT_EQ(ErrorCode::OK, prefix_read);
    if (prefix_read == ErrorCode::OK) {
        EXPECT_EQ(1u, prefix.batch_id);
        EXPECT_EQ(1u, prefix.last_seq);
    }

    backend->AllowTxn();
    EXPECT_TRUE(put_end.get().has_value());
    EXPECT_TRUE(retry_end.get().has_value());
    ReadBatchEventually(storage, 2, batch);
    duplicate = PutStartWithGrant(service, mounted.client_id, key,
                                  kDefaultTenant, 1024, config);
    ASSERT_FALSE(duplicate.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_ALREADY_EXISTS, duplicate.error());
}

TEST_F(MasterServiceHATest,
       UnfencedDiskRegistrationCannotCreateOrBlockPrimaryPut) {
    const std::string cluster_id = "test_disk_duplicate_put_durable";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));
    auto mounted = PrepareSimpleSegment(service, "disk_duplicate_put_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    backend->BlockTxn();
    Replica replica(mounted.client_id, 1024, "disk_duplicate_put_endpoint",
                    ReplicaStatus::COMPLETE);
    auto added = AddFencedDiskReplicaForTesting(service, mounted.client_id,
                                                "disk_duplicate_key",
                                                kDefaultTenant, replica);
    ASSERT_FALSE(added.has_value());
    EXPECT_EQ(added.error(), ErrorCode::OBJECT_NOT_FOUND);
    ReplicateConfig config;
    auto duplicate =
        PutStartWithGrant(service, mounted.client_id, "disk_duplicate_key",
                          kDefaultTenant, 1024, config);
    ASSERT_TRUE(duplicate.has_value());
    backend->AllowTxn();
    ASSERT_TRUE(PutEndWithGrant(service, mounted.client_id,
                                "disk_duplicate_key", kDefaultTenant,
                                ReplicaType::MEMORY));
    ReadBatchEventually(storage, 2, batch);
    duplicate =
        PutStartWithGrant(service, mounted.client_id, "disk_duplicate_key",
                          kDefaultTenant, 1024, config);
    ASSERT_FALSE(duplicate.has_value());
    EXPECT_EQ(ErrorCode::OBJECT_ALREADY_EXISTS, duplicate.error());
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    EXPECT_EQ(2u, prefix.last_seq);
}

TEST_F(MasterServiceHATest, PutEndEnqueueFailureDoesNotAcknowledgeRetries) {
    for (bool reject_commit : {false, true}) {
        SCOPED_TRACE(reject_commit ? "commit rejected" : "reservation full");
        const std::string cluster_id = "test_put_enqueue_failure";
        auto backend = std::make_shared<FakeBatchHaKvBackend>();
        auto service_config = MasterServiceConfig::builder()
                                  .set_enable_ha(true)
                                  .set_enable_oplog(true)
                                  .set_cluster_id(cluster_id)
                                  .set_oplog_batch_max_entries(1)
                                  .build();
        MasterService service(service_config);
        auto* writer = InstallRejectingWriter(service, backend);
        auto mounted = PrepareSimpleSegment(service, "put_enqueue_segment");
        OpLogBatchStorage storage(cluster_id, *backend);
        OpLogBatchRecord batch;
        ReadBatchEventually(storage, 1, batch);
        ReplicateConfig config;
        config.preferred_segments = {"put_enqueue_segment"};
        const std::string key = "put_enqueue_key";
        ASSERT_TRUE(PutStartWithGrant(service, mounted.client_id, key,
                                      kDefaultTenant, 1024, config)
                        .has_value());
        auto in_flight = PutStartWithGrant(service, mounted.client_id, key,
                                           kDefaultTenant, 1024, config);
        ASSERT_FALSE(in_flight.has_value());
        EXPECT_EQ(ErrorCode::REPLICA_IS_NOT_READY, in_flight.error());

        std::optional<OrderedOpLogWriter::Reservation> held_slot;
        const auto expected_error =
            reject_commit ? ErrorCode::INTERNAL_ERROR
                          : ErrorCode::TASK_PENDING_LIMIT_EXCEEDED;
        if (reject_commit) {
            writer->RejectCommitsWith(expected_error);
        } else {
            auto slot = ReserveBatchSlotForTesting(service);
            ASSERT_TRUE(slot.has_value());
            held_slot.emplace(std::move(*slot));
        }
        for (int retry = 0; retry < 2; ++retry) {
            auto end = PutEndWithGrant(service, mounted.client_id, key,
                                       kDefaultTenant, ReplicaType::MEMORY);
            ASSERT_FALSE(end.has_value());
            EXPECT_EQ(expected_error, end.error());
            // Enqueue failure must not publish COMPLETE replicas before the
            // OpLog writer accepts PUT_END.
            auto read = service.GetReplicaList(key, kDefaultTenant);
            ASSERT_FALSE(read.has_value());
            EXPECT_EQ(ErrorCode::REPLICA_IS_NOT_READY, read.error());
            auto start = PutStartWithGrant(service, mounted.client_id, key,
                                           kDefaultTenant, 1024, config);
            ASSERT_FALSE(start.has_value());
            EXPECT_EQ(ErrorCode::REPLICA_IS_NOT_READY, start.error());
        }
        DurablePrefix prefix;
        ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
        EXPECT_EQ(1u, prefix.last_seq);
        held_slot.reset();
        writer->RejectCommitsWith(ErrorCode::OK);

        // Once the writer recovers, retrying PutEnd atomically publishes the
        // object and appends PUT_END; PutStart then sees OBJECT_ALREADY_EXISTS.
        EXPECT_TRUE(PutEndWithGrant(service, mounted.client_id, key,
                                    kDefaultTenant, ReplicaType::MEMORY)
                        .has_value());
        ReadBatchEventually(storage, 2, batch);
        auto retry = PutStartWithGrant(service, mounted.client_id, key,
                                       kDefaultTenant, 1024, config);
        ASSERT_FALSE(retry.has_value());
        EXPECT_EQ(ErrorCode::OBJECT_ALREADY_EXISTS, retry.error());
        EXPECT_TRUE(PutEndWithGrant(service, mounted.client_id, key,
                                    kDefaultTenant, ReplicaType::MEMORY)
                        .has_value());
        ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
        EXPECT_EQ(2u, prefix.last_seq);
        ASSERT_EQ(1u, batch.entries.size());
        EXPECT_EQ(OpType::PUT_END, batch.entries[0].op_type);
        EXPECT_EQ(key, batch.entries[0].object_key);
        MetadataPayload payload;
        ASSERT_EQ(
            struct_pack::errc::ok,
            struct_pack::deserialize_to(payload, batch.entries[0].payload));
        ASSERT_EQ(1u, payload.replicas.size());
        EXPECT_EQ(ReplicaStatus::COMPLETE, payload.replicas[0].status);
    }
}

TEST_F(MasterServiceHATest, PutEndDurabilityTimeoutRemainsFencedOnRetry) {
    const std::string cluster_id = "test_put_durable_timeout";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));
    auto mounted = PrepareSimpleSegment(service, "put_timeout_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    ReplicateConfig config;
    config.preferred_segments = {"put_timeout_segment"};
    const std::string key = "put_timeout_key";
    ASSERT_TRUE(PutStartWithGrant(service, mounted.client_id, key,
                                  kDefaultTenant, 1024, config)
                    .has_value());
    backend->BlockTxn();
    MasterServiceTestPeer::SetOpLogDurableWaitTimeoutForTesting(
        service, std::chrono::milliseconds(50));
    for (int retry = 0; retry < 2; ++retry) {
        auto end = PutEndWithGrant(service, mounted.client_id, key,
                                   kDefaultTenant, ReplicaType::MEMORY);
        EXPECT_FALSE(end.has_value());
        if (!end) {
            EXPECT_EQ(ErrorCode::RPC_TIMEOUT, end.error());
        }
        auto start = PutStartWithGrant(service, mounted.client_id, key,
                                       kDefaultTenant, 1024, config);
        EXPECT_FALSE(start.has_value());
        if (!start) {
            EXPECT_EQ(ErrorCode::REPLICA_IS_NOT_READY, start.error());
        }
    }
    MasterServiceTestPeer::SetOpLogDurableWaitTimeoutForTesting(
        service, std::chrono::seconds(30));
    backend->AllowTxn();
    ReadBatchEventually(storage, 2, batch);
    EXPECT_TRUE(PutEndWithGrant(service, mounted.client_id, key, kDefaultTenant,
                                ReplicaType::MEMORY)
                    .has_value());
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    EXPECT_EQ(2u, prefix.last_seq);
}

TEST_F(MasterServiceHATest,
       BatchPutEndSharesDurabilityWaitAndKeepsPerObjectErrors) {
    for (bool timeout : {false, true}) {
        SCOPED_TRACE(timeout ? "durability timeout"
                             : "successful group commit");
        const std::string cluster_id = "test_batch_put_durable_ack";
        auto backend = std::make_shared<BlockingBatchHaKvBackend>();
        auto service_config = MasterServiceConfig::builder()
                                  .set_enable_ha(true)
                                  .set_enable_oplog(true)
                                  .set_cluster_id(cluster_id)
                                  .set_oplog_batch_max_entries(8)
                                  .build();
        MasterService service(service_config);
        ASSERT_EQ(ErrorCode::OK,
                  MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(
                      backend));
        auto mounted =
            PrepareSimpleSegment(service, "batch_put_durable_segment");
        OpLogBatchStorage storage(cluster_id, *backend);
        OpLogBatchRecord batch;
        ReadBatchEventually(storage, 1, batch);
        ReplicateConfig config;
        config.preferred_segments = {"batch_put_durable_segment"};
        for (const auto& key : {"batch_put_a", "batch_put_b"}) {
            ASSERT_TRUE(PutStartWithGrant(service, mounted.client_id, key,
                                          kDefaultTenant, 1024, config)
                            .has_value());
        }
        const std::vector<ObjectMeta> objects = {{"batch_put_a", std::nullopt},
                                                 {"missing", std::nullopt},
                                                 {"batch_put_b", std::nullopt}};
        if (timeout) {
            MasterServiceTestPeer::SetOpLogDurableWaitTimeoutForTesting(
                service, std::chrono::milliseconds(50));
        }
        backend->BlockTxn();
        auto future = std::async(std::launch::async, [&] {
            return BatchPutEndWithGrant(service, mounted.client_id, objects,
                                        kDefaultTenant, ReplicaType::MEMORY);
        });
        EXPECT_TRUE(backend->WaitForBlockedTxn());
        bool second_published = false;
        for (int i = 0; i < 200; ++i) {
            second_published =
                service.GetReplicaList("batch_put_b", kDefaultTenant)
                    .has_value();
            if (second_published) break;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        // The second key must be enqueued while the first one's commit is
        // blocked. Serial PutEnd calls would wait on the first key here.
        EXPECT_TRUE(second_published);
        if (timeout) {
            EXPECT_EQ(std::future_status::ready,
                      future.wait_for(std::chrono::seconds(1)));
        } else {
            EXPECT_EQ(std::future_status::timeout,
                      future.wait_for(std::chrono::milliseconds(20)));
            backend->AllowTxn();
        }
        // Always release the backend, including on an assertion failure.
        if (future.wait_for(std::chrono::milliseconds(0)) !=
            std::future_status::ready) {
            backend->AllowTxn();
        }
        auto results = future.get();
        MasterServiceTestPeer::SetOpLogDurableWaitTimeoutForTesting(
            service, std::chrono::seconds(30));
        backend->AllowTxn();
        ASSERT_EQ(3u, results.size());
        ASSERT_FALSE(results[1].has_value());
        EXPECT_EQ(ErrorCode::OBJECT_NOT_FOUND, results[1].error());
        for (size_t i : {0u, 2u}) {
            EXPECT_EQ(!timeout, results[i].has_value());
            if (timeout && !results[i]) {
                EXPECT_EQ(ErrorCode::RPC_TIMEOUT, results[i].error());
            }
        }
        EXPECT_TRUE(MasterServiceTestPeer::OrderedOplogWriter(service)
                        ->WaitUntilDurable(3, std::chrono::seconds(1)));
        // Reissuing the batch waits on the already queued sequences. It must
        // not allocate additional log records for these completed objects.
        auto retries =
            BatchPutEndWithGrant(service, mounted.client_id, objects,
                                 kDefaultTenant, ReplicaType::MEMORY);
        ASSERT_EQ(3u, retries.size());
        EXPECT_TRUE(retries[0].has_value());
        EXPECT_TRUE(retries[2].has_value());
        DurablePrefix prefix;
        ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
        EXPECT_EQ(3u, prefix.last_seq);
    }
}

TEST_F(MasterServiceHATest, InPlaceUpsertRequiresANewDurablePutRecord) {
    const std::string cluster_id = "test_upsert_durable_generation";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(1)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));
    auto mounted = PrepareSimpleSegment(service, "upsert_durable_segment");
    const std::string key = "upsert_durable_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "upsert_durable_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 2, batch);
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    ReplicateConfig config;
    config.preferred_segments = {"upsert_durable_segment"};
    auto start = UpsertStartWithGrant(service, mounted.client_id, key,
                                      kDefaultTenant, 1024, config);
    ASSERT_TRUE(start.has_value());
    backend->BlockTxn();
    MasterServiceTestPeer::SetOpLogDurableWaitTimeoutForTesting(
        service, std::chrono::milliseconds(50));
    auto end = UpsertEndWithGrant(service, mounted.client_id, key,
                                  kDefaultTenant, ReplicaType::MEMORY);
    MasterServiceTestPeer::SetOpLogDurableWaitTimeoutForTesting(
        service, std::chrono::seconds(30));
    EXPECT_FALSE(end.has_value());
    if (!end) {
        EXPECT_EQ(ErrorCode::RPC_TIMEOUT, end.error());
    }
    auto duplicate = PutStartWithGrant(service, mounted.client_id, key,
                                       kDefaultTenant, 1024, config);
    EXPECT_FALSE(duplicate.has_value());
    if (!duplicate) {
        EXPECT_EQ(ErrorCode::REPLICA_IS_NOT_READY, duplicate.error());
    }
    backend->AllowTxn();
    ReadBatchEventually(storage, 4, batch);
    EXPECT_TRUE(UpsertEndWithGrant(service, mounted.client_id, key,
                                   kDefaultTenant, ReplicaType::MEMORY)
                    .has_value());
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    EXPECT_EQ(4u, prefix.last_seq);
}

TEST_F(MasterServiceHATest, PutEndFailsClosedWithoutAcceptingWriter) {
    for (bool missing_writer : {false, true}) {
        SCOPED_TRACE(missing_writer ? "missing writer" : "stopped writer");
        auto backend = std::make_shared<FakeBatchHaKvBackend>();
        auto service_config = MasterServiceConfig::builder()
                                  .set_enable_ha(true)
                                  .set_enable_oplog(true)
                                  .set_cluster_id("test_put_writer_unavailable")
                                  .set_oplog_batch_max_entries(1)
                                  .build();
        MasterService service(service_config);
        ASSERT_EQ(ErrorCode::OK,
                  MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(
                      backend));
        auto mounted = PrepareSimpleSegment(service, "put_unavailable_segment");
        ReplicateConfig config;
        config.preferred_segments = {"put_unavailable_segment"};
        const std::string key = "put_unavailable_key";
        ASSERT_TRUE(PutStartWithGrant(service, mounted.client_id, key,
                                      kDefaultTenant, 1024, config)
                        .has_value());
        auto& writer = MasterServiceTestPeer::OrderedOplogWriter(service);
        writer->Stop();
        if (missing_writer) writer.reset();
        for (int retry = 0; retry < 2; ++retry) {
            auto end = PutEndWithGrant(service, mounted.client_id, key,
                                       kDefaultTenant, ReplicaType::MEMORY);
            ASSERT_FALSE(end.has_value());
            EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, end.error());
            auto start = PutStartWithGrant(service, mounted.client_id, key,
                                           kDefaultTenant, 1024, config);
            ASSERT_FALSE(start.has_value());
            EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, start.error());
        }
    }
}

TEST_F(MasterServiceHATest,
       MatchingGenerationRestorationWritesBatchRecordOpLog) {
    const std::string cluster_id = "test_batch_record_offload_cluster";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_offload_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ErrorCode read_err = ErrorCode::ETCD_KEY_NOT_EXIST;
    for (int i = 0; i < 50; ++i) {
        read_err = storage.ReadBatch(1, batch);
        if (read_err == ErrorCode::OK) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_EQ(ErrorCode::OK, read_err);

    const std::string key = "batch_offload_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_offload_segment");
    for (int i = 0; i < 50; ++i) {
        read_err = storage.ReadBatch(2, batch);
        if (read_err == ErrorCode::OK) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_EQ(ErrorCode::OK, read_err);

    auto task = RestorationTaskForTesting(service, key, 1024);
    StorageObjectMetadata metadata;
    metadata.data_size = 1024;
    metadata.transport_endpoint = "local_disk_endpoint";
    ASSERT_TRUE(
        service.NotifyOffloadSuccess(mounted.client_id, {task}, {metadata})
            .has_value());
    auto replicas = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_TRUE(replicas.has_value());
    bool has_local_disk = false;
    for (const auto& replica : replicas->replicas) {
        has_local_disk = has_local_disk || replica.is_local_disk_replica();
    }
    EXPECT_TRUE(has_local_disk);

    for (int i = 0; i < 50; ++i) {
        read_err = storage.ReadBatch(3, batch);
        if (read_err == ErrorCode::OK) {
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    ASSERT_EQ(ErrorCode::OK, read_err);
    ASSERT_EQ(1u, batch.entries.size());
    EXPECT_EQ(OpType::PUT_END, batch.entries[0].op_type);
    EXPECT_EQ(kDefaultTenant.value(), batch.entries[0].tenant_id);
    EXPECT_EQ(key, batch.entries[0].object_key);
    EXPECT_EQ(3u, batch.entries[0].sequence_id);
    EXPECT_FALSE(batch.entries[0].payload.empty());
}

TEST_F(MasterServiceHATest,
       MatchingGenerationRestorationVisibleBeforeBatchRecordDurable) {
    const std::string cluster_id = "test_batch_record_offload_visible";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto service_config = MasterServiceConfig::builder()
                              .set_default_kv_lease_ttl(50)
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster_id)
                              .set_oplog_batch_max_entries(1)
                              .build();
    MasterService service(service_config);
    ASSERT_EQ(
        ErrorCode::OK,
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend));

    auto mounted = PrepareSimpleSegment(service, "batch_offload_visible_seg");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);

    const std::string key = "batch_offload_visible_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "batch_offload_visible_seg");
    ReadBatchEventually(storage, 2, batch);

    auto task = RestorationTaskForTesting(service, key, 1024);
    StorageObjectMetadata metadata;
    metadata.data_size = 1024;
    metadata.transport_endpoint = "local_disk_visible_endpoint";

    backend->BlockTxn();
    auto offload =
        service.NotifyOffloadSuccess(mounted.client_id, {task}, {metadata});
    EXPECT_TRUE(offload.has_value());

    auto replicas = service.GetReplicaList(key, kDefaultTenant);
    EXPECT_TRUE(replicas.has_value());
    if (replicas.has_value()) {
        bool has_local_disk = false;
        for (const auto& replica : replicas->replicas) {
            has_local_disk = has_local_disk || replica.is_local_disk_replica();
        }
        EXPECT_TRUE(has_local_disk);
    }
    DurablePrefix prefix;
    auto prefix_read = storage.ReadDurablePrefix(prefix);
    EXPECT_EQ(ErrorCode::OK, prefix_read);
    if (prefix_read == ErrorCode::OK) {
        EXPECT_EQ(2u, prefix.batch_id);
        EXPECT_EQ(2u, prefix.last_seq);
    }

    backend->AllowTxn();
    ReadBatchEventually(storage, 3, batch);
}

TEST_F(MasterServiceHATest, ReinsertAfterAcknowledgedBatchRemove) {
    const std::string cluster_id = "test_reinsert_after_acknowledged_remove";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_cluster_id(cluster_id)
                      .set_oplog_batch_max_entries(1)
                      .build();
    MasterService service(config);
    auto* writer = InstallGatedWriter(service, backend);
    auto mounted = PrepareSimpleSegment(service, "reinsert_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    const std::string key = "reinsert_key";
    PutObjectOnSegment(service, mounted.client_id, key, "reinsert_segment");
    ReadBatchEventually(storage, 2, batch);
    ASSERT_TRUE(writer->PauseCallbacksAfter(batch.last_seq));

    auto removed = std::async(std::launch::async, [&] {
        return service.BatchRemove({key}, kDefaultTenant, true);
    });
    ReadBatchEventually(storage, 3, batch);
    EXPECT_EQ(std::future_status::timeout,
              removed.wait_for(std::chrono::milliseconds(20)));
    EXPECT_FALSE(service.GetReplicaList(key, kDefaultTenant).has_value());
    EXPECT_TRUE(writer->RunCallbacksThrough(batch.last_seq));
    auto result = removed.get();
    ASSERT_EQ(1u, result.size());
    ASSERT_TRUE(result[0].has_value());
    ReplicateConfig replication;
    replication.replica_num = 1;
    auto reinsert = PutStartWithGrant(service, mounted.client_id, key,
                                      kDefaultTenant, 1024, replication);
    ASSERT_TRUE(reinsert.has_value()) << toString(reinsert.error());
    ASSERT_TRUE(PutEndWithGrant(service, mounted.client_id, key, kDefaultTenant,
                                ReplicaType::MEMORY)
                    .has_value());
    EXPECT_TRUE(service.GetReplicaList(key, kDefaultTenant).has_value());
}

TEST_F(MasterServiceHATest,
       OffloadOnEvictPinsSourceBeforeWalAndReplaysRemainingMemory) {
    const std::string cluster_id = "on_evict_pinned_wal";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_enable_offload(true)
                      .set_cluster_id(cluster_id)
                      .set_oplog_batch_max_entries(1)
                      .set_eviction_ratio(0.0)
                      .build();
    config.offload_config.offload_on_evict = true;
    MasterService service(config);
    ASSERT_EQ(
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend),
        ErrorCode::OK);
    auto first = PrepareSimpleSegment(service, "on_evict_first");
    auto second = PrepareSimpleSegment(
        service, "on_evict_second", kDefaultSegmentBase + kDefaultSegmentSize);
    ASSERT_TRUE(service.MountLocalDiskSegment(first.client_id, true));
    ASSERT_TRUE(service.MountLocalDiskSegment(second.client_id, true));
    OpLogBatchStorage prepared_storage(cluster_id, *backend);
    OpLogBatchRecord prepared_batch;
    ReadBatchEventually(prepared_storage, 2, prepared_batch);
    ASSERT_TRUE(
        MasterServiceTestPeer::OrderedOplogWriter(service)->WaitUntilFinalized(
            prepared_batch.last_seq, std::chrono::seconds(2)));
    const std::string key = "on_evict_key";
    PutTwoMemoryReplicas(service, first.client_id, key,
                         {"on_evict_first", "on_evict_second"});
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 3, batch);
    EXPECT_EQ(InspectOffload(service, key).tasks, 0u);
    SetLeaseDeadlineForTesting(service, kDefaultTenant, key, {});
    MasterServiceTestPeer(service).RunBatchEvictForTesting(1.0, 1.0);
    ReadBatchEventually(storage, 4, batch);
    ASSERT_EQ(batch.entries.size(), 1u);
    EXPECT_EQ(batch.entries[0].op_type, OpType::PUT_END);
    ASSERT_TRUE(
        MasterServiceTestPeer::OrderedOplogWriter(service)->WaitUntilFinalized(
            batch.entries[0].sequence_id, std::chrono::seconds(1)));
    auto state = InspectOffload(service, key);
    EXPECT_EQ(state.tasks, 1u);
    EXPECT_EQ(state.memory_refs, 1u);
    EXPECT_EQ(state.completed_memory, 1u);
    EXPECT_EQ(state.removed_memory, 0u);
    auto one = service.OffloadObjectHeartbeat(first.client_id, true);
    auto two = service.OffloadObjectHeartbeat(second.client_id, true);
    ASSERT_TRUE(one && two);
    ASSERT_EQ(one->size() + two->size(), 1u);
    EXPECT_EQ((one->empty() ? two->front() : one->front()).key, key);
    MockMetadataStore standby;
    ReplayThrough(storage, 4, standby, cluster_id);
    auto replayed = standby.GetMetadata(kDefaultTenant.value(), key);
    ASSERT_TRUE(replayed);
    ASSERT_EQ(replayed->replicas.size(), 1u);
    EXPECT_TRUE(replayed->replicas.front().is_memory_replica());
}

TEST_F(MasterServiceHATest,
       OffloadOnEvictWalFailureKeepsOneTaskAndPinUntilNack) {
    const std::string cluster_id = "on_evict_rejected_wal";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_enable_offload(true)
                      .set_cluster_id(cluster_id)
                      .set_oplog_batch_max_entries(1)
                      .set_eviction_ratio(0.0)
                      .build();
    config.offload_config.offload_on_evict = true;
    MasterService service(config);
    auto* writer = InstallRejectingWriter(service, backend);
    auto first = PrepareSimpleSegment(service, "on_evict_reject_first");
    auto second =
        PrepareSimpleSegment(service, "on_evict_reject_second",
                             kDefaultSegmentBase + kDefaultSegmentSize);
    ASSERT_TRUE(service.MountLocalDiskSegment(first.client_id, true));
    ASSERT_TRUE(service.MountLocalDiskSegment(second.client_id, true));
    OpLogBatchStorage prepared_storage(cluster_id, *backend);
    OpLogBatchRecord prepared_batch;
    ReadBatchEventually(prepared_storage, 2, prepared_batch);
    ASSERT_TRUE(
        MasterServiceTestPeer::OrderedOplogWriter(service)->WaitUntilFinalized(
            prepared_batch.last_seq, std::chrono::seconds(2)));
    const std::string key = "on_evict_reject_key";
    PutTwoMemoryReplicas(service, first.client_id, key,
                         {"on_evict_reject_first", "on_evict_reject_second"});
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 3, batch);
    writer->RejectCommitsWith(ErrorCode::PERSISTENT_FAIL);
    for (int pass = 0; pass < 2; ++pass) {
        SetLeaseDeadlineForTesting(service, kDefaultTenant, key, {});
        MasterServiceTestPeer(service).RunBatchEvictForTesting(1.0, 1.0);
        auto state = InspectOffload(service, key);
        EXPECT_EQ(state.tasks, 1u);
        EXPECT_EQ(state.memory_refs, 1u);
        EXPECT_EQ(state.completed_memory, 2u);
        EXPECT_EQ(state.removed_memory, 0u);
    }
    EXPECT_EQ(writer->rejected_commits(), 2u);
    auto one = service.OffloadObjectHeartbeat(first.client_id, true);
    auto two = service.OffloadObjectHeartbeat(second.client_id, true);
    ASSERT_TRUE(one && two);
    ASSERT_EQ(one->size() + two->size(), 1u);
    const UUID owner = one->empty() ? second.client_id : first.client_id;
    const auto tasks = one->empty() ? *two : *one;
    StorageObjectMetadata nack;
    nack.data_size = -1;
    ASSERT_TRUE(service.NotifyOffloadSuccess(owner, tasks, {nack}));
    ASSERT_TRUE(service.NotifyOffloadSuccess(owner, tasks, {nack}));
    EXPECT_EQ(InspectOffload(service, key).tasks, 0u);
    EXPECT_EQ(InspectOffload(service, key).memory_refs, 0u);
    EXPECT_EQ(InspectOffload(service, key).completed_memory, 2u);
    EXPECT_EQ(storage.ReadBatch(4, batch), ErrorCode::ETCD_KEY_NOT_EXIST);
}

TEST_F(MasterServiceHATest,
       RealOffloadTaskCompletionWalReplaysAndDuplicateUpdatesLiveEndpoint) {
    const std::string cluster_id = "real_offload_completion";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_enable_offload(true)
                      .set_cluster_id(cluster_id)
                      .set_oplog_batch_max_entries(1)
                      .set_eviction_ratio(0.0)
                      .build();
    MasterService service(config);
    ASSERT_EQ(
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend),
        ErrorCode::OK);
    auto mounted = PrepareSimpleSegment(service, "real_offload_segment");
    ASSERT_TRUE(service.MountLocalDiskSegment(mounted.client_id, true));
    const std::string key = "real_offload_key";
    PutObjectOnSegment(service, mounted.client_id, key, "real_offload_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 2, batch);
    EXPECT_EQ(InspectOffload(service, key).tasks, 1u);
    EXPECT_EQ(InspectOffload(service, key).memory_refs, 1u);
    auto tasks = service.OffloadObjectHeartbeat(mounted.client_id, true);
    ASSERT_TRUE(tasks);
    ASSERT_EQ(tasks->size(), 1u);
    ASSERT_FALSE(tasks->front().object_generation.value_or("").empty());
    ASSERT_FALSE(tasks->front().task_id.value_or("").empty());
    const auto generation = tasks->front().object_generation.value_or("");
    StorageObjectMetadata metadata;
    metadata.data_size = 1024;
    metadata.transport_endpoint = "disk_first_endpoint";
    ASSERT_TRUE(
        service.NotifyOffloadSuccess(mounted.client_id, *tasks, {metadata}));
    ReadBatchEventually(storage, 3, batch);
    EXPECT_EQ(InspectOffload(service, key).tasks, 0u);
    EXPECT_EQ(InspectOffload(service, key).memory_refs, 0u);
    EXPECT_EQ(InspectOffload(service, key).completed_disk, 1u);
    EXPECT_EQ(MasterServiceTestPeer::LocalSsdManager(service)
                  .GetUsage(mounted.client_id)
                  ->used_bytes,
              1024);
    metadata.transport_endpoint = "disk_updated_endpoint";
    ASSERT_TRUE(
        service.NotifyOffloadSuccess(mounted.client_id, *tasks, {metadata}));
    ReadBatchEventually(storage, 4, batch);
    EXPECT_EQ(InspectOffload(service, key).endpoints,
              std::vector<std::string>{metadata.transport_endpoint});
    EXPECT_EQ(InspectOffload(service, key).memory_refs, 0u);
    EXPECT_EQ(MasterServiceTestPeer::LocalSsdManager(service)
                  .GetUsage(mounted.client_id)
                  ->used_bytes,
              1024);
    MockMetadataStore standby;
    ReplayThrough(storage, 4, standby, cluster_id);
    auto replayed = standby.GetMetadata(kDefaultTenant.value(), key);
    ASSERT_TRUE(replayed);
    EXPECT_EQ(replayed->object_generation.value_or(""), generation);
    ASSERT_EQ(replayed->replicas.size(), 2u);
    size_t disk_count = 0;
    for (const auto& replica : replayed->replicas) {
        if (replica.is_local_disk_replica()) {
            ++disk_count;
            EXPECT_EQ(
                replica.get_local_disk_descriptor().object_generation.value_or(
                    ""),
                generation);
            EXPECT_EQ(
                replica.get_local_disk_descriptor().storage_key.value_or(""),
                MakeOffloadStorageKey(key, generation));
            EXPECT_EQ(replica.get_local_disk_descriptor().transport_endpoint,
                      metadata.transport_endpoint);
        }
    }
    EXPECT_EQ(disk_count, 1u);
}

TEST_F(MasterServiceHATest,
       RealOffloadTaskCommitFailureKeepsSourceUntilRetryOrNack) {
    const std::string cluster_id = "real_offload_reject_completion";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_enable_offload(true)
                      .set_cluster_id(cluster_id)
                      .set_oplog_batch_max_entries(1)
                      .set_eviction_ratio(0.0)
                      .build();
    MasterService service(config);
    auto* writer = InstallRejectingWriter(service, backend);
    auto mounted = PrepareSimpleSegment(service, "real_offload_reject_segment");
    ASSERT_TRUE(service.MountLocalDiskSegment(mounted.client_id, true));
    const std::string key = "real_offload_reject_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "real_offload_reject_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 2, batch);
    auto tasks = service.OffloadObjectHeartbeat(mounted.client_id, true);
    ASSERT_TRUE(tasks);
    ASSERT_EQ(tasks->size(), 1u);
    StorageObjectMetadata metadata;
    metadata.data_size = 1024;
    metadata.transport_endpoint = "rejected_disk_endpoint";
    writer->RejectCommitsWith(ErrorCode::PERSISTENT_FAIL);
    auto failed =
        service.NotifyOffloadSuccess(mounted.client_id, *tasks, {metadata});
    ASSERT_FALSE(failed);
    EXPECT_EQ(failed.error(), ErrorCode::PERSISTENT_FAIL);
    EXPECT_EQ(InspectOffload(service, key).tasks, 1u);
    EXPECT_EQ(InspectOffload(service, key).memory_refs, 1u);
    EXPECT_EQ(InspectOffload(service, key).completed_disk, 0u);
    EXPECT_EQ(MasterServiceTestPeer::LocalSsdManager(service)
                  .GetUsage(mounted.client_id)
                  ->used_bytes,
              0);
    writer->RejectCommitsWith(ErrorCode::OK);
    ASSERT_TRUE(
        service.NotifyOffloadSuccess(mounted.client_id, *tasks, {metadata}));
    ReadBatchEventually(storage, 3, batch);
    EXPECT_EQ(InspectOffload(service, key).tasks, 0u);
    EXPECT_EQ(InspectOffload(service, key).memory_refs, 0u);
    EXPECT_EQ(InspectOffload(service, key).completed_disk, 1u);
    // A different real task can choose NACK after an enqueue failure instead.
    const std::string nacked = "real_offload_nack_key";
    PutObjectOnSegment(service, mounted.client_id, nacked,
                       "real_offload_reject_segment");
    ReadBatchEventually(storage, 4, batch);
    tasks = service.OffloadObjectHeartbeat(mounted.client_id, true);
    ASSERT_TRUE(tasks);
    ASSERT_EQ(tasks->size(), 1u);
    writer->RejectCommitsWith(ErrorCode::PERSISTENT_FAIL);
    EXPECT_FALSE(
        service.NotifyOffloadSuccess(mounted.client_id, *tasks, {metadata}));
    metadata.data_size = -1;
    ASSERT_TRUE(
        service.NotifyOffloadSuccess(mounted.client_id, *tasks, {metadata}));
    EXPECT_EQ(InspectOffload(service, nacked).tasks, 0u);
    EXPECT_EQ(InspectOffload(service, nacked).memory_refs, 0u);
    EXPECT_EQ(InspectOffload(service, nacked).completed_disk, 0u);
}

TEST_F(MasterServiceHATest,
       RealOffloadTaskCompletionRemainsVisibleBeforeWalDurable) {
    const std::string cluster_id = "real_offload_blocked_completion";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_enable_offload(true)
                      .set_cluster_id(cluster_id)
                      .set_oplog_batch_max_entries(1)
                      .set_eviction_ratio(0.0)
                      .build();
    MasterService service(config);
    ASSERT_EQ(
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend),
        ErrorCode::OK);
    auto mounted =
        PrepareSimpleSegment(service, "real_offload_blocked_segment");
    ASSERT_TRUE(service.MountLocalDiskSegment(mounted.client_id, true));
    const std::string key = "real_offload_blocked_key";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "real_offload_blocked_segment");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 2, batch);
    auto tasks = service.OffloadObjectHeartbeat(mounted.client_id, true);
    ASSERT_TRUE(tasks);
    ASSERT_EQ(tasks->size(), 1u);
    StorageObjectMetadata metadata;
    metadata.data_size = 1024;
    metadata.transport_endpoint = "blocked_disk_endpoint";
    backend->BlockTxn();
    const auto completion =
        service.NotifyOffloadSuccess(mounted.client_id, *tasks, {metadata});
    EXPECT_TRUE(completion);
    EXPECT_EQ(InspectOffload(service, key).completed_disk, 1u);
    EXPECT_EQ(InspectOffload(service, key).tasks, 0u);
    EXPECT_EQ(InspectOffload(service, key).memory_refs, 0u);
    DurablePrefix prefix;
    EXPECT_EQ(storage.ReadDurablePrefix(prefix), ErrorCode::OK);
    EXPECT_EQ(prefix.last_seq, 2u);
    backend->AllowTxn();
    ReadBatchEventually(storage, 3, batch);
}

TEST_F(MasterServiceHATest,
       RealOffloadAddsThisOwnerAlongsideAnotherDiskOwnerAndReplaysBoth) {
    const std::string cluster_id = "offload_multiple_disk_owners";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_enable_offload(true)
                      .set_cluster_id(cluster_id)
                      .set_oplog_batch_max_entries(1)
                      .set_eviction_ratio(0.0)
                      .build();
    MasterService service(config);
    ASSERT_EQ(
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend),
        ErrorCode::OK);
    auto first = PrepareSimpleSegment(service, "multi_owner_source");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    auto other =
        PrepareSimpleSegment(service, "multi_owner_other",
                             kDefaultSegmentBase + kDefaultSegmentSize);
    ReadBatchEventually(storage, 2, batch);
    ASSERT_TRUE(service.MountLocalDiskSegment(first.client_id, true));
    ASSERT_TRUE(service.MountLocalDiskSegment(other.client_id, true));
    const std::string key = "multi_owner_key";
    PutObjectOnSegment(service, first.client_id, key, "multi_owner_source");
    ReadBatchEventually(storage, 3, batch);
    auto tasks = service.OffloadObjectHeartbeat(first.client_id, true);
    ASSERT_TRUE(tasks);
    ASSERT_EQ(tasks->size(), 1u);
    Replica existing(other.client_id, 1024, "other_endpoint",
                     ReplicaStatus::COMPLETE);
    ASSERT_TRUE(AddFencedDiskReplicaForTesting(service, other.client_id, key,
                                               kDefaultTenant, existing));
    ReadBatchEventually(storage, 4, batch);
    StorageObjectMetadata metadata;
    metadata.data_size = 1024;
    metadata.transport_endpoint = "source_disk_endpoint";
    ASSERT_TRUE(
        service.NotifyOffloadSuccess(first.client_id, *tasks, {metadata}));
    ReadBatchEventually(storage, 5, batch);
    auto state = InspectOffload(service, key);
    EXPECT_EQ(state.tasks, 0u);
    EXPECT_EQ(state.memory_refs, 0u);
    EXPECT_EQ(state.completed_disk, 2u);
    std::sort(state.endpoints.begin(), state.endpoints.end());
    EXPECT_EQ(state.endpoints, (std::vector<std::string>{
                                   "other_endpoint", "source_disk_endpoint"}));
    EXPECT_EQ(MasterServiceTestPeer::LocalSsdManager(service)
                  .GetUsage(first.client_id)
                  ->used_bytes,
              1024);

    // No task remains: the regular registration path must update the live
    // descriptor for the same immutable record without changing its size.
    metadata.transport_endpoint = "source_disk_updated";
    metadata.data_size = 512;
    // A different size is a different content record, not an endpoint refresh.
    ASSERT_TRUE(
        service.NotifyOffloadSuccess(first.client_id, *tasks, {metadata}));
    EXPECT_EQ(MasterServiceTestPeer::LocalSsdManager(service)
                  .GetUsage(first.client_id)
                  ->used_bytes,
              1024);
    EXPECT_EQ(storage.ReadBatch(6, batch), ErrorCode::ETCD_KEY_NOT_EXIST);
    metadata.data_size = 1024;
    ASSERT_TRUE(
        service.NotifyOffloadSuccess(first.client_id, *tasks, {metadata}));
    ReadBatchEventually(storage, 6, batch);
    ASSERT_TRUE(
        service.NotifyOffloadSuccess(first.client_id, *tasks, {metadata}));
    EXPECT_EQ(MasterServiceTestPeer::LocalSsdManager(service)
                  .GetUsage(first.client_id)
                  ->used_bytes,
              1024);
    EXPECT_EQ(InspectOffload(service, key).completed_disk, 2u);
    MockMetadataStore standby;
    ReplayThrough(storage, 7, standby, cluster_id);
    auto replayed = standby.GetMetadata(kDefaultTenant.value(), key);
    ASSERT_TRUE(replayed);
    ASSERT_EQ(replayed->replicas.size(), 3u);
    size_t disks = 0;
    for (const auto& replica : replayed->replicas) {
        if (!replica.is_local_disk_replica()) continue;
        ++disks;
        const auto& disk = replica.get_local_disk_descriptor();
        if (disk.client_id == first.client_id) {
            EXPECT_EQ(disk.transport_endpoint, metadata.transport_endpoint);
            EXPECT_EQ(disk.object_size, 1024u);
        } else {
            EXPECT_EQ(disk.client_id, other.client_id);
            EXPECT_EQ(disk.transport_endpoint, "other_endpoint");
        }
    }
    EXPECT_EQ(disks, 2u);
}

TEST_F(MasterServiceHATest, DiskRegistrationFailsClosedWithoutWriter) {
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_enable_offload(true)
                      .set_cluster_id("disk_no_writer")
                      .set_oplog_batch_max_entries(1)
                      .set_eviction_ratio(0.0)
                      .build();
    MasterService service(config);
    ASSERT_EQ(
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend),
        ErrorCode::OK);
    auto mounted = PrepareSimpleSegment(service, "disk_no_writer_segment");
    ASSERT_TRUE(service.MountLocalDiskSegment(mounted.client_id, true));
    const std::string key = "disk_existing_no_writer";
    PutObjectOnSegment(service, mounted.client_id, key,
                       "disk_no_writer_segment");
    auto tasks = service.OffloadObjectHeartbeat(mounted.client_id, true);
    ASSERT_TRUE(tasks);
    ASSERT_EQ(tasks->size(), 1u);
    StorageObjectMetadata nack;
    nack.data_size = -1;
    ASSERT_TRUE(
        service.NotifyOffloadSuccess(mounted.client_id, *tasks, {nack}));
    auto& writer = MasterServiceTestPeer::OrderedOplogWriter(service);
    writer->Stop();
    writer.reset();
    StorageObjectMetadata metadata;
    metadata.data_size = 1024;
    metadata.transport_endpoint = "unlogged_disk";
    auto restoration = tasks->front();
    restoration.restoring = true;
    auto existing = service.NotifyOffloadSuccess(mounted.client_id,
                                                 {restoration}, {metadata});
    ASSERT_FALSE(existing);
    EXPECT_EQ(existing.error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(InspectOffload(service, key).completed_disk, 0u);
    OffloadTaskItem absent = tasks->front();
    absent.key = "disk_absent_no_writer";
    auto created =
        service.NotifyOffloadSuccess(mounted.client_id, {absent}, {metadata});
    ASSERT_TRUE(created);
    {
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service,
            MasterServiceTestPeer::ObjectIdentity{kDefaultTenant, absent.key});
        EXPECT_FALSE(accessor.Exists());
    }
    EXPECT_EQ(MasterServiceTestPeer::LocalSsdManager(service)
                  .GetUsage(mounted.client_id)
                  ->used_bytes,
              0);
}

TEST_F(MasterServiceHATest,
       LocalDiskUnmountRetriesAdmissionFailureAndPreservesOtherReplicas) {
    for (bool reject_commit : {false, true}) {
        SCOPED_TRACE(reject_commit ? "commit rejected" : "reservation full");
        const std::string cluster_id = "local_disk_unmount_retry";
        auto backend = std::make_shared<FakeBatchHaKvBackend>();
        auto config = MasterServiceConfig::builder()
                          .set_enable_ha(true)
                          .set_enable_oplog(true)
                          .set_enable_offload(true)
                          .set_cluster_id(cluster_id)
                          .set_oplog_batch_max_entries(1)
                          .set_eviction_ratio(0.0)
                          .build();
        config.offload_config.offload_on_evict = true;
        MasterService service(config);
        auto* writer = InstallRejectingWriter(service, backend);
        OpLogBatchStorage storage(cluster_id, *backend);
        OpLogBatchRecord batch;
        auto leaving = PrepareSimpleSegment(service, "unmount_leaving");
        ReadBatchEventually(storage, 1, batch);
        auto staying =
            PrepareSimpleSegment(service, "unmount_staying",
                                 kDefaultSegmentBase + kDefaultSegmentSize);
        ReadBatchEventually(storage, 2, batch);
        ASSERT_TRUE(service.MountLocalDiskSegment(leaving.client_id, false));
        ASSERT_TRUE(service.MountLocalDiskSegment(staying.client_id, false));
        const std::string key = "unmount_shared_key";
        PutObjectOnSegment(service, leaving.client_id, key, "unmount_leaving");
        ReadBatchEventually(storage, 3, batch);
        Replica first_disk(leaving.client_id, 1024, "leaving_disk",
                           ReplicaStatus::COMPLETE);
        ASSERT_TRUE(AddFencedDiskReplicaForTesting(
            service, leaving.client_id, key, kDefaultTenant, first_disk));
        ReadBatchEventually(storage, 4, batch);
        Replica second_disk(staying.client_id, 1024, "staying_disk",
                            ReplicaStatus::COMPLETE);
        ASSERT_TRUE(AddFencedDiskReplicaForTesting(
            service, staying.client_id, key, kDefaultTenant, second_disk));
        ReadBatchEventually(storage, 5, batch);
        SetLocalDiskUsedBytesForTesting(service, leaving.client_id, 1024);
        SetLocalDiskUsedBytesForTesting(service, staying.client_id, 1024);

        std::optional<OrderedOpLogWriter::Reservation> held_slot;
        const auto expected_error =
            reject_commit ? ErrorCode::PERSISTENT_FAIL
                          : ErrorCode::TASK_PENDING_LIMIT_EXCEEDED;
        if (reject_commit) {
            writer->RejectCommitsWith(expected_error);
        } else {
            auto slot = ReserveBatchSlotForTesting(service);
            ASSERT_TRUE(slot);
            held_slot.emplace(std::move(*slot));
        }
        for (int attempt = 0; attempt < 2; ++attempt) {
            const auto result =
                service.UnmountLocalDiskSegment(leaving.client_id);
            ASSERT_FALSE(result);
            EXPECT_EQ(result.error(), expected_error);
            EXPECT_TRUE(MasterServiceTestPeer::LocalSsdManager(service)
                            .GetUsage(leaving.client_id)
                            .has_value());
            EXPECT_TRUE(MasterServiceTestPeer::LocalSsdManager(service)
                            .GetUsage(staying.client_id)
                            .has_value());
            const auto usage =
                MasterServiceTestPeer::LocalSsdManager(service).GetUsage(
                    leaving.client_id);
            ASSERT_TRUE(usage);
            EXPECT_EQ(usage->used_bytes, 1024);
            auto visible = service.GetReplicaList(key, kDefaultTenant);
            ASSERT_TRUE(visible);
            ASSERT_EQ(visible->replicas.size(), 3u);
            // A rejected cleanup must cancel its REMOVED marks. Both disk
            // owners and the leaving client's independent MEMORY still serve.
            EXPECT_EQ(InspectOffload(service, key).completed_disk, 2u);
            EXPECT_EQ(InspectOffload(service, key).completed_memory, 1u);
        }
        held_slot.reset();
        writer->RejectCommitsWith(ErrorCode::OK);
        ASSERT_TRUE(service.UnmountLocalDiskSegment(leaving.client_id));
        EXPECT_FALSE(MasterServiceTestPeer::LocalSsdManager(service)
                         .GetUsage(leaving.client_id)
                         .has_value());
        EXPECT_TRUE(MasterServiceTestPeer::LocalSsdManager(service)
                        .GetUsage(staying.client_id)
                        .has_value());
        ASSERT_TRUE(service.UnmountLocalDiskSegment(leaving.client_id));
        auto visible = service.GetReplicaList(key, kDefaultTenant);
        ASSERT_TRUE(visible);
        ASSERT_EQ(visible->replicas.size(), 2u);
        size_t memory = 0;
        size_t disks = 0;
        for (const auto& replica : visible->replicas) {
            memory += replica.is_memory_replica();
            if (replica.is_local_disk_replica()) {
                ++disks;
                EXPECT_EQ(replica.get_local_disk_descriptor().client_id,
                          staying.client_id);
            }
        }
        EXPECT_EQ(memory, 1u);
        EXPECT_EQ(disks, 1u);
        ReadBatchEventually(storage, 6, batch);
        ASSERT_TRUE(writer->WaitUntilFinalized(batch.last_seq,
                                               std::chrono::seconds(1)));
        EXPECT_EQ(MasterServiceTestPeer::LocalSsdManager(service)
                      .GetUsage(staying.client_id)
                      ->used_bytes,
                  1024);
        MockMetadataStore standby;
        ReplayThrough(storage, 6, standby, cluster_id);
        auto replayed = standby.GetMetadata(kDefaultTenant.value(), key);
        ASSERT_TRUE(replayed);
        ASSERT_EQ(replayed->replicas.size(), 2u);
        for (const auto& replica : replayed->replicas) {
            if (replica.is_local_disk_replica()) {
                EXPECT_EQ(replica.get_local_disk_descriptor().client_id,
                          staying.client_id);
            }
        }
    }
}

TEST_F(MasterServiceHATest, LocalDiskUnmountRetriesAfterPartialAdmission) {
    const std::string cluster_id = "local_disk_unmount_partial";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_enable_offload(true)
                      .set_cluster_id(cluster_id)
                      .set_oplog_batch_max_entries(1)
                      .set_eviction_ratio(0.0)
                      .build();
    config.offload_config.offload_on_evict = true;
    MasterService service(config);
    auto* writer = InstallRejectOnceWriter(service, backend);
    auto owner = PrepareSimpleSegment(service, "unmount_partial_owner");
    ASSERT_TRUE(service.MountLocalDiskSegment(owner.client_id, false));
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    const std::vector<std::string> keys = {"unmount_partial_first",
                                           "unmount_partial_second"};
    uint64_t batch_id = 1;
    for (const auto& key : keys) {
        PutObjectOnSegment(service, owner.client_id, key,
                           "unmount_partial_owner");
        ReadBatchEventually(storage, ++batch_id, batch);
        Replica disk(owner.client_id, 1024, "partial_disk",
                     ReplicaStatus::COMPLETE);
        ASSERT_TRUE(AddFencedDiskReplicaForTesting(service, owner.client_id,
                                                   key, kDefaultTenant, disk));
        ReadBatchEventually(storage, ++batch_id, batch);
    }
    SetLocalDiskUsedBytesForTesting(service, owner.client_id, 2048);
    writer->RejectNextCommit();
    const auto partial = service.UnmountLocalDiskSegment(owner.client_id);
    ASSERT_FALSE(partial);
    EXPECT_EQ(partial.error(), ErrorCode::PERSISTENT_FAIL);
    EXPECT_TRUE(MasterServiceTestPeer::LocalSsdManager(service)
                    .GetUsage(owner.client_id)
                    .has_value());
    // Traversal order is intentionally unspecified: exactly one cleanup was
    // rejected and another was accepted. No earlier success is rolled back.
    size_t disks_still_serving = 0;
    for (const auto& key : keys) {
        disks_still_serving += InspectOffload(service, key).completed_disk;
        auto replicas = service.GetReplicaList(key, kDefaultTenant);
        ASSERT_TRUE(replicas);
        EXPECT_TRUE(std::any_of(
            replicas->replicas.begin(), replicas->replicas.end(),
            [](const auto& replica) { return replica.is_memory_replica(); }));
    }
    EXPECT_EQ(disks_still_serving, 1u);
    ReadBatchEventually(storage, ++batch_id, batch);
    ASSERT_TRUE(service.UnmountLocalDiskSegment(owner.client_id));
    EXPECT_FALSE(MasterServiceTestPeer::LocalSsdManager(service)
                     .GetUsage(owner.client_id)
                     .has_value());
    ReadBatchEventually(storage, ++batch_id, batch);
    ASSERT_EQ(batch_id, 7u);
    ASSERT_TRUE(
        writer->WaitUntilFinalized(batch.last_seq, std::chrono::seconds(1)));
    for (const auto& key : keys) {
        auto visible = service.GetReplicaList(key, kDefaultTenant);
        ASSERT_TRUE(visible);
        ASSERT_EQ(visible->replicas.size(), 1u);
        EXPECT_TRUE(visible->replicas.front().is_memory_replica());
    }
    MockMetadataStore standby;
    ReplayThrough(storage, batch_id, standby, cluster_id);
    for (const auto& key : keys) {
        auto replayed = standby.GetMetadata(kDefaultTenant.value(), key);
        ASSERT_TRUE(replayed);
        ASSERT_EQ(replayed->replicas.size(), 1u);
        EXPECT_TRUE(replayed->replicas.front().is_memory_replica());
    }
}

TEST_F(MasterServiceHATest,
       LocalDiskUnmountAcceptanceHidesReplicaBeforeDurableWithoutWaiting) {
    const std::string cluster_id = "local_disk_unmount_accepted";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_enable_offload(true)
                      .set_cluster_id(cluster_id)
                      .set_oplog_batch_max_entries(1)
                      .set_eviction_ratio(0.0)
                      .build();
    config.offload_config.offload_on_evict = true;
    MasterService service(config);
    ASSERT_EQ(
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend),
        ErrorCode::OK);
    auto owner = PrepareSimpleSegment(service, "unmount_accepted_owner");
    ASSERT_TRUE(service.MountLocalDiskSegment(owner.client_id, false));
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    const std::string key = "unmount_accepted_key";
    PutObjectOnSegment(service, owner.client_id, key, "unmount_accepted_owner");
    ReadBatchEventually(storage, 2, batch);
    Replica disk(owner.client_id, 1024, "accepted_disk",
                 ReplicaStatus::COMPLETE);
    ASSERT_TRUE(AddFencedDiskReplicaForTesting(service, owner.client_id, key,
                                               kDefaultTenant, disk));
    ReadBatchEventually(storage, 3, batch);
    SetLocalDiskUsedBytesForTesting(service, owner.client_id, 1024);
    backend->BlockTxn();
    auto unmount = std::async(std::launch::async, [&] {
        return service.UnmountLocalDiskSegment(owner.client_id);
    });
    const auto status = unmount.wait_for(std::chrono::milliseconds(200));
    EXPECT_EQ(status, std::future_status::ready);
    if (status != std::future_status::ready) {
        backend->AllowTxn();
    }
    const auto result = unmount.get();
    EXPECT_TRUE(result);
    EXPECT_FALSE(MasterServiceTestPeer::LocalSsdManager(service)
                     .GetUsage(owner.client_id)
                     .has_value());
    auto visible = service.GetReplicaList(key, kDefaultTenant);
    EXPECT_TRUE(visible);
    if (visible) {
        EXPECT_EQ(visible->replicas.size(), 1u);
        EXPECT_TRUE(visible->replicas.front().is_memory_replica());
    }
    DurablePrefix prefix;
    const auto read = storage.ReadDurablePrefix(prefix);
    EXPECT_EQ(read, ErrorCode::OK);
    if (status == std::future_status::ready && read == ErrorCode::OK) {
        EXPECT_EQ(prefix.last_seq, 3u);
    }
    backend->AllowTxn();
    ReadBatchEventually(storage, 4, batch);
    MockMetadataStore standby;
    ReplayThrough(storage, 4, standby, cluster_id);
    auto replayed = standby.GetMetadata(kDefaultTenant.value(), key);
    ASSERT_TRUE(replayed);
    ASSERT_EQ(replayed->replicas.size(), 1u);
    EXPECT_TRUE(replayed->replicas.front().is_memory_replica());
}

TEST_F(MasterServiceHATest,
       FreshAndInPlaceAndResizedUpsertsHaveDistinctDurableGenerations) {
    const std::string cluster_id = "generation_upserts";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    auto config = MasterServiceConfig::builder()
                      .set_enable_ha(true)
                      .set_enable_oplog(true)
                      .set_enable_offload(false)
                      .set_default_kv_lease_ttl(0)
                      .set_cluster_id(cluster_id)
                      .set_oplog_batch_max_entries(1)
                      .set_eviction_ratio(0.0)
                      .build();
    MasterService service(config);
    ASSERT_EQ(
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend),
        ErrorCode::OK);
    const auto source =
        PrepareSimpleSegment(service, "generation_upsert_source");
    const std::string key = "generation_upsert_key";
    PutObjectOnSegment(service, source.client_id, key,
                       "generation_upsert_source");
    OpLogBatchStorage storage(cluster_id, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 2, batch);
    auto first = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_TRUE(first);
    ASSERT_FALSE(first->object_generation.value_or("").empty());
    ReplicateConfig replicate;
    replicate.preferred_segments = {"generation_upsert_source"};
    SetLeaseDeadlineForTesting(service, kDefaultTenant, key, {});
    ASSERT_TRUE(UpsertStartWithGrant(service, source.client_id, key,
                                     kDefaultTenant, 1024, replicate));
    ASSERT_TRUE(UpsertEndWithGrant(service, source.client_id, key,
                                   kDefaultTenant, ReplicaType::MEMORY));
    ReadBatchEventually(storage, 4, batch);
    auto same_size = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_TRUE(same_size);
    EXPECT_NE(same_size->object_generation, first->object_generation);
    SetLeaseDeadlineForTesting(service, kDefaultTenant, key, {});
    ASSERT_TRUE(UpsertStartWithGrant(service, source.client_id, key,
                                     kDefaultTenant, 2048, replicate));
    ASSERT_TRUE(UpsertEndWithGrant(service, source.client_id, key,
                                   kDefaultTenant, ReplicaType::MEMORY));
    ReadBatchEventually(storage, 6, batch);
    auto resized = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_TRUE(resized);
    EXPECT_NE(resized->object_generation, same_size->object_generation);
    EXPECT_NE(resized->object_generation, first->object_generation);
    MockMetadataStore standby;
    ReplayThrough(storage, 6, standby, cluster_id);
    auto replayed = standby.GetMetadata(kDefaultTenant.value(), key);
    ASSERT_TRUE(replayed);
    EXPECT_EQ(replayed->object_generation.value_or(""),
              resized->object_generation);
}

TEST_F(MasterServiceHATest, LegacyMemorySnapshotMintsFenceBeforeNewOffload) {
    auto config = MasterServiceConfig::builder()
                      .set_enable_offload(true)
                      .set_default_kv_lease_ttl(0)
                      .set_eviction_ratio(0.0)
                      .build();
    config.offload_config.offload_on_evict = true;
    MasterService service(config);
    const std::string endpoint = "legacy_fence_source",
                      key = "legacy_fence_key";
    auto source = PrepareSimpleSegment(service, endpoint);
    ASSERT_TRUE(service.MountLocalDiskSegment(source.client_id, true));
    auto object = MakeStandbyObject(key, endpoint);
    object.metadata.replicas.front()
        .get_memory_descriptor()
        .buffer_descriptor.buffer_address_ = kDefaultSegmentBase;
    ASSERT_TRUE(service.RestoreFromStandbySnapshot(
        {object}, 7, {MakeStandbyMemorySegment(endpoint)}));
    // Owner remount rebinds the restored buffer to a serving source lease.
    ASSERT_TRUE(
        service.ReMountSegment({MakeSegment(endpoint)}, source.client_id));
    auto query = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_TRUE(query);
    ASSERT_FALSE(query->object_generation.value_or("").empty());
    SetLeaseDeadlineForTesting(service, kDefaultTenant, key, {});
    MasterServiceTestPeer(service).RunBatchEvictForTesting(1.0, 1.0);
    auto tasks = service.OffloadObjectHeartbeat(source.client_id, true);
    ASSERT_TRUE(tasks);
    ASSERT_EQ(tasks->size(), 1u);
    EXPECT_EQ(tasks->front().object_generation, query->object_generation);
    ASSERT_FALSE(tasks->front().task_id.value_or("").empty());
    StorageObjectMetadata disk;
    disk.data_size = 1024;
    disk.transport_endpoint = "legacy_fence_disk";
    ASSERT_TRUE(service.NotifyOffloadSuccess(source.client_id, *tasks, {disk}));
    EXPECT_EQ(InspectOffload(service, key).tasks, 0u);
    EXPECT_EQ(InspectOffload(service, key).memory_refs, 0u);
    EXPECT_EQ(InspectOffload(service, key).completed_disk, 1u);
}

TEST_F(MasterServiceHATest,
       LogicalKeysThatLookPhysicalCannotEvictAnotherObject) {
    MasterService service(MasterServiceConfig::builder()
                              .set_enable_offload(true)
                              .set_default_kv_lease_ttl(0)
                              .build());
    const auto owner =
        PrepareSimpleSegment(service, "physical_key_mode_source");
    ASSERT_TRUE(service.MountLocalDiskSegment(owner.client_id, false));
    const std::string victim = "physical_key_mode_victim";
    PutObjectOnSegment(service, owner.client_id, victim,
                       "physical_key_mode_source");
    auto victim_query = service.GetReplicaList(victim, kDefaultTenant);
    ASSERT_TRUE(victim_query);
    const auto encoded = MakeOffloadStorageKey(
        victim, victim_query->object_generation.value_or(""));
    PutObjectOnSegment(service, owner.client_id, encoded,
                       "physical_key_mode_source");
    Replica victim_disk(owner.client_id, 1024, "victim_disk",
                        ReplicaStatus::COMPLETE);
    Replica encoded_disk(owner.client_id, 1024, "encoded_disk",
                         ReplicaStatus::COMPLETE);
    ASSERT_TRUE(AddFencedDiskReplicaForTesting(service, owner.client_id, victim,
                                               kDefaultTenant, victim_disk));
    ASSERT_TRUE(AddFencedDiskReplicaForTesting(
        service, owner.client_id, encoded, kDefaultTenant, encoded_disk));
    ASSERT_TRUE(service.EvictDiskReplica(
        owner.client_id, encoded, kDefaultTenant, ReplicaType::LOCAL_DISK));
    EXPECT_EQ(InspectOffload(service, victim).completed_disk, 1u);
    EXPECT_EQ(InspectOffload(service, encoded).completed_disk, 0u);
    ASSERT_TRUE(service.EvictDiskReplica(owner.client_id, encoded,
                                         kDefaultTenant,
                                         ReplicaType::LOCAL_DISK, true));
    EXPECT_EQ(InspectOffload(service, victim).completed_disk, 0u);
    EXPECT_EQ(InspectOffload(service, encoded).completed_memory, 1u);
    auto invalid =
        service.EvictDiskReplica(owner.client_id, "not-a-physical-key",
                                 kDefaultTenant, ReplicaType::LOCAL_DISK, true);
    EXPECT_FALSE(invalid);
    if (!invalid) EXPECT_EQ(invalid.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(MasterServiceHATest,
       PromotionStaleTerminalsAndEncodedLogicalKeyKeepCurrentTask) {
    MasterService service(MasterServiceConfig::builder()
                              .set_enable_offload(true)
                              .set_default_kv_lease_ttl(0)
                              .build());
    const auto owner = PrepareSimpleSegment(service, "promotion_fence_source");
    ASSERT_TRUE(service.MountLocalDiskSegment(owner.client_id, false));
    const std::string victim = "promotion_fence_victim";
    PutObjectOnSegment(service, owner.client_id, victim,
                       "promotion_fence_source");
    auto victim_query = service.GetReplicaList(victim, kDefaultTenant);
    ASSERT_TRUE(victim_query);
    const auto encoded = MakeOffloadStorageKey(
        victim, victim_query->object_generation.value_or(""));
    PutObjectOnSegment(service, owner.client_id, encoded,
                       "promotion_fence_source");
    auto encoded_query = service.GetReplicaList(encoded, kDefaultTenant);
    ASSERT_TRUE(encoded_query);
    const auto encoded_generation =
        encoded_query->object_generation.value_or("");
    Replica disk(owner.client_id, 1024, "promotion_disk",
                 ReplicaStatus::COMPLETE);
    ASSERT_TRUE(AddFencedDiskReplicaForTesting(service, owner.client_id,
                                               encoded, kDefaultTenant, disk));
    auto cleared_memory = service.BatchReplicaClear({encoded}, owner.client_id,
                                                    "promotion_fence_source");
    ASSERT_TRUE(cleared_memory);
    ASSERT_EQ(cleared_memory->size(), 1u);
    auto seed = [&](const std::string& task_id) {
        MasterServiceTestPeer::MetadataAccessorRW accessor(
            &service,
            MasterServiceTestPeer::ObjectIdentity{kDefaultTenant, encoded});
        auto& metadata = accessor.Get();
        auto& task = accessor.GetState().promotion_task;
        task.reset();
        auto* source = metadata.GetReplicaByID(disk.id());
        ASSERT_NE(source, nullptr);
        if (source->get_refcnt() == 0) source->inc_refcnt();
        task = MasterServiceTestPeer::PromotionTask{
            .source_id = source->id(),
            .alloc_id = 0,
            .object_size = 1024,
            .start_time = std::chrono::system_clock::now(),
            .holder_id = owner.client_id,
            .task_id = task_id};
    };
    seed("task-new");
    // Ordinary logical lookup must target the encoded user key. Physical mode
    // would decode to victim, whose generation and task intentionally differ.
    auto stale_alloc = service.PromotionAllocStart(
        owner.client_id, encoded, kDefaultTenant, 1024, {}, false, "task-old");
    ASSERT_FALSE(stale_alloc);
    auto wrong_mode = service.PromotionAllocStart(
        owner.client_id, encoded, kDefaultTenant, 1024, {}, true, "task-new");
    ASSERT_FALSE(wrong_mode);
    ASSERT_TRUE(service.NotifyPromotionFailure(owner.client_id, encoded,
                                               kDefaultTenant, "old-generation",
                                               "task-new"));
    ASSERT_TRUE(service.NotifyPromotionFailure(owner.client_id, encoded,
                                               kDefaultTenant,
                                               encoded_generation, "task-old"));
    ASSERT_TRUE(service.NotifyPromotionSuccess(owner.client_id, encoded,
                                               kDefaultTenant,
                                               encoded_generation, "task-old"));
    {
        MasterServiceTestPeer::MetadataAccessorRW accessor(
            &service,
            MasterServiceTestPeer::ObjectIdentity{kDefaultTenant, encoded});
        EXPECT_EQ(accessor.GetState().promotion_task->task_id, "task-new");
        EXPECT_EQ(accessor.Get().GetReplicaByID(disk.id())->get_refcnt(), 1u);
    }
    const auto allocated = service.PromotionAllocStart(
        owner.client_id, encoded, kDefaultTenant, 1024,
        {"promotion_fence_source"}, false, "task-new");
    ASSERT_TRUE(allocated) << (allocated ? "" : toString(allocated.error()));
    // Same generation, newly admitted task: a delayed old success/failure is
    // harmless even when the Owner and logical key are exactly the same.
    {
        MasterServiceTestPeer::MetadataAccessorRW accessor(
            &service,
            MasterServiceTestPeer::ObjectIdentity{kDefaultTenant, encoded});
        accessor.GetState().promotion_task->task_id = "task-reissued";
    }
    ASSERT_TRUE(service.NotifyPromotionFailure(owner.client_id, encoded,
                                               kDefaultTenant,
                                               encoded_generation, "task-new"));
    ASSERT_TRUE(service.NotifyPromotionSuccess(owner.client_id, encoded,
                                               kDefaultTenant,
                                               encoded_generation, "task-new"));
    {
        MasterServiceTestPeer::MetadataAccessorRW accessor(
            &service,
            MasterServiceTestPeer::ObjectIdentity{kDefaultTenant, encoded});
        EXPECT_EQ(accessor.GetState().promotion_task->task_id, "task-reissued");
        EXPECT_EQ(accessor.Get().GetReplicaByID(disk.id())->get_refcnt(), 1u);
        EXPECT_EQ(accessor.Get()
                      .GetReplicaByID(allocated->memory_descriptor.id)
                      ->status(),
                  ReplicaStatus::PROCESSING);
    }
}

TEST_F(MasterServiceHATest,
       SameClientStalePrimaryEndAndRevokeCannotPublishReplacement) {
    MasterService service(MasterServiceConfig::builder()
                              .set_enable_offload(true)
                              .set_default_kv_lease_ttl(0)
                              .build());
    const auto source =
        PrepareSimpleSegment(service, "write_generation_source");
    ASSERT_TRUE(service.MountLocalDiskSegment(source.client_id, true));
    ReplicateConfig config;
    config.preferred_segments = {"write_generation_source"};
    const std::string key = "write_generation_key";
    auto first =
        service.PutStart(source.client_id, key, kDefaultTenant, 1024, config);
    ASSERT_TRUE(first);
    auto replacement = service.UpsertStart(source.client_id, key,
                                           kDefaultTenant, 1024, config);
    ASSERT_TRUE(replacement);
    const auto first_generation = GetPrimaryWriteGeneration(*first);
    const auto replacement_generation = GetPrimaryWriteGeneration(*replacement);
    ASSERT_TRUE(first_generation);
    ASSERT_TRUE(replacement_generation);
    ASSERT_NE(*first_generation, *replacement_generation);
    const ObjectMeta stale{key, std::nullopt, *first_generation};
    const ObjectMeta current{key, std::nullopt, *replacement_generation};
    auto stale_end = service.PutEnd(source.client_id, stale, kDefaultTenant,
                                    ReplicaType::MEMORY);
    ASSERT_FALSE(stale_end);
    EXPECT_EQ(stale_end.error(), ErrorCode::INVALID_VERSION);
    auto stale_upsert_end = service.UpsertEnd(
        source.client_id, stale, kDefaultTenant, ReplicaType::MEMORY);
    EXPECT_FALSE(stale_upsert_end);
    auto stale_revoke = service.PutRevoke(source.client_id, stale,
                                          kDefaultTenant, ReplicaType::MEMORY);
    EXPECT_FALSE(stale_revoke);
    if (!stale_revoke)
        EXPECT_EQ(stale_revoke.error(), ErrorCode::INVALID_VERSION);
    auto stale_upsert_revoke = service.UpsertRevoke(
        source.client_id, stale, kDefaultTenant, ReplicaType::MEMORY);
    EXPECT_FALSE(stale_upsert_revoke);
    auto batch = service.BatchPutEnd(source.client_id, {stale}, kDefaultTenant,
                                     ReplicaType::MEMORY);
    ASSERT_EQ(batch.size(), 1u);
    EXPECT_FALSE(batch.front());
    auto batch_revoke = service.BatchUpsertRevoke(
        source.client_id, std::vector<ObjectMeta>{stale}, kDefaultTenant);
    ASSERT_EQ(batch_revoke.size(), 1u);
    EXPECT_FALSE(batch_revoke.front());
    EXPECT_FALSE(service.GetReplicaList(key, kDefaultTenant));
    EXPECT_EQ(InspectOffload(service, key).tasks, 0u);
    EXPECT_EQ(InspectOffload(service, key).memory_refs, 0u);
    EXPECT_FALSE(service.PutEnd(source.client_id, key, kDefaultTenant,
                                ReplicaType::MEMORY));
    EXPECT_FALSE(service.PutRevoke(source.client_id, key, kDefaultTenant,
                                   ReplicaType::MEMORY));
    ASSERT_TRUE(service.UpsertEnd(source.client_id, current, kDefaultTenant,
                                  ReplicaType::MEMORY));
    EXPECT_TRUE(service.PutEnd(source.client_id, current, kDefaultTenant,
                               ReplicaType::MEMORY));
    auto tasks = service.OffloadObjectHeartbeat(source.client_id, true);
    ASSERT_TRUE(tasks);
    ASSERT_EQ(tasks->size(), 1u);
    EXPECT_EQ(tasks->front().object_generation, *replacement_generation);
    EXPECT_EQ(InspectOffload(service, key).tasks, 1u);
    EXPECT_EQ(InspectOffload(service, key).memory_refs, 1u);
}

TEST_F(
    MasterServiceHATest,
    IndependentDeliveredMirrorsNeedSeparateSourcePinsAndTerminalRegistration) {
    for (const bool first_fails : {false, true}) {
        MasterService service(MasterServiceConfig::builder()
                                  .set_enable_offload(true)
                                  .set_default_kv_lease_ttl(0)
                                  .set_eviction_ratio(0.0)
                                  .build());
        const auto first = PrepareSimpleSegment(service, "mirror_source_first");
        const auto second =
            PrepareSimpleSegment(service, "mirror_source_second",
                                 kDefaultSegmentBase + kDefaultSegmentSize);
        ASSERT_TRUE(service.MountLocalDiskSegment(first.client_id, true));
        ASSERT_TRUE(service.MountLocalDiskSegment(second.client_id, true));
        const std::string key = "mirror_source_key";
        PutTwoMemoryReplicas(service, first.client_id, key,
                             {"mirror_source_first", "mirror_source_second"});
        auto one = service.OffloadObjectHeartbeat(first.client_id, true);
        auto two = service.OffloadObjectHeartbeat(second.client_id, true);
        ASSERT_TRUE(one && two);
        ASSERT_EQ(one->size(), 1u);
        ASSERT_EQ(two->size(), 1u);
        EXPECT_EQ(one->front().task_id, two->front().task_id);
        {
            MasterServiceTestPeer::MetadataAccessorRO accessor(
                &service,
                MasterServiceTestPeer::ObjectIdentity{kDefaultTenant, key});
            for (const auto& replica : accessor.Get().GetAllReplicas())
                if (replica.is_memory_replica())
                    EXPECT_EQ(replica.get_refcnt(), 1u)
                        << "Every delivered Owner can retain its own raw "
                           "source "
                           "while blocked";
        }
        StorageObjectMetadata published;
        published.data_size = first_fails ? -1 : 1024;
        published.transport_endpoint = "mirror_first_disk";
        ASSERT_TRUE(
            service.NotifyOffloadSuccess(first.client_id, *one, {published}));
        EXPECT_EQ(InspectOffload(service, key).memory_refs, 1u)
            << "First terminal cannot release another delivered Owner's source";
        EXPECT_EQ(InspectOffload(service, key).tasks, 1u);
        // A duplicate settled Owner terminal must not settle the peer.
        ASSERT_TRUE(
            service.NotifyOffloadSuccess(first.client_id, *one, {published}));
        EXPECT_EQ(InspectOffload(service, key).memory_refs, 1u);
        published.data_size = 1024;
        published.transport_endpoint = "mirror_second_disk";
        ASSERT_TRUE(
            service.NotifyOffloadSuccess(second.client_id, *two, {published}));
        EXPECT_EQ(InspectOffload(service, key).completed_disk,
                  first_fails ? 1u : 2u)
            << "Each legitimate delivered mirror can publish once";
        EXPECT_EQ(InspectOffload(service, key).memory_refs, 0u);
        EXPECT_EQ(InspectOffload(service, key).tasks, 0u);
    }
}

TEST_F(MasterServiceHATest,
       SegmentClearReleasesCommittedMemoryQuotaWhileDiskRemains) {
    for (const bool ha : {false, true}) {
        SCOPED_TRACE(ha ? "HA durable finalize" : "synchronous");
        const std::string cluster = ha ? "clear_quota_ha" : "clear_quota_sync";
        auto config = MasterServiceConfig::builder()
                          .set_enable_ha(ha)
                          .set_enable_oplog(ha)
                          .set_enable_offload(true)
                          .set_enable_multi_tenants(true)
                          .set_default_kv_lease_ttl(0)
                          .set_eviction_ratio(0.0)
                          .set_cluster_id(cluster)
                          .set_oplog_batch_max_entries(1)
                          .set_tenant_quota_connector_type("file")
                          .set_tenant_quota_connector_uri(WriteTenantPolicyFile(
                              {{kDefaultTenant.value(), 4 * 1024 * 1024}}))
                          .build();
        config.offload_config.offload_on_evict = true;
        auto backend = std::make_shared<FakeBatchHaKvBackend>();
        MasterService service(config);
        if (ha)
            ASSERT_EQ(
                MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(
                    backend),
                ErrorCode::OK);
        auto owner = PrepareSimpleSegment(service, "clear_quota_source");
        ASSERT_TRUE(service.MountLocalDiskSegment(owner.client_id, false));
        OpLogBatchStorage log(cluster, *backend);
        OpLogBatchRecord batch;
        if (ha) ReadBatchEventually(log, 1, batch);
        const std::string key = "clear_quota_key";
        PutObjectOnSegment(service, owner.client_id, key, "clear_quota_source");
        if (ha) ReadBatchEventually(log, 2, batch);
        Replica disk(owner.client_id, 1024, "clear_quota_disk",
                     ReplicaStatus::COMPLETE);
        ASSERT_TRUE(AddFencedDiskReplicaForTesting(service, owner.client_id,
                                                   key, kDefaultTenant, disk));
        if (ha) ReadBatchEventually(log, 3, batch);
        EXPECT_EQ(TenantUsedBytes(service), 1024u);
        SetLeaseDeadlineForTesting(service, kDefaultTenant, key, {});
        auto cleared = service.BatchReplicaClear({key}, owner.client_id,
                                                 "clear_quota_source");
        ASSERT_TRUE(cleared);
        ASSERT_EQ(cleared->size(), 1u);
        if (ha) {
            ReadBatchEventually(log, 4, batch);
            ASSERT_TRUE(MasterServiceTestPeer::OrderedOplogWriter(service)
                            ->WaitUntilFinalized(batch.last_seq,
                                                 std::chrono::seconds(2)));
        }
        auto query = service.GetReplicaList(key, kDefaultTenant);
        ASSERT_TRUE(query);
        ASSERT_EQ(query->replicas.size(), 1u);
        EXPECT_TRUE(query->replicas.front().is_local_disk_replica());
        EXPECT_EQ(TenantUsedBytes(service), 0u);
    }
}

TEST_F(MasterServiceHATest,
       UpsertInvalidationEnqueueFailureCanRetryWithANonemptyWriteGrant) {
    for (size_t replacement_size : {1024u, 2048u}) {
        SCOPED_TRACE(replacement_size);
        const std::string cluster_id = "upsert_invalidation_rejected";
        auto backend = std::make_shared<FakeBatchHaKvBackend>();
        auto config = MasterServiceConfig::builder()
                          .set_enable_ha(true)
                          .set_enable_oplog(true)
                          .set_default_kv_lease_ttl(0)
                          .set_cluster_id(cluster_id)
                          .set_oplog_batch_max_entries(1)
                          .build();
        MasterService service(config);
        auto* writer = InstallRejectOnceWriter(service, backend);
        const auto source = PrepareSimpleSegment(service, "retry_source");
        const std::string key = "retry_rejected_upsert";
        PutObjectOnSegment(service, source.client_id, key, "retry_source");
        const auto old_grant = WriteGrant(service, key, kDefaultTenant);
        OpLogBatchStorage storage(cluster_id, *backend);
        OpLogBatchRecord batch;
        ReadBatchEventually(storage, 2, batch);
        ReplicateConfig replicate;
        replicate.preferred_segments = {"retry_source"};
        SetLeaseDeadlineForTesting(service, kDefaultTenant, key, {});
        writer->RejectNextCommit();
        auto rejected = service.UpsertStart(
            source.client_id, key, kDefaultTenant, replacement_size, replicate);
        ASSERT_FALSE(rejected);
        EXPECT_EQ(rejected.error(), ErrorCode::PERSISTENT_FAIL);
        DurablePrefix before_retry;
        ASSERT_EQ(storage.ReadDurablePrefix(before_retry), ErrorCode::OK);
        EXPECT_EQ(before_retry.last_seq, 2u);
        // Enqueue failure rolls back HA invalidation admission so the existing
        // completed object stays readable and unwedged without leaking quota.
        EXPECT_TRUE(service.GetReplicaList(key, kDefaultTenant).has_value());
        EXPECT_FALSE(service.PutRevoke(source.client_id, old_grant,
                                       kDefaultTenant, ReplicaType::MEMORY));
        auto retry =
            UpsertStartWithGrant(service, source.client_id, key, kDefaultTenant,
                                 replacement_size, replicate);
        ASSERT_TRUE(retry);
        ASSERT_EQ(retry->size(), 1u);
        EXPECT_EQ(retry->front().status, ReplicaStatus::PROCESSING);
        EXPECT_FALSE(retry->front().write_generation.value_or("").empty());
        EXPECT_NE(retry->front().write_generation.value_or(""),
                  old_grant.write_generation.value_or(""));
        ReadBatchEventually(storage, 3, batch);
        MockMetadataStore invalidated;
        ReplayThrough(storage, 3, invalidated, cluster_id);
        EXPECT_FALSE(invalidated.GetMetadata(kDefaultTenant.value(), key));
        ASSERT_TRUE(UpsertEndWithGrant(service, source.client_id, key,
                                       kDefaultTenant, ReplicaType::MEMORY));
        ReadBatchEventually(storage, 4, batch);
        MockMetadataStore recovered;
        ReplayThrough(storage, 4, recovered, cluster_id);
        auto replayed = recovered.GetMetadata(kDefaultTenant.value(), key);
        ASSERT_TRUE(replayed);
        EXPECT_EQ(replayed->object_generation.value_or(""),
                  retry->front().write_generation.value_or(""));
    }
}

TEST_F(MasterServiceHATest,
       UpsertInvalidationTimeoutCanRetryAfterDurableCallback) {
    for (size_t replacement_size : {1024u, 2048u}) {
        SCOPED_TRACE(replacement_size);
        const std::string cluster_id = "upsert_invalidation_timeout";
        auto backend = std::make_shared<BlockingBatchHaKvBackend>();
        auto config = MasterServiceConfig::builder()
                          .set_enable_ha(true)
                          .set_enable_oplog(true)
                          .set_default_kv_lease_ttl(0)
                          .set_cluster_id(cluster_id)
                          .set_oplog_batch_max_entries(1)
                          .build();
        MasterService service(config);
        ASSERT_EQ(MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(
                      backend),
                  ErrorCode::OK);
        const auto source = PrepareSimpleSegment(service, "timeout_source");
        const std::string key = "retry_timeout_upsert";
        PutObjectOnSegment(service, source.client_id, key, "timeout_source");
        OpLogBatchStorage storage(cluster_id, *backend);
        OpLogBatchRecord batch;
        ReadBatchEventually(storage, 2, batch);
        ReplicateConfig replicate;
        replicate.preferred_segments = {"timeout_source"};
        SetLeaseDeadlineForTesting(service, kDefaultTenant, key, {});
        MasterServiceTestPeer::SetOpLogDurableWaitTimeoutForTesting(
            service, std::chrono::milliseconds(50));
        backend->BlockTxn();
        auto timed_out = service.UpsertStart(
            source.client_id, key, kDefaultTenant, replacement_size, replicate);
        MasterServiceTestPeer::SetOpLogDurableWaitTimeoutForTesting(
            service, std::chrono::seconds(30));
        EXPECT_FALSE(timed_out);
        if (!timed_out) {
            EXPECT_EQ(ErrorCode::RPC_TIMEOUT, timed_out.error());
        }
        EXPECT_TRUE(backend->WaitForBlockedTxn());
        // Release before any ASSERT so a failed check cannot strand the writer.
        backend->AllowTxn();
        ReadBatchEventually(storage, 3, batch);
        ASSERT_TRUE(MasterServiceTestPeer::OrderedOplogWriter(service)
                        ->WaitUntilFinalized(3, std::chrono::seconds(1)));
        // After the durable retirement callback runs, the empty metadata entry
        // must be erased so PutStart (not only UpsertStart) can reuse the key
        // without hitting a 600s REPLICA_IS_NOT_READY zombie.
        auto retry =
            replacement_size == 1024u
                ? PutStartWithGrant(service, source.client_id, key,
                                    kDefaultTenant, replacement_size, replicate)
                : UpsertStartWithGrant(service, source.client_id, key,
                                       kDefaultTenant, replacement_size,
                                       replicate);
        ASSERT_TRUE(retry);
        ASSERT_EQ(retry->size(), 1u);
        EXPECT_EQ(retry->front().status, ReplicaStatus::PROCESSING);
        EXPECT_FALSE(retry->front().write_generation.value_or("").empty());
        ASSERT_TRUE(UpsertEndWithGrant(service, source.client_id, key,
                                       kDefaultTenant, ReplicaType::MEMORY));
        ReadBatchEventually(storage, 4, batch);
        MockMetadataStore recovered;
        ReplayThrough(storage, 4, recovered, cluster_id);
        auto replayed = recovered.GetMetadata(kDefaultTenant.value(), key);
        ASSERT_TRUE(replayed);
        EXPECT_EQ(replayed->object_generation.value_or(""),
                  retry->front().write_generation.value_or(""));
    }
}

TEST_F(MasterServiceHATest,
       PendingUpsertInvalidationUsesProcessingDeletionSemantics) {
    for (const bool force : {false, true}) {
        SCOPED_TRACE(force);
        const std::string cluster_id = "upsert_pending_delete";
        auto backend = std::make_shared<BlockingBatchHaKvBackend>();
        auto config = MasterServiceConfig::builder()
                          .set_enable_ha(true)
                          .set_enable_oplog(true)
                          .set_enable_multi_tenants(true)
                          .set_tenant_quota_connector_type("file")
                          .set_tenant_quota_connector_uri(WriteTenantPolicyFile(
                              {{kDefaultTenant.value(), 4096}}))
                          .set_default_kv_lease_ttl(0)
                          .set_cluster_id(cluster_id)
                          .set_oplog_batch_max_entries(1)
                          .set_oplog_durable_wait_timeout_ms(5000)
                          .build();
        MasterService service(config);
        ASSERT_EQ(MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(
                      backend),
                  ErrorCode::OK);
        const auto source = PrepareSimpleSegment(service, "delete_source");
        const std::string key = "pending_upsert_delete";
        PutObjectOnSegment(service, source.client_id, key, "delete_source");
        ReplicateConfig replicate;
        replicate.preferred_segments = {"delete_source"};
        SetLeaseDeadlineForTesting(service, kDefaultTenant, key, {});
        backend->BlockTxn();
        auto updating = std::async(std::launch::async, [&] {
            return UpsertStartWithGrant(service, source.client_id, key,
                                        kDefaultTenant, 1024, replicate);
        });
        EXPECT_TRUE(backend->WaitForBlockedTxn());
        EXPECT_EQ(TenantUsedBytes(service), 1024u);
        ClearInvalidHandlesForTesting(service);
        EXPECT_EQ(TenantUsedBytes(service), 1024u);
        auto remove = service.Remove(key, kDefaultTenant, force);
        EXPECT_FALSE(remove);
        if (!remove) EXPECT_EQ(remove.error(), ErrorCode::REPLICA_IS_NOT_READY);
        auto batch = service.BatchRemove({key}, kDefaultTenant, force);
        EXPECT_EQ(batch.size(), 1u);
        if (!batch.empty()) EXPECT_FALSE(batch.front());
        auto regex = service.RemoveByRegex(key, kDefaultTenant, force);
        EXPECT_TRUE(regex);
        if (regex) EXPECT_EQ(*regex, 0);
        EXPECT_EQ(service.RemoveAll(kDefaultTenant, force), 0);
        EXPECT_EQ(service.RemoveAll(force), 0);
        EXPECT_EQ(updating.wait_for(std::chrono::milliseconds(0)),
                  std::future_status::timeout);
        // Unblock before assertions so every failure still joins cleanly.
        backend->AllowTxn();
        auto grant = updating.get();
        ASSERT_TRUE(grant);
        ASSERT_FALSE(grant->empty());
        ASSERT_TRUE(UpsertEndWithGrant(service, source.client_id, key,
                                       kDefaultTenant, ReplicaType::MEMORY));
        ASSERT_TRUE(service.Remove(key, kDefaultTenant, force));
        PutObjectOnSegment(service, source.client_id, key, "delete_source");
        ASSERT_TRUE(service.BatchRemove({key}, kDefaultTenant, force).front());
        PutObjectOnSegment(service, source.client_id, key, "delete_source");
        auto after_regex = service.RemoveByRegex(key, kDefaultTenant, force);
        ASSERT_TRUE(after_regex);
        EXPECT_EQ(*after_regex, 1);
        PutObjectOnSegment(service, source.client_id, key, "delete_source");
        EXPECT_EQ(service.RemoveAll(kDefaultTenant, force), 1);
        PutObjectOnSegment(service, source.client_id, key, "delete_source");
        EXPECT_EQ(service.RemoveAll(force), 1);
    }
}

TEST_F(MasterServiceHATest,
       EvictDiskReplicaPhysicalKeyWritesLogicalKeyToOpLogAndReplaysCleanly) {
    const std::string cluster = "evict_ha_logical_cluster";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    MasterService service(MasterServiceConfig::builder()
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_enable_offload(true)
                              .set_cluster_id(cluster)
                              .set_oplog_batch_max_entries(1)
                              .set_default_kv_lease_ttl(0)
                              .build());
    ASSERT_EQ(
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend),
        ErrorCode::OK);
    const auto owner = PrepareSimpleSegment(service, "evict_ha_source");
    ASSERT_TRUE(service.MountLocalDiskSegment(owner.client_id, false));
    OpLogBatchStorage storage(cluster, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    const std::string key = "evict_ha_logical_key";
    PutObjectOnSegment(service, owner.client_id, key, "evict_ha_source");
    ReadBatchEventually(storage, 2, batch);
    auto query = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_TRUE(query);
    const std::string physical =
        MakeOffloadStorageKey(key, query->object_generation.value_or(""));
    ASSERT_FALSE(physical.empty());
    Replica disk(owner.client_id, 1024, "evict_ha_disk",
                 ReplicaStatus::COMPLETE);
    ASSERT_TRUE(AddFencedDiskReplicaForTesting(service, owner.client_id, key,
                                               kDefaultTenant, disk));
    ReadBatchEventually(storage, 3, batch);

    ASSERT_TRUE(service.EvictDiskReplica(owner.client_id, physical,
                                         kDefaultTenant,
                                         ReplicaType::LOCAL_DISK, true));
    // Wait until the ordered writer persists and finalizes the eviction batch.
    ReadBatchEventually(storage, 4, batch);
    ASSERT_TRUE(
        MasterServiceTestPeer::OrderedOplogWriter(service)->WaitUntilFinalized(
            batch.last_seq, std::chrono::seconds(5)));

    // Every OpLog entry for this eviction must carry the logical user key,
    // never the physical "@mcssd2:..." storage key.
    ASSERT_FALSE(batch.entries.empty());
    EXPECT_EQ(batch.entries.back().object_key, key);
    EXPECT_NE(batch.entries.back().object_key, physical);
    EXPECT_EQ(InspectOffload(service, key).completed_disk, 0u);

    // Replay onto Standby must match Primary cleanly with 1 memory replica and
    // 0 disk replicas.
    MockMetadataStore replayed_store;
    ReplayThrough(storage, 4, replayed_store, cluster);
    auto replayed = replayed_store.GetMetadata(kDefaultTenant.value(), key);
    ASSERT_TRUE(replayed);
    ASSERT_EQ(replayed->replicas.size(), 1u);
    EXPECT_TRUE(replayed->replicas.front().is_memory_replica());

    // Subsequent UpsertStart must not be wedged by a stranded REMOVED replica.
    ReplicateConfig replicate;
    replicate.preferred_segments = {"evict_ha_source"};
    auto upsert = UpsertStartWithGrant(service, owner.client_id, key,
                                       kDefaultTenant, 1024, replicate);
    ASSERT_TRUE(upsert) << toString(upsert.error());
    ASSERT_TRUE(UpsertEndWithGrant(service, owner.client_id, key,
                                   kDefaultTenant, ReplicaType::MEMORY));
}

TEST_F(MasterServiceHATest,
       PutStartRefusesToErasePendingRemovedReplicaOlderThanDiscardTimeout) {
    const std::string cluster = "put_removed_pending_cluster";
    auto backend = std::make_shared<BlockingBatchHaKvBackend>();
    MasterService service(MasterServiceConfig::builder()
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_cluster_id(cluster)
                              .set_oplog_batch_max_entries(1)
                              .set_put_start_discard_timeout_sec(0)
                              .set_default_kv_lease_ttl(0)
                              .build());
    ASSERT_EQ(
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend),
        ErrorCode::OK);
    const auto owner = PrepareSimpleSegment(service, "put_removed_source");
    const std::string key = "put_removed_pending_key";
    PutObjectOnSegment(service, owner.client_id, key, "put_removed_source");

    backend->BlockTxn();
    auto removing = std::async(std::launch::async, [&] {
        return service.Remove(key, kDefaultTenant, true);
    });
    ASSERT_TRUE(backend->WaitForBlockedTxn());

    ReplicateConfig replicate;
    replicate.preferred_segments = {"put_removed_source"};
    auto retry_put =
        service.PutStart(owner.client_id, key, kDefaultTenant, 1024, replicate);
    EXPECT_FALSE(retry_put);
    if (!retry_put) {
        EXPECT_EQ(retry_put.error(), ErrorCode::REPLICA_IS_NOT_READY);
    }

    backend->AllowTxn();
    ASSERT_TRUE(removing.get());
}

TEST_F(MasterServiceHATest,
       UpsertStartRefusedPreconditionDoesNotDurablyDeleteExistingObject) {
    const std::string cluster = "upsert_refused_precond_cluster";
    auto backend = std::make_shared<FakeBatchHaKvBackend>();
    MasterService service(MasterServiceConfig::builder()
                              .set_enable_ha(true)
                              .set_enable_oplog(true)
                              .set_enable_offload(true)
                              .set_cluster_id(cluster)
                              .set_oplog_batch_max_entries(1)
                              .set_default_kv_lease_ttl(60000)
                              .build());
    ASSERT_EQ(
        MasterServiceTestPeer(service).SetBatchOpLogBackendForTesting(backend),
        ErrorCode::OK);
    const auto owner = PrepareSimpleSegment(service, "upsert_lease_source");
    ASSERT_TRUE(service.MountLocalDiskSegment(owner.client_id, false));
    OpLogBatchStorage storage(cluster, *backend);
    OpLogBatchRecord batch;
    ReadBatchEventually(storage, 1, batch);
    const std::string key = "upsert_leased_disk_key";
    PutObjectOnSegment(service, owner.client_id, key, "upsert_lease_source");
    ReadBatchEventually(storage, 2, batch);
    Replica disk(owner.client_id, 1024, "upsert_lease_disk",
                 ReplicaStatus::COMPLETE);
    ASSERT_TRUE(AddFencedDiskReplicaForTesting(service, owner.client_id, key,
                                               kDefaultTenant, disk));
    ReadBatchEventually(storage, 3, batch);
    // Grant an active read lease on the non-memory-backed object.
    ASSERT_TRUE(service.GetReplicaList(key, kDefaultTenant));
    DurablePrefix prefix_before;
    ASSERT_EQ(storage.ReadDurablePrefix(prefix_before), ErrorCode::OK);

    ReplicateConfig replicate;
    replicate.preferred_segments = {"upsert_lease_source"};
    auto refused = UpsertStartWithGrant(service, owner.client_id, key,
                                        kDefaultTenant, 1024, replicate);
    ASSERT_FALSE(refused);
    EXPECT_EQ(refused.error(), ErrorCode::OBJECT_HAS_LEASE);
    DurablePrefix prefix_after;
    ASSERT_EQ(storage.ReadDurablePrefix(prefix_after), ErrorCode::OK);
    EXPECT_EQ(prefix_after.last_seq, prefix_before.last_seq);
    auto still_there = service.GetReplicaList(key, kDefaultTenant);
    ASSERT_TRUE(still_there);
    EXPECT_GE(still_there->replicas.size(), 1u);
}

TEST_F(MasterServiceHATest,
       StandbyRestorePreservesFencedLocalDiskAndSkipsUnfencedDiskOnlyObjects) {
    // 1) RestoreFromStandbySnapshot preserves generation-scoped LOCAL_DISK
    //    storage_key and object_generation.
    {
        MasterService service(MasterServiceConfig::builder()
                                  .set_enable_ha(false)
                                  .set_enable_offload(true)
                                  .build());
        StandbyObjectEntry entry;
        entry.tenant_id = kDefaultTenant.value();
        entry.key = "fenced_snap_key";
        entry.metadata.client_id = generate_uuid();
        entry.metadata.size = 1024;
        entry.metadata.object_generation = "gen-snap-1";
        Replica::Descriptor disk_desc;
        disk_desc.id = 501;
        disk_desc.status = ReplicaStatus::COMPLETE;
        LocalDiskDescriptor ld;
        ld.client_id = entry.metadata.client_id;
        ld.object_size = 1024;
        ld.transport_endpoint = "127.0.0.1:9999";
        ld.storage_key = MakeOffloadStorageKey("fenced_snap_key", "gen-snap-1");
        ld.object_generation = "gen-snap-1";
        disk_desc.descriptor_variant = ld;
        entry.metadata.replicas.push_back(disk_desc);

        ASSERT_TRUE(service.RestoreFromStandbySnapshot({entry}, 10, {}));
        auto restored =
            service.GetReplicaList("fenced_snap_key", kDefaultTenant);
        ASSERT_TRUE(restored) << toString(restored.error());
        ASSERT_EQ(restored->replicas.size(), 1u);
        ASSERT_TRUE(restored->replicas[0].is_local_disk_replica());
        EXPECT_EQ(restored->replicas[0]
                      .get_local_disk_descriptor()
                      .storage_key.value_or(""),
                  MakeOffloadStorageKey("fenced_snap_key", "gen-snap-1"));
        EXPECT_EQ(restored->replicas[0]
                      .get_local_disk_descriptor()
                      .object_generation.value_or(""),
                  "gen-snap-1");
    }

    // 2) RestoreFromBatchOpLogPromotion skips an unfenced legacy disk-only
    //    object instead of publishing a 0-replica zombie.
    {
        MasterService service(MasterServiceConfig::builder()
                                  .set_enable_ha(false)
                                  .set_enable_offload(true)
                                  .build());
        StandbyObjectEntry unfenced;
        unfenced.tenant_id = kDefaultTenant.value();
        unfenced.key = "legacy_unfenced_disk_only";
        unfenced.metadata.client_id = generate_uuid();
        unfenced.metadata.size = 1024;
        Replica::Descriptor disk_desc;
        disk_desc.id = 601;
        disk_desc.status = ReplicaStatus::COMPLETE;
        LocalDiskDescriptor ld;
        ld.client_id = unfenced.metadata.client_id;
        ld.object_size = 1024;
        ld.transport_endpoint = "127.0.0.1:9998";
        disk_desc.descriptor_variant = ld;
        unfenced.metadata.replicas.push_back(disk_desc);

        auto source = std::make_unique<StandbyMetadataStore>();
        ASSERT_TRUE(source->PutMetadata(unfenced.tenant_id, unfenced.key,
                                        unfenced.metadata));
        BatchOpLogPromotionHandoff handoff;
        handoff.metadata_store = std::move(source);
        handoff.applied_cursor = {.batch_id = 11, .last_seq = 11};
        handoff.max_replica_id = disk_desc.id;

        ASSERT_TRUE(service.RestoreFromBatchOpLogPromotion(handoff, 1));
        auto missing =
            service.GetReplicaList("legacy_unfenced_disk_only", kDefaultTenant);
        ASSERT_FALSE(missing);
        EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);
    }

    // 3) RestoreFromStandbySnapshot on an all-unfenced-disk-only snapshot
    //    resumes cold cleanly (returns OK, 0 objects) rather than failing
    //    failover with INVALID_PARAMS.
    {
        MasterService service(MasterServiceConfig::builder()
                                  .set_enable_ha(false)
                                  .set_enable_offload(true)
                                  .build());
        StandbyObjectEntry unfenced;
        unfenced.tenant_id = kDefaultTenant.value();
        unfenced.key = "legacy_snap_unfenced_disk_only";
        unfenced.metadata.client_id = generate_uuid();
        unfenced.metadata.size = 1024;
        Replica::Descriptor disk_desc;
        disk_desc.id = 701;
        disk_desc.status = ReplicaStatus::COMPLETE;
        LocalDiskDescriptor ld;
        ld.client_id = unfenced.metadata.client_id;
        ld.object_size = 1024;
        ld.transport_endpoint = "127.0.0.1:9997";
        disk_desc.descriptor_variant = ld;
        unfenced.metadata.replicas.push_back(disk_desc);

        ASSERT_TRUE(service.RestoreFromStandbySnapshot({unfenced}, 12, {}));
        auto missing = service.GetReplicaList("legacy_snap_unfenced_disk_only",
                                              kDefaultTenant);
        ASSERT_FALSE(missing);
        EXPECT_EQ(missing.error(), ErrorCode::OBJECT_NOT_FOUND);
    }
}

}  // namespace mooncake::test

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
