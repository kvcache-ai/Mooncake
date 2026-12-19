#include "ha/promotion_context.h"

#include <gtest/gtest.h>

#include <cstdlib>
#include <filesystem>
#include <map>
#include <mutex>
#include <type_traits>

#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_storage.h"
#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_provider.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/batch_oplog/writer.h"
#include "ha/snapshot/object/backends/local/local_file_snapshot_object_store.h"
#include "ha/standby_controller.h"
#include "hot_standby_service.h"
#include "master_service.h"
#include "master_service/master_service_test_peer.h"

namespace mooncake::test {
namespace {

class MemoryBackend final : public HaKvBackend {
   public:
    ErrorCode DeleteRange(std::string_view, std::string_view) override {
        return ErrorCode::INVALID_PARAMS;
    }

    ErrorCode Get(std::string_view key, std::string& value) override {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = values_.find(std::string(key));
        if (it == values_.end()) {
            return ErrorCode::ETCD_KEY_NOT_EXIST;
        }
        value = it->second;
        return ErrorCode::OK;
    }

    ErrorCode Put(std::string_view key, std::string_view value) override {
        std::lock_guard<std::mutex> lock(mutex_);
        values_[std::string(key)] = std::string(value);
        return ErrorCode::OK;
    }

    ErrorCode Range(std::string_view begin, std::string_view end, size_t limit,
                    std::vector<KvPair>& output) override {
        std::lock_guard<std::mutex> lock(mutex_);
        output.clear();
        for (const auto& [key, value] : values_) {
            if (key >= begin && key < end &&
                (limit == 0 || output.size() < limit)) {
                output.push_back({key, value});
            }
        }
        return ErrorCode::OK;
    }

    bool SupportsTxn() const override { return true; }

    ErrorCode Txn(const KvTxn& txn) override {
        for (const auto& put : txn.puts) {
            auto error = Put(put.key, put.value);
            if (error != ErrorCode::OK) {
                return error;
            }
        }
        return ErrorCode::OK;
    }

   private:
    std::mutex mutex_;
    std::map<std::string, std::string> values_;
};

std::unique_ptr<HotStandbyService> MakeBatchSnapshotStandby(
    const std::shared_ptr<MemoryBackend>& backend,
    LocalFileSnapshotObjectStore& object_store,
    bool enable_oplog_following = true) {
    HotStandbyConfig config;
    config.enable_snapshot_bootstrap = false;
    config.enable_oplog_following = enable_oplog_following;
    config.oplog_poll_interval_ms = 1;
    config.batch_oplog_retry_timeout_sec = 0;
    auto standby = std::make_unique<HotStandbyService>(config);
    standby->SetBatchKvBackend(backend);
    standby->SetBatchOpLogSnapshotProvider(
        std::make_unique<BatchOpLogSnapshotProvider>(
            "promotion-test", *backend, object_store, "snapshots"));
    return standby;
}

}  // namespace

static_assert(std::is_move_constructible_v<ha::PromotionContext>);
static_assert(!std::is_copy_constructible_v<ha::PromotionContext>);

TEST(BatchOpLogPromotionTest, EmptyStoreContextIsMoveOnly) {
    ha::PromotionContext context;
    context.metadata_store = std::make_unique<StandbyMetadataStore>();
    context.applied_cursor = {.batch_id = 0, .last_seq = 0};

    auto moved = std::move(context);
    ASSERT_TRUE(moved.metadata_store);
    EXPECT_EQ(0u, moved.metadata_store->GetKeyCount());
}

TEST(BatchOpLogPromotionTest, DetachesStoreWithFinalCursorAndProducerView) {
    auto backend = std::make_shared<MemoryBackend>();
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(BuildDurablePrefixKey("promotion-test"),
                     EncodeDurablePrefix({.batch_id = 0, .last_seq = 0})));
    ASSERT_EQ(ErrorCode::OK,
              backend->Put(BuildProducerViewKey("promotion-test"), "7"));
    LocalFileSnapshotObjectStore object_store(
        "/tmp/mooncake-n07-promotion-success");
    auto standby = MakeBatchSnapshotStandby(backend, object_store);
    ASSERT_EQ(ErrorCode::OK, standby->Start("", "", "promotion-test"));

    auto handoff = standby->PromoteAndDetach();

    ASSERT_TRUE(handoff.has_value());
    ASSERT_TRUE(handoff->metadata_store);
    EXPECT_EQ(DurablePrefix(), handoff->applied_cursor);
    EXPECT_EQ(7, handoff->producer_view_version);
    EXPECT_EQ(std::optional<ReplicaID>(0), handoff->max_replica_id);
    EXPECT_EQ(0u, standby->GetMetadataCount());
}

TEST(BatchOpLogPromotionTest, EmptyStoreWithoutDurablePrefixUsesZeroCursor) {
    auto backend = std::make_shared<MemoryBackend>();
    LocalFileSnapshotObjectStore object_store(
        "/tmp/mooncake-n07-promotion-missing-cursor");
    auto standby = MakeBatchSnapshotStandby(backend, object_store);
    ASSERT_EQ(ErrorCode::OK, standby->Start("", "", "promotion-test"));

    auto handoff = standby->PromoteAndDetach();

    ASSERT_TRUE(handoff.has_value());
    EXPECT_EQ(DurablePrefix(), handoff->applied_cursor);
    EXPECT_EQ(std::optional<ReplicaID>(0), handoff->max_replica_id);
    ASSERT_TRUE(handoff->metadata_store);
    EXPECT_EQ(ha::StandbyPhase::kStopped, standby->GetPhase());
    EXPECT_EQ(0u, standby->GetMetadataCount());
}

TEST(BatchOpLogPromotionTest, SnapshotOnlyProviderPromotesThroughUnifiedPath) {
    auto backend = std::make_shared<MemoryBackend>();
    LocalFileSnapshotObjectStore object_store(
        "/tmp/mooncake-n07-promotion-snapshot-only");
    auto standby = MakeBatchSnapshotStandby(backend, object_store,
                                            /*enable_oplog_following=*/false);
    ASSERT_EQ(ErrorCode::OK, standby->Start("", "", "promotion-test"));

    auto promoted = standby->PromoteAndDetach();
    ASSERT_TRUE(promoted.has_value()) << toString(promoted.error());
    EXPECT_EQ(DurablePrefix(), promoted->applied_cursor);
    EXPECT_FALSE(promoted->max_replica_id.has_value());
    EXPECT_EQ(0u, promoted->applied_seq_id);
    ASSERT_NE(nullptr, promoted->metadata_store);
    EXPECT_EQ(0u, promoted->metadata_store->GetKeyCount());
}

TEST(BatchOpLogPromotionTest, RecreatesStoreAfterBatchDetachOnRestart) {
    auto backend = std::make_shared<MemoryBackend>();
    LocalFileSnapshotObjectStore object_store(
        "/tmp/mooncake-n07-promotion-restart");
    auto standby = MakeBatchSnapshotStandby(backend, object_store);
    ASSERT_EQ(ErrorCode::OK, standby->Start("", "", "promotion-test"));
    ASSERT_TRUE(standby->PromoteAndDetach().has_value());

    ASSERT_EQ(ErrorCode::OK, standby->Start("", "", "promotion-test"));
    EXPECT_EQ(ha::StandbyPhase::kFollowing, standby->GetPhase());
    EXPECT_EQ(0u, standby->GetMetadataCount());
}

TEST(BatchOpLogPromotionTest, EmptyStoreRestoresWithoutChunks) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    ha::PromotionContext context;
    context.metadata_store = std::make_unique<StandbyMetadataStore>();
    context.applied_cursor = {.batch_id = 0, .last_seq = 0};

    EXPECT_TRUE(service.RestoreFromPromotionContext(context, 1).has_value());
    ASSERT_TRUE(context.metadata_store);
    EXPECT_EQ(0u, context.metadata_store->GetKeyCount());
}

TEST(BatchOpLogPromotionTest,
     RestoresBatchSnapshotMetadataWithManagedAttributes) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    auto metadata = std::make_unique<StandbyMetadataStore>();
    StandbyObjectMetadata object;
    object.client_id = {4, 9};
    object.size = 8192;
    object.group_id = "managed-group";
    object.data_type = ObjectDataType::WEIGHT;
    object.hard_pinned = true;
    object.replicas.push_back(
        {.id = 11,
         .descriptor_variant = DiskDescriptor{.file_path = "managed-weight",
                                              .object_size = object.size},
         .status = ReplicaStatus::COMPLETE});
    metadata->PutObject("tenant", "managed-weight", object);

    ha::PromotionContext context;
    context.metadata_store = std::move(metadata);
    context.applied_seq_id = 1;
    context.applied_cursor = {.batch_id = 1, .last_seq = 1};
    context.max_replica_id = 11;
    const auto result = service.RestoreFromPromotionContext(context, 1);
    ASSERT_TRUE(result.has_value()) << toString(result.error());

    MasterServiceTestPeer::MetadataAccessorRO accessor(
        &service, MasterServiceTestPeer::ObjectIdentity{TenantId("tenant"),
                                                        "managed-weight"});
    ASSERT_TRUE(accessor.IsPublished());
    const auto& restored = accessor.Get();
    EXPECT_EQ(object.client_id, restored.client_id);
    EXPECT_EQ(object.group_id, restored.group_id);
    EXPECT_EQ(object.data_type, restored.data_type);
    EXPECT_TRUE(restored.IsHardPinned());
    EXPECT_EQ(TenantId("tenant"), accessor.GetTenantId());
    EXPECT_EQ("managed-weight", accessor.GetKey());
}

TEST(BatchOpLogPromotionTest,
     NonBatchOpLogContextStreamsFromMetadataStoreWithoutSnapshotCopy) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    auto metadata = std::make_unique<StandbyMetadataStore>();
    StandbyObjectMetadata object;
    object.client_id = {2, 3};
    object.size = 4096;
    object.replicas.push_back(
        {.id = 19,
         .descriptor_variant = DiskDescriptor{.file_path = "plain-oplog-disk",
                                              .object_size = object.size},
         .status = ReplicaStatus::COMPLETE});
    metadata->PutObject("tenant-x", "k-stream", object);

    ha::PromotionContext context;
    context.metadata_store = std::move(metadata);
    context.applied_seq_id = 5;
    const auto result = service.RestoreFromPromotionContext(context, 1);
    ASSERT_TRUE(result.has_value()) << toString(result.error());

    MasterServiceTestPeer::MetadataAccessorRO accessor(
        &service, MasterServiceTestPeer::ObjectIdentity{TenantId("tenant-x"),
                                                        "k-stream"});
    ASSERT_TRUE(accessor.IsPublished());
    EXPECT_EQ(object.client_id, accessor.Get().client_id);
}

TEST(BatchOpLogPromotionTest, RejectsInvalidDuplicateOrMismatchedReplicaIds) {
    auto make_context = [](const std::vector<ReplicaID>& ids,
                           std::optional<ReplicaID> expected_max) {
        auto metadata = std::make_unique<StandbyMetadataStore>();
        StandbyObjectMetadata object;
        object.client_id = {1, 2};
        object.size = 1024;
        for (ReplicaID id : ids) {
            object.replicas.push_back(
                {.id = id,
                 .descriptor_variant =
                     DiskDescriptor{.file_path = "disk-" + std::to_string(id),
                                    .object_size = object.size},
                 .status = ReplicaStatus::COMPLETE});
        }
        metadata->PutObject("tenant", "obj", object);
        ha::PromotionContext ctx;
        ctx.metadata_store = std::move(metadata);
        ctx.applied_seq_id = 1;
        ctx.applied_cursor = {.batch_id = 1, .last_seq = 1};
        ctx.max_replica_id = expected_max;
        return ctx;
    };

    ha::PromotionContext bad_contexts[] = {
        make_context({0}, std::nullopt),
        make_context({7, 7}, 7),
        make_context({11}, 12),
    };
    for (const auto& bad_ctx : bad_contexts) {
        MasterService service(
            MasterServiceConfig::builder().set_enable_ha(false).build());
        const auto result = service.RestoreFromPromotionContext(bad_ctx, 1);
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(ErrorCode::INVALID_PARAMS, result.error());
    }

    MasterService valid_service(
        MasterServiceConfig::builder().set_enable_ha(false).build());
    const auto valid_ctx = make_context({11}, 11);
    EXPECT_TRUE(
        valid_service.RestoreFromPromotionContext(valid_ctx, 1).has_value());
}

TEST(BatchOpLogPromotionTest,
     SnapshotOnlyBootstrapPopulatesCursorProducerViewAndMaxReplicaId) {
    char dir_template[] = "/tmp/mooncake-snapshot-only-promote-XXXXXX";
    const char* root = ::mkdtemp(dir_template);
    ASSERT_NE(nullptr, root);
    struct DirCleanup {
        std::string path;
        ~DirCleanup() {
            std::error_code ec;
            std::filesystem::remove_all(path, ec);
        }
    } cleanup{root};

    LocalFileSnapshotObjectStore object_store(root);
    StandbyMetadataStore source_store;
    StandbyObjectMetadata object;
    object.client_id = {3, 4};
    object.size = 2048;
    object.replicas.push_back(
        {.id = 42,
         .descriptor_variant = DiskDescriptor{.file_path = "snap-disk",
                                              .object_size = object.size},
         .status = ReplicaStatus::COMPLETE});
    source_store.PutObject("tenant", "snap-key", object);

    BatchOpLogSnapshotWriter writer(object_store);
    const DurablePrefix cursor{.batch_id = 2, .last_seq = 3};
    auto descriptor = writer.Write({.cursor = cursor,
                                    .producer_view_version = 9,
                                    .metadata_store = source_store},
                                   "snapshots", "2-9", /*chunk_object_count=*/1,
                                   /*created_at_ms=*/1000);
    ASSERT_TRUE(descriptor.has_value()) << descriptor.error();

    auto backend = std::make_shared<MemoryBackend>();
    ASSERT_EQ(
        ErrorCode::OK,
        backend->Put(ha::BuildBatchOpLogSnapshotLatestKey("snapshot-only-test"),
                     *descriptor));
    ASSERT_EQ(ErrorCode::OK,
              backend->Put(BuildDurablePrefixKey("snapshot-only-test"),
                           EncodeDurablePrefix(cursor)));

    HotStandbyConfig config;
    config.enable_snapshot_bootstrap = true;
    config.enable_oplog_following = false;
    config.oplog_poll_interval_ms = 1;
    config.batch_oplog_retry_timeout_sec = 0;
    HotStandbyService standby(config);
    standby.SetBatchKvBackend(backend);
    standby.SetBatchOpLogSnapshotProvider(
        std::make_unique<BatchOpLogSnapshotProvider>(
            "snapshot-only-test", *backend, object_store, "snapshots"));
    ASSERT_EQ(ErrorCode::OK, standby.Start("", "", "snapshot-only-test"));

    auto promoted = standby.PromoteAndDetach();
    ASSERT_TRUE(promoted.has_value()) << toString(promoted.error());
    EXPECT_EQ(3u, promoted->applied_seq_id);
    EXPECT_EQ(cursor, promoted->applied_cursor);
    EXPECT_EQ(9, promoted->producer_view_version);
    EXPECT_EQ(std::optional<ReplicaID>(42), promoted->max_replica_id);
    ASSERT_NE(nullptr, promoted->metadata_store);
    EXPECT_TRUE(
        promoted->metadata_store->GetObject("tenant", "snap-key").has_value());
}

}  // namespace mooncake::test
