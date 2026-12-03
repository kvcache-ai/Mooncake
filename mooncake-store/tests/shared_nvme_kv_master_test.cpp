#include "master_service.h"
#include "master_service/master_service_test_peer.h"

#include <gtest/gtest.h>

namespace mooncake {
namespace {

class SharedNvmeKvMasterTest : public ::testing::Test {
   protected:
    void SetUp() override {
        shared_.replica_num = 0;
        shared_.shared_nvme_kv_replica_num = 1;
        master_ = std::make_unique<MasterService>(config_);
    }

    MasterServiceConfig config_;
    std::unique_ptr<MasterService> master_;
    ReplicateConfig shared_;
    const UUID client_ = generate_uuid();
    const TenantId tenant_ = TenantId::Default();
};

TEST_F(SharedNvmeKvMasterTest, UpsertCannotTakeOverExistingSharedObject) {
    auto start = master_->PutStart(client_, "key", tenant_, 1024, shared_);
    ASSERT_TRUE(start);
    ASSERT_EQ(start->size(), 1);
    const auto replica_id = start->front().id;
    const auto allocation =
        start->front().get_shared_kv_descriptor().allocation_id;
    const auto generation = start->front().write_generation;
    ASSERT_TRUE(master_->PutEnd(
        client_, ObjectMeta{"key", std::nullopt, generation, allocation},
        tenant_, ReplicaType::ALL));

    auto upsert =
        master_->UpsertStart(client_, "key", tenant_, 1024, ReplicateConfig{});
    ASSERT_FALSE(upsert);
    EXPECT_EQ(upsert.error(), ErrorCode::NOT_SUPPORTED);
    auto query = master_->GetReplicaList("key", tenant_);
    ASSERT_TRUE(query);
    ASSERT_EQ(query->replicas.size(), 1);
    EXPECT_EQ(query->replicas.front().id, replica_id);
    EXPECT_EQ(query->replicas.front().status, ReplicaStatus::COMPLETE);
}

TEST_F(SharedNvmeKvMasterTest, LateEndRevokeAndMissCannotAffectNewAllocation) {
    auto old = master_->PutStart(client_, "key", tenant_, 1024, shared_);
    ASSERT_TRUE(old);
    const auto old_id = old->front().get_shared_kv_descriptor().allocation_id;
    ASSERT_TRUE(master_->PutRevoke(
        client_,
        ObjectMeta{"key", std::nullopt, old->front().write_generation, old_id},
        tenant_, ReplicaType::ALL));
    auto current = master_->PutStart(client_, "key", tenant_, 1024, shared_);
    ASSERT_TRUE(current);
    const auto id = current->front().get_shared_kv_descriptor().allocation_id;
    const auto current_gen = current->front().write_generation;
    ASSERT_NE(old_id, id);

    for (uint64_t stale : {uint64_t{0}, old_id}) {
        for (auto type :
             {ReplicaType::ALL, ReplicaType::MEMORY, ReplicaType::NOF_SSD,
              ReplicaType::DFS, ReplicaType::SHARED_NVME_KV}) {
            auto end = master_->PutEnd(
                client_, ObjectMeta{"key", std::nullopt, current_gen, stale},
                tenant_, type);
            ASSERT_FALSE(end);
            EXPECT_EQ(end.error(), ErrorCode::INVALID_WRITE);
            auto revoke = master_->PutRevoke(
                client_, ObjectMeta{"key", std::nullopt, current_gen, stale},
                tenant_, type);
            ASSERT_FALSE(revoke);
            EXPECT_EQ(revoke.error(), ErrorCode::INVALID_WRITE);
        }
    }
    ASSERT_TRUE(master_->PutEnd(
        client_, ObjectMeta{"key", std::nullopt, current_gen, id}, tenant_,
        ReplicaType::ALL));
    ASSERT_TRUE(master_->InvalidateSharedKv("key", tenant_, old_id));
    auto query = master_->GetReplicaList("key", tenant_);
    ASSERT_TRUE(query);
    ASSERT_EQ(query->replicas.size(), 1);
    EXPECT_EQ(query->replicas.front().get_shared_kv_descriptor().allocation_id,
              id);
    ASSERT_TRUE(master_->InvalidateSharedKv("key", tenant_, id));
    EXPECT_FALSE(master_->GetReplicaList("key", tenant_));
}

TEST_F(SharedNvmeKvMasterTest, StandaloneSoftPinRemainsUnsupported) {
    auto start = master_->PutStart(client_, "key", tenant_, 1024, shared_);
    ASSERT_TRUE(start);
    const auto id = start->front().get_shared_kv_descriptor().allocation_id;
    ASSERT_TRUE(master_->PutEnd(
        client_,
        ObjectMeta{"key", std::nullopt, start->front().write_generation, id},
        tenant_, ReplicaType::ALL));

    for (uint64_t ttl_ms : {uint64_t{0}, uint64_t{10000}}) {
        auto results = master_->BatchUpdateSoftPin({"key"}, tenant_, ttl_ms);
        ASSERT_EQ(results.size(), 1);
        ASSERT_FALSE(results.front());
        EXPECT_EQ(results.front().error(), ErrorCode::NOT_SUPPORTED);
    }

    auto query = master_->GetReplicaList("key", tenant_);
    ASSERT_TRUE(query);
    ASSERT_EQ(query->replicas.size(), 1);
    EXPECT_EQ(query->replicas.front().get_shared_kv_descriptor().allocation_id,
              id);
    EXPECT_EQ(query->replicas.front().status, ReplicaStatus::COMPLETE);
}

TEST_F(SharedNvmeKvMasterTest, KvEventsTrackPublicationAndInvalidation) {
    test::MasterServiceTestPeer peer(*master_);
    peer.SetKvTenantEpochTrackingForTesting(true);
    const std::string key = "shared_kv_media";
    const auto identity = peer.MakeObjectIdentityForRequest(key, tenant_);
    auto media = [&]() -> std::optional<uint8_t> {
        auto guard = peer.GetOrCreateNamespace(identity.tenant_id)
                         .objects.Read(identity.user_key);
        if (!guard) {
            return std::nullopt;
        }
        return guard->state().announced_kv_media;
    };

    auto start = master_->PutStart(client_, key, tenant_, 1024, shared_);
    ASSERT_TRUE(start);
    const auto id = start->front().get_shared_kv_descriptor().allocation_id;
    EXPECT_EQ(media(), std::optional<uint8_t>{0});

    ASSERT_TRUE(master_->PutEnd(
        client_,
        ObjectMeta{key, std::nullopt, start->front().write_generation, id},
        tenant_, ReplicaType::SHARED_NVME_KV));
    EXPECT_EQ(media(), std::optional<uint8_t>{KvEventPublisher::kMediumDisk});

    ASSERT_TRUE(master_->InvalidateSharedKv(key, tenant_, id + 1));
    EXPECT_EQ(media(), std::optional<uint8_t>{KvEventPublisher::kMediumDisk});
    ASSERT_TRUE(master_->InvalidateSharedKv(key, tenant_, id));
    EXPECT_FALSE(media().has_value());

    auto next = master_->PutStart(client_, key, tenant_, 1024, shared_);
    ASSERT_TRUE(next);
    EXPECT_EQ(media(), std::optional<uint8_t>{0});
    const auto next_id = next->front().get_shared_kv_descriptor().allocation_id;
    ASSERT_TRUE(master_->PutRevoke(
        client_,
        ObjectMeta{key, std::nullopt, next->front().write_generation, next_id},
        tenant_, ReplicaType::SHARED_NVME_KV));
    EXPECT_FALSE(media().has_value());
}

TEST_F(SharedNvmeKvMasterTest, FlexibleWriteCanPublishWithoutMemoryAllocation) {
    shared_.replica_num = 1;
    auto start = master_->PutStart(client_, "key", tenant_, 1024, shared_);
    ASSERT_TRUE(start);
    ASSERT_EQ(start->size(), 1);
    ASSERT_TRUE(start->front().is_shared_kv_replica());
    const auto id = start->front().get_shared_kv_descriptor().allocation_id;
    ASSERT_TRUE(master_->PutEnd(
        client_,
        ObjectMeta{"key", std::nullopt, start->front().write_generation, id},
        tenant_, ReplicaType::SHARED_NVME_KV));
    auto query = master_->GetReplicaList("key", tenant_);
    ASSERT_TRUE(query);
    ASSERT_EQ(query->replicas.size(), 1);
    EXPECT_EQ(query->replicas.front().status, ReplicaStatus::COMPLETE);
}

}  // namespace
}  // namespace mooncake
