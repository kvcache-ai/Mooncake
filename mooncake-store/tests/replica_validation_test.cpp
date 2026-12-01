#include "master_service_test_fixture.h"

namespace mooncake::test {
namespace {
class ReplicaValidationTest : public MasterServiceTest {
   protected:
    void ExpireLease(MasterService& service, const std::string& key) {
        auto hold = MasterServiceTestPeer::WriteObject(
            service, {TenantId::Default(), key});
        ASSERT_TRUE(hold);
        hold->metadata().lease_->SetDeadline(std::chrono::system_clock::now() -
                                             std::chrono::seconds(1));
    }
    void ExpectInvalid(MasterService& service, const std::string& key,
                       ReplicaID id) {
        auto result = service.ValidateReplica(key, id, TenantId::Default());
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error(), ErrorCode::LEASE_EXPIRED);
    }
};

TEST_F(ReplicaValidationTest,
       ValidationDoesNotGrantLeaseAndChecksTenantAndKey) {
    MasterService service(MakeStrictTenantConfig({"default", "other"}));
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.require_replica_id_fencing = true;
    auto started = service.PutStart(context.client_id, "key",
                                    TenantId::Default(), 1024, config);
    ASSERT_TRUE(started);
    const auto id = started->front().id;
    ExpectInvalid(service, "key", id);
    ASSERT_TRUE(service.PutEnd(
        context.client_id, ObjectMeta::ForWrite("key", std::nullopt, *started),
        TenantId::Default(), ReplicaType::MEMORY));
    ExpireLease(service, "key");
    ASSERT_TRUE(service.ValidateReplica("key", id, TenantId::Default()));
    {
        auto hold = MasterServiceTestPeer::ReadObject(
            service, {TenantId::Default(), "key"});
        ASSERT_TRUE(hold);
        EXPECT_TRUE(hold->metadata().IsLeaseExpired());
    }
    ExpectInvalid(service, "key", 0);
    ExpectInvalid(service, "missing", id);
    EXPECT_FALSE(service.ValidateReplica("key", id, TenantId("other")));
    ASSERT_TRUE(service.Remove("key", TenantId::Default()));
    ExpectInvalid(service, "key", id);
}

TEST_F(ReplicaValidationTest, InPlaceUpsertRotatesIdAndRekeysDynamicMetadata) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.require_replica_id_fencing = true;
    auto initial = service.PutStart(context.client_id, "key",
                                    TenantId::Default(), 1024, config);
    ASSERT_TRUE(initial);
    const auto old_id = initial->front().id;
    ASSERT_TRUE(service.PutEnd(
        context.client_id, ObjectMeta::ForWrite("key", std::nullopt, *initial),
        TenantId::Default(), ReplicaType::MEMORY));
    {
        auto hold = MasterServiceTestPeer::WriteObject(
            service, {TenantId::Default(), "key"});
        ObjectMetadata::DynamicReplicaRecord record;
        record.target_domain = "domain";
        record.complete = true;
        hold->metadata().MarkDynamicReplica(old_id, std::move(record));
    }
    ExpireLease(service, "key");
    auto write = service.UpsertStart(context.client_id, "key",
                                     TenantId::Default(), 1024, config);
    ASSERT_TRUE(write);
    const auto new_id = write->front().id;
    EXPECT_NE(old_id, new_id);
    EXPECT_EQ(initial->front()
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_,
              write->front()
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_);
    ExpectInvalid(service, "key", old_id);
    ExpectInvalid(service, "key", new_id);
    {
        auto hold = MasterServiceTestPeer::ReadObject(
            service, {TenantId::Default(), "key"});
        const auto& dynamic = hold->metadata().DynamicReplicas();
        EXPECT_FALSE(dynamic.contains(old_id));
        ASSERT_TRUE(dynamic.contains(new_id));
        EXPECT_FALSE(dynamic.at(new_id).complete);
        EXPECT_EQ(dynamic.at(new_id).target_domain, "domain");
    }
    // A completion from a different writer cannot make either ID readable.
    EXPECT_FALSE(service.UpsertEnd(
        generate_uuid(), ObjectMeta::ForWrite("key", std::nullopt, *write),
        TenantId::Default(), ReplicaType::MEMORY));
    ExpectInvalid(service, "key", new_id);
    ASSERT_TRUE(service.UpsertEnd(
        context.client_id, ObjectMeta::ForWrite("key", std::nullopt, *write),
        TenantId::Default(), ReplicaType::MEMORY));
    ExpectInvalid(service, "key", old_id);
    EXPECT_TRUE(service.ValidateReplica("key", new_id, TenantId::Default()));
    {
        auto hold = MasterServiceTestPeer::ReadObject(
            service, {TenantId::Default(), "key"});
        EXPECT_TRUE(hold->metadata().DynamicReplicas().at(new_id).complete);
    }
}

TEST_F(ReplicaValidationTest, FailedWriteRevokeAndRecreateNeverRestoreOldId) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.require_replica_id_fencing = true;
    auto initial = service.PutStart(context.client_id, "key",
                                    TenantId::Default(), 1024, config);
    ASSERT_TRUE(initial);
    const auto old_id = initial->front().id;
    ASSERT_TRUE(service.PutEnd(
        context.client_id, ObjectMeta::ForWrite("key", std::nullopt, *initial),
        TenantId::Default(), ReplicaType::MEMORY));
    ExpireLease(service, "key");
    auto write = service.UpsertStart(context.client_id, "key",
                                     TenantId::Default(), 1024, config);
    ASSERT_TRUE(write);
    const auto failed_id = write->front().id;
    ASSERT_TRUE(service.RevokeWrite(
        context.client_id, ObjectMeta::ForWrite("key", std::nullopt, *write),
        TenantId::Default(), ReplicaType::MEMORY));
    ExpectInvalid(service, "key", old_id);
    ExpectInvalid(service, "key", failed_id);
    EXPECT_FALSE(service.PutEnd(context.client_id, "key", TenantId::Default(),
                                ReplicaType::MEMORY));
    auto retry = service.PutStart(context.client_id, "key", TenantId::Default(),
                                  1024, config);
    ASSERT_TRUE(retry);
    EXPECT_NE(retry->front().id, old_id);
    EXPECT_NE(retry->front().id, failed_id);
    ExpectInvalid(service, "key", retry->front().id);
    ASSERT_TRUE(service.PutEnd(
        context.client_id, ObjectMeta::ForWrite("key", std::nullopt, *retry),
        TenantId::Default(), ReplicaType::MEMORY));
    EXPECT_TRUE(
        service.ValidateReplica("key", retry->front().id, TenantId::Default()));
    ASSERT_TRUE(service.Remove("key", TenantId::Default(), true));
    ExpectInvalid(service, "key", retry->front().id);
}

TEST_F(ReplicaValidationTest, RejectedMutationsPreserveUnmodifiedReplicaId) {
    MasterServiceConfig settings;
    settings.memory_allocator = BufferAllocatorType::OFFSET;
    settings.default_kv_lease_ttl = 10000;
    MasterService service(settings);
    const auto context = PrepareSimpleSegment(service, "segment",
                                              kDefaultSegmentBase, 1024 * 1024);
    ReplicateConfig config;
    config.require_replica_id_fencing = true;
    auto initial = service.PutStart(context.client_id, "key",
                                    TenantId::Default(), 1024 * 1024, config);
    ASSERT_TRUE(initial);
    const auto id = initial->front().id;
    ASSERT_TRUE(service.PutEnd(
        context.client_id, ObjectMeta::ForWrite("key", std::nullopt, *initial),
        TenantId::Default(), ReplicaType::MEMORY));
    ASSERT_TRUE(service.GetReplicaList("key", TenantId::Default()));
    // A leased replacement cannot allocate; no writer was given old storage.
    EXPECT_FALSE(service.UpsertStart(context.client_id, "key",
                                     TenantId::Default(), 1024 * 1024, config));
    EXPECT_TRUE(service.ValidateReplica("key", id, TenantId::Default()));
    EXPECT_FALSE(service.Remove("key", TenantId::Default()));
    EXPECT_TRUE(service.ValidateReplica("key", id, TenantId::Default()));
    EXPECT_FALSE(service.PutStart(context.client_id, "key", TenantId::Default(),
                                  1024, config));
    EXPECT_TRUE(service.ValidateReplica("key", id, TenantId::Default()));
}
TEST_F(ReplicaValidationTest,
       LateEndAndRevokeCannotAffectNewWriteFromSameClient) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.require_replica_id_fencing = true;
    auto first = service.PutStart(context.client_id, "key", TenantId::Default(),
                                  1024, config);
    ASSERT_TRUE(first);
    auto second = service.UpsertStart(context.client_id, "key",
                                      TenantId::Default(), 1024, config);
    ASSERT_TRUE(second);
    auto old_write = ObjectMeta::ForWrite("key", std::nullopt, *first);
    auto new_write = ObjectMeta::ForWrite("key", std::nullopt, *second);
    auto wrong_tier = new_write;
    wrong_tier.object_checksum = 123;
    EXPECT_FALSE(service.PutEnd(context.client_id, wrong_tier,
                                TenantId::Default(), ReplicaType::DFS));
    EXPECT_FALSE(service.PutEnd(context.client_id, old_write,
                                TenantId::Default(), ReplicaType::ALL));
    EXPECT_FALSE(service.RevokeWrite(context.client_id, old_write,
                                     TenantId::Default(), ReplicaType::ALL));
    // A legacy notification cannot bypass the fence of a new-protocol write.
    EXPECT_FALSE(service.PutEnd(context.client_id, "key", TenantId::Default(),
                                ReplicaType::ALL));
    EXPECT_FALSE(service.PutRevoke(context.client_id, "key",
                                   TenantId::Default(), ReplicaType::ALL));
    ExpectInvalid(service, "key", second->front().id);
    EXPECT_FALSE(service.Remove("key", TenantId::Default(), true));
    ASSERT_TRUE(service.PutEnd(context.client_id, new_write,
                               TenantId::Default(), ReplicaType::ALL));
    EXPECT_TRUE(service.ValidateReplica("key", second->front().id,
                                        TenantId::Default()));
    EXPECT_FALSE(service.PutEnd(context.client_id, old_write,
                                TenantId::Default(), ReplicaType::ALL));
    EXPECT_TRUE(service.ValidateReplica("key", second->front().id,
                                        TenantId::Default()));
}

TEST_F(ReplicaValidationTest, LegacyCompletionCannotAuthorizeExpiredRead) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    auto write = service.PutStart(context.client_id, "key", TenantId::Default(),
                                  1024, config);
    ASSERT_TRUE(write);
    ASSERT_TRUE(service.PutEnd(context.client_id, "key", TenantId::Default(),
                               ReplicaType::ALL));
    ExpectInvalid(service, "key", write->front().id);
    EXPECT_TRUE(service.GetReplicaList("key", TenantId::Default()));
    ExpireLease(service, "key");
    config.require_replica_id_fencing = true;
    auto replacement = service.UpsertStart(context.client_id, "key",
                                           TenantId::Default(), 1024, config);
    ASSERT_TRUE(replacement);
    // Do not certify a buffer that may still have an unfenced late writer.
    EXPECT_NE(write->front()
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_,
              replacement->front()
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_);
    ASSERT_TRUE(service.UpsertEnd(
        context.client_id,
        ObjectMeta::ForWrite("key", std::nullopt, *replacement),
        TenantId::Default(), ReplicaType::ALL));
    EXPECT_TRUE(service.ValidateReplica("key", replacement->front().id,
                                        TenantId::Default()));
}

TEST_F(ReplicaValidationTest,
       CopyCompletionDoesNotInheritSourceValidationEligibility) {
    MasterService service;
    const auto source = PrepareSimpleSegment(service, "source");
    PrepareSimpleSegment(service, "target",
                         kDefaultSegmentBase + kDefaultSegmentSize);
    ReplicateConfig config;
    config.preferred_segment = "source";
    config.require_replica_id_fencing = true;
    auto write = service.PutStart(source.client_id, "key", TenantId::Default(),
                                  1024, config);
    ASSERT_TRUE(write);
    ASSERT_TRUE(service.PutEnd(
        source.client_id, ObjectMeta::ForWrite("key", std::nullopt, *write),
        TenantId::Default(), ReplicaType::MEMORY));
    ASSERT_TRUE(service.CopyStart(source.client_id, "key", TenantId::Default(),
                                  "source", {"target"}));
    ASSERT_TRUE(service.CopyEnd(source.client_id, "key", TenantId::Default()));
    auto query = service.GetReplicaList("key", TenantId::Default());
    ASSERT_TRUE(query);
    ASSERT_EQ(query->replicas.size(), 2u);
    for (const auto& replica : query->replicas) {
        if (replica.id == write->front().id) {
            EXPECT_TRUE(service.ValidateReplica("key", replica.id,
                                                TenantId::Default()));
        } else {
            ExpectInvalid(service, "key", replica.id);
        }
    }
}

}  // namespace
}  // namespace mooncake::test
