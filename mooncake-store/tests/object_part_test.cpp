// object_part_test.cpp
//
// The content the envelope now holds in a part: the operations on the part
// itself, the envelope's forwarding to its single part, and the OpLog payload
// that carries the fields.

#include "object_metadata.h"
#include "object_part.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <utility>
#include <vector>

#include <glog/logging.h>
#include <gtest/gtest.h>

#include "master_config.h"
#include "master_service.h"
#include "master_service/master_service_test_peer.h"
#include "metadata_store.h"
#include "replica.h"

namespace mooncake {
namespace {

constexpr size_t kObjectLength = 4096;
constexpr uint64_t kChecksum = 77;
constexpr const char* kGroupId = "group-1";
constexpr auto kWriteTime =
    std::chrono::system_clock::time_point(std::chrono::seconds(1700000000));

// A disk replica names a file and needs no allocator, so a suite about the
// part's own bookkeeping builds one without a segment.
Replica MakeDiskReplica(ReplicaStatus status) {
    return Replica(std::string("file://part-test"), kObjectLength, status);
}

std::vector<Replica> MakeDiskReplicas(
    const std::vector<ReplicaStatus>& statuses) {
    std::vector<Replica> replicas;
    replicas.reserve(statuses.size());
    for (const auto status : statuses) {
        replicas.push_back(MakeDiskReplica(status));
    }
    return replicas;
}

std::unique_ptr<ObjectMetadata> MakeEnvelope(size_t length,
                                             std::vector<Replica>&& replicas) {
    return std::make_unique<ObjectMetadata>(
        UUID{1, 2}, kWriteTime, length, std::move(replicas), std::nullopt,
        false, ObjectDataType::UNKNOWN, std::string(kGroupId));
}

}  // namespace

// Building the OpLog payload needs a service, so this case carries the logging
// setup the other service-backed suites use.
class OplogPayloadTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("OplogPayloadTest");
        FLAGS_logtostderr = true;
    }

    // glog rejects a second InitGoogleLogging with the same process, so each
    // case releases the one it took.
    void TearDown() override { google::ShutdownGoogleLogging(); }
};

TEST(ObjectPartTest, HoldsItsLength) {
    ObjectPart part(kObjectLength, std::vector<Replica>{});

    EXPECT_EQ(part.length(), kObjectLength);
    EXPECT_TRUE(part.replicas().empty());
}

TEST(ObjectPartTest, AppendsReplicasAndReadsThemThroughTheSpan) {
    ObjectPart part(kObjectLength, std::vector<Replica>{});
    auto replicas =
        MakeDiskReplicas({ReplicaStatus::COMPLETE, ReplicaStatus::PROCESSING});
    const ReplicaID processing_id = replicas.back().id();
    part.AddReplicas(std::move(replicas));

    EXPECT_EQ(part.replicas().size(), 2u);
    EXPECT_TRUE(
        std::ranges::any_of(part.replicas(), Replica::fn_is_processing));
    EXPECT_FALSE(
        std::ranges::all_of(part.replicas(), Replica::fn_is_completed));
    EXPECT_TRUE(std::ranges::any_of(part.replicas(), [&](const Replica& r) {
        return r.id() == processing_id;
    }));

    // These are disk replicas, so the medium predicates answer false for them.
    EXPECT_FALSE(
        std::ranges::any_of(part.replicas(), Replica::fn_is_memory_replica));
    EXPECT_FALSE(
        std::ranges::any_of(part.replicas(), Replica::fn_is_nof_replica));
}

TEST(ObjectPartTest, TheSpanReachesTheStoredReplicas) {
    ObjectPart part(kObjectLength, std::vector<Replica>{});
    part.AddReplicas(MakeDiskReplicas({ReplicaStatus::PROCESSING}));

    const auto processing =
        std::ranges::find_if(part.replicas(), Replica::fn_is_processing);
    ASSERT_NE(processing, part.replicas().end());
    processing->mark_complete();

    EXPECT_TRUE(std::ranges::all_of(part.replicas(), Replica::fn_is_completed));
}

TEST(ObjectPartTest, PopsOnlyTheMatchingReplicas) {
    ObjectPart part(kObjectLength, std::vector<Replica>{});
    part.AddReplicas(
        MakeDiskReplicas({ReplicaStatus::COMPLETE, ReplicaStatus::PROCESSING,
                          ReplicaStatus::COMPLETE}));

    auto popped = part.PopReplicas(&Replica::fn_is_processing);
    ASSERT_EQ(popped.size(), 1u);
    EXPECT_EQ(popped.front().status(), ReplicaStatus::PROCESSING);
    EXPECT_EQ(part.replicas().size(), 2u);
    EXPECT_TRUE(std::ranges::all_of(part.replicas(), Replica::fn_is_completed));

    const ReplicaID kept_id = part.replicas().front().id();
    auto erased = part.PopReplicas(
        [&](const Replica& replica) { return replica.id() == kept_id; });
    EXPECT_EQ(erased.size(), 1u);
    EXPECT_EQ(part.replicas().size(), 1u);

    auto remaining = part.PopReplicas();
    EXPECT_EQ(remaining.size(), 1u);
    EXPECT_TRUE(part.replicas().empty());
}

// The first replica lives in the part itself, so the common one-replica part
// needs no allocation of its own.
TEST(ObjectPartTest, OneReplicaStaysInsideThePart) {
    ObjectPart part(kObjectLength, MakeDiskReplicas({ReplicaStatus::COMPLETE}));
    ASSERT_EQ(part.replicas().size(), 1u);

    const auto replica =
        reinterpret_cast<std::uintptr_t>(part.replicas().data());
    const auto part_begin = reinterpret_cast<std::uintptr_t>(&part);
    EXPECT_GE(replica, part_begin);
    EXPECT_LT(replica, part_begin + sizeof(ObjectPart));
}

TEST(EnvelopePartTest, TheEnvelopeReadsAndWritesItsSinglePart) {
    auto metadata = MakeEnvelope(kObjectLength,
                                 MakeDiskReplicas({ReplicaStatus::COMPLETE}));
    metadata->SetObjectChecksum(kChecksum);

    // The read accessor and the write accessor name the same part, and the
    // envelope's own operations answer with what that part holds.
    const ObjectPart& part = metadata->GetPart(0);
    EXPECT_EQ(&metadata->MutablePart(0), &part);
    EXPECT_EQ(part.length(), kObjectLength);
    ASSERT_TRUE(metadata->object_checksum().has_value());
    EXPECT_EQ(*metadata->object_checksum(), kChecksum);
    EXPECT_EQ(metadata->TotalLength(), part.length());
    EXPECT_EQ(metadata->CountReplicas(), part.replicas().size());
    EXPECT_EQ(metadata->GetAllReplicas().data(), part.replicas().data());
    EXPECT_EQ(metadata->GetAllReplicas().size(), part.replicas().size());
    EXPECT_TRUE(metadata->HasReplica(&Replica::fn_is_completed));
    EXPECT_THROW((void)metadata->GetPart(1), std::out_of_range);
    EXPECT_THROW((void)metadata->MutablePart(1), std::out_of_range);
}

// The first part lives in the envelope itself, so the common one-part object
// needs no separate part array.
TEST(EnvelopePartTest, TheFirstPartStaysInsideTheEnvelope) {
    auto metadata = MakeEnvelope(kObjectLength,
                                 MakeDiskReplicas({ReplicaStatus::COMPLETE}));

    const auto part = reinterpret_cast<std::uintptr_t>(&metadata->GetPart(0));
    const auto envelope_begin =
        reinterpret_cast<std::uintptr_t>(metadata.get());
    EXPECT_GE(part, envelope_begin);
    EXPECT_LT(part, envelope_begin + sizeof(ObjectMetadata));
}

TEST(EnvelopePartTest, VisitsAndErasesThroughTheEnvelope) {
    auto metadata = MakeEnvelope(
        kObjectLength,
        MakeDiskReplicas({ReplicaStatus::COMPLETE, ReplicaStatus::PROCESSING,
                          ReplicaStatus::COMPLETE}));

    size_t visited = 0;
    const size_t matched = metadata->VisitReplicas(
        &Replica::fn_is_completed, [&](Replica& replica) {
            ++visited;
            EXPECT_EQ(replica.status(), ReplicaStatus::COMPLETE);
        });
    EXPECT_EQ(matched, 2u);
    EXPECT_EQ(visited, 2u);

    // Only the ones the predicate matches leave the part, and what comes out
    // is dropped because the caller here only wants them gone.
    EXPECT_EQ(metadata->EraseReplicas(&Replica::fn_is_processing), 1u);
    EXPECT_EQ(metadata->CountReplicas(), 2u);
    EXPECT_TRUE(metadata->AllReplicas(&Replica::fn_is_completed));

    const ObjectMetadata& read_only = *metadata;
    const size_t counted = read_only.VisitReplicas(&Replica::fn_is_completed,
                                                   [](const Replica&) {});
    EXPECT_EQ(counted, 2u);
}

TEST(EnvelopePartTest, ValidityFollowsThePartsLengthAndReplicas) {
    auto with_replica = MakeEnvelope(
        kObjectLength, MakeDiskReplicas({ReplicaStatus::COMPLETE}));
    EXPECT_TRUE(with_replica->IsValid());

    auto without_replica = MakeEnvelope(kObjectLength, {});
    EXPECT_FALSE(without_replica->IsValid());

    auto without_content =
        MakeEnvelope(0, MakeDiskReplicas({ReplicaStatus::COMPLETE}));
    EXPECT_FALSE(without_content->IsValid());
}

// The OpLog payload must carry the part checksum along with the envelope's
// other fields.
TEST_F(OplogPayloadTest, EveryOplogMetadataSerializerCarriesTheChecksum) {
    MasterService service{MasterServiceConfig{}};
    auto metadata = MakeEnvelope(kObjectLength, {});
    metadata->SetObjectChecksum(kChecksum);

    const auto& object_metadata = *metadata;
    const std::vector<std::string> serialized_payloads{
        test::MasterServiceTestPeer::SerializeMetadataForOpLogForTesting(
            service, object_metadata),
        test::MasterServiceTestPeer::
            SerializeMetadataForOpLogFromReplicaDescriptorsForTesting(
                service, object_metadata, {})};

    for (const auto& bytes : serialized_payloads) {
        MetadataPayload payload;
        ASSERT_EQ(struct_pack::deserialize_to(payload, bytes),
                  struct_pack::errc::ok);
        EXPECT_EQ(payload.client_id, (UUID{1, 2}));
        EXPECT_EQ(payload.size, metadata->TotalLength());
        EXPECT_EQ(payload.group_id.value_or(""), kGroupId);
        EXPECT_EQ(payload.data_type.value_or(ObjectDataType::UNKNOWN),
                  ObjectDataType::UNKNOWN);
        EXPECT_FALSE(payload.hard_pinned.value_or(true));
        ASSERT_TRUE(payload.object_checksum.has_value());
        EXPECT_EQ(payload.object_checksum.value(), kChecksum);
    }
}

TEST(EnvelopePartTest, ColdMetadataAllocatesLazilyAndReclaimsWhenIdle) {
    auto bare = std::make_unique<ObjectMetadata>(
        UUID{1, 2}, std::chrono::system_clock::now(), kObjectLength,
        std::vector<Replica>{});
    EXPECT_FALSE(bare->HasColdMetadata());
    EXPECT_EQ(bare->group_id(), "");
    EXPECT_EQ(bare->residency_affinity_id(), "");
    EXPECT_EQ(bare->session_id(), "");
    EXPECT_EQ(bare->shared_kv_allocation_id(), 0u);
    EXPECT_FALSE(bare->object_checksum().has_value());
    EXPECT_FALSE(bare->GetCommittedSoftPinTimeout().has_value());
    EXPECT_FALSE(bare->IsGrouped());

    // Clearing absent cold fields must never allocate ColdMetadata.
    bare->SetObjectChecksum(std::nullopt);
    bare->SetSessionId("");
    bare->SetSharedKvAllocationId(0);
    bare->SetSoftPinTimeoutForTest(std::nullopt);
    EXPECT_FALSE(bare->ApplySoftPin({SoftPinAction::PRESERVE, {}},
                                    std::chrono::system_clock::now())
                     .active);
    EXPECT_FALSE(bare->ApplySoftPin({SoftPinAction::DISABLE, {}},
                                    std::chrono::system_clock::now())
                     .active);
    EXPECT_FALSE(bare->HasColdMetadata());

    // Each cold field allocates on write and reclaims on clear.
    bare->SetObjectChecksum(kChecksum);
    EXPECT_TRUE(bare->HasColdMetadata());
    EXPECT_EQ(bare->object_checksum(), std::optional<uint64_t>(kChecksum));
    bare->SetObjectChecksum(std::nullopt);
    EXPECT_FALSE(bare->HasColdMetadata());

    bare->SetSessionId("sess-1");
    EXPECT_TRUE(bare->HasColdMetadata());
    EXPECT_EQ(bare->session_id(), "sess-1");
    bare->SetSessionId("");
    EXPECT_FALSE(bare->HasColdMetadata());

    bare->SetSharedKvAllocationId(42);
    EXPECT_TRUE(bare->HasColdMetadata());
    EXPECT_EQ(bare->shared_kv_allocation_id(), 42u);
    bare->SetSharedKvAllocationId(0);
    EXPECT_FALSE(bare->HasColdMetadata());

    const auto now = std::chrono::system_clock::now();
    const auto enabled = bare->ApplySoftPin(
        {SoftPinAction::ENABLE, std::chrono::seconds(60)}, now);
    EXPECT_TRUE(enabled.active);
    EXPECT_EQ(enabled.metric_delta, 1);
    EXPECT_TRUE(bare->HasColdMetadata());
    const auto disabled = bare->ApplySoftPin({SoftPinAction::DISABLE, {}}, now);
    EXPECT_FALSE(disabled.active);
    EXPECT_EQ(disabled.metric_delta, -1);
    EXPECT_FALSE(bare->HasColdMetadata());

    // Extreme time_point::min() must not collide with the unset sentinel.
    const auto min_tp = std::chrono::system_clock::time_point::min();
    bare->SetSoftPinTimeoutForTest(min_tp);
    EXPECT_TRUE(bare->HasColdMetadata());
    EXPECT_TRUE(bare->GetCommittedSoftPinTimeout().has_value());
    EXPECT_FALSE(bare->EvaluateSoftPin(min_tp).active);
    // Shared-lock EvaluateSoftPin must not release cold_.
    EXPECT_TRUE(bare->HasColdMetadata());
    bare->SetSoftPinTimeoutForTest(std::nullopt);
    EXPECT_FALSE(bare->HasColdMetadata());

    // Pending session tag and soft-pin action reclaim once cleared.
    auto replicas = MakeDiskReplicas({ReplicaStatus::PROCESSING});
    const ReplicaID rid = replicas.front().id();
    bare->AddReplicas(std::move(replicas));
    bare->BeginSessionTag("pending-sess", {rid});
    EXPECT_TRUE(bare->HasColdMetadata());
    bare->CommitSessionTag(rid);
    EXPECT_EQ(bare->session_id(), "pending-sess");
    bare->SetSessionId("");
    EXPECT_FALSE(bare->HasColdMetadata());

    // No-op soft-pin actions on a bare object must not allocate ColdMetadata.
    bare->BeginSoftPinAction({SoftPinAction::PRESERVE, {}}, {rid});
    EXPECT_FALSE(bare->HasPendingSoftPinAction());
    EXPECT_FALSE(bare->HasColdMetadata());
    bare->BeginSoftPinAction({SoftPinAction::DISABLE, {}}, {rid});
    EXPECT_FALSE(bare->HasPendingSoftPinAction());
    EXPECT_FALSE(bare->HasColdMetadata());
    bare->BeginSoftPinAction(
        {SoftPinAction::ENABLE, std::chrono::milliseconds::zero()}, {rid});
    EXPECT_FALSE(bare->HasPendingSoftPinAction());
    EXPECT_FALSE(bare->HasColdMetadata());

    bare->BeginSoftPinAction({SoftPinAction::ENABLE, std::chrono::seconds(10)},
                             {rid});
    EXPECT_TRUE(bare->HasPendingSoftPinAction());
    EXPECT_TRUE(bare->HasColdMetadata());
    bare->ClearPendingSoftPinAction();
    EXPECT_FALSE(bare->HasPendingSoftPinAction());
    EXPECT_FALSE(bare->HasColdMetadata());

    // Overwriting a pending ENABLE with a no-op PRESERVE clears and reclaims.
    bare->BeginSoftPinAction({SoftPinAction::ENABLE, std::chrono::seconds(10)},
                             {rid});
    EXPECT_TRUE(bare->HasPendingSoftPinAction());
    bare->BeginSoftPinAction({SoftPinAction::PRESERVE, {}}, {rid});
    EXPECT_FALSE(bare->HasPendingSoftPinAction());
    EXPECT_FALSE(bare->HasColdMetadata());

    // When a committed soft-pin already exists, DISABLE/PRESERVE still record
    // a pending action so CommitPendingSoftPin can update or expire it.
    ASSERT_TRUE(bare->ApplySoftPin(
                        {SoftPinAction::ENABLE, std::chrono::seconds(60)}, now)
                    .active);
    bare->BeginSoftPinAction({SoftPinAction::DISABLE, {}}, {rid});
    EXPECT_TRUE(bare->HasPendingSoftPinAction());
    EXPECT_TRUE(bare->PendingSoftPinOwnsReplica(rid));
    const auto committed_disable = bare->CommitPendingSoftPin(now);
    EXPECT_FALSE(committed_disable.active);
    EXPECT_EQ(committed_disable.metric_delta, -1);
    EXPECT_FALSE(bare->HasPendingSoftPinAction());
    EXPECT_FALSE(bare->HasColdMetadata());

    // Group lease attach/detach updates ActiveLease, resets inline_lease_ on
    // detach (matching prior placement-new semantics), and keeps group_id.
    auto grouped = MakeEnvelope(kObjectLength, {});
    EXPECT_TRUE(grouped->IsGrouped());
    EXPECT_TRUE(grouped->HasColdMetadata());
    EXPECT_EQ(grouped->GroupLeaseRaw(), nullptr);
    const auto pre_attach_deadline = now + std::chrono::seconds(30);
    grouped->SetLeaseDeadline(pre_attach_deadline);
    EXPECT_EQ(grouped->EvictionDeadline(), pre_attach_deadline);
    auto lease = std::make_shared<Lease>();
    const auto deadline = now + std::chrono::seconds(120);
    lease->SetDeadline(deadline);
    grouped->SetGroupLease(lease);
    EXPECT_EQ(grouped->GroupLeaseRaw(), lease.get());
    EXPECT_EQ(grouped->GroupLeaseShared().get(), lease.get());
    EXPECT_EQ(grouped->EvictionDeadline(), deadline);
    grouped->SetGroupLease(nullptr);
    EXPECT_EQ(grouped->GroupLeaseRaw(), nullptr);
    EXPECT_EQ(grouped->EvictionDeadline(),
              std::chrono::system_clock::time_point{});
    EXPECT_TRUE(grouped->IsGrouped());
    EXPECT_TRUE(grouped->HasColdMetadata());
}

}  // namespace mooncake
