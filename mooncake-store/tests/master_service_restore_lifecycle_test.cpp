// Restore lifecycle state machine tests (RFC #4700, slice 1).
//
// The machine under test:
//   Constructed -> Recovering -> Ready -> Starting -> Started -> Serving
//   (non-HA: Constructed -> Ready via MarkReadyForServing)
//   Recovering -> Failed on a failed restore.
//
// A candidate stays private until restore and worker startup succeed.

#include "master_service.h"
#include "master_service/master_service_test_peer.h"
#include "rpc_service.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "master_service_test_fixture.h"
#include "types.h"

namespace mooncake::test {

using RestoreLifecycleState = MasterService::RestoreLifecycleState;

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

TEST_F(MasterServiceTest, RestoreLifecycleFreshServiceStartsConstructed) {
    MasterService service(MakeStrictTenantConfig({"default"}));
    MasterServiceTestPeer peer(service);
    EXPECT_EQ(RestoreLifecycleState::kConstructed,
              MasterServiceTestPeer::GetRestoreLifecycleState(service));
    EXPECT_FALSE(peer.AdmitsBusinessWorkersForTesting());
}

TEST_F(MasterServiceTest, RestoreLifecycleSuccessfulRestoreReachesReady) {
    MasterService service(MakeStrictTenantConfig({"default"}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(service, "ep1");
    const auto seg = MakeStandbySegment("seg", "ep1", 4096);
    auto entry = MakeStandbyEntry("restored_key", 128, 0x1000, "ep1");

    auto result = service.RestoreFromStandbySnapshot(
        {entry}, /*initial_oplog_sequence_id=*/0, {seg});
    ASSERT_TRUE(result.has_value());

    // A restored candidate still needs an explicit Start.
    EXPECT_EQ(RestoreLifecycleState::kReady,
              MasterServiceTestPeer::GetRestoreLifecycleState(service));
    EXPECT_FALSE(
        MasterServiceTestPeer(service).AdmitsBusinessWorkersForTesting());
    EXPECT_TRUE(
        service.ExistKey("restored_key", TenantId::Default()).value_or(false));
}

TEST_F(MasterServiceTest, RestoreLifecycleRestoreAfterServingIsRefused) {
    MasterService service(MakeStrictTenantConfig({"default"}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(service, "ep1");
    const auto seg = MakeStandbySegment("seg", "ep1", 4096);
    auto entry = MakeStandbyEntry("restored_key", 128, 0x1000, "ep1");

    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {entry}, /*initial_oplog_sequence_id=*/0, {seg})
                    .has_value());
    ASSERT_EQ(service.Start(), ErrorCode::OK);
    auto before_ingress = service.RestoreFromStandbySnapshot({entry}, 0, {seg});
    ASSERT_FALSE(before_ingress.has_value());
    EXPECT_EQ(before_ingress.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    service.ActivateServing();
    ASSERT_EQ(RestoreLifecycleState::kServing,
              MasterServiceTestPeer::GetRestoreLifecycleState(service));

    // The RFC's proposed constraint: no Serving -> Recovering edge. A
    // restore may only enter before serving was ever activated.
    auto late = service.RestoreFromStandbySnapshot(
        {entry}, /*initial_oplog_sequence_id=*/0, {seg});
    ASSERT_FALSE(late.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, late.error());
    EXPECT_EQ(RestoreLifecycleState::kServing,
              MasterServiceTestPeer::GetRestoreLifecycleState(service));
}

TEST_F(MasterServiceTest, RestoreLifecycleRetryAfterFailedRestoreReachesReady) {
    MasterService service(MakeStrictTenantConfig({"default"}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(service, "ep1");

    // A memory segment with no name fails validation inside the restore.
    StandbySegmentInfo invalid_seg;
    invalid_seg.is_memory_segment = true;
    ASSERT_FALSE(service
                     .RestoreFromStandbySnapshot(
                         {}, /*initial_oplog_sequence_id=*/0, {invalid_seg})
                     .has_value());
    EXPECT_EQ(RestoreLifecycleState::kFailed,
              MasterServiceTestPeer::GetRestoreLifecycleState(service));

    // Replacement restore semantics are unchanged: a retry from Failed is
    // allowed (the HA discard-repair retry tests rely on this) and a
    // successful retry reaches Ready.
    const auto seg = MakeStandbySegment("seg", "ep1", 4096);
    auto entry = MakeStandbyEntry("restored_key", 128, 0x1000, "ep1");
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {entry}, /*initial_oplog_sequence_id=*/0, {seg})
                    .has_value());
    EXPECT_EQ(RestoreLifecycleState::kReady,
              MasterServiceTestPeer::GetRestoreLifecycleState(service));
}

TEST_F(MasterServiceTest, RestoreLifecycleFailedRestoreReachesFailed) {
    MasterService service(MakeStrictTenantConfig({"default"}));
    // A memory segment with no name fails validation inside the restore.
    StandbySegmentInfo invalid_seg;
    invalid_seg.is_memory_segment = true;

    auto result = service.RestoreFromStandbySnapshot(
        {}, /*initial_oplog_sequence_id=*/0, {invalid_seg});
    ASSERT_FALSE(result.has_value());

    // Failed is terminal for the candidate: workers stay paused until the
    // supervisor destroys the service.
    EXPECT_EQ(RestoreLifecycleState::kFailed,
              MasterServiceTestPeer::GetRestoreLifecycleState(service));
    EXPECT_FALSE(
        MasterServiceTestPeer(service).AdmitsBusinessWorkersForTesting());
}

TEST_F(MasterServiceTest, RestoreLifecycleActivateServingRequiresStart) {
    MasterService service(MakeStrictTenantConfig({"default"}));

    // Activating a Constructed (never-restored) service must not open the
    // lifecycle: only a successful restore (Ready) may reach Serving.
    service.ActivateServing();
    EXPECT_EQ(RestoreLifecycleState::kConstructed,
              MasterServiceTestPeer::GetRestoreLifecycleState(service));

    // A ready candidate still has no workers.
    service.MarkReadyForServing();
    EXPECT_EQ(RestoreLifecycleState::kReady,
              MasterServiceTestPeer::GetRestoreLifecycleState(service));
    service.ActivateServing();
    EXPECT_EQ(RestoreLifecycleState::kReady,
              MasterServiceTestPeer::GetRestoreLifecycleState(service));
    ASSERT_EQ(service.Start(), ErrorCode::OK);
    service.ActivateServing();
    EXPECT_EQ(RestoreLifecycleState::kServing,
              MasterServiceTestPeer::GetRestoreLifecycleState(service));
}

TEST_F(MasterServiceTest,
       ShutdownRejectsNewDeadlinesWithoutWithdrawingSegments) {
    MasterService service;
    service.MarkReadyForServing();
    ASSERT_EQ(service.Start(), ErrorCode::OK);
    service.ActivateServing();
    const auto mounted = PrepareSimpleSegment(service);

    service.RequestStop();
    auto rejected = service.GracefulUnmountSegment(mounted.segment_id,
                                                   mounted.client_id, 0);
    ASSERT_FALSE(rejected);
    EXPECT_EQ(rejected.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    auto state = service.QuerySegmentStatusById(mounted.segment_id);
    ASSERT_TRUE(state);
    EXPECT_EQ(*state, SegmentStatus::OK);
    CreateDrainJobRequest request;
    request.segments = {"test_segment"};
    auto drain = service.CreateTimedDrainJob(request, 1000);
    ASSERT_FALSE(drain);
    EXPECT_EQ(drain.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(service.QuerySegmentStatusById(mounted.segment_id).value(),
              SegmentStatus::OK);
    service.StopBatchOpLogWriter();
    service.JoinWorkers();
}

TEST_F(MasterServiceTest, RestoreLifecycleMarkReadyRequiresConstructed) {
    MasterService service(MakeStrictTenantConfig({"default"}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(service, "ep1");
    const auto seg = MakeStandbySegment("seg", "ep1", 4096);
    auto entry = MakeStandbyEntry("restored_key", 128, 0x1000, "ep1");
    ASSERT_TRUE(service
                    .RestoreFromStandbySnapshot(
                        {entry}, /*initial_oplog_sequence_id=*/0, {seg})
                    .has_value());

    // MarkReadyForServing is the non-HA initialization edge only; calling
    // it after a restore must not undo the Ready state or re-open anything.
    service.MarkReadyForServing();
    EXPECT_EQ(RestoreLifecycleState::kReady,
              MasterServiceTestPeer::GetRestoreLifecycleState(service));
}

TEST_F(MasterServiceTest, RestoreLifecycleWorkersRequireStart) {
    auto config = MakeStrictTenantConfig({"default"});
    config.client_active_ttl_sec = 1;
    MasterService service(config);
    MasterServiceTestPeer peer(service);
    auto& sessions = MasterServiceTestPeer::ClientSessions(service);
    // Drive expiry synchronously.
    sessions.Stop();

    struct Case {
        RestoreLifecycleState state;
        bool admitted;
    };
    const std::vector<Case> cases = {
        {RestoreLifecycleState::kConstructed, false},
        {RestoreLifecycleState::kRecovering, false},
        {RestoreLifecycleState::kReady, false},
        {RestoreLifecycleState::kStarting, true},
        {RestoreLifecycleState::kStarted, true},
        {RestoreLifecycleState::kServing, true},
        {RestoreLifecycleState::kFailed, false},
        {RestoreLifecycleState::kStopping, false},
    };

    for (const auto& test_case : cases) {
        MasterServiceTestPeer::SetRestoreLifecycleStateForTesting(
            service, test_case.state);
        EXPECT_EQ(test_case.state,
                  MasterServiceTestPeer::GetRestoreLifecycleState(service));
        EXPECT_EQ(test_case.admitted, peer.AdmitsBusinessWorkersForTesting())
            << "state=" << static_cast<int>(test_case.state);

        const UUID client_id = generate_uuid();
        const auto observed_at = ClientSessionRegistry::Clock::now();
        {
            auto registration =
                sessions.BeginRegistration(client_id, observed_at);
            ASSERT_TRUE(registration);
            registration->Commit();
        }
        ClientSessionRegistryTestPeer::ExpireSessions(
            sessions, observed_at + std::chrono::seconds(2));
        const auto session =
            ClientSessionRegistryTestPeer::Find(sessions, client_id);
        ASSERT_TRUE(session);
        EXPECT_EQ(test_case.admitted ? ClientLivenessState::SUSPECTED
                                     : ClientLivenessState::ACTIVE,
                  session->state())
            << "state=" << static_cast<int>(test_case.state);
    }
}

TEST_F(MasterServiceTest, RestoreLifecycleOverlappingRestoreIsRefused) {
    MasterService service(MakeStrictTenantConfig({"default"}));
    [[maybe_unused]] const auto context = PrepareSimpleSegment(service, "ep1");
    const auto seg = MakeStandbySegment("seg", "ep1", 4096);
    auto entry = MakeStandbyEntry("restored_key", 128, 0x1000, "ep1");

    // Hold the registry's restore barrier to park the first caller after
    // admission. The second caller must be rejected before it takes this guard.
    auto& sessions = MasterServiceTestPeer::ClientSessions(service);
    auto core_hold = std::optional(sessions.BeginRestore());

    tl::expected<void, ErrorCode> first_result;
    std::thread first([&] {
        first_result = service.RestoreFromStandbySnapshot({entry}, 0, {seg});
    });

    bool saw_recovering = false;
    const auto recovering_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < recovering_deadline) {
        if (MasterServiceTestPeer::GetRestoreLifecycleState(service) ==
            RestoreLifecycleState::kRecovering) {
            saw_recovering = true;
            break;
        }
        std::this_thread::yield();
    }

    // The overlapping call must be refused at admission. It runs on its own
    // thread with a bounded wait: if admission ever regressed into blocking on
    // the core lock this test holds, the suite would hang instead of failing.
    tl::expected<void, ErrorCode> second_result;
    std::atomic<bool> second_done{false};
    std::thread second([&] {
        second_result = service.RestoreFromStandbySnapshot({entry}, 0, {seg});
        second_done.store(true);
    });
    const auto second_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!second_done.load(std::memory_order_acquire) &&
           std::chrono::steady_clock::now() < second_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    const bool second_returned = second_done.load(std::memory_order_acquire);

    // Release the core and join before any fatal assertion: a fatal check
    // would otherwise return from the test with a joinable std::thread and
    // call std::terminate instead of reporting an ordinary failure.
    core_hold.reset();
    first.join();
    second.join();

    ASSERT_TRUE(saw_recovering);
    ASSERT_TRUE(second_returned)
        << "the overlapping restore blocked on the core lock instead of being "
           "refused at admission";
    ASSERT_FALSE(second_result.has_value());
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS, second_result.error());
    ASSERT_TRUE(first_result.has_value());
    EXPECT_EQ(RestoreLifecycleState::kReady,
              MasterServiceTestPeer::GetRestoreLifecycleState(service));
    EXPECT_FALSE(
        MasterServiceTestPeer(service).AdmitsBusinessWorkersForTesting());
}

}  // namespace mooncake::test
