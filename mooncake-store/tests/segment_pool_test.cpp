#include "segment/pool.h"

#include <gtest/gtest.h>

#include <atomic>
#include <barrier>
#include <chrono>
#include <future>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "client_liveness.h"
#include "master_metric_manager.h"
#include "segment/pool_read_access.h"
#include "segment/pool_write_access.h"
#include "test_buffer_allocator.h"

namespace mooncake::test {
namespace {

auto ActiveRegionsByHost(const RegionCatalog& catalog) {
    std::map<std::string, std::map<std::string, std::set<UUID>>> result;
    for (const auto& r : catalog.Regions()) {
        if (r.status != SegmentStatus::OK || r.segment.host_id.empty())
            continue;
        result[r.segment.host_id][r.segment.name].insert(r.segment.id);
    }
    return result;
}

constexpr size_t kRegionSize = 16U * 1024 * 1024;

RegionDriverRegistry Drivers(bool enable_cxl = false, bool enable_nof = false) {
    RegionDriverConfig config;
    config.memory_allocator = BufferAllocatorType::OFFSET;
    if (enable_cxl) {
        config.cxl = CxlRegionDriverConfig{"cxl-test-path", kRegionSize};
    }
    config.enable_nof = enable_nof;
    auto drivers = CreateRegionDrivers(config);
    EXPECT_TRUE(drivers.has_value());
    return std::move(drivers.value());
}

ClientSessionSharedPtr SessionFor(const UUID& client_id) {
    return std::make_shared<ClientLivenessRecord>(
        client_id, ClientLivenessRecord::Clock::now());
}

NoFSegment MakeNoFSegment(size_t index, std::string name) {
    NoFSegment segment;
    segment.id = generate_uuid();
    segment.name = std::move(name);
    segment.base = 0;
    segment.size = kRegionSize;
    segment.te_endpoint = segment.name + "-nvmeof-ep-" + std::to_string(index);
    return segment;
}

Segment MakeSegment(size_t index, std::string name,
                    std::string protocol = "tcp", std::string host = {}) {
    Segment segment;
    segment.id = generate_uuid();
    segment.name = std::move(name);
    segment.base = 0x100000000ULL + index * 0x2000000ULL;
    segment.size = kRegionSize;
    segment.te_endpoint = segment.name + "-endpoint";
    segment.protocol = std::move(protocol);
    segment.host_id = std::move(host);
    return segment;
}

void CommitUnmount(SegmentPool& pool, const Segment& segment,
                   const UUID& client_id) {
    auto transaction = [&] {
        auto access = pool.AcquireWriteAccess();
        return access.PrepareUnmount(segment.id, client_id);
    }();
    ASSERT_TRUE(transaction.has_value());
    auto access = pool.AcquireWriteAccess();
    ASSERT_EQ(std::move(*transaction).Commit(access), ErrorCode::OK);
    EXPECT_EQ(std::move(*transaction).Commit(access),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(std::move(*transaction).Rollback(access),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

}  // namespace

TEST(SegmentPoolTest, ClassifiesOnlyCxlProtocolAsCxl) {
    SegmentPool pool(Drivers(true));
    const UUID client = generate_uuid();
    auto host = MakeSegment(0, "host", "rdma");
    auto cxl = MakeSegment(1, "cxl", "cxl");
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(host, SessionFor(client)), ErrorCode::OK);
        ASSERT_EQ(access.MountSegment(cxl, SessionFor(client)), ErrorCode::OK);
    }

    {
        auto view = pool.AcquireReadAccess();
        ASSERT_NE(view.Catalog().Find(host.id), nullptr);
        EXPECT_EQ(view.Catalog().Find(host.id)->kind, RegionKind::HOST_MEMORY);
        ASSERT_NE(view.Catalog().Find(cxl.id), nullptr);
        EXPECT_EQ(view.Catalog().Find(cxl.id)->kind, RegionKind::CXL);
        EXPECT_NE(
            view.Placement().Find(host.name, AllocationCandidateKind::NATIVE),
            nullptr);
        EXPECT_NE(view.Placement().Find(cxl.name, AllocationCandidateKind::CXL),
                  nullptr);
    }

    CommitUnmount(pool, host, client);
    CommitUnmount(pool, cxl, client);
}

TEST(SegmentPoolTest, PreparedMountPublishesOnlyOnCommit) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    auto segment = MakeSegment(0, "prepared");
    {
        auto access = pool.AcquireWriteAccess();
        auto transaction = access.PrepareMount(segment, SessionFor(client));
        ASSERT_TRUE(transaction.has_value());
    }
    EXPECT_EQ(pool.AcquireReadAccess().Catalog().Find(segment.id), nullptr);

    {
        auto access = pool.AcquireWriteAccess();
        auto transaction = access.PrepareMount(segment, SessionFor(client));
        ASSERT_TRUE(transaction.has_value());
        ASSERT_EQ(transaction->Commit(access), ErrorCode::OK);
    }
    EXPECT_NE(pool.AcquireReadAccess().Catalog().Find(segment.id), nullptr);
    CommitUnmount(pool, segment, client);
}

TEST(SegmentPoolTest, MountCommitRejectsPreparedIdAndProtocolConflicts) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    const UUID other_client = generate_uuid();
    auto segment = MakeSegment(0, "prepared-conflict", "tcp", "host-1");
    auto other_same_protocol = MakeSegment(1, segment.name, "tcp", "host-2");
    auto protocol_conflict = MakeSegment(2, segment.name, "rdma", "host-3");
    {
        auto access = pool.AcquireWriteAccess();
        auto first = access.PrepareMount(segment, SessionFor(client));
        auto duplicate = access.PrepareMount(segment, SessionFor(client));
        auto conflicting_protocol =
            access.PrepareMount(protocol_conflict, SessionFor(other_client));
        auto peer_owner =
            access.PrepareMount(other_same_protocol, SessionFor(other_client));
        ASSERT_TRUE(first.has_value());
        ASSERT_TRUE(duplicate.has_value());
        ASSERT_TRUE(conflicting_protocol.has_value());
        ASSERT_TRUE(peer_owner.has_value());
        ASSERT_EQ(first->Commit(access), ErrorCode::OK);
        EXPECT_EQ(duplicate->Commit(access), ErrorCode::SEGMENT_ALREADY_EXISTS);
        EXPECT_EQ(conflicting_protocol->Commit(access),
                  ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(peer_owner->Commit(access), ErrorCode::OK);
        EXPECT_EQ(first->Commit(access),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    {
        auto read = pool.AcquireReadAccess();
        EXPECT_EQ(read.Catalog().Regions().size(), 2U);
        EXPECT_EQ(read.GetAllocator(protocol_conflict.id), nullptr);
        auto* entry = read.Placement().Find(segment.name,
                                            AllocationCandidateKind::NATIVE);
        ASSERT_NE(entry, nullptr);
        EXPECT_EQ(entry->candidates.size(), 2U);
    }
    EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes, 2 * kRegionSize);
    EXPECT_TRUE(pool.AllocateInSegment(segment.name,
                                       AllocationCandidateKind::NATIVE, 4096)
                    .has_value());
    CommitUnmount(pool, segment, client);
    CommitUnmount(pool, other_same_protocol, other_client);
}

TEST(SegmentPoolTest, RemountCommitRejectsInterveningStatusChanges) {
    for (auto initial : {SegmentStatus::OK, SegmentStatus::DRAINING}) {
        SegmentPool pool(Drivers());
        const UUID client = generate_uuid();
        auto segment = MakeSegment(0, "status-conflict");
        {
            auto access = pool.AcquireWriteAccess();
            ASSERT_EQ(access.MountSegment(segment, SessionFor(client)),
                      ErrorCode::OK);
            ASSERT_EQ(access.SetSegmentStatusByName(segment.name, initial),
                      ErrorCode::OK);
        }
        auto original = pool.AcquireReadAccess().GetAllocator(segment.id);
        const auto next = initial == SegmentStatus::OK ? SegmentStatus::DRAINING
                                                       : SegmentStatus::OK;
        {
            auto access = pool.AcquireWriteAccess();
            auto prepared = access.PrepareMount(segment, SessionFor(client));
            ASSERT_TRUE(prepared.has_value());
            ASSERT_EQ(access.SetSegmentStatusByName(segment.name, next),
                      ErrorCode::OK);
            EXPECT_EQ(prepared->Commit(access),
                      ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        {
            auto read = pool.AcquireReadAccess();
            EXPECT_EQ(read.GetAllocator(segment.id), original);
            EXPECT_EQ(read.Catalog().Find(segment.id)->status, next);
        }
        EXPECT_EQ(pool.AllocateInSegment(segment.name,
                                         AllocationCandidateKind::NATIVE, 4096)
                      .has_value(),
                  next == SegmentStatus::OK);
        CommitUnmount(pool, segment, client);
    }
}

TEST(SegmentPoolTest, RemountCommitRejectsReplacedOrRemovedResource) {
    for (bool clear : {false, true}) {
        SegmentPool pool(Drivers());
        const UUID client = generate_uuid();
        auto segment = MakeSegment(0, "resource-conflict");
        {
            auto access = pool.AcquireWriteAccess();
            ASSERT_EQ(access.MountSegment(segment, SessionFor(client)),
                      ErrorCode::OK);
            auto stale = access.PrepareMount(segment, SessionFor(client));
            ASSERT_TRUE(stale.has_value());
            if (clear) {
                access.Clear();
            } else {
                auto replacement =
                    access.PrepareMount(segment, SessionFor(client));
                ASSERT_TRUE(replacement.has_value());
                ASSERT_EQ(replacement->Commit(access), ErrorCode::OK);
            }
            EXPECT_EQ(stale->Commit(access),
                      ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        }
        EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes,
                  clear ? 0U : kRegionSize);
        EXPECT_EQ(pool.AllocateInSegment(segment.name,
                                         AllocationCandidateKind::NATIVE, 4096)
                      .has_value(),
                  !clear);
        if (!clear) {
            CommitUnmount(pool, segment, client);
        }
    }
}

TEST(SegmentPoolTest, RestoreReturnsImportedBuffersInInputOrder) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    auto segment = MakeSegment(0, "restore");
    std::vector<AllocatedBuffer::Descriptor> descriptors{
        {4096, segment.base + 8192, "tcp", segment.te_endpoint},
        {4096, segment.base, "tcp", segment.te_endpoint}};
    {
        auto access = pool.AcquireWriteAccess();
        auto transaction =
            access.PrepareRestore(segment, SessionFor(client), descriptors);
        ASSERT_TRUE(transaction.has_value());
        ASSERT_EQ(transaction->imported_buffers().size(), 2U);
        EXPECT_EQ(transaction->imported_requested_bytes(), 8192U);
        EXPECT_EQ(reinterpret_cast<uintptr_t>(
                      transaction->imported_buffers()[0]->data()),
                  segment.base + 8192);
        EXPECT_EQ(reinterpret_cast<uintptr_t>(
                      transaction->imported_buffers()[1]->data()),
                  segment.base);
        ASSERT_EQ(transaction->Commit(access), ErrorCode::OK);
        auto buffers = transaction->TakeImportedBuffers();
        buffers.clear();
    }
    CommitUnmount(pool, segment, client);
}

TEST(SegmentPoolTest, RollbackRestoresOriginalLifecycleState) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    auto segment = MakeSegment(0, "draining", "tcp", "host");
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(segment, SessionFor(client)),
                  ErrorCode::OK);
        ASSERT_EQ(access.SetSegmentStatusByName(segment.name,
                                                SegmentStatus::DRAINING),
                  ErrorCode::OK);
        auto transaction = access.PrepareUnmount(segment.id, client);
        ASSERT_TRUE(transaction.has_value());
        ASSERT_EQ(std::move(*transaction).Rollback(access), ErrorCode::OK);
        ASSERT_NE(access.Catalog().Find(segment.id), nullptr);
        EXPECT_EQ(access.Catalog().Find(segment.id)->status,
                  SegmentStatus::DRAINING);
    }

    {
        auto view = pool.AcquireReadAccess();
        ASSERT_NE(view.Catalog().Find(segment.id), nullptr);
        EXPECT_EQ(view.Catalog().Find(segment.id)->status,
                  SegmentStatus::DRAINING);
        EXPECT_TRUE(ActiveRegionsByHost(view.Catalog()).empty());
        EXPECT_EQ(view.Placement().Find(segment.name,
                                        AllocationCandidateKind::NATIVE),
                  nullptr);
    }

    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(
            access.SetSegmentStatusByName(segment.name, SegmentStatus::OK),
            ErrorCode::OK);
    }
    CommitUnmount(pool, segment, client);
}

TEST(SegmentPoolTest, ImmediateUnmountRollbackRestoresPlacement) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    auto segment = MakeSegment(0, "rollback", "tcp", "host");
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(segment, SessionFor(client)),
                  ErrorCode::OK);
    }
    auto transaction = [&] {
        auto access = pool.AcquireWriteAccess();
        return access.PrepareUnmount(segment.id, client);
    }();
    ASSERT_TRUE(transaction.has_value());
    {
        auto access = pool.AcquireWriteAccess();
        EXPECT_TRUE(ActiveRegionsByHost(access.Catalog()).empty());
        ASSERT_EQ(std::move(*transaction).Rollback(access), ErrorCode::OK);
        EXPECT_EQ(std::move(*transaction).Rollback(access),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        EXPECT_EQ(std::move(*transaction).Commit(access),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        EXPECT_TRUE(ActiveRegionsByHost(access.Catalog())
                        .at("host")
                        .at(segment.name)
                        .contains(segment.id));
    }
    {
        auto view = pool.AcquireReadAccess();
        EXPECT_NE(view.Placement().Find(segment.name,
                                        AllocationCandidateKind::NATIVE),
                  nullptr);
    }
    CommitUnmount(pool, segment, client);
}

TEST(SegmentPoolTest,
     UnmountMoveTransfersOwnershipAndFailureConsumesTransaction) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    auto segment = MakeSegment(0, "consume-unmount");
    auto access = pool.AcquireWriteAccess();
    ASSERT_EQ(access.MountSegment(segment, SessionFor(client)), ErrorCode::OK);
    auto prepared = access.PrepareUnmount(segment.id, client);
    ASSERT_TRUE(prepared.has_value());
    auto transaction = std::move(*prepared);
    EXPECT_EQ(std::move(*prepared).Commit(access),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(access.Catalog().Find(segment.id)->status,
              SegmentStatus::UNMOUNTING);
    access.Clear();
    EXPECT_EQ(std::move(transaction).Rollback(access),
              ErrorCode::SEGMENT_NOT_FOUND);
    EXPECT_EQ(std::move(transaction).Commit(access),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST(SegmentPoolTest, AllocationKeepsReadLockAcrossAllocatorCall) {
    for (bool named : {false, true}) {
        SCOPED_TRACE(named);
        SegmentPool pool(Drivers());
        const UUID client = generate_uuid();
        auto segment = MakeSegment(0, "blocking");
        auto allocator = std::make_shared<TestBufferAllocator>(
            segment.name, segment.te_endpoint, kRegionSize, segment.base);
        {
            MountedRegion mounted{segment,
                                  client,
                                  SegmentStatus::OK,
                                  RegionKind::HOST_MEMORY,
                                  0,
                                  SessionFor(client)};
            auto access = pool.AcquireWriteAccess();
            auto transaction = access.PrepareAdopt(mounted, allocator, true);
            ASSERT_TRUE(transaction.has_value());
            ASSERT_EQ(transaction->Commit(access), ErrorCode::OK);
        }

        allocator->BlockNext();
        auto started = allocator->AllocationStarted();
        auto allocation = std::async(std::launch::async, [&] {
            if (named) {
                return pool
                    .AllocateInSegment(segment.name,
                                       AllocationCandidateKind::NATIVE, 4096)
                    .has_value();
            }
            ReplicaAllocationRequest request;
            request.replicas.size = 4096;
            return pool.AllocateReplicas(request).has_value();
        });
        ASSERT_EQ(started.wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);

        std::atomic<bool> unmount_finished{false};
        std::thread unmount([&] {
            CommitUnmount(pool, segment, client);
            unmount_finished.store(true, std::memory_order_release);
        });
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        EXPECT_FALSE(unmount_finished.load(std::memory_order_acquire));
        allocator->AllowAllocation();
        EXPECT_TRUE(allocation.get());
        unmount.join();
        EXPECT_TRUE(unmount_finished.load(std::memory_order_acquire));
    }
}

TEST(SegmentPoolTest, LocalPlacementUsesMountedHostIdentity) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    auto local = MakeSegment(0, "local", "tcp", "writer");
    auto remote = MakeSegment(1, "remote", "tcp", "other-host");
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(local, SessionFor(client)),
                  ErrorCode::OK);
        ASSERT_EQ(access.MountSegment(remote, SessionFor(client)),
                  ErrorCode::OK);
    }
    ReplicaAllocationRequest request;
    request.replicas.size = 4096;
    request.host_affinity = {"writer", "key"};
    auto result = pool.AllocateReplicas(request, LocalFirstPlacementPolicy{});
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result->size(), 1U);
    EXPECT_EQ(ReplicaEndpoint(result->front()), local.te_endpoint);
}

TEST(SegmentPoolTest, SameNameKindsRemainIndependentAcrossUnmountRollback) {
    SegmentPool pool(Drivers(/*enable_cxl=*/false, /*enable_nof=*/true));
    const UUID client = generate_uuid();
    auto native = MakeSegment(0, "shared", "tcp", "host");
    auto nof = MakeNoFSegment(0, "shared");
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(native, SessionFor(client)),
                  ErrorCode::OK);
        ASSERT_EQ(access.MountNoFSegment(nof, client), ErrorCode::OK);
    }
    {
        auto native_replica = pool.AllocateInSegment(
            "shared", AllocationCandidateKind::NATIVE, 4096);
        auto nof_replica = pool.AllocateInSegment(
            "shared", AllocationCandidateKind::NOF, 4096, ReplicaType::NOF_SSD);
        ASSERT_TRUE(native_replica.has_value());
        ASSERT_TRUE(nof_replica.has_value());
        EXPECT_EQ(ReplicaEndpoint(*native_replica), native.te_endpoint);
        EXPECT_EQ(ReplicaEndpoint(*nof_replica), nof.te_endpoint);
    }
    auto transaction = [&] {
        auto access = pool.AcquireWriteAccess();
        return access.PrepareUnmount(nof.id, client, RegionMedia::NOF);
    }();
    ASSERT_TRUE(transaction.has_value());
    EXPECT_TRUE(
        pool.AllocateInSegment("shared", AllocationCandidateKind::NATIVE, 4096)
            .has_value());
    EXPECT_FALSE(pool.AllocateInSegment("shared", AllocationCandidateKind::NOF,
                                        4096, ReplicaType::NOF_SSD)
                     .has_value());
    {
        auto access = pool.AcquireReadAccess();
        size_t used = 0;
        size_t capacity = 0;
        EXPECT_EQ(
            access.QueryAllocationCandidates(
                "shared", AllocationCandidateKind::NATIVE, used, capacity),
            ErrorCode::OK);
        EXPECT_EQ(capacity, kRegionSize);
        EXPECT_EQ(access.QueryAllocationCandidates(
                      "shared", AllocationCandidateKind::NOF, used, capacity),
                  ErrorCode::SEGMENT_NOT_FOUND);
    }
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(std::move(*transaction).Rollback(access), ErrorCode::OK);
    }
    EXPECT_TRUE(pool.AllocateInSegment("shared", AllocationCandidateKind::NOF,
                                       4096, ReplicaType::NOF_SSD)
                    .has_value());
    auto nof_unmount = [&] {
        auto access = pool.AcquireWriteAccess();
        return access.PrepareUnmount(nof.id, client, RegionMedia::NOF);
    }();
    ASSERT_TRUE(nof_unmount.has_value());
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(std::move(*nof_unmount).Commit(access), ErrorCode::OK);
    }
    EXPECT_TRUE(
        pool.AllocateInSegment("shared", AllocationCandidateKind::NATIVE, 4096)
            .has_value());
    CommitUnmount(pool, native, client);
}

TEST(SegmentPoolTest,
     FailedRestoreKeepsExistingRegionAndRequiresCanonicalEndpoint) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    auto segment = MakeSegment(0, "restore-validation");
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(segment, SessionFor(client)),
                  ErrorCode::OK);
    }
    auto original = pool.AcquireReadAccess().GetAllocator(segment.id);
    std::vector<AllocatedBuffer::Descriptor> descriptors{
        {4096, segment.base, "tcp", segment.name}};
    {
        auto access = pool.AcquireWriteAccess();
        auto alias =
            access.PrepareRestore(segment, SessionFor(client), descriptors);
        ASSERT_FALSE(alias.has_value());
        EXPECT_EQ(alias.error(), ErrorCode::INVALID_PARAMS);
        descriptors[0].transport_endpoint_ = segment.te_endpoint;
        descriptors.push_back(descriptors[0]);
        auto overlap =
            access.PrepareRestore(segment, SessionFor(client), descriptors);
        ASSERT_FALSE(overlap.has_value());
        EXPECT_EQ(overlap.error(), ErrorCode::INVALID_PARAMS);
    }
    EXPECT_EQ(pool.AcquireReadAccess().GetAllocator(segment.id), original);
    EXPECT_TRUE(pool.AllocateInSegment(segment.name,
                                       AllocationCandidateKind::NATIVE, 4096)
                    .has_value());
    CommitUnmount(pool, segment, client);
}

TEST(SegmentPoolTest,
     RemountReplacesPublishedCandidateWithoutDuplicatingCapacity) {
    auto& metrics = MasterMetricManager::instance();
    const auto capacity_before = metrics.get_total_mem_capacity();
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    auto segment = MakeSegment(0, "remount");
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(segment, SessionFor(client)),
                  ErrorCode::OK);
    }
    EXPECT_EQ(metrics.get_total_mem_capacity(), capacity_before + kRegionSize);
    auto old_allocator = pool.AcquireReadAccess().GetAllocator(segment.id);
    {
        auto access = pool.AcquireWriteAccess();
        auto transaction = access.PrepareMount(segment, SessionFor(client));
        ASSERT_TRUE(transaction.has_value());
        ASSERT_EQ(transaction->Commit(access), ErrorCode::OK);
    }
    {
        auto access = pool.AcquireReadAccess();
        EXPECT_NE(access.GetAllocator(segment.id), old_allocator);
        EXPECT_TRUE(access.IsInactive(old_allocator, segment.name));
        EXPECT_FALSE(
            access.IsInactive(access.GetAllocator(segment.id), segment.name));
        const auto* entry = access.Placement().Find(
            segment.name, AllocationCandidateKind::NATIVE);
        ASSERT_NE(entry, nullptr);
        EXPECT_EQ(entry->candidates.size(), 1U);
    }
    EXPECT_EQ(metrics.get_total_mem_capacity(), capacity_before + kRegionSize);
    EXPECT_EQ(pool.GetMemoryUsageSnapshot().capacity_bytes, kRegionSize);
    old_allocator.reset();
    EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes, kRegionSize);
    EXPECT_TRUE(pool.AllocateInSegment(segment.name,
                                       AllocationCandidateKind::NATIVE, 4096)
                    .has_value());
    CommitUnmount(pool, segment, client);
    EXPECT_EQ(metrics.get_total_mem_capacity(), capacity_before);
}

TEST(SegmentPoolTest, GracefulUnmountRetainsResourceUntilFinalization) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    auto segment = MakeSegment(0, "graceful");
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(segment, SessionFor(client)),
                  ErrorCode::OK);
    }
    auto allocator = pool.AcquireReadAccess().GetAllocator(segment.id);
    auto buffer = allocator->allocate(4096);
    ASSERT_NE(buffer, nullptr);
    auto transaction = [&] {
        auto access = pool.AcquireWriteAccess();
        return access.PrepareGracefulUnmount(segment.id, client);
    }();
    ASSERT_TRUE(transaction.has_value());
    {
        auto access = pool.AcquireReadAccess();
        EXPECT_FALSE(access.IsInactive(allocator, segment.name));
        EXPECT_EQ(access.GetAllocator(segment.id), allocator);
        EXPECT_EQ(access.Placement().Find(segment.name,
                                          AllocationCandidateKind::NATIVE),
                  nullptr);
    }
    allocator.reset();
    EXPECT_TRUE(buffer->isAllocatorValid());
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(std::move(*transaction).Finalize(access), ErrorCode::OK);
    }
    EXPECT_FALSE(buffer->isAllocatorValid());
    buffer.reset();
    EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes, 0U);
}

TEST(SegmentPoolTest, GracefulUnmountCanResumeAndConsumesMovedTransaction) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    auto segment = MakeSegment(0, "graceful-resume");
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(segment, SessionFor(client)),
                  ErrorCode::OK);
        auto wrong_client =
            access.PrepareGracefulUnmount(segment.id, generate_uuid());
        ASSERT_FALSE(wrong_client.has_value());
        EXPECT_EQ(wrong_client.error(), ErrorCode::INVALID_PARAMS);
        auto abandoned = access.PrepareGracefulUnmount(segment.id, client);
        ASSERT_TRUE(abandoned.has_value());
    }
    {
        auto access = pool.AcquireReadAccess();
        ASSERT_NE(access.Catalog().Find(segment.id), nullptr);
        EXPECT_EQ(access.Catalog().Find(segment.id)->status,
                  SegmentStatus::GRACEFULLY_UNMOUNTING);
        EXPECT_EQ(access.Placement().Find(segment.name,
                                          AllocationCandidateKind::NATIVE),
                  nullptr);
    }
    auto transaction = [&] {
        auto access = pool.AcquireWriteAccess();
        return access.PrepareGracefulUnmount(segment.id, client);
    }();
    ASSERT_TRUE(transaction.has_value());
    auto moved = std::move(*transaction);
    {
        auto access = pool.AcquireWriteAccess();
        EXPECT_EQ(std::move(*transaction).Finalize(access),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        EXPECT_NE(access.Catalog().Find(segment.id), nullptr);
        EXPECT_EQ(std::move(moved).Finalize(access), ErrorCode::OK);
        EXPECT_EQ(std::move(moved).Finalize(access),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        EXPECT_EQ(access.Catalog().Find(segment.id), nullptr);
    }
}

TEST(SegmentPoolTest, StaleGracefulUnmountCannotFinalizeNewMount) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    auto segment = MakeSegment(0, "graceful-remount");
    auto access = pool.AcquireWriteAccess();
    ASSERT_EQ(access.MountSegment(segment, SessionFor(client)), ErrorCode::OK);
    auto stale = access.PrepareGracefulUnmount(segment.id, client);
    auto resumed = access.PrepareGracefulUnmount(segment.id, client);
    ASSERT_TRUE(stale.has_value());
    ASSERT_TRUE(resumed.has_value());
    ASSERT_EQ(std::move(*resumed).Finalize(access), ErrorCode::OK);
    ASSERT_EQ(access.MountSegment(segment, SessionFor(client)), ErrorCode::OK);
    auto current = access.PrepareGracefulUnmount(segment.id, client);
    ASSERT_TRUE(current.has_value());
    EXPECT_EQ(std::move(*stale).Finalize(access),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    ASSERT_NE(access.Catalog().Find(segment.id), nullptr);
    EXPECT_EQ(std::move(*current).Finalize(access), ErrorCode::OK);
}

TEST(SegmentPoolTest, UnmountCannotEraseRegionOwnedByAnotherClient) {
    for (bool graceful : {false, true}) {
        SegmentPool pool(Drivers());
        const UUID client = generate_uuid();
        const UUID new_client = generate_uuid();
        auto segment = MakeSegment(0, "unmount-new-owner");
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(segment, SessionFor(client)),
                  ErrorCode::OK);
        auto remount = [&] {
            access.Clear();
            ASSERT_EQ(access.MountSegment(segment, SessionFor(new_client)),
                      ErrorCode::OK);
        };
        if (graceful) {
            auto stale = access.PrepareGracefulUnmount(segment.id, client);
            ASSERT_TRUE(stale.has_value());
            remount();
            EXPECT_EQ(std::move(*stale).Finalize(access),
                      ErrorCode::INVALID_PARAMS);
        } else {
            auto stale = access.PrepareUnmount(segment.id, client);
            ASSERT_TRUE(stale.has_value());
            remount();
            EXPECT_EQ(std::move(*stale).Commit(access),
                      ErrorCode::INVALID_PARAMS);
        }
        const auto* mounted = access.Catalog().Find(segment.id);
        ASSERT_NE(mounted, nullptr);
        EXPECT_EQ(mounted->client_id, new_client);
        EXPECT_EQ(mounted->status, SegmentStatus::OK);
        auto current = access.PrepareUnmount(segment.id, new_client);
        ASSERT_TRUE(current.has_value());
        EXPECT_EQ(std::move(*current).Commit(access), ErrorCode::OK);
    }
}

TEST(SegmentPoolTest, GracefulUnmountCannotFinalizeUnexpectedStatus) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    auto segment = MakeSegment(0, "graceful-status-changed");
    auto access = pool.AcquireWriteAccess();
    ASSERT_EQ(access.MountSegment(segment, SessionFor(client)), ErrorCode::OK);
    auto transaction = access.PrepareGracefulUnmount(segment.id, client);
    ASSERT_TRUE(transaction.has_value());
    auto current = access.PrepareUnmount(segment.id, client);
    ASSERT_TRUE(current.has_value());
    EXPECT_EQ(std::move(*transaction).Finalize(access),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    ASSERT_NE(access.Catalog().Find(segment.id), nullptr);
    EXPECT_EQ(access.Catalog().Find(segment.id)->status,
              SegmentStatus::UNMOUNTING);
    EXPECT_EQ(std::move(*current).Commit(access), ErrorCode::OK);
}

TEST(SegmentPoolTest, StaleGracefulUnmountCannotFinalizeNewDrain) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    auto segment = MakeSegment(0, "graceful-new-drain");
    auto access = pool.AcquireWriteAccess();
    ASSERT_EQ(access.MountSegment(segment, SessionFor(client)), ErrorCode::OK);
    auto stale = access.PrepareGracefulUnmount(segment.id, client);
    ASSERT_TRUE(stale.has_value());
    // Advancing generation through an unmount rollback invalidates the
    // earlier graceful-unmount transaction.
    auto unmount = access.PrepareUnmount(segment.id, client);
    ASSERT_TRUE(unmount.has_value());
    ASSERT_EQ(std::move(*unmount).Rollback(access), ErrorCode::OK);
    auto current = access.PrepareGracefulUnmount(segment.id, client);
    ASSERT_TRUE(current.has_value());
    EXPECT_EQ(std::move(*stale).Finalize(access),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    ASSERT_NE(access.Catalog().Find(segment.id), nullptr);
    EXPECT_EQ(std::move(*current).Finalize(access), ErrorCode::OK);
}

TEST(SegmentPoolTest, StaleUnmountCannotModifyRegionAfterClear) {
    for (bool rollback : {false, true}) {
        SegmentPool pool(Drivers());
        const UUID client = generate_uuid();
        auto segment = MakeSegment(0, "unmount-clear");
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(segment, SessionFor(client)),
                  ErrorCode::OK);
        auto stale = access.PrepareUnmount(segment.id, client);
        ASSERT_TRUE(stale.has_value());
        access.Clear();
        ASSERT_EQ(access.MountSegment(segment, SessionFor(client)),
                  ErrorCode::OK);
        auto current = access.PrepareUnmount(segment.id, client);
        ASSERT_TRUE(current.has_value());
        EXPECT_EQ(rollback ? std::move(*stale).Rollback(access)
                           : std::move(*stale).Commit(access),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        ASSERT_NE(access.Catalog().Find(segment.id), nullptr);
        EXPECT_EQ(access.Catalog().Find(segment.id)->status,
                  SegmentStatus::UNMOUNTING);
        EXPECT_EQ(std::move(*current).Rollback(access), ErrorCode::OK);
    }
}

TEST(SegmentPoolTest, GracefulUnmountFailureConsumesTransaction) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    auto segment = MakeSegment(0, "graceful-removed");
    auto access = pool.AcquireWriteAccess();
    ASSERT_EQ(access.MountSegment(segment, SessionFor(client)), ErrorCode::OK);
    auto transaction = access.PrepareGracefulUnmount(segment.id, client);
    ASSERT_TRUE(transaction.has_value());
    access.Clear();
    EXPECT_EQ(std::move(*transaction).Finalize(access),
              ErrorCode::SEGMENT_NOT_FOUND);
    EXPECT_EQ(std::move(*transaction).Finalize(access),
              ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

TEST(SegmentPoolTest, RemovedCxlBindingIsInactiveWhileSiblingRemainsReadable) {
    SegmentPool pool(Drivers(true));
    const UUID client = generate_uuid();
    auto first = MakeSegment(0, "first-binding", "cxl");
    auto second = MakeSegment(1, "second-binding", "cxl");
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(first, SessionFor(client)),
                  ErrorCode::OK);
        ASSERT_EQ(access.MountSegment(second, SessionFor(client)),
                  ErrorCode::OK);
    }
    auto allocator = pool.AcquireReadAccess().GetAllocator(first.id);
    auto transaction = [&] {
        auto access = pool.AcquireWriteAccess();
        return access.PrepareUnmount(first.id, client);
    }();
    ASSERT_TRUE(transaction.has_value());
    EXPECT_TRUE(pool.AcquireReadAccess().IsInactive(allocator, first.name));
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(std::move(*transaction).Commit(access), ErrorCode::OK);
    }
    {
        auto access = pool.AcquireReadAccess();
        EXPECT_TRUE(access.IsInactive(allocator, first.name));
        EXPECT_FALSE(access.IsInactive(allocator, second.name));
    }
    auto graceful = [&] {
        auto access = pool.AcquireWriteAccess();
        return access.PrepareGracefulUnmount(second.id, client);
    }();
    ASSERT_TRUE(graceful.has_value());
    EXPECT_FALSE(pool.AcquireReadAccess().IsInactive(allocator, second.name));
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(std::move(*graceful).Finalize(access), ErrorCode::OK);
    }
    EXPECT_TRUE(pool.AcquireReadAccess().IsInactive(allocator, second.name));
}

TEST(SegmentPoolTest, CxlBindingsShareUsageAndDriverCapacityLifetime) {
    auto& metrics = MasterMetricManager::instance();
    const auto before = metrics.get_total_mem_capacity();
    {
        SegmentPool pool(Drivers(true));
        const UUID client = generate_uuid();
        auto first = MakeSegment(0, "cxl-first", "cxl");
        auto second = MakeSegment(1, "cxl-second", "cxl");
        {
            auto access = pool.AcquireWriteAccess();
            ASSERT_EQ(access.MountSegment(first, SessionFor(client)),
                      ErrorCode::OK);
            ASSERT_EQ(access.MountSegment(second, SessionFor(client)),
                      ErrorCode::OK);
        }
        EXPECT_EQ(pool.GetMemoryUsageSnapshot().capacity_bytes, kRegionSize);
        EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes, kRegionSize);
        EXPECT_EQ(metrics.get_total_mem_capacity(), before + kRegionSize);
        CommitUnmount(pool, first, client);
        CommitUnmount(pool, second, client);
        EXPECT_EQ(metrics.get_total_mem_capacity(), before + kRegionSize);
    }
    EXPECT_EQ(metrics.get_total_mem_capacity(), before);
}

TEST(RegionCatalogTest, RegistrationAndRemovalKeepRelatedIndexesConsistent) {
    RegionCatalog catalog;
    const UUID client = generate_uuid();
    const UUID other_client = generate_uuid();
    auto first = MakeSegment(0, "shared", "tcp", "host");
    auto second = MakeSegment(1, "shared", "tcp", "host");
    ASSERT_EQ(catalog.Register({first, client, SegmentStatus::OK}),
              ErrorCode::OK);
    ASSERT_EQ(catalog.Register({second, client, SegmentStatus::OK}),
              ErrorCode::OK);
    EXPECT_TRUE(ActiveRegionsByHost(catalog).at("host").at("shared").contains(
        first.id));

    auto duplicate = first;
    duplicate.name = "duplicate";
    EXPECT_EQ(catalog.Register({duplicate, other_client, SegmentStatus::OK}),
              ErrorCode::SEGMENT_ALREADY_EXISTS);
    auto peer = MakeSegment(2, "shared", "tcp", "other-host");
    EXPECT_EQ(catalog.Register({peer, other_client, SegmentStatus::OK}),
              ErrorCode::OK);
    EXPECT_EQ(catalog.Regions().size(), 3U);
    EXPECT_TRUE(catalog.RegionIds("duplicate").empty());
    EXPECT_TRUE(ActiveRegionsByHost(catalog).contains("other-host"));
    auto owner = catalog.FindOwnerClientId("shared");
    ASSERT_TRUE(owner.has_value());
    EXPECT_TRUE(*owner == client || *owner == other_client);

    ASSERT_TRUE(catalog.Erase(first.id));
    EXPECT_FALSE(ActiveRegionsByHost(catalog).at("host").at("shared").contains(
        first.id));
    EXPECT_TRUE(ActiveRegionsByHost(catalog).at("host").at("shared").contains(
        second.id));
    EXPECT_EQ(catalog.RegionIds("shared").size(), 2U);
    ASSERT_TRUE(catalog.Erase(second.id));
    ASSERT_TRUE(catalog.Erase(peer.id));
    EXPECT_TRUE(catalog.RegionIds("shared").empty());
    EXPECT_FALSE(catalog.FindOwnerClientId("shared").has_value());
    EXPECT_TRUE(ActiveRegionsByHost(catalog).empty());
    EXPECT_TRUE(catalog.Regions().empty());
}

TEST(RegionCatalogTest, StatusChangesPreserveIdentityAndOwnership) {
    RegionCatalog catalog;
    const UUID client = generate_uuid();
    auto first = MakeSegment(0, "shared", "tcp", "host");
    auto second = MakeSegment(1, "shared", "tcp", "host");
    ASSERT_EQ(catalog.Register({first, client, SegmentStatus::DRAINING}),
              ErrorCode::OK);
    EXPECT_TRUE(ActiveRegionsByHost(catalog).empty());
    ASSERT_EQ(catalog.Register({second, client, SegmentStatus::OK}),
              ErrorCode::OK);
    ASSERT_TRUE(catalog.SetStatus(first.id, SegmentStatus::OK));
    EXPECT_EQ(ActiveRegionsByHost(catalog).at("host").at("shared").size(), 2U);
    ASSERT_TRUE(catalog.SetStatus(second.id, SegmentStatus::UNMOUNTING));
    EXPECT_TRUE(ActiveRegionsByHost(catalog).at("host").at("shared").contains(
        first.id));
    EXPECT_FALSE(ActiveRegionsByHost(catalog).at("host").at("shared").contains(
        second.id));
    ASSERT_TRUE(catalog.SetStatus(first.id, SegmentStatus::DRAINING));
    EXPECT_TRUE(ActiveRegionsByHost(catalog).empty());
    EXPECT_EQ(catalog.RegionIds("shared").size(), 2U);
    EXPECT_EQ(catalog.FindOwnerClientId("shared"), client);
    EXPECT_FALSE(catalog.SetStatus(generate_uuid(), SegmentStatus::OK));
    EXPECT_TRUE(ActiveRegionsByHost(catalog).empty());

    EXPECT_EQ(catalog.Find(first.id)->status, SegmentStatus::DRAINING);
    EXPECT_EQ(catalog.Find(second.id)->status, SegmentStatus::UNMOUNTING);
}

TEST(SegmentPoolTest, HostPlacementTracksLastMemberAndLifecycle) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    auto a1 = MakeSegment(0, "a", "tcp", "host-b");
    auto a2 = MakeSegment(1, "a", "tcp", "host-b");
    auto a3 = MakeSegment(2, "a", "tcp", "host-d");
    auto b = MakeSegment(3, "b", "tcp", "host-b");
    auto c = MakeSegment(4, "c", "tcp", "host-d");
    {
        auto access = pool.AcquireWriteAccess();
        for (const auto& segment : {a1, a2, a3, b, c}) {
            ASSERT_EQ(access.MountSegment(segment, SessionFor(client)),
                      ErrorCode::OK);
        }
    }
    std::string key;
    while (std::hash<std::string_view>{}(key) % 2 != 0) key += 'x';
    auto names = [&] {
        auto access = pool.AcquireReadAccess();
        std::vector<std::string> result;
        access.Placement().VisitHostOrderedSegmentNames(
            "host-b", key, [&](auto name) {
                result.emplace_back(name);
                return false;
            });
        return result;
    };
    EXPECT_EQ(names(), (std::vector<std::string>{"a", "b", "c"}));
    for (const auto& segment : {a1, a2, a3}) {
        auto access = pool.AcquireWriteAccess();
        auto transaction = access.PrepareUnmount(segment.id, client);
        ASSERT_TRUE(transaction.has_value());
        ASSERT_EQ(std::move(*transaction).Commit(access), ErrorCode::OK);
    }
    EXPECT_EQ(names(), (std::vector<std::string>{"b", "c"}));
    auto graceful = [&] {
        auto access = pool.AcquireWriteAccess();
        return access.PrepareGracefulUnmount(b.id, client);
    }();
    ASSERT_TRUE(graceful.has_value());
    EXPECT_EQ(names(), (std::vector<std::string>{"c"}));
    auto unmount = [&] {
        auto access = pool.AcquireWriteAccess();
        return access.PrepareUnmount(c.id, client);
    }();
    ASSERT_TRUE(unmount.has_value());
    EXPECT_TRUE(names().empty());
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(std::move(*unmount).Rollback(access), ErrorCode::OK);
        ASSERT_EQ(std::move(*graceful).Finalize(access), ErrorCode::OK);
        ASSERT_EQ(access.MountSegment(b, SessionFor(client)), ErrorCode::OK);
        auto replacement = access.PrepareMount(c, SessionFor(client));
        ASSERT_TRUE(replacement.has_value());
        ASSERT_EQ(replacement->Commit(access), ErrorCode::OK);
    }
    EXPECT_EQ(names(), (std::vector<std::string>{"b", "c"}));
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.SetSegmentStatusByName("b", SegmentStatus::DRAINING),
                  ErrorCode::OK);
    }
    EXPECT_EQ(names(), (std::vector<std::string>{"c"}));
    CommitUnmount(pool, c, client);
    EXPECT_TRUE(names().empty());
    {
        auto access = pool.AcquireWriteAccess();
        access.Clear();
        ASSERT_EQ(access.MountSegment(b, SessionFor(client)), ErrorCode::OK);
    }
    EXPECT_EQ(names(), (std::vector<std::string>{"b"}));
}

TEST(SegmentPoolTest, AbandonedAdoptionDoesNotRegisterUsage) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    auto segment = MakeSegment(0, "adopt-abandoned");
    auto allocator = std::make_shared<TestBufferAllocator>(
        segment.name, segment.te_endpoint, kRegionSize, segment.base);
    {
        auto access = pool.AcquireWriteAccess();
        auto transaction = access.PrepareAdopt(
            {segment, client, SegmentStatus::OK, RegionKind::HOST_MEMORY, 0,
             SessionFor(client)},
            allocator, true);
        ASSERT_TRUE(transaction.has_value());
    }
    EXPECT_TRUE(pool.AcquireReadAccess().Catalog().Regions().empty());
    EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes, 0U);

    SegmentPool destination(Drivers());
    auto access = destination.AcquireWriteAccess();
    auto transaction =
        access.PrepareAdopt({segment, client, SegmentStatus::OK,
                             RegionKind::HOST_MEMORY, 0, SessionFor(client)},
                            allocator, true);
    ASSERT_TRUE(transaction.has_value());
    ASSERT_EQ(transaction->Commit(access), ErrorCode::OK);
    EXPECT_EQ(destination.GetMemoryUsage().capacity_bytes, kRegionSize);
    EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes, 0U);
}

TEST(SegmentPoolTest, RejectedAdoptionCommitDoesNotRegisterUsage) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    auto segment = MakeSegment(0, "adopt-rejected");
    auto allocator = std::make_shared<TestBufferAllocator>(
        segment.name, segment.te_endpoint, kRegionSize, segment.base);
    auto access = pool.AcquireWriteAccess();
    auto transaction =
        access.PrepareAdopt({segment, client, SegmentStatus::OK,
                             RegionKind::HOST_MEMORY, 0, SessionFor(client)},
                            allocator, true);
    ASSERT_TRUE(transaction.has_value());
    ASSERT_EQ(access.MountSegment(segment, SessionFor(client)), ErrorCode::OK);
    EXPECT_EQ(transaction->Commit(access), ErrorCode::SEGMENT_ALREADY_EXISTS);
    access.Clear();
    EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes, 0U);
}

TEST(SegmentPoolTest, AdoptRejectsCatalogConflictWithoutReplacingResource) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    auto segment = MakeSegment(0, "adopt-conflict", "tcp");
    auto access = pool.AcquireWriteAccess();
    ASSERT_EQ(access.MountSegment(segment, SessionFor(client)), ErrorCode::OK);
    auto allocator = std::make_shared<TestBufferAllocator>(
        segment.name, segment.te_endpoint, kRegionSize, segment.base);
    auto duplicate =
        access.PrepareAdopt({segment, client, SegmentStatus::OK,
                             RegionKind::HOST_MEMORY, 0, SessionFor(client)},
                            allocator, true);
    ASSERT_FALSE(duplicate.has_value());
    EXPECT_EQ(duplicate.error(), ErrorCode::SEGMENT_ALREADY_EXISTS);
    auto protocol_conflict = MakeSegment(1, segment.name, "rdma");
    auto rdma_alloc = std::make_shared<TestBufferAllocator>(
        protocol_conflict.name, protocol_conflict.te_endpoint, kRegionSize,
        protocol_conflict.base, "rdma");
    const UUID other_client = generate_uuid();
    auto conflict = access.PrepareAdopt(
        {protocol_conflict, other_client, SegmentStatus::OK,
         RegionKind::HOST_MEMORY, 0, SessionFor(other_client)},
        rdma_alloc, true);
    ASSERT_FALSE(conflict.has_value());
    EXPECT_EQ(conflict.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(access.Catalog().Regions().size(), 1U);
}

TEST(SegmentPoolTest, DestroyedPoolAndRetainedAllocatorLabelsFollowProjection) {
    auto& metrics = MasterMetricManager::instance();
    const std::string name = "retained-allocator-labels";
    const std::string label = "segment=\"" + name + "\"";
    for (bool retain_allocator : {false, true}) {
        SCOPED_TRACE(retain_allocator);
        metrics.project_storage_usage({});
        EXPECT_EQ(metrics.get_segment_allocated_mem_size(name), 0);
        std::shared_ptr<BufferAllocatorBase> retained;
        std::unique_ptr<AllocatedBuffer> live;
        {
            SegmentPool pool(Drivers());
            auto segment = MakeSegment(0, name);
            ASSERT_EQ(pool.AcquireWriteAccess().MountSegment(
                          segment, SessionFor(generate_uuid())),
                      ErrorCode::OK);
            auto allocator = pool.AcquireReadAccess().GetAllocator(segment.id);
            ASSERT_NE(allocator, nullptr);
            live = allocator->allocate(4096);
            ASSERT_NE(live, nullptr);
            // Allocation updates the allocator and its usage tracker, not the
            // process-lifetime gauge.
            EXPECT_EQ(metrics.get_segment_allocated_mem_size(name), 0);
            if (retain_allocator) {
                retained = std::move(allocator);
            }

            const auto usage = pool.GetMemoryUsageSnapshot();
            EXPECT_EQ(usage.used_bytes, 4096u);
            EXPECT_EQ(usage.capacity_bytes, kRegionSize);
            ASSERT_EQ(usage.segments.count(name), 1u);
            EXPECT_EQ(usage.segments.at(name).used_bytes, 4096u);
            EXPECT_EQ(usage.segments.at(name).capacity_bytes, kRegionSize);

            TieredStorageUsageSnapshot projected;
            projected.memory = usage;
            metrics.project_storage_usage(projected);
            EXPECT_EQ(metrics.get_segment_allocated_mem_size(name), 4096);
            EXPECT_EQ(metrics.get_segment_total_mem_capacity(name),
                      static_cast<int64_t>(kRegionSize));
            EXPECT_NE(metrics.serialize_metrics().find(label),
                      std::string::npos);
        }

        // The pool released its capacity synchronously, but the projected
        // usage keeps the label alive until the next projection because the
        // retained allocator still owns the bytes.
        EXPECT_EQ(metrics.get_segment_total_mem_capacity(name), 0);
        EXPECT_EQ(metrics.get_segment_allocated_mem_size(name), 4096);
        EXPECT_NE(metrics.serialize_metrics().find(label), std::string::npos);
        if (retain_allocator) {
            EXPECT_EQ(retained->size(), 4096u);
        }

        retained.reset();
        live.reset();
        // Nothing owns the segment any more. Projecting the empty service
        // snapshot removes the per-segment labels.
        metrics.project_storage_usage({});
        EXPECT_EQ(metrics.get_segment_allocated_mem_size(name), 0);
        EXPECT_EQ(metrics.get_segment_total_mem_capacity(name), 0);
        EXPECT_EQ(metrics.serialize_metrics().find(label), std::string::npos);
    }
}

TEST(SegmentPoolTest, UnifiedNoFRegionsStayIsolatedFromMemoryUsage) {
    SegmentPool pool(Drivers(/*enable_cxl=*/false, /*enable_nof=*/true));
    const UUID client = generate_uuid();
    const UUID nof_client = generate_uuid();
    auto mem = MakeSegment(0, "mem-seg", "tcp", "host-1");
    auto nof = MakeNoFSegment(0, "nof-seg");
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(mem, SessionFor(client)), ErrorCode::OK);
        ASSERT_EQ(access.MountNoFSegment(nof, nof_client), ErrorCode::OK);
        // Same endpoint with a different UUID is rejected as already mounted.
        auto retry = nof;
        retry.id = generate_uuid();
        EXPECT_EQ(access.MountNoFSegment(retry, nof_client),
                  ErrorCode::SEGMENT_ALREADY_EXISTS);
        EXPECT_EQ(access.ReMountNoFSegments({nof}, nof_client), ErrorCode::OK);
    }

    EXPECT_TRUE(pool.HasNoFRegions());
    EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes, kRegionSize);
    EXPECT_EQ(pool.GetNoFUsage().capacity_bytes, kRegionSize);

    {
        auto read = pool.AcquireReadAccess();
        const auto snapshots = read.SnapshotNoFRegions();
        ASSERT_EQ(snapshots.size(), 1U);
        EXPECT_EQ(snapshots.front().segment_id, nof.id);
        EXPECT_EQ(snapshots.front().client_id, nof_client);
        EXPECT_EQ(snapshots.front().segment.te_endpoint, nof.te_endpoint);
        EXPECT_EQ(snapshots.front().status, SegmentStatus::OK);
        const auto owners = read.GetNoFRegionOwners(nof.name);
        ASSERT_EQ(owners.size(), 1U);
        EXPECT_EQ(owners.front().segment_id, nof.id);
        EXPECT_EQ(owners.front().client_id, nof_client);
        EXPECT_TRUE(
            read.HasSegmentByEndpoint(nof.te_endpoint, RegionMedia::NOF));
        EXPECT_FALSE(
            read.HasSegmentByEndpoint(nof.te_endpoint, RegionMedia::MEMORY));
    }

    ReplicaAllocationRequest nof_req;
    nof_req.replicas.size = 4096;
    nof_req.replicas.count = 1;
    nof_req.replicas.type = ReplicaType::NOF_SSD;
    nof_req.replicas.candidate_kind = AllocationCandidateKind::NOF;
    auto allocated = pool.AllocateReplicas(nof_req, RandomPlacementPolicy{});
    ASSERT_TRUE(allocated.has_value());
    ASSERT_EQ(allocated->size(), 1U);
    EXPECT_EQ(pool.GetNoFUsageSnapshot().used_bytes, 4096U);
    EXPECT_EQ(pool.GetMemoryUsageSnapshot().used_bytes, 0U);
    allocated->clear();

    CommitUnmount(pool, mem, client);
    auto nof_txn = [&] {
        auto access = pool.AcquireWriteAccess();
        return access.PrepareUnmount(nof.id, nof_client);
    }();
    ASSERT_TRUE(nof_txn.has_value());
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(std::move(*nof_txn).Commit(access), ErrorCode::OK);
    }
    EXPECT_FALSE(pool.HasNoFRegions());
    EXPECT_EQ(pool.GetNoFUsage().capacity_bytes, 0U);
}

TEST(SegmentPoolTest,
     BindClientSessionUpdatesServingStateAndPrepareUnmountReArmsOnRollback) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    const auto t0 = ClientLivenessRecord::Clock::now();
    auto old_session = std::make_shared<ClientLivenessRecord>(client, t0);
    ASSERT_EQ(
        old_session->Evaluate(t0 + std::chrono::seconds(2),
                              std::chrono::seconds(1), std::chrono::seconds(5)),
        ClientLivenessTransition::BECAME_SUSPECTED);

    auto segment = MakeSegment(0, "session-rebind");
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(segment, old_session), ErrorCode::OK);
    }
    auto buffer = [&] {
        auto access = pool.AcquireReadAccess();
        auto alloc = access.GetAllocator(segment.id);
        auto* candidate = access.Placement().Find(
            segment.name, AllocationCandidateKind::NATIVE);
        EXPECT_NE(alloc, nullptr);
        EXPECT_NE(candidate, nullptr);
        return (*candidate->candidates.begin())->Allocate(4096);
    }();
    // Old session is SUSPECTED -> candidate does not serve new allocations.
    EXPECT_EQ(buffer, nullptr);

    // Rebinding to an active incarnation immediately restores serving.
    auto new_session = std::make_shared<ClientLivenessRecord>(client, t0);
    {
        auto access = pool.AcquireWriteAccess();
        access.BindClientSession(new_session);
    }
    buffer = [&] {
        auto access = pool.AcquireReadAccess();
        auto* candidate = access.Placement().Find(
            segment.name, AllocationCandidateKind::NATIVE);
        return (*candidate->candidates.begin())->Allocate(4096);
    }();
    ASSERT_NE(buffer, nullptr);
    EXPECT_TRUE(buffer->isAllocatorValid());
    EXPECT_TRUE(buffer->isAvailable());

    // PrepareUnmount invalidates live buffers immediately; Rollback re-arms
    // the candidate for new allocations while leaving previously invalidated
    // handles invalid.
    auto txn = [&] {
        auto access = pool.AcquireWriteAccess();
        return access.PrepareUnmount(segment.id, client);
    }();
    ASSERT_TRUE(txn.has_value());
    EXPECT_FALSE(buffer->isAllocatorValid());
    EXPECT_FALSE(buffer->isAvailable());
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(std::move(*txn).Rollback(access), ErrorCode::OK);
    }
    EXPECT_FALSE(buffer->isAllocatorValid());
    EXPECT_FALSE(buffer->isAvailable());
    auto rearmed = [&] {
        auto access = pool.AcquireReadAccess();
        auto* candidate = access.Placement().Find(
            segment.name, AllocationCandidateKind::NATIVE);
        return (*candidate->candidates.begin())->Allocate(4096);
    }();
    ASSERT_NE(rearmed, nullptr);
    EXPECT_TRUE(rearmed->isAllocatorValid());
    EXPECT_TRUE(rearmed->isAvailable());
    CommitUnmount(pool, segment, client);
    EXPECT_FALSE(rearmed->isAllocatorValid());
}

TEST(SegmentPoolTest, DrainFencingAndRetainedNameBlockRemountUntilReleased) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    auto source = MakeSegment(0, "drain-src");
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(source, SessionFor(client)),
                  ErrorCode::OK);
        access.FenceDrainSource(source.name);
        EXPECT_TRUE(access.IsDrainSourceFenced(source.name));
        auto blocked = MakeSegment(1, source.name);
        EXPECT_EQ(access.MountSegment(blocked, SessionFor(client)),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        access.ReleaseDrainSourceFence(source.name);
        EXPECT_FALSE(access.IsDrainSourceFenced(source.name));
    }

    auto txn = [&] {
        auto access = pool.AcquireWriteAccess();
        return access.PrepareUnmount(source.id, client);
    }();
    ASSERT_TRUE(txn.has_value());
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(
            std::move(*txn).Commit(access, /*retain_name_registration=*/true),
            ErrorCode::OK);
        EXPECT_EQ(access.MountSegment(MakeSegment(2, source.name),
                                      SessionFor(client)),
                  ErrorCode::INVALID_PARAMS);
        access.ReleaseUnmountedSegmentName(source.id, source.name);
        auto remount = MakeSegment(3, source.name);
        ASSERT_EQ(access.MountSegment(remount, SessionFor(client)),
                  ErrorCode::OK);
        source = remount;
    }
    CommitUnmount(pool, source, client);
}

TEST(SegmentPoolTest, ConcurrentAllocationsRaceWithLifecycleAndLiveness) {
    SegmentPool pool(Drivers());
    const UUID c1 = generate_uuid();
    const UUID c2 = generate_uuid();
    const auto t0 = ClientLivenessRecord::Clock::now();
    auto s1 = std::make_shared<ClientLivenessRecord>(c1, t0);
    auto s2 = std::make_shared<ClientLivenessRecord>(c2, t0);
    auto seg1 = MakeSegment(0, "race-seg-1", "tcp", "h1");
    auto seg2 = MakeSegment(1, "race-seg-2", "tcp", "h2");
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(seg1, s1), ErrorCode::OK);
        ASSERT_EQ(access.MountSegment(seg2, s2), ErrorCode::OK);
    }

    constexpr int kNumAllocThreads = 4;
    constexpr int kWriterIterations = 120;
    std::barrier start_barrier(kNumAllocThreads + 2);
    std::atomic<bool> writers_done{false};
    std::atomic<size_t> successful_allocs{0};

    std::vector<std::thread> readers;
    readers.reserve(kNumAllocThreads);
    for (int i = 0; i < kNumAllocThreads; ++i) {
        readers.emplace_back([&] {
            start_barrier.arrive_and_wait();
            while (!writers_done.load(std::memory_order_acquire)) {
                ReplicaAllocationRequest req;
                req.replicas.size = 4096;
                req.replicas.count = 1;
                if (auto res =
                        pool.AllocateReplicas(req, RandomPlacementPolicy{})) {
                    successful_allocs.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }

    std::thread liveness_mutator([&] {
        start_barrier.arrive_and_wait();
        for (int i = 0; i < kWriterIterations; ++i) {
            (void)s2->Evaluate(t0 + std::chrono::seconds(2),
                               std::chrono::seconds(1),
                               std::chrono::seconds(10));
            (void)s2->Observe(t0 + std::chrono::seconds(3));
        }
    });

    std::thread lifecycle_mutator([&] {
        start_barrier.arrive_and_wait();
        for (int i = 0; i < kWriterIterations; ++i) {
            auto txn = [&] {
                auto access = pool.AcquireWriteAccess();
                access.FenceDrainSource(seg1.name);
                return access.PrepareUnmount(seg1.id, c1);
            }();
            if (txn.has_value()) {
                auto access = pool.AcquireWriteAccess();
                EXPECT_EQ(std::move(*txn).Rollback(access), ErrorCode::OK);
                access.ReleaseDrainSourceFence(seg1.name);
            }
        }
    });

    liveness_mutator.join();
    lifecycle_mutator.join();
    writers_done.store(true, std::memory_order_release);
    for (auto& reader : readers) {
        reader.join();
    }
    EXPECT_GT(successful_allocs.load(std::memory_order_relaxed), 0U);
    CommitUnmount(pool, seg1, c1);
    CommitUnmount(pool, seg2, c2);
}

TEST(SegmentPoolTest, PrepareUnmountAndGracefulUnmountRejectCrossMediaRegions) {
    SegmentPool pool(Drivers(/*enable_cxl=*/false, /*enable_nof=*/true));
    const UUID client = generate_uuid();
    const auto mem = MakeSegment(0, "mem-seg", "rdma");
    const auto nof = MakeNoFSegment(0, "nof-seg");
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(mem, SessionFor(client)), ErrorCode::OK);
        ASSERT_EQ(access.MountNoFSegment(nof, client), ErrorCode::OK);
    }

    ReplicaAllocationRequest mem_req;
    mem_req.replicas.size = 4096;
    mem_req.replicas.count = 1;
    mem_req.replicas.type = ReplicaType::MEMORY;
    auto mem_alloc = pool.AllocateReplicas(mem_req, RandomPlacementPolicy{});
    ASSERT_TRUE(mem_alloc.has_value());
    ASSERT_EQ(mem_alloc->size(), 1U);
    EXPECT_FALSE((*mem_alloc)[0].has_invalid_mem_handle());

    {
        auto access = pool.AcquireWriteAccess();
        auto wrong_nof_unmount =
            access.PrepareUnmount(mem.id, client, RegionMedia::NOF);
        EXPECT_FALSE(wrong_nof_unmount.has_value());
        EXPECT_EQ(wrong_nof_unmount.error(), ErrorCode::SEGMENT_NOT_FOUND);

        auto wrong_nof_graceful =
            access.PrepareGracefulUnmount(mem.id, client, RegionMedia::NOF);
        EXPECT_FALSE(wrong_nof_graceful.has_value());
        EXPECT_EQ(wrong_nof_graceful.error(), ErrorCode::SEGMENT_NOT_FOUND);

        auto wrong_mem_unmount =
            access.PrepareUnmount(nof.id, client, RegionMedia::MEMORY);
        EXPECT_FALSE(wrong_mem_unmount.has_value());
        EXPECT_EQ(wrong_mem_unmount.error(), ErrorCode::SEGMENT_NOT_FOUND);

        auto wrong_mem_graceful =
            access.PrepareGracefulUnmount(nof.id, client, RegionMedia::MEMORY);
        EXPECT_FALSE(wrong_mem_graceful.has_value());
        EXPECT_EQ(wrong_mem_graceful.error(), ErrorCode::SEGMENT_NOT_FOUND);
    }

    EXPECT_FALSE((*mem_alloc)[0].has_invalid_mem_handle());
    mem_alloc->clear();

    {
        auto view = pool.AcquireReadAccess();
        ASSERT_NE(view.Catalog().Find(mem.id), nullptr);
        EXPECT_EQ(view.Catalog().Find(mem.id)->status, SegmentStatus::OK);
        ASSERT_NE(view.Catalog().Find(nof.id), nullptr);
        EXPECT_EQ(view.Catalog().Find(nof.id)->status, SegmentStatus::OK);
    }

    ReplicaAllocationRequest nof_req;
    nof_req.replicas.size = 4096;
    nof_req.replicas.count = 1;
    nof_req.replicas.type = ReplicaType::NOF_SSD;
    nof_req.replicas.candidate_kind = AllocationCandidateKind::NOF;
    auto nof_alloc = pool.AllocateReplicas(nof_req, RandomPlacementPolicy{});
    ASSERT_TRUE(nof_alloc.has_value());
    ASSERT_EQ(nof_alloc->size(), 1U);
    nof_alloc->clear();

    CommitUnmount(pool, mem, client);
    auto nof_txn = [&] {
        auto access = pool.AcquireWriteAccess();
        return access.PrepareUnmount(nof.id, client, RegionMedia::NOF);
    }();
    ASSERT_TRUE(nof_txn.has_value());
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(std::move(*nof_txn).Commit(access), ErrorCode::OK);
    }
}

TEST(SegmentPoolTest,
     PrepareGracefulUnmountCompletionChecksStateAndGeneration) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    const auto segment = MakeSegment(0, "graceful-completion-seg");
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(segment, SessionFor(client)),
                  ErrorCode::OK);

        const uint64_t ok_gen = access.Catalog().Find(segment.id)->generation;
        auto not_graceful = access.PrepareGracefulUnmountCompletion(
            segment.id, client, ok_gen, RegionMedia::MEMORY);
        ASSERT_FALSE(not_graceful.has_value());
        EXPECT_EQ(not_graceful.error(),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

        auto wrong_media = access.PrepareGracefulUnmountCompletion(
            segment.id, client, ok_gen, RegionMedia::NOF);
        ASSERT_FALSE(wrong_media.has_value());
        EXPECT_EQ(wrong_media.error(), ErrorCode::SEGMENT_NOT_FOUND);
    }

    uint64_t gen1 = 0;
    {
        auto access = pool.AcquireWriteAccess();
        auto g1 = access.PrepareGracefulUnmount(segment.id, client,
                                                RegionMedia::MEMORY);
        ASSERT_TRUE(g1.has_value());
        gen1 = g1->generation();
    }

    // Immediate unmount then remount with the same segment ID.
    CommitUnmount(pool, segment, client);
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(segment, SessionFor(client)),
                  ErrorCode::OK);

        auto stale_on_ok = access.PrepareGracefulUnmountCompletion(
            segment.id, client, gen1, RegionMedia::MEMORY);
        ASSERT_FALSE(stale_on_ok.has_value());
        EXPECT_EQ(stale_on_ok.error(),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    uint64_t gen2 = 0;
    {
        auto access = pool.AcquireWriteAccess();
        auto g2 = access.PrepareGracefulUnmount(segment.id, client,
                                                RegionMedia::MEMORY);
        ASSERT_TRUE(g2.has_value());
        gen2 = g2->generation();
        EXPECT_NE(gen2, gen1);

        auto stale_gen = access.PrepareGracefulUnmountCompletion(
            segment.id, client, gen1, RegionMedia::MEMORY);
        ASSERT_FALSE(stale_gen.has_value());
        EXPECT_EQ(stale_gen.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    auto completion = [&] {
        auto access = pool.AcquireWriteAccess();
        return access.PrepareGracefulUnmountCompletion(segment.id, client, gen2,
                                                       RegionMedia::MEMORY);
    }();
    ASSERT_TRUE(completion.has_value());
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(std::move(*completion).Commit(access), ErrorCode::OK);
        EXPECT_EQ(access.Catalog().Find(segment.id), nullptr);
    }
}

TEST(SegmentPoolTest,
     PrepareUnmountDetachesUsageUntilRollbackForNonCxlRegions) {
    SegmentPool pool(Drivers(/*enable_cxl=*/true));
    const UUID client = generate_uuid();
    const auto mem = MakeSegment(0, "mem-usage-seg", "rdma");
    const auto cxl = MakeSegment(1, "cxl-usage-seg", "cxl");
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(mem, SessionFor(client)), ErrorCode::OK);
        ASSERT_EQ(access.MountSegment(cxl, SessionFor(client)), ErrorCode::OK);
    }

    ReplicaAllocationRequest req;
    req.replicas.size = 4096;
    req.replicas.count = 1;
    req.replicas.type = ReplicaType::MEMORY;
    req.placement.preferred_segment_name = mem.name;
    auto mem_alloc = pool.AllocateReplicas(req, RandomPlacementPolicy{});
    ASSERT_TRUE(mem_alloc.has_value());
    ASSERT_EQ(mem_alloc->size(), 1U);

    // 1 non-CXL region (kRegionSize) + 1 shared CXL global allocator
    // (kRegionSize)
    EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes, 2 * kRegionSize);
    EXPECT_EQ(pool.GetMemoryUsage().used_bytes, 4096U);
    EXPECT_EQ(pool.GetMemoryUsageSnapshot().capacity_bytes, 2 * kRegionSize);
    EXPECT_EQ(pool.GetMemoryUsageSnapshot().used_bytes, 4096U);

    // Unmounting the CXL region keeps the shared global allocator's usage.
    auto cxl_txn = [&] {
        auto access = pool.AcquireWriteAccess();
        return access.PrepareUnmount(cxl.id, client, RegionMedia::MEMORY);
    }();
    ASSERT_TRUE(cxl_txn.has_value());
    EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes, 2 * kRegionSize);
    EXPECT_EQ(pool.GetMemoryUsageSnapshot().capacity_bytes, 2 * kRegionSize);

    // Unmounting the non-CXL region immediately removes its capacity and used
    // bytes while UNMOUNTING, then Rollback restores both.
    auto mem_txn = [&] {
        auto access = pool.AcquireWriteAccess();
        return access.PrepareUnmount(mem.id, client, RegionMedia::MEMORY);
    }();
    ASSERT_TRUE(mem_txn.has_value());
    EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes, kRegionSize);
    EXPECT_EQ(pool.GetMemoryUsage().used_bytes, 0U);
    EXPECT_EQ(pool.GetMemoryUsageSnapshot().capacity_bytes, kRegionSize);
    EXPECT_EQ(pool.GetMemoryUsageSnapshot().used_bytes, 0U);

    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(std::move(*mem_txn).Rollback(access), ErrorCode::OK);
    }
    EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes, 2 * kRegionSize);
    EXPECT_EQ(pool.GetMemoryUsage().used_bytes, 4096U);
    EXPECT_EQ(pool.GetMemoryUsageSnapshot().capacity_bytes, 2 * kRegionSize);
    EXPECT_EQ(pool.GetMemoryUsageSnapshot().used_bytes, 4096U);

    mem_alloc->clear();
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(std::move(*cxl_txn).Commit(access), ErrorCode::OK);
    }
    CommitUnmount(pool, mem, client);
}

TEST(SegmentPoolTest,
     MountNoFRejectsDuplicateEndpointWhenUnmountingAndOkCoexist) {
    SegmentPool pool(Drivers(/*enable_cxl=*/false, /*enable_nof=*/true));
    const UUID c1 = generate_uuid();
    const UUID c2 = generate_uuid();
    const UUID c3 = generate_uuid();
    const auto first = MakeNoFSegment(0, "nof-dup");
    auto second = first;
    second.id = generate_uuid();
    auto third = first;
    third.id = generate_uuid();

    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountNoFSegment(first, c1), ErrorCode::OK);
    }

    // Put `first` into UNMOUNTING while mounting `second` on the same
    // endpoint, so UNMOUNTING and OK records coexist in the catalog.
    auto first_unmount = [&] {
        auto access = pool.AcquireWriteAccess();
        return access.PrepareUnmount(first.id, c1, RegionMedia::NOF);
    }();
    ASSERT_TRUE(first_unmount.has_value());

    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountNoFSegment(second, c2), ErrorCode::OK);
        const auto* preferred = access.Catalog().FindByEndpoint(
            first.te_endpoint, RegionMedia::NOF);
        ASSERT_NE(preferred, nullptr);
        EXPECT_EQ(preferred->segment.id, second.id);
        EXPECT_EQ(preferred->status, SegmentStatus::OK);

        // Retry with a third UUID must always be rejected regardless of map
        // iteration order.
        EXPECT_EQ(access.MountNoFSegment(third, c3),
                  ErrorCode::SEGMENT_ALREADY_EXISTS);
    }

    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(std::move(*first_unmount).Commit(access), ErrorCode::OK);
    }
    auto second_unmount = [&] {
        auto access = pool.AcquireWriteAccess();
        return access.PrepareUnmount(second.id, c2, RegionMedia::NOF);
    }();
    ASSERT_TRUE(second_unmount.has_value());
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(std::move(*second_unmount).Commit(access), ErrorCode::OK);
    }
}

TEST(SegmentPoolTest,
     SetSegmentStatusByNamePreservesGracefullyUnmountingSibling) {
    SegmentPool pool(Drivers());
    const UUID c1 = generate_uuid();
    const UUID c2 = generate_uuid();
    const auto first = MakeSegment(0, "shared-graceful");
    const auto second = MakeSegment(1, "shared-graceful");
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(first, SessionFor(c1)), ErrorCode::OK);
        ASSERT_EQ(access.MountSegment(second, SessionFor(c2)), ErrorCode::OK);
    }

    uint64_t first_gen = 0;
    {
        auto access = pool.AcquireWriteAccess();
        auto g =
            access.PrepareGracefulUnmount(first.id, c1, RegionMedia::MEMORY);
        ASSERT_TRUE(g.has_value());
        first_gen = g->generation();

        EXPECT_EQ(access.SetSegmentStatusByName("shared-graceful",
                                                SegmentStatus::DRAINING),
                  ErrorCode::OK);
        const auto* first_mounted = access.Catalog().Find(first.id);
        const auto* second_mounted = access.Catalog().Find(second.id);
        ASSERT_NE(first_mounted, nullptr);
        ASSERT_NE(second_mounted, nullptr);
        EXPECT_EQ(first_mounted->status, SegmentStatus::GRACEFULLY_UNMOUNTING);
        EXPECT_EQ(first_mounted->generation, first_gen);
        EXPECT_EQ(second_mounted->status, SegmentStatus::DRAINING);
    }

    CommitUnmount(pool, second, c2);

    // When only GRACEFULLY_UNMOUNTING remains, SetSegmentStatusByName rejects
    // without touching its status or generation.
    {
        auto access = pool.AcquireWriteAccess();
        EXPECT_EQ(
            access.SetSegmentStatusByName("shared-graceful", SegmentStatus::OK),
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        const auto* first_mounted = access.Catalog().Find(first.id);
        ASSERT_NE(first_mounted, nullptr);
        EXPECT_EQ(first_mounted->status, SegmentStatus::GRACEFULLY_UNMOUNTING);
        EXPECT_EQ(first_mounted->generation, first_gen);

        auto completion = access.PrepareGracefulUnmountCompletion(
            first.id, c1, first_gen, RegionMedia::MEMORY);
        ASSERT_TRUE(completion.has_value());
        ASSERT_EQ(std::move(*completion).Commit(access), ErrorCode::OK);
    }
}

TEST(SegmentPoolTest, RejectsSameNameCollisionBetweenHostMemoryAndCxl) {
    SegmentPool pool(Drivers(/*enable_cxl=*/true));
    const UUID c1 = generate_uuid();
    const UUID c2 = generate_uuid();
    const auto host = MakeSegment(0, "shared-mem-name", "rdma");
    const auto cxl = MakeSegment(1, "shared-mem-name", "cxl");
    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(host, SessionFor(c1)), ErrorCode::OK);
        EXPECT_EQ(access.MountSegment(cxl, SessionFor(c2)),
                  ErrorCode::INVALID_PARAMS);
    }
    CommitUnmount(pool, host, c1);
}

TEST(SegmentPoolTest,
     UnmountCommitNonTerminalFailurePreservesTransactionForRetry) {
    SegmentPool pool1(Drivers());
    SegmentPool pool2(Drivers());
    const UUID client = generate_uuid();
    const auto segment = MakeSegment(0, "retry-unmount-commit");
    {
        auto access1 = pool1.AcquireWriteAccess();
        ASSERT_EQ(access1.MountSegment(segment, SessionFor(client)),
                  ErrorCode::OK);
        auto access2 = pool2.AcquireWriteAccess();
        ASSERT_EQ(access2.MountSegment(segment, SessionFor(client)),
                  ErrorCode::OK);
    }

    auto txn = [&] {
        auto access1 = pool1.AcquireWriteAccess();
        return access1.PrepareUnmount(segment.id, client);
    }();
    ASSERT_TRUE(txn.has_value());

    // pool2 has the same segment ID in OK (not UNMOUNTING) status, producing a
    // non-terminal UNAVAILABLE_IN_CURRENT_STATUS failure. The transaction must
    // remain unconsumed so retrying against pool1 still succeeds.
    {
        auto access2 = pool2.AcquireWriteAccess();
        EXPECT_EQ(std::move(*txn).Commit(access2),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    {
        auto access1 = pool1.AcquireWriteAccess();
        EXPECT_EQ(std::move(*txn).Commit(access1), ErrorCode::OK);
        EXPECT_EQ(access1.Catalog().Find(segment.id), nullptr);
        // Once committed, the transaction is consumed.
        EXPECT_EQ(std::move(*txn).Commit(access1),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }

    CommitUnmount(pool2, segment, client);
}

TEST(SegmentPoolTest,
     PrepareMountDefersUsageUntilCommitAndReplacementDetachesOldAllocator) {
    SegmentPool pool(Drivers());
    const UUID client = generate_uuid();
    const auto segment = MakeSegment(0, "deferred-usage-restore");

    {
        auto access = pool.AcquireWriteAccess();
        auto uncommitted = access.PrepareMount(segment, SessionFor(client));
        ASSERT_TRUE(uncommitted.has_value());
        EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes, 0U);
        EXPECT_EQ(pool.GetMemoryUsage().used_bytes, 0U);
    }
    EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes, 0U);

    {
        auto access = pool.AcquireWriteAccess();
        ASSERT_EQ(access.MountSegment(segment, SessionFor(client)),
                  ErrorCode::OK);
    }

    ReplicaAllocationRequest req;
    req.replicas.size = 4096;
    req.replicas.count = 1;
    req.replicas.type = ReplicaType::MEMORY;
    auto allocated = pool.AllocateReplicas(req, RandomPlacementPolicy{});
    ASSERT_TRUE(allocated.has_value());
    ASSERT_EQ(allocated->size(), 1U);
    const auto descriptor =
        (*allocated)[0].get_descriptor().get_memory_descriptor();
    EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes, kRegionSize);
    EXPECT_EQ(pool.GetMemoryUsage().used_bytes, 4096U);

    std::vector<std::unique_ptr<AllocatedBuffer>> imported;
    {
        auto restore_txn = [&] {
            auto access = pool.AcquireWriteAccess();
            return access.PrepareRestore(
                segment, SessionFor(client),
                std::span{&descriptor.buffer_descriptor, 1});
        }();
        ASSERT_TRUE(restore_txn.has_value());
        EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes, kRegionSize);
        EXPECT_EQ(pool.GetMemoryUsage().used_bytes, 4096U);

        // Release the pre-restore buffer while keeping restore_txn alive so
        // that replaced_resource outlives Commit(); old allocator must already
        // be detached at Commit() with zero double-counting.
        allocated->clear();
        {
            auto access = pool.AcquireWriteAccess();
            ASSERT_EQ(restore_txn->Commit(access), ErrorCode::OK);
        }
        EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes, kRegionSize);
        EXPECT_EQ(pool.GetMemoryUsage().used_bytes, 4096U);

        imported = restore_txn->TakeImportedBuffers();
    }
    EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes, kRegionSize);
    EXPECT_EQ(pool.GetMemoryUsage().used_bytes, 4096U);

    imported.clear();
    EXPECT_EQ(pool.GetMemoryUsage().used_bytes, 0U);
    CommitUnmount(pool, segment, client);
    EXPECT_EQ(pool.GetMemoryUsage().capacity_bytes, 0U);
}

}  // namespace mooncake::test
