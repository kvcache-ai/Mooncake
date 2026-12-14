#include "master_service_test_fixture.h"
#include "object/object_store.h"
#include "rpc_service.h"
#include "test_buffer_allocator.h"

#include <barrier>
#include <future>
#include <limits>
#include <thread>

namespace mooncake::test {
namespace {
template <class T>
concept CanEdit = requires(T t) { t.OpenBatchWriter(TenantId::Default()); };
template <class T>
concept CanReadAddresses = requires(T t, ObjectStore::Reads::Keys keys) {
    t.Get(TenantId::Default(), keys);
};
template <class T>
concept CanRebind =
    requires(T t, std::span<ObjectStore::BackingUpdate> updates) {
        t.Replace(TenantId::Default(), updates);
    };
template <class T>
concept CanPublishPrimary =
    requires(T t, std::span<const ObjectStore::KeyReplicaStatus> changes) {
        t.FinishPrimary(TenantId::Default(), changes, true);
    };
static_assert(!CanEdit<ObjectStore::Reads> && !CanEdit<ObjectStore::Sources>);
static_assert(!CanReadAddresses<ObjectStore::Sources> &&
              !CanReadAddresses<ObjectStore::Eviction>);
static_assert(CanEdit<ObjectStore::Replicas> &&
              !CanRebind<ObjectStore::Replicas>);
static_assert(CanRebind<ObjectStore::Backings> &&
              !CanEdit<ObjectStore::Backings>);
static_assert(!CanPublishPrimary<ObjectStore::BatchWriter>);
}  // namespace

class ObjectStoreTest : public ::testing::Test {
   protected:
    using Write = MasterObjectStore::Write;
    using Finish = MasterObjectStore::Finish;
    using WriteStatus = MasterObjectStore::WriteStatus;
    const TenantId tenant = TenantId::Default();
    std::shared_ptr<TestBufferAllocator> pool =
        std::make_shared<TestBufferAllocator>("segment", "host", 4096);
    MasterObjectStore objects{60000};

    static auto BeginPage(Write& write, const UUID& owner,
                          std::vector<Replica> replicas) {
        return write.BeginWrite(owner, 128, {}, "", "",
                                ObjectStore::Clock::now(), {},
                                std::move(replicas));
    }
};

TEST_F(ObjectStoreTest, OnlyTheWriterCanPublishAndProbeRechecksClearStaleHits) {
    const UUID writer{1, 2};
    const auto started = ObjectStore::Clock::now();
    {
        Write write(objects, tenant, "page", Write::Open::Create);
        std::vector<Replica> replicas;
        replicas.emplace_back("file", 128, ReplicaStatus::PROCESSING);
        ASSERT_TRUE(write.BeginWrite(writer, 128, ReplicateConfig{}, "", "",
                                     started, {}, std::move(replicas)));
        EXPECT_TRUE(write.MatchesProcessingWrite(started));
        EXPECT_FALSE(
            write.MatchesProcessingWrite(started - std::chrono::seconds(1)));
    }
    const std::vector<std::string_view> keys{"page", "missing", "page"};
    constexpr ReadOptions probe{.projection = ReadProjection::kExistenceOnly};
    EXPECT_FALSE(objects.BatchRead(tenant, keys, probe).presence[0].value());
    {
        Write write(objects, tenant, "page");
        EXPECT_FALSE(
            write.CheckWrite(UUID{3, 4}, ReplicaType::DISK, 0, Finish::Commit));
        EXPECT_FALSE(write.CommitWrite(42));
        ASSERT_TRUE(
            write.CheckWrite(writer, ReplicaType::DISK, 0, Finish::Commit));
        ASSERT_TRUE(write.CommitWrite(42).value());
        EXPECT_FALSE(write.InProcessing());
    }
    {
        Write retry(objects, tenant, "page");
        auto status =
            retry.CheckWrite(writer, ReplicaType::DISK, 0, Finish::Commit);
        ASSERT_TRUE(status);
        EXPECT_EQ(*status, WriteStatus::AlreadyCommitted);
        EXPECT_FALSE(retry.CommitWrite(123));
    }
    auto hits = objects.BatchRead(tenant, keys, probe).presence;
    ASSERT_TRUE(hits[0].value() && !hits[1].value() && hits[2].value());
    auto items = objects.BatchRead(tenant, keys).items;
    ASSERT_EQ(items[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_TRUE(items[2]);
    auto& result = items[0];
    ASSERT_TRUE(result);
    EXPECT_EQ(result->checksum, 42);
    // Pass one saw two hits. A second pass must overwrite them on a miss.
    hits = objects.BatchRead(TenantId("other"), keys, probe).presence;
    for (const auto& hit : hits) EXPECT_FALSE(hit.value());
    EXPECT_EQ(result->bytes, 128u);
    ASSERT_EQ(result->replicas.size(), 1u);
    EXPECT_EQ(result->replicas.front().get_disk_descriptor().file_path, "file");
}

TEST_F(ObjectStoreTest, GroupedReadsExcludeStandbyAndPreserveInputOrder) {
    const UUID owner{11, 12};
    {
        Write write(objects, tenant, "key", Write::Open::Create);
        auto buffer = pool->allocate(128);
        buffer->bindSegmentLifetime(SegmentLifetime::Standby(false));
        std::vector<Replica> replicas;
        replicas.emplace_back(std::move(buffer), ReplicaStatus::PROCESSING);
        ASSERT_TRUE(BeginPage(write, owner, std::move(replicas)));
        ASSERT_TRUE(
            write.CheckWrite(owner, ReplicaType::MEMORY, 0, Finish::Commit));
        ASSERT_TRUE(write.CommitWrite(41));
    }
    std::vector<std::string_view> keys(512, "missing");
    keys.front() = keys.back() = "key";
    auto items = objects.BatchRead(tenant, keys, {.grant_lease = true}).items;
    ASSERT_EQ(items.size(), keys.size());
    EXPECT_EQ(items.front().error(), ErrorCode::REPLICA_IS_NOT_READY);
    EXPECT_EQ(items[251].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(items.back().error(), ErrorCode::REPLICA_IS_NOT_READY);
    auto hits = objects
                    .BatchRead(tenant, keys,
                               {.projection = ReadProjection::kExistenceOnly,
                                .grant_lease = true})
                    .presence;
    EXPECT_FALSE(hits.front().value());
    const auto details = ObjectStore::Sources(objects).Inspect(tenant, keys);
    ASSERT_TRUE(details.front());
    ASSERT_TRUE(details.back());
    EXPECT_EQ(details.front()->generation, details.back()->generation);
    EXPECT_TRUE(details.back()->memory.empty());
    MasterObjectStore::Inspection inspect(objects, tenant, "key");
    ASSERT_TRUE(inspect.IsPublished());
    EXPECT_TRUE(inspect.Get().IsLeaseExpired());
}

TEST_F(ObjectStoreTest, ColdCommitOnlyPublishesTheReservedReplica) {
    const UUID writer{3, 4};
    std::vector<Replica> replicas;
    replicas.emplace_back(writer, 128, "one", ReplicaStatus::PROCESSING);
    replicas.emplace_back(UUID{5, 6}, 128, "two", ReplicaStatus::PROCESSING);
    const auto first = replicas[0].id();
    const auto second = replicas[1].id();
    Write write(objects, tenant, "page", Write::Open::Create);
    ASSERT_TRUE(BeginPage(write, writer, std::move(replicas)));
    auto check = [&](ReplicaID id) {
        return write.CheckWrite(writer, ReplicaType::LOCAL_DISK, 0,
                                Finish::Commit, id);
    };
    ASSERT_TRUE(check(first));
    ASSERT_TRUE(write.CommitWrite(std::nullopt).value());
    EXPECT_TRUE(write.InProcessing());
    ASSERT_EQ(check(first).value(), WriteStatus::AlreadyCommitted);
    EXPECT_FALSE(write.CommitWrite(std::nullopt));
    ASSERT_TRUE(check(second));
    ASSERT_TRUE(write.CommitWrite(std::nullopt).value());
    EXPECT_FALSE(write.InProcessing());
}

TEST_F(ObjectStoreTest, LastDropRetiresKeyAndLateCompletionLeavesReplacement) {
    const UUID writer{3, 4};
    const std::string key = "page";
    auto stage = [&](Write& write, ReplicaID& id) {
        std::vector<Replica> replicas;
        replicas.emplace_back(writer, 128, "host", ReplicaStatus::PROCESSING);
        id = replicas.front().id();
        return write.BeginWrite(writer, 128, ReplicateConfig{}, "group", "",
                                ObjectStore::Clock::now(), {},
                                std::move(replicas));
    };
    ReplicaID first, second;
    route::ObjectRef before;
    {
        Write initial(objects, tenant, key, Write::Open::Create);
        ASSERT_TRUE(stage(initial, first));
        before = initial.GetRef();
        ASSERT_TRUE(initial.CheckWrite(writer, ReplicaType::LOCAL_DISK, 0,
                                       Finish::Abort));
        ASSERT_TRUE(
            initial.AbortWrite(MasterObjectStore::Detach::AfterDurability));
    }
    EXPECT_EQ(objects.Count(), 1u);
    const std::string_view page[]{key};
    EXPECT_FALSE(ObjectStore::Reads(objects).Exists(tenant, page)[0].value());
    {
        Write finish(objects, tenant, before);
        EXPECT_TRUE(finish.Drop({first + 1}).empty());
        const auto detached = finish.Drop({first});
        ASSERT_EQ(detached.size(), 1u);
        EXPECT_EQ(detached.front().id(), first);
        EXPECT_TRUE(finish.Drop({first}).empty());
    }
    EXPECT_EQ(objects.Count(), 0u);
    EXPECT_TRUE(objects.GroupMembers(tenant, "group").empty());
    {
        Write next(objects, tenant, key, Write::Open::Create);
        ASSERT_TRUE(stage(next, second));
        EXPECT_NE(next.GetRef().generation, before.generation);
    }
    {
        Write stale(objects, tenant, before);
        EXPECT_FALSE(stale.IsPublished());
        EXPECT_TRUE(stale.Drop({first}).empty());
    }
    {
        Write current(objects, tenant, key);
        EXPECT_TRUE(current.Drop({first}).empty());
        EXPECT_TRUE(current.InProcessing());
        ASSERT_TRUE(current.CheckWrite(writer, ReplicaType::LOCAL_DISK, 0,
                                       Finish::Commit));
        ASSERT_TRUE(current.CommitWrite(17).value());
        EXPECT_FALSE(current.InProcessing());
    }
    EXPECT_EQ(objects.Count(), 1u);
    EXPECT_EQ(objects.GroupMembers(tenant, "group").size(), 1u);
    {
        Write remove(objects, tenant, key);
        ASSERT_TRUE(remove.Drop(true, ObjectStore::Clock::now()));
    }
    EXPECT_EQ(objects.Count(), 0u);
    EXPECT_TRUE(objects.GroupMembers(tenant, "group").empty());
}

TEST_F(ObjectStoreTest, AbortReleasesBufferAfterUnlock) {
    using Detach = MasterObjectStore::Detach;
    const UUID writer{3, 4};
    for (auto mode : {Detach::Now, Detach::AfterDurability}) {
        ReplicaID id;
        {
            std::vector<Replica> replicas;
            replicas.emplace_back(pool->allocate(128),
                                  ReplicaStatus::PROCESSING);
            id = replicas.front().id();
            Write write(objects, tenant, "key", Write::Open::Create);
            ASSERT_TRUE(BeginPage(write, writer, std::move(replicas)));
        }
        {
            Write write(objects, tenant, "key");
            ASSERT_TRUE(write.CheckWrite(writer, ReplicaType::MEMORY, 0,
                                         Finish::Abort));
            ASSERT_TRUE(write.AbortWrite(mode));
            if (mode == Detach::Now) {
                EXPECT_FALSE(write.InProcessing());
            }
            EXPECT_EQ(pool->size(), 128u);
        }
        if (mode == Detach::AfterDurability) {
            Write finish(objects, tenant, "key");
            ASSERT_EQ(finish.Drop({id}).size(), 1u);
            EXPECT_EQ(pool->size(), 128u);
        }
        EXPECT_EQ(pool->size(), 0u);
        EXPECT_EQ(objects.Count(), 0u);
        EXPECT_TRUE(objects.InFlightKeys(tenant).empty());
    }
}

TEST_F(ObjectStoreTest, FullReapReachesDueBuffersBehindGraceEntries) {
    const auto now = ObjectStore::Clock::now();
    pool = std::make_shared<TestBufferAllocator>("segment", "host", 2048);
    auto defer = [&](auto deadline) {
        std::vector<Replica> replicas;
        replicas.emplace_back(pool->allocate(1), ReplicaStatus::COMPLETE);
        objects.Defer(std::move(replicas), deadline);
    };
    for (int i = 0; i < 1024; ++i) defer(now + std::chrono::seconds(1));
    defer(now);
    EXPECT_EQ(objects.Reap(now), 1u);
    EXPECT_EQ(pool->size(), 1024u);
    EXPECT_EQ(objects.Reap(now), 0u);
    EXPECT_EQ(objects.Reap(now + std::chrono::seconds(1)), 1024u);
    EXPECT_EQ(pool->size(), 0u);
}

TEST_F(ObjectStoreTest, LateRebindCannotReplaceANewerBuffer) {
    route::ObjectRef ref;
    std::vector<Replica> replicas;
    replicas.emplace_back(pool->allocate(128), ReplicaStatus::PROCESSING);
    auto id = replicas.front().id();
    {
        Write write(objects, tenant, "key", Write::Open::Create);
        ASSERT_TRUE(BeginPage(write, {1, 2}, std::move(replicas)));
        ref = write.GetRef();
    }
    auto bindings = ObjectStore::Backings(objects);
    const ObjectStore::KeyReplicaId candidates[] = {
        {ref, id}, {ref, id + 1}, {{ref.key, ref.generation + 1}, id}};
    auto original = bindings.Resolve(tenant, candidates);
    ASSERT_TRUE(original[0]);
    EXPECT_FALSE(original[1]);
    EXPECT_FALSE(original[2]);
    auto update = [&] {
        return ObjectStore::BackingUpdate{
            ref, id, original[0]->identity, {pool->allocate(128)}};
    };
    // A candidate removed during off-lock import must not strand another
    // surviving range for this publication on the standby allocator.
    ObjectStore::BackingUpdate batch[] = {update(), update()};
    batch[0].replica_id = id + 1;
    const auto address =
        batch[1].replacement.buffer->get_descriptor().buffer_address_;
    auto swapped = bindings.Replace(tenant, batch);
    ASSERT_EQ(swapped.size(), 2u);
    EXPECT_EQ(swapped[0].error(), ErrorCode::INVALID_VERSION);
    ASSERT_TRUE(swapped[1]);
    auto stale = update();
    auto replay = bindings.Replace(tenant, {&stale, 1});
    EXPECT_EQ(replay.front().error(), ErrorCode::INVALID_VERSION);
    auto current = bindings.Resolve(tenant, candidates);
    ASSERT_TRUE(current[0]);
    EXPECT_EQ(current[0]->memory.buffer_descriptor.buffer_address_, address);
    EXPECT_EQ(pool->size(), 128u);
}

TEST_F(ObjectStoreTest, StaleScanCannotPublishOrDeleteAReplacement) {
    const UUID owner{3, 4};
    auto stage = [&] {
        Write write(objects, tenant, "prefix/a", Write::Open::Create);
        std::vector<Replica> replicas;
        auto buffer = pool->allocate(128);
        buffer->bindSegmentLifetime(SegmentLifetime::Standby(true));
        replicas.emplace_back(std::move(buffer), ReplicaStatus::PROCESSING);
        EXPECT_TRUE(BeginPage(write, owner, std::move(replicas)));
        return write.GetRef().generation;
    };
    auto publish = [&](auto generation, auto check) {
        const ObjectStore::KeyReplicaStatus entries[] = {
            {"prefix/a", owner, ReplicaType::MEMORY, 7, 0, generation},
            {"prefix/a", owner, ReplicaType::MEMORY, check, 0, generation}};
        return objects.FinishPrimary(tenant, entries, true).items;
    };
    const auto first = stage();
    auto conflict = publish(first, 8);
    ASSERT_FALSE(conflict[0]);
    EXPECT_EQ(conflict[1].error(), ErrorCode::INVALID_WRITE);
    const std::string_view keys[]{"prefix/a"};
    EXPECT_EQ(objects.BatchRead(tenant, keys).items[0].error(),
              ErrorCode::REPLICA_IS_NOT_READY);
    ASSERT_TRUE(publish(first, 7)[0]);
    std::optional<size_t> cursor = 0;
    std::vector<route::ObjectRef> found;
    while (cursor) {
        auto page = objects.ScanKeys(tenant, "prefix/", *cursor, true);
        found.insert(found.end(), page.objects.begin(), page.objects.end());
        cursor = page.next_stripe;
    }
    ASSERT_EQ(found.size(), 1u);
    const ObjectStore::DeleteReq stale[] = {
        {found.front().key, true, found.front().generation}};
    ASSERT_TRUE(objects.BatchDelete(tenant, stale).items[0]);
    EXPECT_EQ(pool->size(), 0u);
    auto second = stage();
    ASSERT_NE(first, second);
    EXPECT_EQ(publish(first, 7)[0].error(), ErrorCode::INVALID_VERSION);
    ASSERT_TRUE(publish(second, 7)[1]);
    auto late = objects.BatchDelete(tenant, stale);
    EXPECT_EQ(late.items[0].error(), ErrorCode::INVALID_VERSION);
    EXPECT_TRUE(objects.BatchRead(tenant, keys).items[0]);
    EXPECT_EQ(pool->size(), 128u);
}

namespace {
ObjectStore::ReplicaResults StageReplica(const ObjectStore::Replicas& replicas,
                                         const TenantId& tenant,
                                         const ObjectStore::SourceRef& source,
                                         std::string segment, size_t bytes) {
    auto writer = replicas.OpenBatchWriter(tenant);
    const ObjectStore::KeyAllocReplica target{source.object, std::move(segment),
                                              bytes};
    writer.PinReplicas({&source, 1});
    writer.AddReplicas({&target, 1});
    return writer.Finish();
}
}  // namespace

TEST_F(MasterServiceTest, ControllerStagesAndPublishesThroughObjectStore) {
    MasterService service;
    const auto source = PrepareSimpleSegment(service, "source");
    PrepareSimpleSegment(service, "destination",
                         kDefaultSegmentBase + kDefaultSegmentSize);
    const auto key = PutObjectOnSegment(service, source.client_id, "source");
    const auto tenant = TenantId::Default();
    auto peer = MasterServiceTestPeer(service);
    const auto replicas = peer.Replicas();
    const auto other = PutObjectOnSegment(service, source.client_id, "source");
    const auto missing =
        PutObjectOnSegment(service, source.client_id, "source");
    const std::string_view keys[]{key, other, missing};
    auto inspect = [&] { return peer.Sources().Inspect(tenant, keys); };
    const auto before = inspect();
    const ObjectStore::SourceRef from[] = {
        before[0]->Select(key, before[0]->memory.at(0)),
        before[1]->Select(other, before[1]->memory.at(0)),
        before[2]->Select(missing, before[2]->memory.at(0))};
    ObjectStore::KeyAllocReplica targets[] = {
        {from[0].object, "destination", before[0]->bytes},
        {from[1].object, "destination", before[1]->bytes},
        {from[2].object, "unmounted", before[2]->bytes}};
    {
        auto cancelled = replicas.OpenBatchWriter(tenant);
        cancelled.PinReplicas(from);
        cancelled.AddReplicas(targets);
    }
    EXPECT_FALSE(inspect()[0]->memory.front().busy);
    // A stale key and an absent segment fail independently. The valid key
    // must publish exactly its own target, without fallback placement.
    ++targets[1].object.generation;
    auto writer = replicas.OpenBatchWriter(tenant);
    writer.PinReplicas(from);
    writer.AddReplicas(targets);
    auto staged = writer.Finish();
    ASSERT_EQ(staged.items.size(), 6u);
    for (size_t i : {0u, 3u}) {
        ASSERT_TRUE(staged.items[i]);
        EXPECT_EQ(staged.items[i + 1].error(), ErrorCode::INVALID_VERSION);
        EXPECT_EQ(staged.items[i + 2].error(), ErrorCode::SEGMENT_NOT_FOUND);
    }
    ASSERT_EQ(staged.pins.size(), 1u);
    ASSERT_EQ(staged.destinations.size(), 1u);
    EXPECT_EQ(staged.pins[0].first, 0u);
    EXPECT_EQ(staged.destinations[0].first, 3u);
    const auto pending = inspect();
    EXPECT_TRUE(pending[0]->memory.at(0).busy);
    EXPECT_FALSE(pending[1]->memory.at(0).busy);
    EXPECT_FALSE(pending[2]->memory.at(0).busy);
    auto complete = [&](ObjectStore::Completion mode) {
        auto finish = replicas.OpenBatchWriter(tenant);
        finish.CompleteReplicas({&staged.pins[0].second, 1}, mode);
        return finish.Finish().items.at(0);
    };
    EXPECT_EQ(complete(ObjectStore::Completion::kPromote).error(),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(peer.Reads().Get(tenant, keys)[0]->replicas.size(), 1u);
    ASSERT_TRUE(complete(ObjectStore::Completion::kCopy));
    const auto after = inspect();
    EXPECT_FALSE(after[0]->memory.front().busy);
    EXPECT_EQ(after[0]->memory.size(), 2u);
    EXPECT_EQ(after[1]->memory.size(), 1u);
    EXPECT_EQ(after[2]->memory.size(), 1u);
    EXPECT_FALSE(complete(ObjectStore::Completion::kMove));
}

TEST_F(MasterServiceTest, StageRejectsStaleSourceAndCleansAnAbandonedCopy) {
    MasterService service;
    const auto src = PrepareSimpleSegment(service, "source");
    PrepareSimpleSegment(service, "target",
                         kDefaultSegmentBase + kDefaultSegmentSize);
    const auto key = PutObjectOnSegment(service, src.client_id, "source");
    auto tenant = TenantId::Default();
    auto peer = MasterServiceTestPeer(service);
    const std::string_view keys[]{key};
    auto snapshot = [&] {
        return peer.Sources().Inspect(tenant, keys).front().value();
    };
    auto initial = snapshot();
    ASSERT_EQ(initial.memory.size(), 1u);
    auto ref = initial.Select(key, initial.memory.front());
    auto stage = [&](const ObjectStore::SourceRef& selected) {
        return StageReplica(peer.Replicas(), tenant, selected, "target",
                            initial.bytes);
    };
    auto other = std::make_shared<ClientLivenessRecord>(
        src.client_id, ClientLivenessRecord::Clock::now());
    auto wrong = ref;
    wrong.session = ObjectStore::SessionIdentity(other);
    EXPECT_EQ(stage(wrong).items.front().error(), ErrorCode::INVALID_VERSION);
    ASSERT_TRUE(
        service.UpsertStart(src.client_id, key, tenant, initial.bytes, {}));
    ASSERT_TRUE(
        service.UpsertEnd(src.client_id, key, tenant, ReplicaType::MEMORY));
    auto current = snapshot();
    ASSERT_EQ(current.generation, initial.generation);
    ASSERT_EQ(current.memory.front().id, initial.memory.front().id);
    EXPECT_EQ(stage(ref).items.front().error(), ErrorCode::INVALID_VERSION);
    {
        auto pending = stage(current.Select(key, current.memory.front()));
        ASSERT_EQ(pending.pins.size(), 1u);
        EXPECT_TRUE(snapshot().memory.front().busy);
    }
    EXPECT_FALSE(snapshot().memory.front().busy);
    EXPECT_EQ(peer.ReleaseExpiredDiscardedReplicas(ObjectStore::Clock::now() +
                                                   std::chrono::hours(1)),
              1u);
    auto again = stage(current.Select(key, current.memory.front()));
    ASSERT_EQ(again.pins.size(), 1u);
    // Losing the source must not prevent rollback of the pending destination.
    auto session = peer.FindClientRecord(src.client_id);
    ASSERT_NE(session, nullptr);
    ASSERT_EQ(session->Evaluate(
                  ClientLivenessRecord::Clock::now() + std::chrono::seconds(1),
                  std::chrono::seconds(0), std::chrono::seconds(30)),
              ClientLivenessTransition::BECAME_SUSPECTED);
    const ObjectStore::Pin to_cancel[] = {nullptr, again.pins[0].second};
    auto cancel = peer.Replicas().OpenBatchWriter(tenant);
    cancel.AbortReplicas(to_cancel);
    auto results = cancel.Finish();
    ASSERT_EQ(results.items.size(), 2u);
    EXPECT_FALSE(results.items.front());
    EXPECT_TRUE(results.items.back());
    const auto later = ObjectStore::Clock::now() + std::chrono::hours(1);
    EXPECT_EQ(peer.ReleaseExpiredDiscardedReplicas(later), 1u);
    EXPECT_EQ(peer.ReleaseExpiredDiscardedReplicas(later), 0u);
}

TEST_F(MasterServiceTest, TieringAndWeightsUseTheSameGuardedPublication) {
    auto config = MasterServiceConfig::builder()
                      .set_enable_offload(true)
                      .set_default_kv_lease_ttl(0)
                      .build();
    config.offload_config.offload_on_evict = true;
    MasterService service(config);
    const auto src = PrepareSimpleSegment(service, "source");
    const auto tenant = TenantId::Default();
    ASSERT_TRUE(service.MountLocalDiskSegment(src.client_id, true));
    ASSERT_TRUE(service.ReportSsdCapacity(src.client_id, 8192));
    const std::string group = "weights", key = "layer";
    ReplicateConfig req;
    req.group_ids = std::vector<std::string>{group};
    req.data_type = ObjectDataType::WEIGHT;
    req.with_hard_pin = true;
    PutCompletedObject(service, src.client_id, key, tenant, req, 1024);
    auto peer = MasterServiceTestPeer(service);
    const std::string_view keys[]{key};
    const std::vector<std::string> members{key};
    auto weights = peer.Weights();
    ASSERT_TRUE(weights.ReleaseHot(tenant, group, members));
    auto snapshot = peer.Sources().Inspect(tenant, keys).front().value();
    ASSERT_EQ(snapshot.memory.size(), 1u);
    const auto source = snapshot.Select(key, snapshot.memory.front());
    auto offload = peer.Replicas().OpenBatchWriter(tenant);
    offload.PinReplicas({&source, 1});
    auto pinned = offload.Finish();
    ASSERT_EQ(pinned.pins.size(), 1u);
    const auto owner = peer.FindClientRecord(src.client_id);
    auto disk = peer.Disk();
    {
        auto gate =
            MasterServiceTestPeer::LocalSsdMountLock(service).LockShared(
                src.client_id);
        auto& ledger = MasterServiceTestPeer::LocalSsdManager(service);
        ASSERT_TRUE(ledger.HasClient(src.client_id));
        Replica landed(src.client_id, 1024, "ssd", ReplicaStatus::COMPLETE,
                       owner);
        ObjectStore::LocalDisk::Landing landing{pinned.pins.front().second,
                                                landed};
        auto registered = disk.Register(tenant, src.client_id, {&landing, 1});
        ASSERT_TRUE(registered.front() && *registered.front());
        EXPECT_EQ(ledger.GetUsage(src.client_id)->used_bytes, 0);
        ASSERT_TRUE(ledger.AdjustUsedBytes(src.client_id, 1024));
        auto duplicate = disk.Register(tenant, src.client_id, {&landing, 1});
        ASSERT_FALSE(duplicate.front());
        EXPECT_EQ(ledger.GetUsage(src.client_id)->used_bytes, 1024);
    }
    auto after = weights.Snapshot(tenant, group);
    ASSERT_TRUE(after && after->size() == 1u);
    EXPECT_TRUE(after->front().has_cold && after->front().has_memory);
    ASSERT_TRUE(weights.ReleaseHot(tenant, "other", members));
    ASSERT_EQ(peer.Sources().Inspect(tenant, keys).front()->memory.size(), 1u);
    ASSERT_TRUE(weights.ReleaseHot(tenant, group, members));
    auto cold = weights.Snapshot(tenant, group);
    ASSERT_TRUE(cold && cold->front().has_cold && !cold->front().has_memory);
    auto sources =
        disk.SourcesFor(tenant, ObjectStore::SessionIdentity(owner), keys);
    ASSERT_TRUE(sources.front());
    auto staged =
        StageReplica(peer.Replicas(), tenant, *sources.front(), "source", 1024);
    ASSERT_EQ(staged.pins.size(), 1u);
    auto publish = peer.Replicas().OpenBatchWriter(tenant);
    publish.CompleteReplicas({&staged.pins.front().second, 1},
                             ObjectStore::Completion::kPromote);
    ASSERT_TRUE(publish.Finish().items[0]);
    auto hot = weights.Snapshot(tenant, group);
    ASSERT_TRUE(hot && hot->front().has_cold && hot->front().has_memory);
}

TEST_F(MasterServiceTest, ReplicaAllocationDoesNotBlockTheSourceKey) {
    using namespace std::chrono_literals;
    for (bool move : {false, true}) {
        SCOPED_TRACE(move ? "move" : "copy");
        MasterService service;
        const auto owner = PrepareSimpleSegment(service, "source").client_id;
        const auto tenant = TenantId::Default();
        const auto key = PutObjectOnSegment(service, owner, "source");
        auto dst = MakeSegment("destination",
                               kDefaultSegmentBase + kDefaultSegmentSize);
        dst.protocol = "tcp";
        auto allocator = std::make_shared<TestBufferAllocator>(
            dst.name, dst.te_endpoint, dst.size, dst.base);
        MountedRegion mounted{
            .segment = dst,
            .client_id = owner,
            .status = SegmentStatus::OK,
            .owner_session =
                MasterServiceTestPeer(service).FindClientRecord(owner)};
        {
            auto pool = MasterServiceTestPeer::GetSegmentPool(service)
                            .AcquireWriteAccess();
            ASSERT_EQ(pool.AdoptSegment(std::move(mounted), allocator, true),
                      ErrorCode::OK);
        }
        allocator->BlockNext();
        auto allocating = allocator->AllocationStarted();
        auto start = std::async(std::launch::async, [&] {
            return move ? service
                              .MoveStart(owner, key, tenant, "source", dst.name)
                              .has_value()
                        : service
                              .CopyStart(owner, key, tenant, "source",
                                         {dst.name})
                              .has_value();
        });
        const auto reached = allocating.wait_for(5s);
        if (reached != std::future_status::ready) allocator->AllowAllocation();
        ASSERT_EQ(reached, std::future_status::ready);
        // Keep both operations bounded. Even a regression holding a shared
        // key guard must not leave the test waiting on its own allocator.
        auto probe = std::async(std::launch::async, [&] {
            const auto read = service.GetReplicaList(key, tenant);
            if (!read || read->replicas.size() != 1) return false;
            return !move || service.Remove(key, tenant, true).has_value();
        });
        const auto progress = probe.wait_for(1s);
        allocator->AllowAllocation();
        EXPECT_EQ(progress, std::future_status::ready);
        EXPECT_TRUE(probe.get());
        if (move) {
            EXPECT_FALSE(start.get());
            EXPECT_EQ(allocator->size(), 0u);
            EXPECT_FALSE(service.GetReplicaList(key, tenant));
        } else {
            EXPECT_TRUE(start.get());
            EXPECT_TRUE(service.CopyEnd(owner, key, tenant));
            auto copied = service.GetReplicaList(key, tenant);
            EXPECT_TRUE(copied && copied->replicas.size() == 2);
        }
    }
}

TEST_F(MasterServiceTest, MovePreservesReadersThroughBothEntryPoints) {
    const auto tenant = TenantId::Default();
    for (bool ha : {false, true}) {
        MasterService service(MasterServiceConfig::builder()
                                  .set_enable_ha(ha)
                                  .set_enable_oplog(false)
                                  .set_default_kv_lease_ttl(60000)
                                  .build());
        const auto owner = PrepareSimpleSegment(service, "source").client_id;
        PrepareSimpleSegment(service, "dest",
                             kDefaultSegmentBase + kDefaultSegmentSize);
        MasterServiceTestPeer peer(service);
        for (bool batch : {false, true}) {
            SCOPED_TRACE(::testing::Message()
                         << "ha=" << ha << " batch=" << batch);
            const auto key = PutObjectOnSegment(service, owner, "source");
            const std::string_view keys[]{key};
            const auto src =
                peer.Sources().Inspect(tenant, keys).front().value();
            const auto from = src.Select(key, src.memory.at(0));
            auto move = [&]() -> ObjectStore::MutationResult {
                if (!batch) {
                    auto start =
                        service.MoveStart(owner, key, tenant, "source", "dest");
                    EXPECT_TRUE(start);
                    EXPECT_TRUE(service.GetReplicaList(key, tenant));
                    return service.MoveEnd(owner, key, tenant);
                }
                auto staged = StageReplica(peer.Replicas(), tenant, from,
                                           "dest", src.bytes);
                EXPECT_TRUE(service.GetReplicaList(key, tenant));
                auto w = peer.Replicas().OpenBatchWriter(tenant);
                w.CompleteReplicas({&staged.pins.at(0).second, 1},
                                   ObjectStore::Completion::kMove);
                auto result = w.Finish();
                return result.items.at(0);
            };
            auto moved = move();
            if (ha) {
                ASSERT_FALSE(moved);
                EXPECT_EQ(moved.error(), ErrorCode::OBJECT_HAS_LEASE);
            } else {
                ASSERT_TRUE(moved);
                const auto now = ObjectStore::Clock::now();
                EXPECT_EQ(peer.ReleaseExpiredDiscardedReplicas(now), 0u);
                EXPECT_EQ(peer.ReleaseExpiredDiscardedReplicas(
                              now + std::chrono::hours(1)),
                          1u);
            }
            const auto after =
                peer.Sources().Inspect(tenant, keys).front().value();
            ASSERT_EQ(after.memory.size(), 1u);
            EXPECT_EQ(after.memory[0].segment, ha ? "source" : "dest");
        }
    }
}

TEST_F(MasterServiceTest, BatchAdmissionDeduplicatesAndPreservesItemResults) {
    MasterService service;
    const auto owner = PrepareSimpleSegment(service).client_id;
    const auto tenant = TenantId::Default();
    const std::vector<std::string> keys{"one", "two", "one", "three"};
    const std::vector<uint64_t> sizes(keys.size(), 1024);
    ReplicateConfig config;
    config.prefer_alloc_in_same_node = true;
    auto staged = service.BatchPutStart(owner, keys, tenant, sizes, config);
    ASSERT_EQ(staged.size(), 4u);
    ASSERT_TRUE(staged[0] && staged[1] && staged[3]);
    ASSERT_FALSE(staged[2]);
    EXPECT_EQ(staged[2].error(), ErrorCode::OBJECT_ALREADY_EXISTS);
    EXPECT_EQ(service.GetKeyCount(), 3u);
    auto committed =
        service.BatchPutEnd(owner, {{"one", 41}, {"three", 42}}, tenant);
    ASSERT_EQ(committed.size(), 2u);
    ASSERT_TRUE(committed[0] && committed[1]);
    auto revoked = service.BatchPutRevoke(owner, {"two"}, tenant);
    ASSERT_TRUE(revoked[0]);
    auto read = service.BatchGetReplicaList(keys, tenant);
    ASSERT_TRUE(read[0] && read[2] && read[3]);
    EXPECT_EQ(read[0]->object_checksum, 41);
    EXPECT_EQ(read[2]->object_checksum, 41);
    EXPECT_EQ(read[3]->object_checksum, 42);
    EXPECT_EQ(read[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    auto retry = service.BatchPutStart(owner, keys, tenant, sizes, config);
    EXPECT_EQ(retry[0].error(), ErrorCode::OBJECT_ALREADY_EXISTS);
    ASSERT_TRUE(retry[1]);
    EXPECT_EQ(retry[3].error(), ErrorCode::OBJECT_ALREADY_EXISTS);
    EXPECT_EQ(service.GetKeyCount(), 3u);
}

TEST_F(MasterServiceTest, BatchPutStartRetriesAfterQuotaRejection) {
    WrappedMasterService service(MakeStrictWrappedConfig({"left"}));
    const auto owner = generate_uuid();
    ASSERT_TRUE(service.MountSegment(MakeSegment(), owner));
    // Leave 1 MiB available. The smaller retry precedes the competing write.
    constexpr uint64_t mib = 1024 * 1024;
    const auto start = service.BatchPutStart(
        owner, {"seed", "page", "page", "other", "page"},
        {kStrictTenantQuotaBytes - mib, 2 * mib, mib, 1024, 1024}, {}, "left");
    ASSERT_EQ(start.size(), 5u);
    EXPECT_TRUE(start[0]);
    ASSERT_FALSE(start[1]);
    EXPECT_EQ(start[1].error(), ErrorCode::TENANT_QUOTA_EXCEEDED);
    EXPECT_TRUE(start[2]);
    ASSERT_FALSE(start[3]);
    EXPECT_EQ(start[3].error(), ErrorCode::TENANT_QUOTA_EXCEEDED);
    ASSERT_FALSE(start[4]);
    EXPECT_EQ(start[4].error(), ErrorCode::OBJECT_ALREADY_EXISTS);
}

TEST_F(MasterServiceTest, BatchPutEndPreservesOrderForRepeatedKeys) {
    MasterService service(
        MasterServiceConfig::builder().set_enable_offload(false).build());
    const auto owner = PrepareSimpleSegment(service).client_id;
    const auto tenant = TenantId::Default();
    const std::vector<std::string> keys{"page", "other", "retry"};
    for (const auto& key : keys)
        ASSERT_TRUE(service.PutStart(owner, key, tenant, 1024, {}));

    // Keep the first checksum. A stale allocation fails only its own entry.
    const auto results = service.BatchPutEnd(owner,
                                             {{"page", 41},
                                              {"other", 42},
                                              {"page", 99},
                                              {"retry", 17, 1},
                                              {"retry", 43}},
                                             tenant, ReplicaType::MEMORY);
    ASSERT_EQ(results.size(), 5u);
    EXPECT_TRUE(results[0]);
    EXPECT_TRUE(results[1]);
    EXPECT_TRUE(results[2]);
    ASSERT_FALSE(results[3]);
    EXPECT_EQ(results[3].error(), ErrorCode::INVALID_WRITE);
    EXPECT_TRUE(results[4]);

    const auto read = service.BatchGetReplicaList(keys, tenant);
    ASSERT_EQ(read.size(), keys.size());
    const uint64_t checksums[] = {41, 42, 43};
    for (size_t i = 0; i < keys.size(); ++i) {
        ASSERT_TRUE(read[i]) << keys[i];
        EXPECT_EQ(read[i]->object_checksum, checksums[i]);
    }
}

TEST_F(MasterServiceTest, BatchPutRevokeObservesEarlierRemoval) {
    MasterService service;
    const auto owner = PrepareSimpleSegment(service).client_id;
    const auto tenant = TenantId::Default();
    ASSERT_TRUE(service.PutStart(owner, "page", tenant, 1024, {}));
    ASSERT_TRUE(service.PutStart(owner, "other", tenant, 1024, {}));
    const auto revoked =
        service.BatchPutRevoke(owner, {"page", "other", "page"}, tenant);
    ASSERT_EQ(revoked.size(), 3u);
    EXPECT_TRUE(revoked[0]);
    EXPECT_TRUE(revoked[1]);
    ASSERT_FALSE(revoked[2]);
    EXPECT_EQ(revoked[2].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(service.GetKeyCount(), 0u);
}

class BatchProbePolicyTest : public MasterServiceTest {
   protected:
    static constexpr GrantLeasePolicy kLastPair{ProbeLeaseMode::LastHitOnly, 2};

    std::chrono::system_clock::time_point Deadline(MasterService& service,
                                                   const std::string& key) {
        MasterServiceTestPeer::MetadataAccessorRO accessor(
            &service,
            MasterServiceTestPeer(service).MakeObjectIdentityForRequest(
                key, TenantId::Default()));
        EXPECT_TRUE(accessor.Exists());
        return accessor.Exists() ? accessor.Get().EvictionDeadline()
                                 : std::chrono::system_clock::time_point{};
    }

    void ExpectResults(const std::vector<tl::expected<bool, ErrorCode>>& result,
                       const std::vector<bool>& expected) {
        ASSERT_EQ(result.size(), expected.size());
        for (size_t i = 0; i < result.size(); ++i) {
            ASSERT_TRUE(result[i].has_value()) << i;
            EXPECT_EQ(result[i].value(), expected[i]) << i;
        }
    }
};

TEST_F(BatchProbePolicyTest, NonePreservesReadAndSoftPinDeadlines) {
    MasterService service(
        MasterServiceConfig::builder().set_default_kv_lease_ttl(60000).build());
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.replica_num = 1;
    config.soft_pin_action = SoftPinAction::ENABLE;
    PutCompletedObject(service, context.client_id, "key", config);
    const auto before = Deadline(service, "key");
    const auto soft_pin = GetSoftPinDeadline(service, "key");
    ASSERT_TRUE(soft_pin.has_value());

    // candidate_size is deliberately ignored in None mode.
    ExpectResults(
        service.BatchProbeKey({ProbeLeaseMode::None, 0},
                              {"key", "missing", "key"}, TenantId::Default()),
        {true, false, true});
    EXPECT_EQ(Deadline(service, "key"), before);
    EXPECT_EQ(GetSoftPinDeadline(service, "key"), soft_pin);

    ExpectResults(service.BatchExistKey({"key"}, TenantId::Default()), {true});
    EXPECT_GT(Deadline(service, "key"), before);
    const auto leased = Deadline(service, "key");
    ExpectResults(service.BatchProbeKey({}, {"key"}, TenantId::Default()),
                  {true});
    EXPECT_EQ(Deadline(service, "key"), leased);
}

TEST_F(BatchProbePolicyTest, SelectsLastCompleteSparseCandidate) {
    MasterService service(
        MasterServiceConfig::builder().set_default_kv_lease_ttl(60000).build());
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.replica_num = 1;
    config.soft_pin_action = SoftPinAction::ENABLE;
    const std::vector<std::string> keys = {"p0-state", "p0-conv",  "p1-state",
                                           "p1-conv",  "p2-state", "p2-conv",
                                           "p3-state", "p3-conv"};
    for (size_t i : {0u, 1u, 4u, 5u, 6u}) {
        PutCompletedObject(service, context.client_id, keys[i], config);
    }
    const auto old = Deadline(service, keys[0]);
    const auto partial = Deadline(service, keys[6]);
    const auto chosen = Deadline(service, keys[4]);
    const auto soft_pin = GetSoftPinDeadline(service, keys[4]);
    ExpectResults(service.BatchProbeKey(kLastPair, keys, TenantId::Default()),
                  {true, true, false, false, true, true, true, false});
    EXPECT_EQ(Deadline(service, keys[0]), old);
    EXPECT_EQ(Deadline(service, keys[6]), partial);
    EXPECT_GT(Deadline(service, keys[4]), chosen);
    EXPECT_EQ(GetSoftPinDeadline(service, keys[4]), soft_pin);
    for (size_t i : {4u, 5u}) {
        auto removed = service.Remove(keys[i], TenantId::Default());
        ASSERT_FALSE(removed.has_value());
        EXPECT_EQ(removed.error(), ErrorCode::OBJECT_HAS_LEASE);
    }
}

TEST_F(BatchProbePolicyTest, GroupedReadLeasesOnlyLastCompleteSpan) {
    MasterService service(
        MasterServiceConfig::builder().set_default_kv_lease_ttl(60000).build());
    const auto context = PrepareSimpleSegment(service);
    // Exercise grouped reads on both the initial probe and the nonzero-offset
    // lease pass. A miss in the final group leaves the middle group selected.
    constexpr size_t width = 256;
    constexpr size_t missing = 2 * width + 1;
    ReplicateConfig config;
    config.replica_num = 1;
    std::vector<std::string> keys(3 * width);
    for (size_t i = 0; i < keys.size(); ++i) {
        keys[i] = "page-" + std::to_string(i);
        if (i == missing) continue;
        PutCompletedObject(service, context.client_id, keys[i], config);
    }
    std::vector<bool> expected(keys.size(), true);
    expected[missing] = false;
    ExpectResults(service.BatchProbeKey({ProbeLeaseMode::LastHitOnly, width},
                                        keys, TenantId::Default()),
                  expected);
    const auto& tenant = TenantId::Default();
    EXPECT_TRUE(service.Remove(keys.front(), tenant));
    EXPECT_TRUE(service.Remove(keys.back(), tenant));
    for (size_t i = width; i < 2 * width; ++i) {
        auto removed = service.Remove(keys[i], tenant);
        ASSERT_FALSE(removed) << i;
        EXPECT_EQ(removed.error(), ErrorCode::OBJECT_HAS_LEASE) << i;
    }
}

TEST_F(BatchProbePolicyTest, OnlySelectedCandidateSurvivesNormalEviction) {
    MasterService service(
        MasterServiceConfig::builder().set_default_kv_lease_ttl(60000).build());
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.replica_num = 1;
    const std::vector<std::string> keys = {"z", "y", "b", "a"};
    for (const auto& key : keys) {
        PutCompletedObject(service, context.client_id, key, config);
    }
    ExpectResults(service.BatchProbeKey(kLastPair, keys, TenantId::Default()),
                  {true, true, true, true});
    MasterServiceTestPeer(service).RunBatchEvictForTesting(1.0, 1.0);
    ExpectResults(service.BatchProbeKey({}, keys, TenantId::Default()),
                  {false, false, true, true});
}

TEST_F(BatchProbePolicyTest, IncompleteAndUnreadableCandidatesAreNotLeased) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.replica_num = 1;
    PutCompletedObject(service, context.client_id, "complete", config);
    ASSERT_TRUE(service
                    .PutStart(context.client_id, "writing", TenantId::Default(),
                              1024, config)
                    .has_value());
    const auto before = Deadline(service, "complete");
    const std::vector<std::string> keys = {"complete", "writing"};
    ExpectResults(service.BatchProbeKey(kLastPair, keys, TenantId::Default()),
                  {true, false});
    EXPECT_EQ(Deadline(service, "complete"), before);
    ASSERT_TRUE(service
                    .PutEnd(context.client_id, "writing", TenantId::Default(),
                            ReplicaType::MEMORY)
                    .has_value());
    ASSERT_TRUE(service.UnmountSegment(context.segment_id, context.client_id)
                    .has_value());
    ExpectResults(service.BatchProbeKey(kLastPair, keys, TenantId::Default()),
                  {false, false});
}

TEST_F(BatchProbePolicyTest, ValidationDoesNotLeaseAndEmptyInputIsEmpty) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    PutCompletedObject(service, context.client_id, "key", {.replica_num = 1});
    const auto before = Deadline(service, "key");
    for (const auto& policy :
         std::vector<GrantLeasePolicy>{{ProbeLeaseMode::LastHitOnly, 0},
                                       {ProbeLeaseMode::LastHitOnly, 3},
                                       {ProbeLeaseMode::LastHitOnly,
                                        std::numeric_limits<uint64_t>::max()},
                                       {static_cast<ProbeLeaseMode>(99), 1}}) {
        auto result =
            service.BatchProbeKey(policy, {"key", "key"}, TenantId::Default());
        ASSERT_EQ(result.size(), 2u);
        for (const auto& item : result) {
            ASSERT_FALSE(item.has_value());
            EXPECT_EQ(item.error(), ErrorCode::INVALID_PARAMS);
        }
        EXPECT_EQ(Deadline(service, "key"), before);
    }
    EXPECT_TRUE(
        service.BatchProbeKey(kLastPair, {}, TenantId::Default()).empty());
    EXPECT_TRUE(service.BatchProbeKey({}, {}, TenantId::Default()).empty());
}

TEST_F(BatchProbePolicyTest, DuplicateKeysAndSameStripePreserveExistence) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    const std::string first = "same-stripe-first";
    std::string second;
    for (int i = 0; i < 100000; ++i) {
        const std::string candidate = "same-stripe-" + std::to_string(i);
        if (RouteStripeIndex(candidate) == RouteStripeIndex(first)) {
            second = candidate;
            break;
        }
    }
    ASSERT_FALSE(second.empty());
    for (const auto& key : {first, second}) {
        PutCompletedObject(service, context.client_id, key, {.replica_num = 1});
    }
    ExpectResults(
        service.BatchProbeKey(kLastPair, {first, first, first, second},
                              TenantId::Default()),
        {true, true, true, true});
    ExpectResults(
        service.BatchProbeKey(kLastPair, {"missing", first, first, first},
                              TenantId::Default()),
        {false, true, true, true});
    ExpectResults(
        service.BatchProbeKey({ProbeLeaseMode::LastHitOnly, 1},
                              {first, "missing", second}, TenantId::Default()),
        {true, false, true});
}

TEST_F(BatchProbePolicyTest, PreservesExistingSharedGroupLease) {
    MasterService service;
    const auto context = PrepareSimpleSegment(service);
    ReplicateConfig config;
    config.replica_num = 1;
    config.group_ids = std::vector<std::string>{"shared-group"};
    for (const auto& key : {"old", "selected"}) {
        PutCompletedObject(service, context.client_id, key, config);
    }
    const auto before = Deadline(service, "old");
    ExpectResults(
        service.BatchProbeKey({}, {"old", "selected"}, TenantId::Default()),
        {true, true});
    EXPECT_EQ(Deadline(service, "old"), before);
    ExpectResults(
        service.BatchProbeKey({ProbeLeaseMode::LastHitOnly, 1},
                              {"old", "selected"}, TenantId::Default()),
        {true, true});
    EXPECT_GT(Deadline(service, "old"), before);
    EXPECT_EQ(Deadline(service, "old"), Deadline(service, "selected"));
}

TEST_F(BatchProbePolicyTest, TenantIsolationAndErrorsThroughWrapper) {
    WrappedMasterService service(MakeStrictWrappedConfig({"left", "right"}));
    const auto segment = MakeSegment("tenant-probe-segment");
    const UUID client_id = generate_uuid();
    ASSERT_TRUE(service.MountSegment(segment, client_id).has_value());
    const std::vector<std::string> keys = {"a", "b", "c", "d"};
    for (const auto& tenant : {std::string("left"), std::string("right")}) {
        const size_t offset = tenant == "left" ? 0 : 2;
        const std::vector<std::string> present = {keys[offset],
                                                  keys[offset + 1]};
        auto started = service.BatchPutStart(client_id, present, {1024, 1024},
                                             {.replica_num = 1}, tenant);
        for (const auto& item : started) ASSERT_TRUE(item.has_value());
        auto ended = service.BatchPutEnd(client_id, MakeObjectMetas(present),
                                         ReplicaType::MEMORY, tenant);
        for (const auto& item : ended) ASSERT_TRUE(item.has_value());
    }
    ExpectResults(service.BatchProbeKey(kLastPair, keys, "left"),
                  {true, true, false, false});
    ExpectResults(service.BatchProbeKey(kLastPair, keys, "right"),
                  {false, false, true, true});
    ExpectResults(service.BatchProbeKey(kLastPair, keys, "unregistered"),
                  {false, false, false, false});
    auto invalid = service.BatchProbeKey(kLastPair, keys, "_invalid-tenant");
    ASSERT_EQ(invalid.size(), keys.size());
    for (const auto& item : invalid) {
        ASSERT_FALSE(item.has_value());
        EXPECT_EQ(item.error(), ErrorCode::INVALID_PARAMS);
    }
}

TEST_F(BatchProbePolicyTest,
       ConcurrentRemovalPreservesLeasedSelectionOrFallback) {
    MasterService service(
        MasterServiceConfig::builder().set_default_kv_lease_ttl(60000).build());
    const auto context = PrepareSimpleSegment(service);
    for (int iteration = 0; iteration < 64; ++iteration) {
        std::vector<std::string> keys;
        for (int part = 0; part < 8; ++part) {
            keys.push_back("race-" + std::to_string(iteration) + "-" +
                           std::to_string(part));
            PutCompletedObject(service, context.client_id, keys.back(),
                               {.replica_num = 1});
        }
        std::barrier start(2);
        std::thread remover([&] {
            start.arrive_and_wait();
            for (size_t i = 4; i < keys.size(); ++i)
                service.Remove(keys[i], TenantId::Default());
        });
        start.arrive_and_wait();
        auto result = service.BatchProbeKey({ProbeLeaseMode::LastHitOnly, 4},
                                            keys, TenantId::Default());
        remover.join();
        ASSERT_EQ(result.size(), keys.size());
        for (const auto& item : result) ASSERT_TRUE(item.has_value());
        for (size_t i = 0; i < 4; ++i) EXPECT_TRUE(result[i].value());
        const bool last_complete =
            std::all_of(result.begin() + 4, result.end(),
                        [](const auto& item) { return item.value(); });
        const size_t selected = last_complete ? 4 : 0;
        // Partial results and partial leases on the failed candidate are
        // allowed. The last all-true candidate must nevertheless be protected.
        for (size_t i = selected; i < selected + 4; ++i) {
            auto removed = service.Remove(keys[i], TenantId::Default());
            ASSERT_FALSE(removed.has_value());
            EXPECT_EQ(removed.error(), ErrorCode::OBJECT_HAS_LEASE);
        }
    }
}

}  // namespace mooncake::test
