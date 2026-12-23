#include "object/object_store.h"

#include <gtest/gtest.h>
#include "client_liveness.h"
#include "ha/oplog/ha_journal.h"
#include "metadata_store.h"
#include "segment/pool_write_access.h"

namespace mooncake::test {
namespace {
using Store = ObjectStore;
using Projection = ObjectStore::Projection;
using namespace std::chrono_literals;

class ObjectStoreTest : public ::testing::Test {
   protected:
    static RegionDriverRegistry Drivers() {
        RegionDriverConfig cfg;
        cfg.memory_allocator = BufferAllocatorType::OFFSET;
        return std::move(CreateRegionDrivers(cfg).value());
    }
    SegmentPool pool{Drivers()};
    HaJournal journal{HaJournalConfig{}};
    Store store{pool, journal, {}};
    const TenantId tenant = TenantId::Default();
    const UUID owner{1, 2};
    const std::shared_ptr<ClientLivenessRecord> session =
        std::make_shared<ClientLivenessRecord>(
            owner, ClientLivenessRecord::Clock::now());
    std::vector<std::string> keys{"page", "other"};

    void SetUp() override {
        for (size_t i = 0; i < 2; i++) {
            Segment s;
            s.id = generate_uuid();
            s.name = i ? "target" : "source";
            s.base = 0x100000000ULL + i * 0x2000000ULL;
            s.size = 16 * 1024 * 1024;
            s.te_endpoint = s.name;
            s.protocol = "tcp";
            ASSERT_EQ(pool.AcquireWriteAccess().MountSegment(s, session),
                      ErrorCode::OK);
        }
    }
    void Put() {
        ReplicateConfig cfg;
        cfg.preferred_segment = "source";
        const uint64_t sizes[] = {1024, 2048};
        auto prepared = store.BatchPut(tenant, {owner, keys, sizes, cfg});
        ASSERT_TRUE(prepared.items[0]);
        ASSERT_TRUE(prepared.items[1]);
        auto writer = store.OpenBatchWriter(tenant);
        const Store::WriteTarget done[] = {
            {{keys[0], prepared.items[0]->version},
             {owner, 11, ReplicaType::ALL}},
            {{keys[1], prepared.items[1]->version}, {owner, 12}}};
        writer.SetReplicaStatus(done);
        auto r = writer.Finish();
        ASSERT_TRUE(r.items[0]);
        ASSERT_TRUE(r.items[1]);
    }
    Store::BatchWriter PrepareCopy(Store::Item key, ReplicaID source,
                                   size_t bytes) {
        auto writer = store.OpenBatchWriter(tenant);
        Store::PinChange pin{key, source};
        Store::AllocateTarget target{key, "target", bytes};
        writer.PinReplicas({&pin, 1}, /*pin=*/true);
        writer.AddReplicas({&target, 1});
        return writer;
    }
    Store::Inspection Inspect() {
        return store.BatchRead(tenant, keys, {Projection::kFullInspect})
            .inspections.front()
            .value();
    }
};

TEST_F(ObjectStoreTest, SelectedPutKeepsOriginalSizesAndGroupIds) {
    ReplicateConfig cfg;
    cfg.group_ids = std::vector<std::string>{"first", "second"};
    const uint64_t sizes[] = {1024, 2048};
    EXPECT_TRUE(store.BatchPut(tenant, {owner, {}, {}, cfg.ForKeySubset({})})
                    .items.empty());
    const auto selected = cfg.ForKeySubset({1});
    auto result = store.BatchPut(
        tenant, {owner, {keys.data() + 1, 1}, {sizes + 1, 1}, selected});
    ASSERT_EQ(result.items.size(), 1u);
    ASSERT_TRUE(result.items.front());
    auto view = store.BatchRead(tenant, keys, {Projection::kFullInspect});
    EXPECT_FALSE(view.inspections.front());
    ASSERT_TRUE(view.inspections.back());
    EXPECT_EQ(view.inspections.back()->bytes, sizes[1]);
    EXPECT_EQ(view.inspections.back()->group_id, "second");
    EXPECT_TRUE(store.ScanKeys(tenant, Store::Group{"first"}).empty());
    EXPECT_EQ(store.ScanKeys(tenant, Store::Group{"second"}),
              std::vector<std::string>{keys[1]});
}

TEST_F(ObjectStoreTest, CallerChoosesLayoutChangeByVersion) {
    ReplicateConfig cfg;
    cfg.data_type = ObjectDataType::KVCACHE;
    cfg.kv_cache_kinds = std::vector<KVCacheKind>{KVCacheKind::SWA};
    const uint64_t size = 1024;
    const Store::PutBatchReq req{owner, {keys.data(), 1}, {&size, 1}, cfg};
    auto put = store.BatchPut(tenant, req);
    ASSERT_TRUE(put.items[0]);
    auto publish = [&](Store::Version version) {
        auto w = store.OpenBatchWriter(tenant);
        const Store::WriteTarget t{{keys[0], version}, {owner, 22}};
        w.SetReplicaStatus({&t, 1});
        ASSERT_TRUE(w.Finish().items[0]);
    };
    publish(put.items[0]->version);
    auto before = Inspect();
    ASSERT_EQ(before.kv_cache_kind, KVCacheKind::SWA);
    auto w = store.OpenBatchWriter(tenant);
    const Store::InPlaceReset reset{{keys[0], before.version}, {owner, {}}};
    w.SetReplicaStatus({&reset, 1});
    auto reuse = w.Finish();
    ASSERT_TRUE(reuse.items[0]);
    EXPECT_EQ(Inspect().kv_cache_kind, KVCacheKind::SWA);
    auto fresh = reuse.targets[0].version;
    publish(fresh);
    cfg.kv_cache_kinds = std::vector<KVCacheKind>{KVCacheKind::FULL};
    auto replace = req;
    replace.expected = {&fresh, 1};
    auto replaced = store.BatchPut(tenant, replace);
    ASSERT_TRUE(replaced.items[0]);
    auto after = Inspect();
    EXPECT_NE(fresh.generation, after.version.generation);
    EXPECT_EQ(after.kv_cache_kind, KVCacheKind::FULL);
}

TEST_F(ObjectStoreTest, MixedInsertAndReplaceUseAlignedVersions) {
    Put();
    const auto before = Inspect();
    ReplicateConfig cfg;
    const std::string pages[] = {keys[0], "next"};
    const uint64_t sizes[] = {2048, 4096};
    const Store::Version expected[] = {before.version, {}};
    Store::PutBatchReq req{owner, pages, sizes, cfg};
    req.expected = {expected, 1};
    EXPECT_EQ(store.BatchPut(tenant, req).items[0].error(),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(Inspect().version, before.version);
    req.expected = expected;
    const auto put = store.BatchPut(tenant, req);
    ASSERT_TRUE(put.items[0]);
    ASSERT_TRUE(put.items[1]);
    EXPECT_NE(put.items[0]->version, before.version);
    EXPECT_EQ(store.BatchPut(tenant, req).items[0].error(),
              ErrorCode::INVALID_VERSION);
    auto actual = store.BatchRead(tenant, pages, {Projection::kFullInspect});
    EXPECT_EQ(actual.inspections[0].value().bytes, sizes[0]);
    EXPECT_EQ(actual.inspections[1].value().bytes, sizes[1]);
}

TEST_F(ObjectStoreTest, IndependentInputsKeepOrderAndDoNotPublishOnFailure) {
    ReplicateConfig cfg;
    const std::string pages[] = {"page", "other", "page"};
    const uint64_t sizes[] = {1024, 1024, 512};
    const auto prepared = store.BatchPut(tenant, {owner, pages, sizes, cfg});
    ASSERT_TRUE(prepared.items[0]);
    ASSERT_TRUE(prepared.items[1]);
    ASSERT_FALSE(prepared.items[2]);
    EXPECT_EQ(prepared.items[2].error(), ErrorCode::OBJECT_ALREADY_EXISTS);
    auto foreign = store.OpenBatchWriter(tenant);
    const Store::ReplicaTarget target{{keys[0], Inspect().version},
                                      prepared.items[0]->replicas.front().id};
    foreign.SetReplicaStatus({&target, 1});
    auto denied = foreign.Finish();
    ASSERT_FALSE(denied.items[0]);
    EXPECT_EQ(denied.items[0].error(), ErrorCode::INVALID_WRITE);
    EXPECT_FALSE(store.BatchRead(tenant, keys, {Projection::kExistenceOnly})
                     .presence[0]
                     .value());
    const Store::Item a{keys[0], prepared.items[0]->version};
    const Store::Item b{keys[1], prepared.items[1]->version};
    auto publish = [&](uint64_t checksum, uint64_t allocation) {
        auto writer = store.OpenBatchWriter(tenant);
        const Store::WriteTarget done[] = {
            {a, {owner, checksum}},
            {b, {owner, 42, ReplicaType::MEMORY, allocation}}};
        writer.SetReplicaStatus(done);
        return writer.Finish();
    };
    auto first = publish(41, 1);
    ASSERT_EQ(first.items.size(), 2u);
    EXPECT_TRUE(first.items[0]);
    ASSERT_FALSE(first.items[1]);
    EXPECT_EQ(first.items[1].error(), ErrorCode::INVALID_WRITE);
    auto retry = publish(99, 0);
    ASSERT_EQ(retry.items.size(), 2u);
    EXPECT_TRUE(retry.items[0]);
    EXPECT_TRUE(retry.items[1]);
    auto reads = store.BatchRead(tenant, keys, {});
    EXPECT_EQ(reads.reads[0].value().checksum, 41);
    EXPECT_EQ(reads.reads[1].value().checksum, 42);
    EXPECT_EQ(first.published.size() + retry.published.size(), 2u);
}

TEST_F(ObjectStoreTest, CopyPublishesOnlyAfterCompletion) {
    Put();
    auto before = Inspect();
    ASSERT_EQ(before.locations.size(), 1u);
    Store::Item page{keys[0], before.version};
    const auto source = before.locations.front().id;
    // An abandoned write must neither pin the source nor add a target.
    (void)PrepareCopy(page, source, before.bytes);
    EXPECT_FALSE(Inspect().locations.front().busy);
    auto staged = PrepareCopy(page, source, before.bytes).Finish();
    ASSERT_TRUE(staged.items[0]);
    ASSERT_EQ(staged.pins.size(), 1u);
    ASSERT_EQ(staged.targets.size(), 1u);
    ASSERT_EQ(staged.targets.front().replicas.size(), 1u);
    EXPECT_TRUE(Inspect().locations.front().busy);
    EXPECT_EQ(
        store.BatchRead(tenant, keys, {}).reads[0].value().replicas.size(), 1u);
    const auto dest = staged.targets.front().replicas.front().id;
    auto end = store.OpenBatchWriter(tenant);
    Store::PinChange unlock{page, source, &staged.pins[0].pin};
    Store::ReplicaTarget publish{page, dest};
    end.PinReplicas({&unlock, 1}, /*pin=*/false);
    end.SetReplicaStatus({&publish, 1});
    ASSERT_TRUE(end.Finish().items[0]);
    auto after = Inspect();
    ASSERT_EQ(after.locations.size(), 2u);
    EXPECT_FALSE(after.locations.front().busy);
    EXPECT_EQ(
        store.BatchRead(tenant, keys, {}).reads[0].value().replicas.size(), 2u);
}

TEST_F(ObjectStoreTest, SoftPinClearDoesNotShortenReadLease) {
    Put();
    auto lease =
        store.BatchRead(tenant, keys, {Projection::kExistenceOnly, true});
    ASSERT_TRUE(lease.presence[0].value());
    for (auto ttl : {10s, 20s, 0s}) {
        Store::TimedUpdate item{{keys[0]}, ttl};
        auto writer = store.OpenBatchWriter(tenant);
        writer.GrantLeases({&item, 1}, Store::LeaseKind::kSoftPin);
        EXPECT_TRUE(writer.Finish().items[0]);
        EXPECT_TRUE(Inspect().leased);
    }
    Store::Delete remove{keys[0]};
    auto result = store.BatchDelete(tenant, {&remove, 1});
    ASSERT_FALSE(result[0]);
    EXPECT_EQ(result[0].error(), ErrorCode::OBJECT_HAS_LEASE);
}
TEST_F(ObjectStoreTest, ReplayAlsoAppliesIndependentSoftPin) {
    Store::Options opts;
    opts.evict_soft_pinned = false;
    Store catalog(pool, journal, opts);
    ReplicateConfig cfg;
    const uint64_t bytes = 1024;
    auto put =
        catalog.BatchPut(tenant, {owner, {keys.data(), 1}, {&bytes, 1}, cfg});
    ASSERT_TRUE(put.items[0]);
    Store::Item id{keys[0], put.items[0]->version};
    Store::WriteTarget ready{id, {owner, 7}};
    auto complete = catalog.OpenBatchWriter(tenant);
    complete.SetReplicaStatus({&ready, 1});
    ASSERT_TRUE(complete.Finish().items[0]);
    auto retry = catalog.OpenBatchWriter(tenant);
    retry.SetReplicaStatus({&ready, 1});
    Store::TimedUpdate keep{id, 60s};
    retry.GrantLeases({&keep, 1}, Store::LeaseKind::kSoftPin);
    ASSERT_TRUE(retry.Finish().items[0]);
    EXPECT_EQ(catalog.BatchEvict({{1., 1., false}}).evicted_objects, 0u);
    EXPECT_TRUE(catalog.BatchRead(tenant, keys).reads[0]);
}

TEST_F(ObjectStoreTest, StaleRebindDoesNotAppendOrRenew) {
    Put();
    const auto inspected = Inspect();
    const auto& old = inspected.locations.front();
    ASSERT_TRUE(old.memory);
    Store::Item item{keys[0], inspected.version};
    auto install = [&](bool renew) {
        auto new_memory = pool.AllocateInSegment(
            "target", AllocationCandidateKind::NATIVE, 1024);
        Store::PreparedInstall input{item, std::move(new_memory.value()), &old};
        auto writer = store.OpenBatchWriter(tenant);
        writer.AddReplicas({&input, 1});
        if (renew) {
            const Store::TimedUpdate grant{item, 60s};
            writer.GrantLeases({&grant, 1});
        }
        return writer.Finish().items.front();
    };
    ASSERT_TRUE(install(false));
    auto stale = install(true);
    ASSERT_FALSE(stale);
    EXPECT_EQ(stale.error(), ErrorCode::INVALID_VERSION);
    auto current = Inspect();
    EXPECT_EQ(current.version, inspected.version);
    EXPECT_FALSE(current.leased);
    ASSERT_EQ(current.locations.size(), 1u);
    EXPECT_EQ(current.locations.front().id, old.id);
    EXPECT_EQ(current.locations.front().segments.front(), "target");
}

TEST_F(ObjectStoreTest, MovePreflightDoesNotExposeTargetOrLosePin) {
    Put();
    const auto before = Inspect();
    Store::Item ref{keys[0], before.version};
    const auto original = before.locations.front().id;
    auto prepared = PrepareCopy(ref, original, before.bytes).Finish();
    ASSERT_TRUE(prepared.items[0]);
    ASSERT_EQ(prepared.targets.size(), 1u);
    ASSERT_EQ(prepared.targets.front().replicas.size(), 1u);
    ASSERT_EQ(prepared.pins.size(), 1u);
    const auto id = prepared.targets[0].replicas.front().id;
    auto move = [&](ReplicaID source) {
        Store::ReplicaTarget publish{ref, id};
        Store::ReplicaTarget remove{ref, source};
        Store::PinChange unlock{ref, original, &prepared.pins[0].pin};
        auto writer = store.OpenBatchWriter(tenant);
        writer.SetReplicaStatus({&publish, 1});
        writer.DropReplicas({&remove, 1});
        writer.PinReplicas({&unlock, 1}, /*pin=*/false);
        return writer.Finish().items[0];
    };
    EXPECT_FALSE(move(id));
    EXPECT_TRUE(prepared.pins[0].pin.Active());
    auto read = store.BatchRead(tenant, keys, {});
    ASSERT_EQ(read.reads[0].value().replicas.size(), 1u);
    EXPECT_EQ(read.reads[0]->replicas[0].id, original);
    ASSERT_TRUE(move(original));
    auto after = Inspect();
    ASSERT_EQ(after.locations.size(), 1u);
    EXPECT_EQ(after.locations.front().id, id);
    EXPECT_FALSE(prepared.pins[0].pin.Active());
}

TEST_F(ObjectStoreTest, AllocationFailureDoesNotPinAnotherKey) {
    Put();
    auto snapshots = store.BatchRead(tenant, keys, {Projection::kFullInspect});
    auto candidate = store.OpenBatchWriter(tenant);
    for (size_t i = 0; i < keys.size(); ++i) {
        auto& row = snapshots.inspections[i].value();
        Store::Item key{keys[i], row.version};
        Store::PinChange pin{key, row.locations.front().id};
        Store::AllocateTarget addition{key, i ? "missing" : "target",
                                       row.bytes};
        candidate.PinReplicas({&pin, 1}, /*pin=*/true);
        candidate.AddReplicas({&addition, 1});
    }
    auto result = candidate.Finish();
    ASSERT_EQ(result.items.size(), 2u);
    EXPECT_TRUE(result.items[0]);
    EXPECT_FALSE(result.items[1]);
    ASSERT_EQ(result.pins.size(), 1u);
    EXPECT_EQ(result.pins[0].row, 0u);
    const auto check =
        store.BatchRead(tenant, keys, {Projection::kFullInspect});
    EXPECT_FALSE(check.inspections[1]->locations[0].busy);
    EXPECT_EQ(check.inspections[1]->locations.size(), 1u);
}

TEST_F(ObjectStoreTest, SparseReplicaActionsComposeByKey) {
    Put();
    const auto snapshots =
        store.BatchRead(tenant, keys, {Projection::kFullInspect});
    ASSERT_TRUE(snapshots.inspections[0]);
    ASSERT_TRUE(snapshots.inspections[1]);
    const auto& a = *snapshots.inspections[0];
    const auto& b = *snapshots.inspections[1];
    const Store::Item first{keys[0], a.version}, second{keys[1], b.version};
    const Store::PinChange pins[] = {{first, a.locations[0].id},
                                     {second, b.locations[0].id}};
    const Store::AllocateTarget add[] = {{second, "missing", b.bytes},
                                         {first, "target", a.bytes}};
    auto w = store.OpenBatchWriter(tenant);
    w.PinReplicas(pins, /*pin=*/true);
    w.AddReplicas(add);
    auto r = w.Finish();
    ASSERT_EQ(r.items.size(), 2u);
    EXPECT_TRUE(r.items[0]);
    EXPECT_FALSE(r.items[1]);
    ASSERT_EQ(r.pins.size(), 1u);
    EXPECT_EQ(r.pins.front().row, 0u);
    const auto after =
        store.BatchRead(tenant, keys, {Projection::kFullInspect});
    ASSERT_TRUE(after.inspections[0]);
    ASSERT_TRUE(after.inspections[1]);
    EXPECT_EQ(after.inspections[0]->locations.size(), 2u);
    ASSERT_EQ(after.inspections[1]->locations.size(), 1u);
    EXPECT_FALSE(after.inspections[1]->locations.front().busy);
}

TEST_F(ObjectStoreTest, ScanAndDeleteRejectReusedKey) {
    Put();
    std::optional<size_t> cursor = 0;
    std::vector<Store::Object> found;
    while (cursor) {
        auto page = store.ScanKeys(tenant, {"pa", *cursor, true});
        for (auto& key : page.objects) found.push_back(std::move(key));
        cursor = page.next_stripe;
    }
    ASSERT_EQ(found.size(), 1u);
    const Store::Delete drop{found[0].key, true, {found[0].generation}};
    EXPECT_TRUE(store.BatchDelete(tenant, {&drop, 1})[0]);
    ReplicateConfig config;
    const uint64_t size = 4096;
    ASSERT_TRUE(
        store.BatchPut(tenant, {owner, {keys.data(), 1}, {&size, 1}, config})
            .items[0]);
    auto stale = store.BatchDelete(tenant, {&drop, 1});
    EXPECT_EQ(stale[0].error(), ErrorCode::INVALID_VERSION);
    EXPECT_EQ(Inspect().bytes, 4096u);
}
TEST_F(ObjectStoreTest, StaleSourceCannotPinAnInPlaceOverwrite) {
    Put();
    const auto before = Inspect();
    Store::Item page{keys[0], before.version};
    auto begin = store.OpenBatchWriter(tenant);
    Store::InPlaceReset reset{page, {owner, {}}};
    begin.SetReplicaStatus({&reset, 1});
    auto reset_result = begin.Finish();
    ASSERT_TRUE(reset_result.items[0]);
    const auto fresh = reset_result.targets.front().version;
    EXPECT_EQ(page.version.generation, fresh.generation);
    EXPECT_NE(page.version.started, fresh.started);
    const Store::WriteTarget late{page, {owner, 7}};
    auto previous = store.OpenBatchWriter(tenant);
    previous.SetReplicaStatus({&late, 1});
    EXPECT_EQ(previous.Finish().items[0].error(), ErrorCode::INVALID_VERSION);
    EXPECT_TRUE(Inspect().writing);
    auto abort = store.OpenBatchWriter(tenant);
    const Store::WriteTarget old{page, {owner}};
    abort.DropReplicas({&old, 1});
    EXPECT_EQ(abort.Finish().items[0].error(), ErrorCode::INVALID_VERSION);
    EXPECT_TRUE(Inspect().writing);
    const Store::WriteTarget publish{{keys[0], fresh},
                                     {owner, 99, ReplicaType::MEMORY}};
    auto end = store.OpenBatchWriter(tenant);
    end.SetReplicaStatus({&publish, 1});
    ASSERT_TRUE(end.Finish().items[0]);
    const Store::Delete old_delete{keys[0], true, page.version};
    EXPECT_EQ(store.BatchDelete(tenant, {&old_delete, 1})[0].error(),
              ErrorCode::INVALID_VERSION);
    EXPECT_EQ(Inspect().checksum, 99);
    auto stale = store.OpenBatchWriter(tenant);
    const Store::PinChange pin{page, before.locations[0].id};
    const auto allocated = pool.GetMemoryUsage().used_bytes;
    const Store::AllocateTarget target{page, "target", before.bytes};
    stale.AddReplicas({&target, 1});
    stale.PinReplicas({&pin, 1}, /*pin=*/true);
    auto result = stale.Finish();
    EXPECT_EQ(pool.GetMemoryUsage().used_bytes, allocated);
    EXPECT_EQ(Inspect().locations.size(), 1u);
    ASSERT_FALSE(result.items[0]);
    EXPECT_EQ(result.items[0].error(), ErrorCode::INVALID_VERSION);
    EXPECT_TRUE(result.pins.empty());
    EXPECT_FALSE(Inspect().locations.front().busy);
}

TEST_F(ObjectStoreTest, RepeatedLandingAndConditionalMemoryRelease) {
    Put();
    const auto before = Inspect();
    Store::Item page{keys[0], before.version};
    ASSERT_TRUE(
        store.BatchRead(tenant, keys, {Projection::kExistenceOnly, true})
            .presence[0]
            .value());
    for (size_t attempt = 0; attempt < 2; ++attempt) {
        auto writer = store.OpenBatchWriter(tenant);
        Store::PreparedInstall landing{
            page,
            Replica(owner, 1024, "endpoint", ReplicaStatus::COMPLETE, session)};
        writer.AddReplicas({&landing, 1});
        const Store::ReplicaTarget request{page, before.locations[0].id};
        writer.DropReplicas({&request, 1}, Store::GuardMode::kEvictable);
        auto applied = writer.Finish();
        ASSERT_TRUE(applied.items[0]);
        EXPECT_EQ(applied.targets.size(), attempt == 0 ? 1u : 0u);
        EXPECT_EQ(Inspect().locations.size(), 2u);
    }
}

TEST_F(ObjectStoreTest, RepeatedRevokeAndMissingKeysKeepSeparateResults) {
    ReplicateConfig config;
    const uint64_t size = 1024;
    auto p =
        store.BatchPut(tenant, {owner, {keys.data(), 1}, {&size, 1}, config});
    ASSERT_TRUE(p.items[0]);
    std::vector<std::string> missing;
    for (size_t i = 0; i < 255; ++i)
        missing.emplace_back("missing-" + std::to_string(i));
    const Store::WriteTarget exact{{keys[0], p.items[0]->version}, {owner}};
    std::vector<Store::WriteTarget> drops{exact};
    for (const auto& name : missing)
        drops.push_back({{name, p.items[0]->version}, {owner}});
    auto revoke = store.OpenBatchWriter(tenant);
    revoke.DropReplicas(drops);
    auto result = revoke.Finish();
    ASSERT_EQ(result.items.size(), drops.size());
    EXPECT_TRUE(result.items[0]);
    for (size_t i = 1; i < drops.size(); ++i)
        EXPECT_EQ(result.items[i].error(), ErrorCode::OBJECT_NOT_FOUND);
    auto retry = store.OpenBatchWriter(tenant);
    retry.DropReplicas({&exact, 1});
    EXPECT_EQ(retry.Finish().items[0].error(), ErrorCode::OBJECT_NOT_FOUND);
}
TEST_F(ObjectStoreTest, QuarantineRequiresExactWriteAndRetainsTheBuffer) {
    ReplicateConfig cfg;
    const uint64_t size = 1024;
    const Store::PutBatchReq req{owner, {keys.data(), 1}, {&size, 1}, cfg};
    auto p = store.BatchPut(tenant, req);
    ASSERT_TRUE(p.items.front());
    const auto initial = p.items[0]->version;
    const auto used = pool.GetMemoryUsage().used_bytes;
    Store::Delete abort{keys[0], false, initial, true};
    abort.version.started += 1s;
    auto cancel = [&] {
        return store.BatchDelete(tenant, {&abort, 1}).front();
    };
    ASSERT_EQ(cancel().error(), ErrorCode::INVALID_WRITE);
    EXPECT_TRUE(Inspect().writing);
    abort.version = initial;
    ASSERT_TRUE(cancel());
    EXPECT_FALSE(store.BatchRead(tenant, keys, {Projection::kFullInspect})
                     .inspections[0]);
    EXPECT_EQ(pool.GetMemoryUsage().used_bytes, used);
    ASSERT_TRUE(store.BatchPut(tenant, req).items.front());
    EXPECT_EQ(cancel().error(), ErrorCode::INVALID_VERSION);
    EXPECT_NE(Inspect().version, initial);
    EXPECT_GT(pool.GetMemoryUsage().used_bytes, used);
    const auto new_version = Inspect().version;
    const Store::WriteTarget done{{keys[0], new_version}, {owner, 42}};
    auto finish = store.OpenBatchWriter(tenant);
    finish.SetReplicaStatus({&done, 1});
    ASSERT_TRUE(finish.Finish().items.front());
    store.Reap(Store::Clock::now() + Store::Options{}.release + 1ms);
    EXPECT_EQ(pool.GetMemoryUsage().used_bytes, used);
    EXPECT_EQ(Inspect().checksum, 42u);
}

TEST_F(ObjectStoreTest, ReapExpiresOnlyAbandonedPrimaryWrites) {
    Put();
    auto m = Inspect();
    auto copy =
        PrepareCopy({keys[0], m.version}, m.locations[0].id, m.bytes).Finish();
    ASSERT_TRUE(copy.items[0]);
    const auto retained = pool.GetMemoryUsage().used_bytes;
    const TenantId other("other");
    const uint64_t size = 1024;
    ReplicateConfig config;
    auto pending =
        store.BatchPut(other, {owner, {keys.data(), 1}, {&size, 1}, config});
    ASSERT_TRUE(pending.items.front());
    const auto start = pending.items.front()->version.started;
    const Store::Options defaults;
    store.Reap(start + defaults.discard);
    EXPECT_EQ(pool.GetMemoryUsage().used_bytes, retained + size);

    store.Reap(start + defaults.release + 1ms);
    EXPECT_FALSE(store.BatchRead(other, keys, {Projection::kFullInspect})
                     .inspections.front());
    EXPECT_EQ(pool.GetMemoryUsage().used_bytes, retained);
    EXPECT_TRUE(copy.pins.front().pin.Active());
    EXPECT_EQ(Inspect().locations.size(), 2u);
    EXPECT_EQ(store.BatchRead(tenant, keys).reads.front().value().checksum,
              11u);
}

TEST_F(ObjectStoreTest, ExpiredPrimaryIsReplacedWithoutPublishingOldData) {
    Store::Options opts;
    opts.discard = 0ms;
    Store pending(pool, journal, opts);
    ReplicateConfig cfg;
    const uint64_t size = 1024;
    const Store::PutBatchReq req{owner, {keys.data(), 1}, {&size, 1}, cfg};
    ASSERT_TRUE(pending.BatchPut(tenant, req).items[0]);
    auto old = pending.BatchRead(tenant, keys, {Projection::kFullInspect});
    ASSERT_TRUE(old.inspections[0]);
    ASSERT_TRUE(pending.BatchPut(tenant, req).items[0]);
    auto w = pending.OpenBatchWriter(tenant);
    const Store::WriteTarget stale{{keys[0], old.inspections[0]->version},
                                   {owner}};
    w.SetReplicaStatus({&stale, 1});
    EXPECT_EQ(w.Finish().items[0].error(), ErrorCode::INVALID_VERSION);
    EXPECT_FALSE(pending.BatchRead(tenant, keys, {}).reads[0]);
}

TEST_F(ObjectStoreTest, EvictOnlyReleasesAnUnpinnedCopy) {
    Put();
    const auto row = Inspect();
    auto w = store.OpenBatchWriter(tenant);
    const Store::PinChange pin{{keys[0], row.version}, row.locations[0].id};
    w.PinReplicas({&pin, 1}, /*pin=*/true);
    auto held = w.Finish();
    ASSERT_EQ(held.pins.size(), 1u);
    const Store::EvictBudget all{{1., 1.}};
    EXPECT_EQ(store.BatchEvict(all).evicted_objects, 1u);
    auto present = store.BatchRead(tenant, keys, {Projection::kExistenceOnly});
    EXPECT_TRUE(present.presence[0].value());
    EXPECT_FALSE(present.presence[1].value());
    Store::PinChange release{pin.item, pin.id, &held.pins[0].pin};
    auto end = store.OpenBatchWriter(tenant);
    end.PinReplicas({&release, 1}, /*pin=*/false);
    ASSERT_TRUE(end.Finish().items[0]);
    EXPECT_EQ(store.BatchEvict(all).evicted_objects, 1u);
    EXPECT_EQ(pool.GetMemoryUsage().used_bytes, 0u);
}

TEST_F(ObjectStoreTest, RestoreAndEvictBucketAcrossTenants) {
    const TenantId other("other");
    StandbyObjectMetadata source;
    source.size = 1024;
    source.client_id = owner;
    source.object_checksum = 42;
    Store::RestoreEntry entries[] = {{source, tenant, keys[0], {}},
                                     {source, tenant, keys[0], {}}};
    for (auto& input : entries)
        input.replicas.emplace_back(owner, 1024, "disk",
                                    ReplicaStatus::COMPLETE, session);
    EXPECT_EQ(store.RestoreBulk(entries).error(),
              ErrorCode::OBJECT_ALREADY_EXISTS);
    EXPECT_FALSE(store.BatchRead(tenant, keys, {}).reads[0]);
    entries[1].tenant_id = other;
    ASSERT_TRUE(store.RestoreBulk(entries));
    auto remove = [&] {
        auto w = store.OpenBatchWriter(Store::Atomicity::kAllOrNone);
        Store::BucketKey bucket[] = {
            {other, keys[0]}, {tenant, keys[0]}, {other, keys[0]}};
        w.DropReplicas(bucket, owner);
        return w.Finish().items.front();
    };
    auto hit =
        store.BatchRead(other, keys, {Projection::kReadableDescriptors, true});
    ASSERT_TRUE(hit.reads[0]);
    EXPECT_EQ(hit.reads[0]->checksum, 42);
    EXPECT_EQ(remove().error(), ErrorCode::OBJECT_HAS_LEASE);
    EXPECT_TRUE(store.BatchRead(tenant, keys, {}).reads[0]);
    EXPECT_TRUE(store.BatchRead(other, keys, {}).reads[0]);
    for (auto& input : entries) {
        ASSERT_TRUE(input.replicas.empty());
        input.user_key = keys[1];
        input.replicas.emplace_back(owner, 1024, "disk",
                                    ReplicaStatus::COMPLETE, session);
    }
    ASSERT_TRUE(store.RestoreBulk(entries));
    auto all = store.OpenBatchWriter(Store::Atomicity::kAllOrNone);
    Store::BucketKey bucket[] = {{tenant, keys[1]}, {other, keys[1]}};
    all.DropReplicas(bucket, owner);
    ASSERT_TRUE(all.Finish().items.front());
    for (const auto& id : {tenant, other}) {
        auto check = store.BatchRead(id, keys, {});
        EXPECT_TRUE(check.reads[0]);
        EXPECT_FALSE(check.reads[1]);
    }
}
TEST_F(ObjectStoreTest, ReadViewsAndDeleteKeepPerKeyResults) {
    Put();
    const std::string_view query[] = {std::string_view("page:extra", 4),
                                      "absent", "page", "other"};
    auto hits = store.BatchRead(tenant, query);
    ASSERT_EQ(hits.reads.size(), 4u);
    ASSERT_TRUE(hits.reads[0]);
    EXPECT_EQ(hits.reads[0]->checksum, 11);
    EXPECT_EQ(hits.reads[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    ASSERT_TRUE(hits.reads[2]);
    EXPECT_EQ(hits.reads[2]->checksum, 11);
    const Store::Delete drops[] = {{query[0]}, {query[1]}, {query[2]}};
    auto deleted = store.BatchDelete(tenant, drops);
    ASSERT_EQ(deleted.size(), 3u);
    EXPECT_EQ(deleted[0].value(), 1024u);
    EXPECT_EQ(deleted[1].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_EQ(deleted[2].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_TRUE(store.BatchRead(tenant, keys, {}).reads[1]);
}

TEST_F(ObjectStoreTest, NonServingReplicaDoesNotGrantALease) {
    Put();
    const auto now = ClientLivenessRecord::Clock::now() + 1s;
    ASSERT_EQ(session->Evaluate(now, 0s, 0s),
              ClientLivenessTransition::BECAME_SUSPECTED);
    auto existence =
        store.BatchRead(tenant, keys, {Projection::kExistenceOnly, true});
    EXPECT_FALSE(existence.presence[0].value());
    EXPECT_FALSE(
        store.BatchRead(tenant, keys, {Projection::kReadableDescriptors, true})
            .reads[0]);
    EXPECT_FALSE(Inspect().leased);
    ASSERT_EQ(session->Observe(now),
              ClientLivenessObservation::RECOVERED_ACTIVE);
    EXPECT_TRUE(store.BatchRead(tenant, keys, {}).reads[0]);
}

TEST_F(ObjectStoreTest, FailedJournalAdmissionDoesNotPublishOrLoseTheStage) {
    HaJournalConfig setup;
    setup.enabled = true;
    HaJournal offline(setup);
    Store staged(pool, offline, {});
    ReplicateConfig cfg;
    const uint64_t size = 1024;
    auto p =
        staged.BatchPut(tenant, {owner, {keys.data(), 1}, {&size, 1}, cfg});
    ASSERT_TRUE(p.items[0]);
    Store::WriteTarget done{{keys[0], p.items[0]->version}, {owner, 42}};
    auto w = staged.OpenBatchWriter(tenant);
    w.SetReplicaStatus({&done, 1});
    EXPECT_EQ(w.Finish().items[0].error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_FALSE(staged.BatchRead(tenant, keys, {}).reads[0]);
    const auto inspect =
        staged.BatchRead(tenant, keys, {Projection::kFullInspect});
    ASSERT_TRUE(inspect.inspections[0]);
    EXPECT_TRUE(inspect.inspections[0]->writing);
}
TEST_F(ObjectStoreTest, GrantedLeaseProtectsOptionalDropInEitherOrder) {
    Put();
    auto image = store.BatchRead(tenant, keys, {Projection::kFullInspect});
    for (size_t i = 0; i < 2; i++) {
        const auto& prior = image.inspections[i].value();
        Store::Item page{keys[i], prior.version};
        auto w = store.OpenBatchWriter(tenant);
        const Store::TimedUpdate protect{page, 1min};
        const Store::ReplicaTarget candidate{page, prior.locations.front().id};
        Store::PreparedInstall disk{
            page, Replica(owner, prior.bytes, "disk", ReplicaStatus::COMPLETE,
                          session)};
        if (i == 0) w.GrantLeases({&protect, 1});
        w.AddReplicas({&disk, 1});
        w.DropReplicas({&candidate, 1}, Store::GuardMode::kEvictable);
        if (i == 1) w.GrantLeases({&protect, 1});
        ASSERT_TRUE(w.Finish().items[0]);
    }
    const auto after =
        store.BatchRead(tenant, keys, {Projection::kFullInspect});
    for (const auto& obj : after.inspections) {
        ASSERT_TRUE(obj);
        EXPECT_TRUE(obj->leased);
        EXPECT_EQ(obj->locations.size(), 2u);
    }
}
TEST_F(ObjectStoreTest, ConditionalDropsRequireASurvivorOutsideTheDropSet) {
    Put();
    auto before = Inspect();
    const Store::Item item{keys[0], before.version};
    auto copy =
        PrepareCopy(item, before.locations[0].id, before.bytes).Finish();
    ASSERT_TRUE(copy.items[0]);
    const Store::ReplicaTarget both[] = {
        {item, before.locations[0].id}, {item, copy.targets[0].replicas[0].id}};
    auto finish = store.OpenBatchWriter(tenant);
    const Store::PinChange release{item, both[0].value, &copy.pins[0].pin};
    finish.SetReplicaStatus({both + 1, 1});
    finish.PinReplicas({&release, 1}, false);
    ASSERT_TRUE(finish.Finish().items[0]);
    auto drop = store.OpenBatchWriter(tenant);
    drop.DropReplicas(both, Store::GuardMode::kEvictable);
    ASSERT_TRUE(drop.Finish().items[0]);
    EXPECT_EQ(Inspect().locations.size(), 2u);
    auto keep_one = store.OpenBatchWriter(tenant);
    keep_one.DropReplicas({both, 1}, Store::GuardMode::kEvictable);
    ASSERT_TRUE(keep_one.Finish().items[0]);
    auto remaining = Inspect();
    ASSERT_EQ(remaining.locations.size(), 1u);
    EXPECT_EQ(remaining.locations[0].id, both[1].value);
}

TEST_F(ObjectStoreTest, OneAttemptPerKeyEvenIfFirstAllocationFails) {
    ReplicateConfig cfg;
    const std::string pages[] = {"no-room", "no-room", "fresh"};
    const uint64_t sizes[] = {64ULL << 20, 1024, 1024};
    auto put = store.BatchPut(tenant, {owner, pages, sizes, cfg});
    ASSERT_FALSE(put.items[0]);
    ASSERT_FALSE(put.items[1]);
    EXPECT_EQ(put.items[0].error(), put.items[1].error());
    ASSERT_TRUE(put.items[2]);
    auto after = store.BatchRead(tenant, pages, {Projection::kFullInspect});
    EXPECT_FALSE(after.inspections[0]);
    EXPECT_TRUE(after.inspections[2]);
}

TEST_F(ObjectStoreTest, InvalidCombinationRejectsBeforeAllocation) {
    Put();
    auto old = Inspect();
    const Store::Item item{keys[0], old.version};
    const Store::WriteTarget primary{item, {owner, 999}};
    const Store::AllocateTarget copy{item, "missing", old.bytes};
    const auto allocated = pool.GetMemoryUsage().used_bytes;
    for (bool first : {true, false}) {
        auto w = store.OpenBatchWriter(tenant);
        if (first) w.AddReplicas({&copy, 1});
        w.SetReplicaStatus({&primary, 1});
        if (!first) w.AddReplicas({&copy, 1});
        auto result = w.Finish();
        EXPECT_EQ(result.items.at(0).error(), ErrorCode::INVALID_PARAMS);
        EXPECT_TRUE(result.published.empty());
        EXPECT_EQ(Inspect().checksum, old.checksum);
        EXPECT_EQ(pool.GetMemoryUsage().used_bytes, allocated);
    }
}

TEST_F(ObjectStoreTest, ConflictRejectsTheKeyInEitherOrder) {
    ReplicateConfig cfg;
    const uint64_t sizes[] = {1024, 2048};
    auto put = store.BatchPut(tenant, {owner, keys, sizes, cfg});
    ASSERT_TRUE(put.items[0]);
    ASSERT_TRUE(put.items[1]);
    const Store::Item a{keys[0], put.items[0]->version};
    const Store::Item b{keys[1], put.items[1]->version};
    const Store::WriteTarget actions[] = {
        {a, {owner, 1}}, {b, {owner, 7}}, {a, {owner, 2}}};
    const Store::TimedUpdate lease{a, 1min};
    for (bool first : {false, true}) {
        auto w = store.OpenBatchWriter(tenant);
        if (first) w.GrantLeases({&lease, 1});
        w.SetReplicaStatus(actions);
        if (!first) w.GrantLeases({&lease, 1});
        const auto r = w.Finish();
        ASSERT_EQ(r.items.size(), 2u);
        EXPECT_EQ(r.items[0].error(), ErrorCode::INVALID_PARAMS);
        ASSERT_TRUE(r.items[1]);
        EXPECT_TRUE(Inspect().writing);
        EXPECT_FALSE(Inspect().leased);
    }
    auto read = store.BatchRead(tenant, keys);
    ASSERT_TRUE(read.reads[1]);
    EXPECT_EQ(read.reads[1]->checksum, 7);
}

TEST_F(ObjectStoreTest, OptionalDropRequiresACompletedSourceAndSurvivingCopy) {
    ReplicateConfig cfg;
    const uint64_t size = 1024;
    auto p = store.BatchPut(tenant, {owner, {keys.data(), 1}, {&size, 1}, cfg});
    ASSERT_TRUE(p.items[0]);
    const Store::Item item{keys[0], p.items[0]->version};
    const Store::ReplicaTarget drop{item, p.items[0]->replicas[0].id};
    auto try_drop = [&] {
        auto w = store.OpenBatchWriter(tenant);
        w.DropReplicas({&drop, 1}, Store::GuardMode::kEvictable);
        ASSERT_TRUE(w.Finish().items[0]);
    };
    try_drop();
    ASSERT_TRUE(Inspect().writing);
    const Store::WriteTarget wrong{item,
                                   {owner, std::nullopt, ReplicaType::NOF_SSD}};
    auto bad = store.OpenBatchWriter(tenant);
    bad.SetReplicaStatus({&wrong, 1});
    EXPECT_EQ(bad.Finish().items[0].error(), ErrorCode::INVALID_WRITE);
    const Store::WriteTarget ok{item, {owner}};
    const auto now = ClientLivenessRecord::Clock::now() + 1s;
    ASSERT_EQ(session->Evaluate(now, 0s, 0s),
              ClientLivenessTransition::BECAME_SUSPECTED);
    auto stale = store.OpenBatchWriter(tenant);
    stale.SetReplicaStatus({&ok, 1});
    EXPECT_EQ(stale.Finish().items[0].error(), ErrorCode::REPLICA_IS_GONE);
    EXPECT_TRUE(Inspect().writing);
    ASSERT_EQ(session->Observe(now),
              ClientLivenessObservation::RECOVERED_ACTIVE);
    auto live = store.OpenBatchWriter(tenant);
    live.SetReplicaStatus({&ok, 1});
    ASSERT_TRUE(live.Finish().items[0]);
    try_drop();
    EXPECT_TRUE(store.BatchRead(tenant, keys).reads[0]);
}

TEST_F(ObjectStoreTest, RetainedSourceSurvivesDuplicatePut) {
    ReplicateConfig cfg;
    cfg.preferred_segment = "source";
    const uint64_t size = 1024;
    auto prepare = [&] {
        return store.BatchPut(tenant,
                              {owner, {keys.data(), 1}, {&size, 1}, cfg});
    };
    auto first = prepare();
    ASSERT_TRUE(first.items[0]);
    auto spare = std::make_shared<ClientLivenessRecord>(
        UUID{8, 9}, ClientLivenessRecord::Clock::now());
    Segment s;
    s.id = generate_uuid();
    s.name = s.te_endpoint = "spare";
    s.base = 0x120000000ULL;
    s.size = 16 * 1024 * 1024;
    s.protocol = "tcp";
    ASSERT_EQ(pool.AcquireWriteAccess().MountSegment(s, spare), ErrorCode::OK);
    cfg.preferred_segment = s.name;
    const auto now = ClientLivenessRecord::Clock::now() + 1s;
    ASSERT_EQ(session->Evaluate(now, 0s, 0s),
              ClientLivenessTransition::BECAME_SUSPECTED);
    auto duplicate = prepare();
    ASSERT_FALSE(duplicate.items[0]);
    EXPECT_EQ(duplicate.items[0].error(), ErrorCode::OBJECT_ALREADY_EXISTS);
    ASSERT_EQ(session->Observe(now),
              ClientLivenessObservation::RECOVERED_ACTIVE);
    Store::WriteTarget end{{keys[0], first.items[0]->version}, {owner, 37}};
    auto writer = store.OpenBatchWriter(tenant);
    writer.SetReplicaStatus({&end, 1});
    ASSERT_TRUE(writer.Finish().items[0]);
    auto later = now + 1s;
    ASSERT_EQ(session->Evaluate(later, 0s, 0s),
              ClientLivenessTransition::BECAME_SUSPECTED);
    auto retry = prepare();
    ASSERT_FALSE(retry.items[0]);
    EXPECT_EQ(retry.items[0].error(), ErrorCode::OBJECT_ALREADY_EXISTS);
    EXPECT_FALSE(Inspect().leased);
    ASSERT_EQ(session->Observe(later),
              ClientLivenessObservation::RECOVERED_ACTIVE);
    EXPECT_EQ(Inspect().version, first.items[0]->version);
    EXPECT_EQ(store.BatchRead(tenant, keys).reads[0].value().checksum, 37u);
}
TEST_F(ObjectStoreTest, PrimaryDuplicatesKeepInputOrder) {
    ReplicateConfig cfg;
    const uint64_t sizes[] = {1024, 2048};
    auto p = store.BatchPut(tenant, {owner, keys, sizes, cfg});
    ASSERT_TRUE(p.items[0] && p.items[1]);
    const Store::WriteTarget done[] = {{{keys[0]}, {owner, 11}},
                                       {{keys[1]}, {owner, 22}},
                                       {{keys[0]}, {owner, 33}}};
    auto w = store.OpenBatchWriter(tenant);
    w.SetReplicaStatus(done);
    auto result = w.Finish();
    ASSERT_EQ(result.items.size(), 3u);
    for (auto& item : result.items) EXPECT_TRUE(item);
    EXPECT_EQ(result.published.size(), 2u);
    EXPECT_EQ(Inspect().checksum, 11u);
    EXPECT_EQ(store.BatchRead(tenant, keys).reads[1].value().checksum, 22u);
}
TEST_F(ObjectStoreTest, DuplicatePublishChecksVersionsBeforeEachAttempt) {
    ReplicateConfig cfg;
    const uint64_t size = 1024;
    auto p = store.BatchPut(tenant, {owner, {keys.data(), 1}, {&size, 1}, cfg});
    ASSERT_TRUE(p.items[0]);
    const auto good = p.items[0]->version;
    auto stale = good;
    ++stale.generation;
    auto w = store.OpenBatchWriter(tenant);
    const Store::WriteTarget done[] = {{{keys[0], stale}, {owner, 4}},
                                       {{keys[0], good}, {owner, 5}},
                                       {{keys[0], good}, {owner, 6}}};
    w.SetReplicaStatus({done, 1});
    w.SetReplicaStatus({done + 1, 2});
    const Store::TimedUpdate touch{{keys[0], good}, 0ms};
    w.GrantLeases({&touch, 1});
    auto r = w.Finish();
    ASSERT_EQ(r.items.size(), 3u);
    EXPECT_EQ(r.items[0].error(), ErrorCode::INVALID_VERSION);
    EXPECT_TRUE(r.items[1]);
    EXPECT_TRUE(r.items[2]);
    EXPECT_EQ(r.published.size(), 1u);
    EXPECT_EQ(Inspect().checksum, 5u);
}
TEST_F(ObjectStoreTest, PrimaryDuplicatesValidateEveryAttempt) {
    ReplicateConfig cfg;
    const uint64_t sizes[] = {1024, 2048};
    auto p = store.BatchPut(tenant, {owner, keys, sizes, cfg});
    ASSERT_TRUE(p.items[0] && p.items[1]);
    const Store::WriteTarget undo[] = {{{keys[0]}, {{3, 4}}},
                                       {{keys[1]}, {owner}},
                                       {{keys[0]}, {owner}},
                                       {{keys[0]}, {owner}}};
    auto w = store.OpenBatchWriter(tenant);
    w.DropReplicas(undo);
    auto r = w.Finish();
    ASSERT_EQ(r.items.size(), 4u);
    EXPECT_EQ(r.items[0].error(), ErrorCode::ILLEGAL_CLIENT);
    EXPECT_TRUE(r.items[1]);
    EXPECT_TRUE(r.items[2]);
    EXPECT_EQ(r.items[3].error(), ErrorCode::OBJECT_NOT_FOUND);
    EXPECT_TRUE(store.BatchPut(tenant, {owner, keys, sizes, cfg}).items[0]);
}

TEST_F(ObjectStoreTest, OppositeOperationsRemainOneAtomicDecision) {
    ReplicateConfig cfg;
    uint64_t sizes[] = {1024, 2048};
    auto p = store.BatchPut(tenant, {owner, keys, sizes, cfg});
    ASSERT_TRUE(p.items[0] && p.items[1]);
    const Store::WriteTarget done[] = {{{keys[0]}, {owner, 11}},
                                       {{keys[1]}, {owner, 12}}};
    const Store::WriteTarget drop{{keys[0]}, {owner}};
    auto w = store.OpenBatchWriter(tenant);
    w.SetReplicaStatus(done);
    w.DropReplicas({&drop, 1});
    auto result = w.Finish();
    ASSERT_EQ(result.items.size(), 2u);
    EXPECT_EQ(result.items[0].error(), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(result.items[1]);
    EXPECT_TRUE(Inspect().writing);
    EXPECT_EQ(result.published.size(), 1u);
}

TEST_F(ObjectStoreTest, PrimaryWithoutVersion) {
    ReplicateConfig cfg;
    const uint64_t sizes[] = {1024, 2048};
    auto p = store.BatchPut(tenant, {owner, keys, sizes, cfg});
    ASSERT_TRUE(p.items[0] && p.items[1]);
    Store::WriteTarget end{{keys[0]}, {owner, 42}};
    Store::WriteTarget revoke{{keys[1]}, {owner}};
    auto w = store.OpenBatchWriter(tenant);
    w.SetReplicaStatus({&end, 1});
    w.DropReplicas({&revoke, 1});
    auto r = w.Finish();
    EXPECT_TRUE(r.items[0]);
    EXPECT_TRUE(r.items[1]);
    EXPECT_EQ(Inspect().checksum, 42u);
    EXPECT_TRUE(store.BatchPut(tenant, {owner, keys, sizes, cfg}).items[1]);
}
TEST_F(ObjectStoreTest, AppendingKeysKeepsEarlierLeaseAndPublicationTogether) {
    ReplicateConfig cfg;
    const uint64_t sizes[] = {1024, 1024};
    auto p = store.BatchPut(tenant, {owner, keys, sizes, cfg});
    ASSERT_TRUE(p.items[0] && p.items[1]);
    auto writer = store.OpenBatchWriter(tenant);
    const Store::TimedUpdate grant{{keys[0]}, 1min};
    writer.GrantLeases({&grant, 1});
    const Store::WriteTarget end[] = {{{keys[1]}, {owner, 12}},
                                      {{keys[0]}, {owner, 11}}};
    writer.SetReplicaStatus(end);
    const auto result = writer.Finish();
    ASSERT_EQ(result.items.size(), 2u);
    EXPECT_EQ(result.published.size(), 2u);
    EXPECT_TRUE(Inspect().leased);
    EXPECT_EQ(Inspect().checksum, 11u);
}

TEST_F(ObjectStoreTest, AbandonedPin) {
    Put();
    auto info = Inspect();
    Store::PinChange p{{keys[0], info.version}, info.locations[0].id};
    {
        auto w = store.OpenBatchWriter(tenant);
        w.PinReplicas({&p, 1}, true);
        auto r = w.Finish();
        ASSERT_EQ(r.pins.size(), 1u);
        ASSERT_TRUE(Inspect().busy);
    }
    EXPECT_FALSE(Inspect().busy);
    EXPECT_EQ(store.BatchEvict({{1., 1., false}}).evicted_objects, 2u);
}

TEST_F(ObjectStoreTest, PublishedMemoryFeedsFollowUpWithoutLookup) {
    ReplicateConfig cfg;
    cfg.replica_num = 2;
    uint64_t size = 1024;
    ASSERT_TRUE(
        store.BatchPut(tenant, {owner, {keys.data(), 1}, {&size, 1}, cfg})
            .items[0]);
    auto publish = [&](const UUID& who, uint64_t allocation = 0) {
        const Store::WriteTarget item{{keys.front()},
                                      {who, 11, ReplicaType::ALL, allocation}};
        auto w = store.OpenBatchWriter(tenant);
        w.SetReplicaStatus({&item, 1});
        return w.Finish();
    };
    EXPECT_EQ(publish({8, 9}).items[0].error(), ErrorCode::ILLEGAL_CLIENT);
    EXPECT_EQ(publish(owner, 8).items[0].error(), ErrorCode::INVALID_WRITE);
    auto first = publish(owner);
    ASSERT_TRUE(first.items[0]);
    ASSERT_EQ(first.published.size(), 2u);
    EXPECT_NE(first.published[0].id, first.published[1].id);
    for (const auto& r : first.published) {
        EXPECT_EQ(r.key, keys[0]);
        EXPECT_EQ(r.holder, owner);
        EXPECT_EQ(r.bytes, size);
    }
    EXPECT_TRUE(publish(owner).published.empty());
    auto next = store.OpenBatchWriter(tenant);
    const auto src = first.published[0].source();
    next.PinReplicas({&src, 1}, true);
    auto pinned = next.Finish();
    ASSERT_TRUE(pinned.items[0]);
    ASSERT_EQ(pinned.pins.size(), 1u);
    EXPECT_EQ(pinned.pins.front().source.id, first.published[0].id);
    auto& token = pinned.pins.front().pin;
    auto wrong = Store::PinChange::Release(token);
    wrong.id = first.published[1].id;
    auto check = store.OpenBatchWriter(tenant);
    check.PinReplicas({&wrong, 1}, false);
    EXPECT_EQ(check.Finish().items[0].error(), ErrorCode::INVALID_VERSION);
    EXPECT_TRUE(token.Active());
}

TEST_F(ObjectStoreTest, ReapClearsExpiredSoftPinsWithoutAnEvictionRound) {
    Store::Options options;
    options.evict_soft_pinned = false;
    Store catalog(pool, journal, options);
    ReplicateConfig cfg;
    const uint64_t size = 1024;
    auto put =
        catalog.BatchPut(tenant, {owner, {keys.data(), 1}, {&size, 1}, cfg});
    ASSERT_TRUE(put.items.front());
    const Store::Item item{keys.front(), put.items.front()->version};
    const Store::WriteTarget done{item, {owner, 11}};
    auto w = catalog.OpenBatchWriter(tenant);
    w.SetReplicaStatus({&done, 1});
    ASSERT_TRUE(w.Finish().items.front());
    const Store::TimedUpdate pin{item, 1min};
    auto protect = catalog.OpenBatchWriter(tenant);
    protect.GrantLeases({&pin, 1}, Store::LeaseKind::kSoftPin);
    ASSERT_TRUE(protect.Finish().items.front());
    catalog.Reap(Store::Clock::now() + 2min);
    EXPECT_EQ(catalog.BatchEvict({{1., 1., false}}).evicted_objects, 1u);
}

TEST_F(ObjectStoreTest, ActiveOffloadKeepsItsSourceWithoutQueuingAnotherCopy) {
    struct Queue final : Store::OffloadQueue {
        Store::Pin source;
        bool HasActive(const TenantId& id,
                       std::string_view key) const override {
            return source && source.tenant() == id && source.key() == key;
        }
        void TryPush(Offer&) override { FAIL() << "duplicate offload"; }
    } queue;
    Store::Options options;
    options.offload_queue = &queue;
    Store catalog(pool, journal, options);
    ReplicateConfig cfg;
    cfg.replica_num = 2;
    const uint64_t size = 1024;
    ASSERT_TRUE(
        catalog.BatchPut(tenant, {owner, {keys.data(), 1}, {&size, 1}, cfg})
            .items.front());
    const Store::WriteTarget done{{keys.front()}, {owner, 11}};
    auto w = catalog.OpenBatchWriter(tenant);
    w.SetReplicaStatus({&done, 1});
    auto published = w.Finish();
    ASSERT_EQ(published.published.size(), 2u);
    const auto source = published.published.front().source();
    auto pin = catalog.OpenBatchWriter(tenant);
    pin.PinReplicas({&source, 1}, true);
    auto held = pin.Finish();
    ASSERT_EQ(held.pins.size(), 1u);
    queue.source = std::move(held.pins.front().pin);
    (void)catalog.BatchEvict({{1., 1., false}});
    auto read = catalog.BatchRead(tenant, keys);
    ASSERT_TRUE(read.reads.front());
    ASSERT_EQ(read.reads.front()->replicas.size(), 1u);
    EXPECT_EQ(read.reads.front()->replicas.front().id,
              queue.source.replica_id());
}

TEST_F(ObjectStoreTest, QueueOwnsOnlyOnePinOnSuccessAndCancellation) {
    struct Queue final : Store::OffloadQueue {
        Store::Pin pin;
        bool full = true;
        void TryPush(Offer& offer) override {
            if (full) {
                offer.owner_full = true;
                return;
            }
            EXPECT_EQ(offer.holder, UUID(1, 2));
            EXPECT_EQ(offer.bytes, 1024u);
            pin = std::move(offer.pin);
        }
    } queue;
    Store::Options config;
    config.offload_queue = &queue;
    Store catalog(pool, journal, config);
    ReplicateConfig cfg;
    const uint64_t bytes = 1024;
    ASSERT_TRUE(
        catalog.BatchPut(tenant, {owner, {keys.data(), 1}, {&bytes, 1}, cfg})
            .items[0]);
    auto w = catalog.OpenBatchWriter(tenant);
    const Store::WriteTarget publish{{keys[0]}, {owner, 11}};
    w.SetReplicaStatus({&publish, 1});
    ASSERT_TRUE(w.Finish().items[0]);
    (void)catalog.BatchEvict({{1., 1., true}});
    EXPECT_FALSE(queue.pin);
    EXPECT_FALSE(catalog.BatchRead(tenant, keys, {Projection::kFullInspect})
                     .inspections[0]
                     ->busy);
    queue.full = false;
    for (bool success : {false, true}) {
        (void)catalog.BatchEvict({{1., 1., true}});
        ASSERT_TRUE(queue.pin);
        EXPECT_EQ(queue.pin.key(), keys[0]);
        EXPECT_EQ(queue.pin.tenant(), tenant);
        auto finish = catalog.OpenBatchWriter(queue.pin.tenant());
        const auto release = Store::PinChange::Release(queue.pin);
        const auto item = release.item;
        finish.PinReplicas({&release, 1}, false);
        if (success) {
            Store::PreparedInstall disk{
                item, Replica(owner, bytes, "disk", ReplicaStatus::COMPLETE,
                              session)};
            finish.AddReplicas({&disk, 1});
            Store::ReplicaTarget source{item, queue.pin.replica_id()};
            finish.DropReplicas({&source, 1}, Store::GuardMode::kEvictable);
        }
        ASSERT_TRUE(finish.Finish().items[0]);
        EXPECT_FALSE(queue.pin);
        const auto s =
            catalog.BatchRead(tenant, keys, {Projection::kFullInspect});
        ASSERT_TRUE(s.inspections.front());
        EXPECT_FALSE(s.inspections[0]->busy);
        ASSERT_EQ(s.inspections[0]->locations.size(), 1u);
        EXPECT_EQ(s.inspections[0]->locations[0].type,
                  success ? ReplicaType::LOCAL_DISK : ReplicaType::MEMORY);
    }
}
}  // namespace
}  // namespace mooncake::test
