// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "location_cache.h"

#include <gtest/gtest.h>

#include <chrono>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include "real_client.h"
#include "test_server_helpers.h"

namespace mooncake {
namespace {

QueryResult MakeTestQueryResult(
    ReplicaID id, std::chrono::steady_clock::time_point timeout,
    ReplicaStatus status = ReplicaStatus::COMPLETE) {
    MemoryDescriptor mem{};
    mem.buffer_descriptor.buffer_address_ = 0x10000ULL + id;
    mem.buffer_descriptor.size_ = 4096;
    mem.buffer_descriptor.protocol_ = "tcp";
    mem.buffer_descriptor.transport_endpoint_ = "127.0.0.1:20000";
    Replica::Descriptor desc{};
    desc.id = id;
    desc.descriptor_variant = std::move(mem);
    desc.status = status;
    return QueryResult({std::move(desc)}, timeout);
}

TEST(LocationCacheTest, ParseCapacityEnvStrictValidationAndCap) {
    EXPECT_FALSE(LocationCache::ParseCapacityEnv(nullptr).has_value());
    EXPECT_FALSE(LocationCache::ParseCapacityEnv("").has_value());
    EXPECT_FALSE(LocationCache::ParseCapacityEnv(" 10").has_value());
    EXPECT_FALSE(LocationCache::ParseCapacityEnv("+10").has_value());
    EXPECT_FALSE(LocationCache::ParseCapacityEnv("-10").has_value());
    EXPECT_FALSE(LocationCache::ParseCapacityEnv("abc").has_value());
    EXPECT_FALSE(LocationCache::ParseCapacityEnv("123abc").has_value());
    EXPECT_FALSE(LocationCache::ParseCapacityEnv("99999999999999999999999999")
                     .has_value());
    ASSERT_TRUE(LocationCache::ParseCapacityEnv("0").has_value());
    EXPECT_EQ(*LocationCache::ParseCapacityEnv("0"), 0u);
    ASSERT_TRUE(LocationCache::ParseCapacityEnv("65536").has_value());
    EXPECT_EQ(*LocationCache::ParseCapacityEnv("65536"), 65536u);
    ASSERT_TRUE(LocationCache::ParseCapacityEnv("1073741824").has_value());
    EXPECT_EQ(*LocationCache::ParseCapacityEnv("1073741824"),
              LocationCache::kMaxCapacity);
}

TEST(LocationCacheTest,
     HitMissExpiryNullByteTenantIsolationFifoShrinkAndBucketedEpochToctou) {
    LocationCache cache(/*capacity=*/2);
    const auto t0 = std::chrono::steady_clock::now();

    // Non-COMPLETE replica and rem < 10ms must not be cached.
    cache.Put("t1", "k_proc",
              MakeTestQueryResult(1, t0 + std::chrono::milliseconds(5000),
                                  ReplicaStatus::PROCESSING),
              t0);
    cache.Put("t1", "k_short",
              MakeTestQueryResult(2, t0 + std::chrono::milliseconds(5)), t0);
    EXPECT_EQ(cache.Size(), 0u);

    // Embedded NUL bytes in tenant_id/key must not collide:
    // ("a", "b\0c") vs ("a\0b", "c").
    const std::string t_a("a");
    const std::string k_bc("b\0c", 3);
    const std::string t_ab("a\0b", 3);
    const std::string k_c("c");
    cache.Put(t_a, k_bc,
              MakeTestQueryResult(10, t0 + std::chrono::milliseconds(5000)),
              t0);
    cache.Put(t_ab, k_c,
              MakeTestQueryResult(20, t0 + std::chrono::milliseconds(5000)),
              t0);
    auto r_a = cache.Get(t_a, k_bc, t0 + std::chrono::milliseconds(100));
    auto r_ab = cache.Get(t_ab, k_c, t0 + std::chrono::milliseconds(100));
    ASSERT_TRUE(r_a.has_value());
    ASSERT_TRUE(r_ab.has_value());
    EXPECT_TRUE(r_a->from_location_cache);
    EXPECT_EQ(r_a->replicas[0].id, 10u);
    EXPECT_EQ(r_ab->replicas[0].id, 20u);

    // FIFO eviction on capacity=2 evicts oldest entry (t_a, k_bc).
    cache.Put("t1", "k_fifo",
              MakeTestQueryResult(30, t0 + std::chrono::milliseconds(5000)),
              t0);
    EXPECT_EQ(cache.Size(), 2u);
    EXPECT_FALSE(
        cache.Get(t_a, k_bc, t0 + std::chrono::milliseconds(100)).has_value());
    EXPECT_TRUE(cache.Get("t1", "k_fifo", t0 + std::chrono::milliseconds(100))
                    .has_value());

    // SetCapacity shrink evicts down to new cap.
    cache.SetCapacity(1);
    EXPECT_EQ(cache.Size(), 1u);
    cache.SetCapacity(8);

    // Lease expiry (5000ms - 500ms margin = 4500ms).
    EXPECT_FALSE(cache.Get("t1", "k_fifo", t0 + std::chrono::milliseconds(4600))
                     .has_value());

    // Bucketed epoch TOCTOU guard: invalidating same key blocks stale Put,
    // while an unrelated key invalidation does NOT starve Put.
    const auto snap_same = cache.SnapshotEpoch("t1", "k_target");
    cache.Invalidate("t1", "k_target");
    cache.Put("t1", "k_target",
              MakeTestQueryResult(99, t0 + std::chrono::milliseconds(5000)), t0,
              snap_same);
    EXPECT_FALSE(
        cache.Get("t1", "k_target", t0 + std::chrono::milliseconds(100))
            .has_value());

    const auto snap_other = cache.SnapshotEpoch("t1", "k_unstarved");
    cache.Invalidate("t1", "k_unrelated_other_key_xyz");
    cache.Put("t1", "k_unstarved",
              MakeTestQueryResult(42, t0 + std::chrono::milliseconds(5000)), t0,
              snap_other);
    auto r_unstarved =
        cache.Get("t1", "k_unstarved", t0 + std::chrono::milliseconds(100));
    ASSERT_TRUE(r_unstarved.has_value());
    EXPECT_EQ(r_unstarved->replicas[0].id, 42u);
}

TEST(LocationCacheTest, ConcurrentReadsAndWritesAreRaceFree) {
    LocationCache cache(/*capacity=*/128);
    const auto t0 = std::chrono::steady_clock::now();
    std::vector<std::thread> threads;
    for (int t = 0; t < 4; ++t) {
        threads.emplace_back([&, t]() {
            for (int i = 0; i < 500; ++i) {
                const std::string key =
                    "k_" + std::to_string((t * 31 + i) % 64);
                cache.Put(
                    "default", key,
                    MakeTestQueryResult(static_cast<ReplicaID>(i),
                                        t0 + std::chrono::milliseconds(60000)),
                    t0);
                (void)cache.Get("default", key, t0);
                if (i % 7 == 0) {
                    cache.Invalidate("default", key);
                }
            }
        });
    }
    for (auto& th : threads) th.join();
    EXPECT_LE(cache.Size(), 128u);
}

TEST(LocationCacheTest,
     RealClientPrefetchStaleCacheRetryBypassLeaseRefreshAndMutations) {
    testing::InProcMaster master;
    ASSERT_TRUE(master.Start(
        InProcMasterConfigBuilder().set_default_kv_lease_ttl(10000).build()));

    auto client = RealClient::create();
    ASSERT_EQ(client->setup_real("127.0.0.1", master.metadata_url(),
                                 64ULL * 1024 * 1024, 32ULL * 1024 * 1024,
                                 "tcp", "", master.master_address()),
              0);

    client->client_->SetLocationCacheCapacity(65536);
    EXPECT_EQ(client->batch_prefetch_metadata({}), 0);
    EXPECT_EQ(client->client_->LocationCacheSize(), 0u);

    const size_t sz = 4096;
    std::vector<std::string> keys = {"p_k0", "p_k1", "p_k2", "p_k3"};
    std::vector<std::vector<char>> src(4, std::vector<char>(sz));
    std::vector<std::vector<char>> dst(4, std::vector<char>(sz, 0));
    std::vector<void*> src_ptrs(4), dst_ptrs(4);
    std::vector<size_t> sizes(4, sz);
    for (size_t i = 0; i < 4; ++i) {
        std::memset(src[i].data(), static_cast<int>('A' + i), sz);
        src_ptrs[i] = src[i].data();
        dst_ptrs[i] = dst[i].data();
    }
    auto put_rc = client->batch_put_from(keys, src_ptrs, sizes);
    for (int rc : put_rc) ASSERT_EQ(rc, 0);

    // Prefetch warms LocationCache; BatchQueryWithLocationCache hits cache.
    EXPECT_EQ(client->batch_prefetch_metadata(keys), 0);
    EXPECT_EQ(client->client_->LocationCacheSize(), 4u);
    auto cached_qr = client->client_->BatchQueryWithLocationCache({"p_k0"});
    ASSERT_EQ(cached_qr.size(), 1u);
    ASSERT_TRUE(cached_qr[0].has_value());
    EXPECT_TRUE(cached_qr[0]->from_location_cache);

    auto get_rc = client->batch_get_into(keys, dst_ptrs, sizes);
    for (size_t i = 0; i < 4; ++i) {
        EXPECT_EQ(get_rc[i], static_cast<int64_t>(sz));
        EXPECT_EQ(std::memcmp(dst[i].data(), src[i].data(), sz), 0);
    }

    // BatchQuery(keys, "default") must resolve to tenant_id overload (not bool)
    // and bypass LocationCache for lease renewal.
    auto bypass_qr = client->client_->BatchQuery({"p_k0"}, "default");
    ASSERT_EQ(bypass_qr.size(), 1u);
    ASSERT_TRUE(bypass_qr[0].has_value());
    EXPECT_FALSE(bypass_qr[0]->from_location_cache);

    // Inject a stale cache entry pointing to an unreachable remote endpoint;
    // batch_get_into must invalidate, retry via Master, and re-populate cache.
    {
        MemoryDescriptor bad_mem{};
        bad_mem.buffer_descriptor.buffer_address_ = 0x10000ULL;
        bad_mem.buffer_descriptor.size_ = sz;
        bad_mem.buffer_descriptor.protocol_ = "tcp";
        bad_mem.buffer_descriptor.transport_endpoint_ = "127.0.0.1:1";
        Replica::Descriptor bad_desc{};
        bad_desc.id = 99999;
        bad_desc.descriptor_variant = std::move(bad_mem);
        bad_desc.status = ReplicaStatus::COMPLETE;
        const auto now = std::chrono::steady_clock::now();
        QueryResult stale_qr({std::move(bad_desc)},
                             now + std::chrono::milliseconds(60000));
        client->client_->PutLocationCacheForTest("p_k0", stale_qr);
    }
    std::vector<char> retry_dst(sz, 0);
    auto retry_rc = client->batch_get_into({"p_k0"}, {retry_dst.data()}, {sz});
    ASSERT_EQ(retry_rc.size(), 1u);
    EXPECT_EQ(retry_rc[0], static_cast<int64_t>(sz));
    EXPECT_EQ(std::memcmp(retry_dst.data(), src[0].data(), sz), 0);
    EXPECT_EQ(client->client_->LocationCacheSize(), 4u);

    // BatchRemove invalidates LocationCache entries.
    auto brm_rc = client->batchRemove({"p_k0", "p_k1"}, /*force=*/true);
    ASSERT_EQ(brm_rc.size(), 2u);
    EXPECT_EQ(client->client_->LocationCacheSize(), 2u);

    // RemoveAll clears LocationCache.
    EXPECT_GE(client->removeAll(), 0);
    EXPECT_EQ(client->client_->LocationCacheSize(), 0u);

    client->tearDownAll();
    master.Stop();
}

}  // namespace
}  // namespace mooncake
