#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <chrono>
#include <cstring>
#include <filesystem>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "master_config.h"
#include "master_metric_manager.h"
#include "real_client.h"
#include "test_server_helpers.h"
#include "types.h"

DEFINE_string(protocol, "tcp", "Transfer protocol: rdma|tcp");
DEFINE_string(device_name, "", "Device name to use, valid if protocol=rdma");

namespace mooncake {

// Test-only RealClient subclass that intercepts blocking ranged reads without
// adding any hook or branch to RealClient's production read path.
class HookedRealClient : public RealClient {
   public:
    void set_on_ranged_read(std::function<void(const std::string &)> hook) {
        on_ranged_read_ = std::move(hook);
    }

    tl::expected<int64_t, ErrorCode> execute_ranged_read(
        const std::string &key, void *buffer, size_t dst_offset,
        size_t src_offset, size_t size, const RangedReadMetadata &metadata,
        bool size_is_buffer_capacity, bool verify_checksum) override {
        if (on_ranged_read_) {
            on_ranged_read_(key);
        }
        return RealClient::execute_ranged_read(
            key, buffer, dst_offset, src_offset, size, metadata,
            size_is_buffer_capacity, verify_checksum);
    }

   private:
    std::function<void(const std::string &)> on_ranged_read_;
};

// Exercises RealClient::execute_ranged_read's DISK/DFS post-transfer lease
// check. BatchReadFileReplicaRanges does not take a QueryResult, so the
// ranged path must reject after a successful window read when the caller's
// lease has already expired — the same contract Client::Get enforces.
class RangedDiskLeaseTest : public ::testing::Test {
   protected:
    void SetUp() override {
        tmp_dir_ = std::filesystem::temp_directory_path() /
                   ("mc_ranged_disk_lease_" + std::to_string(::getpid()));
        std::filesystem::create_directories(tmp_dir_);

        ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                      .set_root_fs_dir(tmp_dir_.string())
                                      .set_enable_disk_eviction(true)
                                      .set_quota_bytes(64 * 1024)
                                      .build()));
        master_address_ = master_.master_address();

        client_ = std::make_shared<HookedRealClient>();
        ASSERT_EQ(client_->setup_real("localhost:17831", "P2PHANDSHAKE",
                                      16 * 1024 * 1024, 16 * 1024 * 1024,
                                      FLAGS_protocol, "", master_address_),
                  0);
    }

    void TearDown() override {
        if (client_) {
            client_->tearDownAll();
            client_.reset();
        }
        master_.Stop();
        std::error_code ec;
        std::filesystem::remove_all(tmp_dir_, ec);
    }

    void RestartWithLeaseTtl(uint64_t lease_ttl_ms) {
        if (client_) {
            client_->tearDownAll();
            client_.reset();
        }
        master_.Stop();

        ASSERT_TRUE(master_.Start(InProcMasterConfigBuilder()
                                      .set_root_fs_dir(tmp_dir_.string())
                                      .set_enable_disk_eviction(true)
                                      .set_quota_bytes(64 * 1024)
                                      .set_default_kv_lease_ttl(lease_ttl_ms)
                                      .build()));
        master_address_ = master_.master_address();

        client_ = std::make_shared<HookedRealClient>();
        ASSERT_EQ(client_->setup_real("localhost:17831", "P2PHANDSHAKE",
                                      16 * 1024 * 1024, 16 * 1024 * 1024,
                                      FLAGS_protocol, "", master_address_),
                  0);
    }

    void SetRangedFileReadHook(std::function<void(const std::string &)> hook) {
        client_->set_on_ranged_read(std::move(hook));
    }

    std::optional<Replica::Descriptor> WaitForDiskReplica(
        const std::string &key, std::chrono::milliseconds timeout) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (std::chrono::steady_clock::now() < deadline) {
            for (const auto &replica : client_->get_replica_desc(key)) {
                if (replica.is_disk_replica()) return replica;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(50));
        }
        return std::nullopt;
    }

    testing::InProcMaster master_;
    std::string master_address_;
    std::filesystem::path tmp_dir_;
    std::shared_ptr<HookedRealClient> client_;
};

TEST_F(RangedDiskLeaseTest,
       DiskRangeReadRejectsAfterTransferWhenLeaseAlreadyExpired) {
    constexpr size_t kObjectSize = 4096;
    constexpr size_t kRangeOffset = 512;
    constexpr size_t kRangeSize = 1024;
    static_assert(kRangeOffset + kRangeSize < kObjectSize);

    std::string payload(kObjectSize, '\0');
    for (size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>(i % 251);
    }
    const std::string key = "ranged_disk_lease_expired";
    ASSERT_EQ(client_->put(key, std::span<const char>(payload)), 0);
    auto disk = WaitForDiskReplica(key, std::chrono::seconds(10));
    ASSERT_TRUE(disk.has_value()) << "DISK replica did not appear";

    auto queries = client_->batch_query({key});
    ASSERT_EQ(queries.size(), 1u);
    ASSERT_TRUE(queries[0].has_value());

    // Force the DISK/DFS BatchReadFileReplicaRanges path even when a MEMORY
    // replica is still present: pass a disk-only QueryResult with an
    // explicit expired deadline (same shape as the BatchGet lease regression).
    RealClient::RangedReadMetadata metadata{
        .query_result = QueryResult(
            std::vector<Replica::Descriptor>{*disk},
            std::chrono::steady_clock::now() - std::chrono::seconds(1),
            queries[0]->object_checksum),
        .replica = *disk,
        .total_size = kObjectSize,
    };

    auto destination = client_->allocate_client_buffer(kRangeSize);
    ASSERT_TRUE(destination.has_value());
    std::memset(destination->ptr(), 0, kRangeSize);

    auto result = client_->execute_ranged_read(
        key, destination->ptr(), /*dst_offset=*/0, kRangeOffset, kRangeSize,
        metadata, /*size_is_buffer_capacity=*/false,
        /*verify_checksum=*/false);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::LEASE_EXPIRED);

    // Bytes may already sit in the destination; a successful transfer after
    // expiry must still not be reported as a successful ranged read.
    EXPECT_EQ(std::memcmp(destination->ptr(), payload.data() + kRangeOffset,
                          kRangeSize),
              0);
}

TEST_F(RangedDiskLeaseTest, DiskRangeReadSucceedsWithLiveLease) {
    constexpr size_t kObjectSize = 4096;
    constexpr size_t kRangeOffset = 256;
    constexpr size_t kRangeSize = 768;
    static_assert(kRangeOffset + kRangeSize < kObjectSize);

    std::string payload(kObjectSize, '\0');
    for (size_t i = 0; i < payload.size(); ++i) {
        payload[i] = static_cast<char>((i * 17) % 251);
    }
    const std::string key = "ranged_disk_lease_live";
    ASSERT_EQ(client_->put(key, std::span<const char>(payload)), 0);
    auto disk = WaitForDiskReplica(key, std::chrono::seconds(10));
    ASSERT_TRUE(disk.has_value()) << "DISK replica did not appear";

    auto queries = client_->batch_query({key});
    ASSERT_EQ(queries.size(), 1u);
    ASSERT_TRUE(queries[0].has_value());

    RealClient::RangedReadMetadata metadata{
        .query_result =
            QueryResult(std::vector<Replica::Descriptor>{*disk},
                        queries[0]->lease_timeout, queries[0]->object_checksum),
        .replica = *disk,
        .total_size = kObjectSize,
    };

    auto destination = client_->allocate_client_buffer(kRangeSize);
    ASSERT_TRUE(destination.has_value());
    std::memset(destination->ptr(), 0, kRangeSize);

    auto result = client_->execute_ranged_read(
        key, destination->ptr(), /*dst_offset=*/0, kRangeOffset, kRangeSize,
        metadata, /*size_is_buffer_capacity=*/false,
        /*verify_checksum=*/false);
    ASSERT_TRUE(result.has_value()) << toString(result.error());
    EXPECT_EQ(*result, static_cast<int64_t>(kRangeSize));
    EXPECT_EQ(std::memcmp(destination->ptr(), payload.data() + kRangeOffset,
                          kRangeSize),
              0);
}

TEST_F(RangedDiskLeaseTest,
       MultiKeyDiskRangedReadRefreshesLeaseBeforeSecondKey) {
    // Regression test for batching metadata up front across sequential DISK
    // reads: k1 runs before the lease midpoint (80ms < 100ms of a 200ms TTL),
    // and k2 takes 140ms so total elapsed time (~220ms) exceeds the initial
    // planning lease. Refreshing k2 before starting its file read keeps k2
    // within a live lease.
    constexpr uint64_t kLeaseTtlMs = 200;
    RestartWithLeaseTtl(kLeaseTtlMs);

    constexpr size_t kObjectSize = 4096;
    constexpr size_t kRangeOffset = 256;
    constexpr size_t kRangeSize = 512;

    auto make_payload = [](uint8_t seed) {
        std::string payload(kObjectSize, '\0');
        for (size_t i = 0; i < payload.size(); ++i) {
            payload[i] = static_cast<char>((i * 13 + seed) % 251);
        }
        return payload;
    };
    const std::string key1 = "ranged_disk_batch_k1";
    const std::string key2 = "ranged_disk_batch_k2";
    const std::string payload1 = make_payload(1);
    const std::string payload2 = make_payload(2);

    ASSERT_EQ(client_->put(key1, std::span<const char>(payload1)), 0);
    ASSERT_EQ(client_->put(key2, std::span<const char>(payload2)), 0);
    auto disk1 = WaitForDiskReplica(key1, std::chrono::seconds(10));
    auto disk2 = WaitForDiskReplica(key2, std::chrono::seconds(10));
    ASSERT_TRUE(disk1.has_value()) << "DISK replica for key1 did not appear";
    ASSERT_TRUE(disk2.has_value()) << "DISK replica for key2 did not appear";

    // Force the DISK ranged-read path (even while a MEMORY replica is present)
    // by passing disk-only QueryResult entries with their live 200ms leases.
    // key1 finishes in 80ms (< 100ms midpoint) and key2 takes 140ms (~220ms
    // total > 200ms), so key2 only succeeds if its lease is refreshed before
    // starting the second file read.
    auto queries = client_->batch_query({key1, key2});
    ASSERT_EQ(queries.size(), 2u);
    ASSERT_TRUE(queries[0].has_value());
    ASSERT_TRUE(queries[1].has_value());

    PyClient::QueryResultCache cache;
    cache.emplace(key1, QueryResult(std::vector<Replica::Descriptor>{*disk1},
                                    queries[0]->lease_timeout,
                                    queries[0]->object_checksum));
    cache.emplace(key2, QueryResult(std::vector<Replica::Descriptor>{*disk2},
                                    queries[1]->lease_timeout,
                                    queries[1]->object_checksum));

    SetRangedFileReadHook([&](const std::string &key) {
        if (key == key1) {
            // Finishes before the 100ms midpoint of the 200ms lease.
            std::this_thread::sleep_for(std::chrono::milliseconds(80));
        } else if (key == key2) {
            // Finishes at ~220ms > 200ms initial lease, but < 280ms refreshed.
            std::this_thread::sleep_for(std::chrono::milliseconds(140));
        }
    });

    auto destination = client_->allocate_client_buffer(kRangeSize * 2);
    ASSERT_TRUE(destination.has_value());
    std::memset(destination->ptr(), 0, kRangeSize * 2);

    auto results = client_->get_into_ranges(
        {destination->ptr()}, {{key1, key2}}, {{{0}, {kRangeSize}}},
        {{{kRangeOffset}, {kRangeOffset}}}, {{{kRangeSize}, {kRangeSize}}},
        &cache);
    SetRangedFileReadHook(nullptr);

    ASSERT_EQ(results.size(), 1u);
    ASSERT_EQ(results[0].size(), 2u);
    EXPECT_EQ(results[0][0], (std::vector<int64_t>{kRangeSize}));
    EXPECT_EQ(results[0][1], (std::vector<int64_t>{kRangeSize}));
    EXPECT_EQ(std::memcmp(destination->ptr(), payload1.data() + kRangeOffset,
                          kRangeSize),
              0);
    EXPECT_EQ(std::memcmp(static_cast<char *>(destination->ptr()) + kRangeSize,
                          payload2.data() + kRangeOffset, kRangeSize),
              0);
}

TEST_F(RangedDiskLeaseTest,
       DelayedPlanningUpsertPreservesValidCallerCachedDescriptor) {
    // Regression test: when an earlier blocking DISK read delays planning past
    // the lease midpoint and caller-cached MEMORY keys (both before and after
    // the blocking read) are concurrently upserted to v2, lease renewal must
    // preserve the still-valid v1 descriptors rather than silently swapping to
    // v2.
    constexpr uint64_t kLeaseTtlMs = 600;
    RestartWithLeaseTtl(kLeaseTtlMs);

    constexpr size_t kDiskObjectSize = 4096;
    // Exceed the 64 KiB disk quota so the cached memory keys stay memory-only
    // and can be upserted while leased.
    constexpr size_t kMemObjectSize = 128 * 1024;
    constexpr size_t kRangeOffset = 128;
    constexpr size_t kRangeSize = 256;

    const std::string key_cached_before = "ranged_upsert_cached_before";
    const std::string key_slow = "ranged_upsert_slow_disk";
    const std::string key_cached_after = "ranged_upsert_cached_after";

    const std::string payload_slow(kDiskObjectSize, 'S');
    const std::string payload_before_v1(kMemObjectSize, 'A');
    const std::string payload_before_v2(kMemObjectSize, 'B');
    const std::string payload_after_v1(kMemObjectSize, 'C');
    const std::string payload_after_v2(kMemObjectSize, 'D');

    ASSERT_EQ(client_->put(key_slow, std::span<const char>(payload_slow)), 0);
    auto disk_slow = WaitForDiskReplica(key_slow, std::chrono::seconds(10));
    ASSERT_TRUE(disk_slow.has_value());

    ASSERT_EQ(client_->put(key_cached_before,
                           std::span<const char>(payload_before_v1)),
              0);
    ASSERT_EQ(
        client_->put(key_cached_after, std::span<const char>(payload_after_v1)),
        0);

    auto queries =
        client_->batch_query({key_cached_before, key_slow, key_cached_after});
    ASSERT_EQ(queries.size(), 3u);
    ASSERT_TRUE(queries[0].has_value());
    ASSERT_TRUE(queries[1].has_value());
    ASSERT_TRUE(queries[2].has_value());

    PyClient::QueryResultCache cache;
    cache.emplace(key_cached_before, *queries[0]);
    cache.emplace(
        key_slow,
        QueryResult(std::vector<Replica::Descriptor>{*disk_slow},
                    queries[1]->lease_timeout, queries[1]->object_checksum));
    cache.emplace(key_cached_after, *queries[2]);

    bool upserted = false;
    SetRangedFileReadHook([&](const std::string &key) {
        if (key == key_slow && !upserted) {
            upserted = true;
            // Push elapsed time past the 300ms midpoint of the 600ms lease
            // while keeping the v1 leases valid, then concurrently upsert v2.
            std::this_thread::sleep_for(std::chrono::milliseconds(340));
            ASSERT_EQ(client_->upsert(key_cached_before,
                                      std::span<const char>(payload_before_v2)),
                      0);
            ASSERT_EQ(client_->upsert(key_cached_after,
                                      std::span<const char>(payload_after_v2)),
                      0);
        }
    });

    auto destination = client_->allocate_client_buffer(kRangeSize * 3);
    ASSERT_TRUE(destination.has_value());
    std::memset(destination->ptr(), 0, kRangeSize * 3);

    auto results = client_->get_into_ranges(
        {destination->ptr()}, {{key_cached_before, key_slow, key_cached_after}},
        {{{0}, {kRangeSize}, {kRangeSize * 2}}},
        {{{kRangeOffset}, {kRangeOffset}, {kRangeOffset}}},
        {{{kRangeSize}, {kRangeSize}, {kRangeSize}}}, &cache);
    SetRangedFileReadHook(nullptr);

    ASSERT_TRUE(upserted);
    ASSERT_EQ(results.size(), 1u);
    ASSERT_EQ(results[0].size(), 3u);
    EXPECT_EQ(results[0][0], (std::vector<int64_t>{kRangeSize}));
    EXPECT_EQ(results[0][1], (std::vector<int64_t>{kRangeSize}));
    EXPECT_EQ(results[0][2], (std::vector<int64_t>{kRangeSize}));

    // Both caller-cached keys must still serve the v1 data from their
    // still-valid caller-supplied descriptors.
    EXPECT_EQ(std::memcmp(destination->ptr(),
                          payload_before_v1.data() + kRangeOffset, kRangeSize),
              0);
    EXPECT_EQ(std::memcmp(static_cast<char *>(destination->ptr()) + kRangeSize,
                          payload_slow.data() + kRangeOffset, kRangeSize),
              0);
    EXPECT_EQ(
        std::memcmp(static_cast<char *>(destination->ptr()) + kRangeSize * 2,
                    payload_after_v1.data() + kRangeOffset, kRangeSize),
        0);

    // Master now advertises v2 for subsequent fresh reads.
    auto latest_before = client_->get_buffer(key_cached_before);
    ASSERT_NE(latest_before, nullptr);
    EXPECT_EQ(std::string(static_cast<char *>(latest_before->ptr()),
                          latest_before->size()),
              payload_before_v2);
    auto latest_after = client_->get_buffer(key_cached_after);
    ASSERT_NE(latest_after, nullptr);
    EXPECT_EQ(std::string(static_cast<char *>(latest_after->ptr()),
                          latest_after->size()),
              payload_after_v2);
}

TEST_F(RangedDiskLeaseTest,
       MemoryPlanningBeforeFirstDiskKeyRefreshesDiskLease) {
    // Regression test for non-blocking work (such as queueing memory scatter
    // ranges) occurring before the *first* file-backed key in a batch:
    // 1. Even with no prior blocking read and remaining lease still above the
    //    midpoint (120ms left of a 200ms lease), a 140ms read on the first
    //    disk key must refresh its lease before starting so it does not fail
    //    with LEASE_EXPIRED at ~220ms.
    // 2. For an uncached mixed [memory, disk] batch, planning still uses one
    //    BatchQuery for both keys, and only the disk key issues a pre-read
    //    refresh before its first range while memory keys keep the planning
    //    BatchQuery.
    constexpr uint64_t kLeaseTtlMs = 200;
    RestartWithLeaseTtl(kLeaseTtlMs);

    constexpr size_t kDiskObjectSize = 4096;
    constexpr size_t kMemObjectSize = 128 * 1024;
    constexpr size_t kRangeOffset = 128;
    constexpr size_t kRangeSize = 256;

    const std::string mem_key = "ranged_mixed_mem_before_disk";
    const std::string disk_key = "ranged_mixed_first_disk";
    const std::string payload_mem(kMemObjectSize, 'M');
    const std::string payload_disk(kDiskObjectSize, 'D');

    ASSERT_EQ(client_->put(mem_key, std::span<const char>(payload_mem)), 0);
    ASSERT_EQ(client_->put(disk_key, std::span<const char>(payload_disk)), 0);
    auto disk = WaitForDiskReplica(disk_key, std::chrono::seconds(10));
    ASSERT_TRUE(disk.has_value()) << "DISK replica for disk_key did not appear";

    auto queries = client_->batch_query({mem_key, disk_key});
    ASSERT_EQ(queries.size(), 2u);
    ASSERT_TRUE(queries[0].has_value());
    ASSERT_TRUE(queries[1].has_value());

    // Simulate 80ms elapsed before the first disk key starts (< 100ms midpoint
    // of a 200ms lease) with only non-blocking memory queueing ahead of it.
    PyClient::QueryResultCache cache;
    cache.emplace(mem_key, *queries[0]);
    cache.emplace(disk_key, QueryResult(std::vector<Replica::Descriptor>{*disk},
                                        std::chrono::steady_clock::now() +
                                            std::chrono::milliseconds(120),
                                        queries[1]->object_checksum));

    SetRangedFileReadHook([&](const std::string &key) {
        if (key == disk_key) {
            // Finishes at ~140ms > 120ms pre-refresh remaining lease, but well
            // inside the fresh 200ms lease acquired before the first range.
            std::this_thread::sleep_for(std::chrono::milliseconds(140));
        }
    });

    auto dst = client_->allocate_client_buffer(kRangeSize * 2);
    ASSERT_TRUE(dst.has_value());
    std::memset(dst->ptr(), 0, kRangeSize * 2);

    auto &metrics = MasterMetricManager::instance();
    const int64_t single_before = metrics.get_get_replica_list_requests();
    const int64_t batch_before = metrics.get_batch_get_replica_list_requests();

    auto results = client_->get_into_ranges(
        {dst->ptr()}, {{mem_key, disk_key}}, {{{0}, {kRangeSize}}},
        {{{kRangeOffset}, {kRangeOffset}}}, {{{kRangeSize}, {kRangeSize}}},
        &cache);
    SetRangedFileReadHook(nullptr);

    ASSERT_EQ(results.size(), 1u);
    ASSERT_EQ(results[0].size(), 2u);
    EXPECT_EQ(results[0][0], (std::vector<int64_t>{kRangeSize}));
    EXPECT_EQ(results[0][1], (std::vector<int64_t>{kRangeSize}));
    EXPECT_EQ(
        std::memcmp(dst->ptr(), payload_mem.data() + kRangeOffset, kRangeSize),
        0);
    EXPECT_EQ(std::memcmp(static_cast<char *>(dst->ptr()) + kRangeSize,
                          payload_disk.data() + kRangeOffset, kRangeSize),
              0);
    // disk_key refreshed before its first range; mem_key did not trigger an
    // extra per-key Query.
    EXPECT_EQ(metrics.get_get_replica_list_requests() - single_before, 1);
    EXPECT_EQ(metrics.get_batch_get_replica_list_requests() - batch_before, 1);

    // Part 2: uncached mixed [memory, disk-only] batch. Create a disk-only key
    // by tearing down a temporary writer client after disk offload completes.
    const std::string disk_only_key = "ranged_mixed_uncached_disk_only";
    const std::string payload_disk_only(kDiskObjectSize, 'U');
    {
        auto writer = RealClient::create();
        ASSERT_EQ(writer->setup_real("localhost:17832", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024,
                                     FLAGS_protocol, "", master_address_),
                  0);
        ReplicateConfig writer_config;
        writer_config.preferred_segments = {"localhost:17832"};
        ASSERT_EQ(
            writer->put(disk_only_key, std::span<const char>(payload_disk_only),
                        writer_config),
            0);
        auto offloaded =
            WaitForDiskReplica(disk_only_key, std::chrono::seconds(10));
        ASSERT_TRUE(offloaded.has_value())
            << "DISK replica for disk_only_key did not appear";
        writer->tearDownAll();
    }

    // Confirm only the DISK replica remains in the master for disk_only_key.
    auto remaining_replicas = client_->get_replica_desc(disk_only_key);
    ASSERT_FALSE(remaining_replicas.empty());
    for (const auto &replica : remaining_replicas) {
        ASSERT_TRUE(replica.is_disk_replica());
    }

    std::memset(dst->ptr(), 0, kRangeSize * 2);
    const int64_t uncached_single_before =
        metrics.get_get_replica_list_requests();
    const int64_t uncached_batch_before =
        metrics.get_batch_get_replica_list_requests();
    const int64_t uncached_batch_items_before =
        metrics.get_batch_get_replica_list_items();

    auto uncached_results = client_->get_into_ranges(
        {dst->ptr()}, {{mem_key, disk_only_key}}, {{{0}, {kRangeSize}}},
        {{{kRangeOffset}, {kRangeOffset}}}, {{{kRangeSize}, {kRangeSize}}});

    ASSERT_EQ(uncached_results.size(), 1u);
    ASSERT_EQ(uncached_results[0].size(), 2u);
    EXPECT_EQ(uncached_results[0][0], (std::vector<int64_t>{kRangeSize}));
    EXPECT_EQ(uncached_results[0][1], (std::vector<int64_t>{kRangeSize}));
    EXPECT_EQ(
        std::memcmp(dst->ptr(), payload_mem.data() + kRangeOffset, kRangeSize),
        0);
    EXPECT_EQ(std::memcmp(static_cast<char *>(dst->ptr()) + kRangeSize,
                          payload_disk_only.data() + kRangeOffset, kRangeSize),
              0);
    // One single Query for disk_only_key's pre-read refresh after non-blocking
    // mem_key queueing; planning BatchQuery covered both keys (2 items), plus
    // one presubmit refresh_leases BatchQuery for mem_key after the blocking
    // disk read completed.
    EXPECT_EQ(metrics.get_get_replica_list_requests() - uncached_single_before,
              1);
    EXPECT_EQ(
        metrics.get_batch_get_replica_list_requests() - uncached_batch_before,
        2);
    EXPECT_EQ(metrics.get_batch_get_replica_list_items() -
                  uncached_batch_items_before,
              3);
}

}  // namespace mooncake
