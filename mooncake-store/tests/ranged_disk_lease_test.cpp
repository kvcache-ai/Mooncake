#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "master_config.h"
#include "real_client.h"
#include "test_server_helpers.h"
#include "types.h"

DEFINE_string(protocol, "tcp", "Transfer protocol: rdma|tcp");
DEFINE_string(device_name, "", "Device name to use, valid if protocol=rdma");

namespace mooncake {

// Exercises RealClient::execute_ranged_read's DISK/DFS post-transfer lease
// check. BatchReadFileReplicaRanges does not take a QueryResult, so the
// ranged path must reject after a successful window read when the caller's
// lease has already expired — the same contract Client::Get enforces.
class RangedDiskLeaseTest : public ::testing::Test {
   protected:
    virtual std::optional<uint64_t> DefaultKvLeaseTtlMs() const {
        return std::nullopt;
    }

    void SetUp() override {
        tmp_dir_ = std::filesystem::temp_directory_path() /
                   ("mc_ranged_disk_lease_" + std::to_string(::getpid()));
        std::filesystem::create_directories(tmp_dir_);

        auto builder = InProcMasterConfigBuilder()
                           .set_root_fs_dir(tmp_dir_.string())
                           .set_enable_disk_eviction(true)
                           .set_quota_bytes(64 * 1024);
        if (auto ttl = DefaultKvLeaseTtlMs(); ttl.has_value()) {
            builder.set_default_kv_lease_ttl(*ttl);
        }
        ASSERT_TRUE(master_.Start(builder.build()));
        master_address_ = master_.master_address();

        client_ = RealClient::create();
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

    template <typename Predicate>
    bool WaitUntil(
        Predicate &&pred, std::chrono::milliseconds timeout,
        std::chrono::milliseconds step = std::chrono::milliseconds(10)) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        std::mutex mu;
        std::condition_variable cv;
        std::unique_lock<std::mutex> lock(mu);
        while (!pred()) {
            const auto now = std::chrono::steady_clock::now();
            if (now >= deadline) return false;
            cv.wait_until(lock, std::min(now + step, deadline));
        }
        return true;
    }

    std::optional<Replica::Descriptor> WaitForDiskReplica(
        const std::string &key, std::chrono::milliseconds timeout) {
        std::optional<Replica::Descriptor> found;
        WaitUntil(
            [&]() {
                for (const auto &replica : client_->get_replica_desc(key)) {
                    if (replica.is_disk_replica()) {
                        found = replica;
                        return true;
                    }
                }
                return false;
            },
            timeout);
        return found;
    }

    // Writes objects via an ephemeral writer (pinned to the writer's segment)
    // and tears it down so the Master retains only cold DISK replicas.
    void PutColdOnlyObjects(
        const std::vector<std::pair<std::string, std::string>> &items) {
        auto writer = RealClient::create();
        ASSERT_EQ(writer->setup_real("localhost:17832", "P2PHANDSHAKE",
                                     16 * 1024 * 1024, 16 * 1024 * 1024,
                                     FLAGS_protocol, "", master_address_),
                  0);
        ReplicateConfig writer_cfg;
        writer_cfg.replica_num = 1;
        writer_cfg.preferred_segment = "localhost:17832";
        for (const auto &[key, payload] : items) {
            ASSERT_EQ(
                writer->put(key, std::span<const char>(payload), writer_cfg),
                0);
        }
        for (const auto &[key, payload] : items) {
            (void)payload;
            ASSERT_TRUE(
                WaitForDiskReplica(key, std::chrono::seconds(10)).has_value())
                << "DISK replica did not appear for " << key;
        }
        writer->tearDownAll();
        writer.reset();

        for (const auto &[key, payload] : items) {
            (void)payload;
            ASSERT_TRUE(WaitUntil(
                [&]() {
                    bool has_disk = false;
                    for (const auto &r : client_->get_replica_desc(key)) {
                        if (r.is_memory_replica()) return false;
                        if (r.is_disk_replica()) has_disk = true;
                    }
                    return has_disk;
                },
                std::chrono::seconds(10)))
                << "Key did not become cold-only: " << key;
            auto query = client_->client_->Query(key);
            ASSERT_TRUE(query.has_value())
                << "Query failed for cold-only key " << key;
            ASSERT_FALSE(query->replicas.empty());
            for (const auto &r : query->replicas) {
                ASSERT_FALSE(r.is_memory_replica())
                    << "Unexpected MEMORY replica remained for " << key;
                ASSERT_TRUE(r.is_disk_replica())
                    << "Expected file-backed DISK replica for " << key;
            }
        }
    }

    int64_t RpcCount(const std::string &rpc_name) const {
        auto serialized = client_->client_->SerializeMetrics();
        EXPECT_TRUE(serialized.has_value());
        if (!serialized) return -1;
        const std::string needle = "rpc_name=\"" + rpc_name + "\"";
        int64_t total = 0;
        std::istringstream iss(*serialized);
        std::string line;
        while (std::getline(iss, line)) {
            if (line.rfind("mooncake_client_rpc_count{", 0) != 0) continue;
            if (line.find(needle) == std::string::npos) continue;
            const auto close_brace = line.rfind('}');
            if (close_brace == std::string::npos) continue;
            total +=
                static_cast<int64_t>(std::stod(line.substr(close_brace + 1)));
        }
        return total;
    }

    static std::string MakePattern(size_t size, uint8_t mul, uint8_t add) {
        std::string out(size, '\0');
        for (size_t i = 0; i < size; ++i) {
            out[i] = static_cast<char>((i * mul + add) % 251);
        }
        return out;
    }

    testing::InProcMaster master_;
    std::string master_address_;
    std::filesystem::path tmp_dir_;
    std::shared_ptr<RealClient> client_;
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

TEST_F(RangedDiskLeaseTest, GetIntoRangesConservesMasterRpcCountForColdKeys) {
    constexpr size_t kObjectSize = 4096;
    const std::string k0 = "cold_rpc_k0";
    const std::string k1 = "cold_rpc_k1";
    const std::string p0 = MakePattern(kObjectSize, 13, 7);
    const std::string p1 = MakePattern(kObjectSize, 29, 3);
    PutColdOnlyObjects({{k0, p0}, {k1, p1}});

    auto buf0 = client_->allocate_client_buffer(kObjectSize);
    auto buf1 = client_->allocate_client_buffer(kObjectSize);
    ASSERT_TRUE(buf0.has_value());
    ASSERT_TRUE(buf1.has_value());
    std::memset(buf0->ptr(), 0, kObjectSize);
    std::memset(buf1->ptr(), 0, kObjectSize);

    const std::vector<void *> buffers{buf0->ptr(), buf1->ptr()};
    const std::vector<std::vector<std::string>> all_keys{{k0, k1}, {k1, k0}};
    const std::vector<std::vector<std::vector<size_t>>> all_dst_offsets{
        {{0, 1024}, {2048, 3072}}, {{0, 1536}, {2560, 3072}}};
    const std::vector<std::vector<std::vector<size_t>>> all_src_offsets{
        {{128, 1280}, {256, 2048}}, {{512, 2048}, {0, 3072}}};
    const std::vector<std::vector<std::vector<size_t>>> all_sizes{
        {{512, 768}, {512, 1024}}, {{1024, 512}, {512, 1024}}};

    auto verify_results =
        [&](const std::vector<std::vector<std::vector<int64_t>>> &res) {
            ASSERT_EQ(res.size(), 2u);
            EXPECT_EQ(res[0][0], (std::vector<int64_t>{512, 768}));
            EXPECT_EQ(res[0][1], (std::vector<int64_t>{512, 1024}));
            EXPECT_EQ(res[1][0], (std::vector<int64_t>{1024, 512}));
            EXPECT_EQ(res[1][1], (std::vector<int64_t>{512, 1024}));

            auto *b0 = static_cast<const char *>(buf0->ptr());
            auto *b1 = static_cast<const char *>(buf1->ptr());
            EXPECT_EQ(std::memcmp(b0 + 0, p0.data() + 128, 512), 0);
            EXPECT_EQ(std::memcmp(b0 + 1024, p0.data() + 1280, 768), 0);
            EXPECT_EQ(std::memcmp(b0 + 2048, p1.data() + 256, 512), 0);
            EXPECT_EQ(std::memcmp(b0 + 3072, p1.data() + 2048, 1024), 0);
            EXPECT_EQ(std::memcmp(b1 + 0, p1.data() + 512, 1024), 0);
            EXPECT_EQ(std::memcmp(b1 + 1536, p1.data() + 2048, 512), 0);
            EXPECT_EQ(std::memcmp(b1 + 2560, p0.data() + 0, 512), 0);
            EXPECT_EQ(std::memcmp(b1 + 3072, p0.data() + 3072, 1024), 0);
        };

    // Uncached read across 2 unique cold keys (8 ranges across 2 buffers):
    // Master RPC delta must be U=2 GetReplicaList and 0 BatchGetReplicaList.
    const int64_t get_before = RpcCount("GetReplicaList");
    const int64_t batch_before = RpcCount("BatchGetReplicaList");
    auto uncached = client_->get_into_ranges(buffers, all_keys, all_dst_offsets,
                                             all_src_offsets, all_sizes);
    verify_results(uncached);
    EXPECT_EQ(RpcCount("GetReplicaList") - get_before, 2);
    EXPECT_EQ(RpcCount("BatchGetReplicaList") - batch_before, 0);

    // Snapshot read: Master RPC delta must be 0 / 0.
    auto queries = client_->batch_query({k0, k1});
    ASSERT_EQ(queries.size(), 2u);
    ASSERT_TRUE(queries[0].has_value());
    ASSERT_TRUE(queries[1].has_value());
    RealClient::QueryResultCache snapshot;
    snapshot.emplace(k0, std::move(queries[0]));
    snapshot.emplace(k1, std::move(queries[1]));

    std::memset(buf0->ptr(), 0, kObjectSize);
    std::memset(buf1->ptr(), 0, kObjectSize);
    const int64_t snap_get_before = RpcCount("GetReplicaList");
    const int64_t snap_batch_before = RpcCount("BatchGetReplicaList");
    auto from_snap = client_->get_into_ranges_from_snapshot(
        buffers, all_keys, all_dst_offsets, all_src_offsets, all_sizes,
        snapshot);
    verify_results(from_snap);
    EXPECT_EQ(RpcCount("GetReplicaList") - snap_get_before, 0);
    EXPECT_EQ(RpcCount("BatchGetReplicaList") - snap_batch_before, 0);
}

TEST_F(
    RangedDiskLeaseTest,
    GetIntoRangesBatchesColdRangesWithDuplicateKeysOverlapAndErrorIsolation) {
    constexpr size_t kObjectSize = 4096;
    const std::string key_a = "cold_mix_a";
    const std::string key_b = "cold_mix_b";
    const std::string key_corrupt = "cold_mix_corrupt";
    const std::string key_missing = "cold_mix_missing";
    const std::string payload_a = MakePattern(kObjectSize, 19, 11);
    const std::string payload_b = MakePattern(kObjectSize, 37, 5);
    const std::string payload_corrupt = MakePattern(kObjectSize, 53, 2);
    PutColdOnlyObjects({{key_a, payload_a},
                        {key_b, payload_b},
                        {key_corrupt, payload_corrupt}});

    // Backend failure canary: unlink key_corrupt's backing disk file so
    // BatchReadFileReplicaRanges itself fails for that item while healthy
    // sibling keys in the same cold batch succeed.
    auto corrupt_query = client_->client_->Query(key_corrupt);
    ASSERT_TRUE(corrupt_query.has_value());
    ASSERT_FALSE(corrupt_query->replicas.empty());
    ASSERT_TRUE(corrupt_query->replicas[0].is_disk_replica());
    const std::string corrupt_file =
        corrupt_query->replicas[0].get_disk_descriptor().file_path;
    ASSERT_FALSE(corrupt_file.empty());
    std::error_code remove_ec;
    ASSERT_TRUE(std::filesystem::remove(corrupt_file, remove_ec))
        << "Failed to unlink backing file " << corrupt_file << ": "
        << remove_ec.message();

    auto buf0 = client_->allocate_client_buffer(kObjectSize);
    auto buf1 = client_->allocate_client_buffer(kObjectSize);
    ASSERT_TRUE(buf0.has_value());
    ASSERT_TRUE(buf1.has_value());
    std::memset(buf0->ptr(), 0, kObjectSize);
    std::memset(buf1->ptr(), 0, kObjectSize);

    // Buffer 0 exercises:
    //  - key_a: 2 valid partial ranges + 1 source-overflow range
    //  - key_corrupt: real backend read error inside the same cold batch
    //  - key_missing: OBJECT_NOT_FOUND
    //  - key_a (duplicate): writes [2048, 3072)
    //  - key_b: overlaps buf0 [2304, 2816), must deterministically overwrite
    // Buffer 1 exercises a full-object read of key_b.
    auto res = client_->get_into_ranges(
        {buf0->ptr(), buf1->ptr()},
        {{key_a, key_corrupt, key_missing, key_a, key_b}, {key_b}},
        {{{0, 512, 1280}, {1280}, {1536}, {2048}, {2304}}, {{0}}},
        {{{256, 1024, 3584}, {128}, {0}, {0}, {256}}, {{0}}},
        {{{512, 768, 1024}, {256}, {256}, {1024}, {512}}, {{kObjectSize}}});

    ASSERT_EQ(res.size(), 2u);
    ASSERT_EQ(res[0].size(), 5u);
    EXPECT_EQ(res[0][0], (std::vector<int64_t>{
                             512, 768, toInt(ErrorCode::INVALID_PARAMS)}));
    ASSERT_EQ(res[0][1].size(), 1u);
    EXPECT_LT(res[0][1][0], 0)
        << "Unlinked disk backing file must fail inside cold batch";
    EXPECT_EQ(res[0][2],
              (std::vector<int64_t>{toInt(ErrorCode::OBJECT_NOT_FOUND)}));
    EXPECT_EQ(res[0][3], (std::vector<int64_t>{1024}));
    EXPECT_EQ(res[0][4], (std::vector<int64_t>{512}));
    ASSERT_EQ(res[1].size(), 1u);
    EXPECT_EQ(res[1][0],
              (std::vector<int64_t>{static_cast<int64_t>(kObjectSize)}));

    const auto *b0 = static_cast<const char *>(buf0->ptr());
    const auto *b1 = static_cast<const char *>(buf1->ptr());
    EXPECT_EQ(std::memcmp(b0 + 0, payload_a.data() + 256, 512), 0);
    EXPECT_EQ(std::memcmp(b0 + 512, payload_a.data() + 1024, 768), 0);
    // Overlapping destination [2048, 3072): key_b overwrote [2304, 2816).
    EXPECT_EQ(std::memcmp(b0 + 2048, payload_a.data() + 0, 256), 0);
    EXPECT_EQ(std::memcmp(b0 + 2304, payload_b.data() + 256, 512), 0);
    EXPECT_EQ(std::memcmp(b0 + 2816, payload_a.data() + 768, 256), 0);
    // Full-object read in buffer 1 is completely unaffected by buffer 0 errors.
    EXPECT_EQ(std::memcmp(b1, payload_b.data(), kObjectSize), 0);
}

class RangedDiskShortLeaseTest : public RangedDiskLeaseTest {
   protected:
    std::optional<uint64_t> DefaultKvLeaseTtlMs() const override { return 400; }
};

TEST_F(RangedDiskShortLeaseTest,
       PreExpiredLeaseSkipsIoAndUpsertRejectsUntilExpiry) {
    constexpr size_t kObjectSize = 4096;
    constexpr size_t kRangeOffset = 512;
    constexpr size_t kRangeSize = 1024;
    const std::string key = "cold_lease_upsert_key";
    const std::string payload_a = MakePattern(kObjectSize, 11, 1);
    const std::string payload_b = MakePattern(kObjectSize, 43, 9);
    PutColdOnlyObjects({{key, payload_a}});

    auto dst = client_->allocate_client_buffer(kObjectSize);
    ASSERT_TRUE(dst.has_value());

    // 1. Pre-expired snapshot lease must skip I/O and return LEASE_EXPIRED.
    auto initial_queries = client_->batch_query({key});
    ASSERT_EQ(initial_queries.size(), 1u);
    ASSERT_TRUE(initial_queries[0].has_value());
    RealClient::QueryResultCache pre_expired;
    pre_expired.emplace(
        key, QueryResult(
                 std::vector<Replica::Descriptor>(initial_queries[0]->replicas),
                 std::chrono::steady_clock::now() - std::chrono::seconds(1),
                 initial_queries[0]->object_checksum));

    constexpr unsigned char kSentinelPre = 0xA5;
    std::memset(dst->ptr(), kSentinelPre, kObjectSize);
    auto pre_res = client_->get_into_ranges_from_snapshot(
        {dst->ptr()}, {{key}}, {{{0}}}, {{{kRangeOffset}}}, {{{kRangeSize}}},
        pre_expired);
    ASSERT_EQ(pre_res.size(), 1u);
    EXPECT_EQ(pre_res[0][0],
              (std::vector<int64_t>{toInt(ErrorCode::LEASE_EXPIRED)}));
    const auto *bytes = static_cast<const unsigned char *>(dst->ptr());
    for (size_t idx = 0; idx < kRangeSize; ++idx) {
        ASSERT_EQ(bytes[idx], kSentinelPre)
            << "Pre-expired lease should skip I/O at byte " << idx;
    }

    // 2. Acquire a fresh live lease on the cold-only key; UpsertStart must
    //    reject with OBJECT_HAS_LEASE while the lease is active.
    auto live_queries = client_->batch_query({key});
    ASSERT_EQ(live_queries.size(), 1u);
    ASSERT_TRUE(live_queries[0].has_value());
    const auto lease_deadline = live_queries[0]->lease_timeout;
    RealClient::QueryResultCache stale_snapshot;
    stale_snapshot.emplace(key, std::move(live_queries[0]));

    auto rejected = master_.service()->UpsertStart(
        generate_uuid(), key, kObjectSize, ReplicateConfig{});
    ASSERT_FALSE(rejected.has_value());
    EXPECT_EQ(rejected.error(), ErrorCode::OBJECT_HAS_LEASE);

    // 3. Wait for real lease expiry, then complete a same-size cold-only
    //    Upsert B in place on the DISK replica.
    ASSERT_TRUE(WaitUntil(
        [&]() { return std::chrono::steady_clock::now() >= lease_deadline; },
        std::chrono::seconds(5)));
    const UUID upsert_client_id = generate_uuid();
    bool upsert_completed = false;
    ASSERT_TRUE(WaitUntil(
        [&]() {
            auto res = master_.service()->UpsertStart(
                upsert_client_id, key, kObjectSize, ReplicateConfig{});
            if (!res.has_value()) return false;
            EXPECT_FALSE(res->empty());
            for (const auto &rep : *res) {
                if (rep.is_disk_replica()) {
                    std::ofstream out(rep.get_disk_descriptor().file_path,
                                      std::ios::binary | std::ios::trunc);
                    EXPECT_TRUE(out.good());
                    out.write(payload_b.data(),
                              static_cast<std::streamsize>(payload_b.size()));
                    out.flush();
                }
            }
            auto ended = master_.service()->UpsertEnd(
                upsert_client_id, ObjectMeta{key, std::nullopt},
                ReplicaType::DISK);
            EXPECT_TRUE(ended.has_value());
            upsert_completed = ended.has_value();
            return true;
        },
        std::chrono::seconds(5)))
        << "Same-size Upsert B did not succeed after lease expiry";
    ASSERT_TRUE(upsert_completed);

    // 4. Stale snapshot must reject with LEASE_EXPIRED without modifying dst.
    constexpr unsigned char kSentinelStale = 0x5A;
    std::memset(dst->ptr(), kSentinelStale, kObjectSize);
    auto stale_res = client_->get_into_ranges_from_snapshot(
        {dst->ptr()}, {{key}}, {{{0}}}, {{{kRangeOffset}}}, {{{kRangeSize}}},
        stale_snapshot);
    ASSERT_EQ(stale_res.size(), 1u);
    EXPECT_EQ(stale_res[0][0],
              (std::vector<int64_t>{toInt(ErrorCode::LEASE_EXPIRED)}));
    for (size_t idx = 0; idx < kRangeSize; ++idx) {
        ASSERT_EQ(bytes[idx], kSentinelStale)
            << "Stale snapshot should reject without I/O at byte " << idx;
    }

    // 5. Fresh read sees payload_b.
    std::memset(dst->ptr(), 0, kObjectSize);
    auto fresh_res = client_->get_into_ranges(
        {dst->ptr()}, {{key}}, {{{0}}}, {{{kRangeOffset}}}, {{{kRangeSize}}});
    ASSERT_EQ(fresh_res.size(), 1u);
    EXPECT_EQ(fresh_res[0][0],
              (std::vector<int64_t>{static_cast<int64_t>(kRangeSize)}));
    EXPECT_EQ(
        std::memcmp(dst->ptr(), payload_b.data() + kRangeOffset, kRangeSize),
        0);
}

}  // namespace mooncake
