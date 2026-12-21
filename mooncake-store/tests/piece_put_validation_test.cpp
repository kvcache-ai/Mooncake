#include <gtest/gtest.h>

#include <chrono>
#include <optional>
#include <string>
#include <vector>

#include "aborted_piece_write_fence.h"
#include "client_service.h"
#include "rpc_types.h"
#include "../src/piece_put_validation.h"

namespace mooncake::test {
namespace {

TEST(PiecePutValidationTest, ValidatePiecePutConfig) {
    EXPECT_TRUE(detail::ValidatePiecePutConfig({}).ok());
    auto expect_err = [](auto mut, ErrorCode err) {
        ReplicateConfig cfg;
        mut(cfg);
        const auto res = detail::ValidatePiecePutConfig(cfg);
        EXPECT_EQ(res.error, err);
        EXPECT_FALSE(res.ok() || res.reason.empty());
    };
    expect_err([](auto& c) { c.replica_num = 0; }, ErrorCode::INVALID_PARAMS);
    expect_err([](auto& c) { c.replica_num = 0, c.dfs_replica_num = 1; },
               ErrorCode::INVALID_PARAMS);
    expect_err([](auto& c) { c.prefer_alloc_in_same_node = true; },
               ErrorCode::NOT_SUPPORTED);
    expect_err([](auto& c) { c.nof_replica_num = 1; },
               ErrorCode::NOT_SUPPORTED);
    expect_err([](auto& c) { c.dfs_replica_num = 1; },
               ErrorCode::NOT_SUPPORTED);
    expect_err([](auto& c) { c.shared_nvme_kv_replica_num = 1; },
               ErrorCode::NOT_SUPPORTED);
}

TEST(PiecePutValidationTest, CheckClientPiecePutSupport) {
    using Caps = detail::PiecePutClientCaps;
    EXPECT_FALSE(detail::CheckClientPiecePutSupport(
                     {.has_transfer_engine = true, .protocol = "tcp"})
                     .has_value());
    EXPECT_FALSE(
        detail::CheckClientPiecePutSupport({.has_transfer_engine = true,
                                            .protocol = "rdma",
                                            .legacy_tcp_proto_forced = true})
            .has_value());

    for (const Caps caps : {
             Caps{.has_transfer_engine = true,
                  .protocol = "tcp",
                  .legacy_tcp_proto_forced = true},
             Caps{.has_transfer_engine = true,
                  .protocol = "tcp",
                  .is_using_tent = true},
             Caps{.has_transfer_engine = true,
                  .protocol = "tcp",
                  .uses_kvcs = true},
             Caps{.has_transfer_engine = true,
                  .protocol = "tcp",
                  .uses_hf3fs_kvcache = true},
             Caps{.has_transfer_engine = true,
                  .protocol = "tcp",
                  .object_checksum_enabled = true},
             Caps{.has_transfer_engine = false, .protocol = "rpc_only"},
             Caps{.has_transfer_engine = true, .protocol = "cxl"},
             Caps{.has_transfer_engine = false, .protocol = "tcp"},
         }) {
        EXPECT_TRUE(detail::CheckClientPiecePutSupport(caps).has_value());
    }
}

TEST(PiecePutValidationTest, ItemAndReplicaValidation) {
    char buf[16]{};
    SliceBuffer multi{{Slice{buf, 8}, Slice{buf + 8, 8}}};
    EXPECT_EQ(multi.ValidatedTotalBytes(), std::optional<uint64_t>(16u));
    EXPECT_EQ(multi.ZeroBasedOffsets(), (std::vector<uint64_t>{0u, 8u}));
    EXPECT_FALSE(SliceBuffer{}.ValidatedTotalBytes().has_value());
    EXPECT_FALSE(
        (SliceBuffer{{Slice{nullptr, 8}}}).ValidatedTotalBytes().has_value());
    EXPECT_FALSE(
        (SliceBuffer{{Slice{buf, 0}}}).ValidatedTotalBytes().has_value());

    const std::string long_id(kMaxPieceWriteIdLength + 1, 'x');
    EXPECT_EQ(detail::ValidatePiecePutStartItem({"k", 16, {0, 16, "w1"}}),
              ErrorCode::OK);
    EXPECT_EQ(detail::ValidatePiecePutStartItem({"", 16, {0, 16, "w1"}}),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail::ValidatePiecePutStartItem({"k", 100000, {0, 16, "w1"}}),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail::ValidatePiecePutStartItem({"k", 16, {32, 16, "w1"}}),
              ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail::ValidatePiecePutStartItem({"k", 16, {0, 16, long_id}}),
              ErrorCode::INVALID_PARAMS);

    const WriteToken valid_token{"k", {0, 16, "w1"}, {1}, 0};
    EXPECT_EQ(detail::ValidatePiecePutFinishRequest({valid_token, true}),
              ErrorCode::OK);
    EXPECT_EQ(
        detail::ValidatePiecePutFinishRequest({{"", {0, 16, "w1"}, {1}, 0}}),
        ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(
        detail::ValidatePiecePutFinishRequest({{"k", {0, 16, "w1"}, {}, 0}}),
        ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(
        detail::ValidatePiecePutFinishRequest({{"k", {16, 16, "w1"}, {1}, 0}}),
        ErrorCode::INVALID_PARAMS);
    EXPECT_EQ(detail::ValidatePiecePutFinishRequest(
                  {{"k", {0, 16, long_id}, {1}, 0}}),
              ErrorCode::INVALID_PARAMS);

    Replica::Descriptor tcp_rep, disk_rep;
    tcp_rep.id = 1;
    tcp_rep.status = ReplicaStatus::PROCESSING;
    MemoryDescriptor mem;
    mem.buffer_descriptor.size_ = 16;
    mem.buffer_descriptor.protocol_ = "tcp";
    mem.buffer_descriptor.transport_endpoint_ = "127.0.0.1:9000";
    tcp_rep.descriptor_variant = mem;
    disk_rep.descriptor_variant = DiskDescriptor{};

    Replica::Descriptor empty_ep_rep = tcp_rep;
    empty_ep_rep.get_memory_descriptor()
        .buffer_descriptor.transport_endpoint_.clear();

    auto check_rep = [](const std::vector<Replica::Descriptor>& reps,
                        uint64_t len, std::optional<int> proto,
                        bool legacy_forced = false) {
        return detail::ValidateAllocatedWriteReplicas(
            reps, len, [proto](const std::string&) { return proto; },
            legacy_forced);
    };
    EXPECT_EQ(check_rep({}, 16, 2), ErrorCode::INVALID_REPLICA);
    EXPECT_EQ(check_rep({disk_rep}, 16, 2), ErrorCode::INVALID_REPLICA);
    EXPECT_EQ(check_rep({tcp_rep}, 32, 2), ErrorCode::INVALID_REPLICA);
    EXPECT_EQ(check_rep({empty_ep_rep}, 16, 2), ErrorCode::INVALID_REPLICA);
    EXPECT_EQ(check_rep({tcp_rep}, 16, 1), ErrorCode::NOT_SUPPORTED);
    EXPECT_EQ(check_rep({tcp_rep}, 16, std::nullopt), ErrorCode::NOT_SUPPORTED);
    EXPECT_EQ(check_rep({tcp_rep}, 16, 2, true), ErrorCode::NOT_SUPPORTED);
    EXPECT_EQ(check_rep({tcp_rep}, 16, 2), ErrorCode::OK);
}

TEST(PiecePutValidationTest, AbortedPieceWriteFenceExpiresAndBoundsEntries) {
    AbortedPieceWriteFence fence;
    const auto t0 = std::chrono::system_clock::now();

    // Already-expired records are ignored.
    fence.Record("default", "k-stale", "w-stale", ErrorCode::LEASE_EXPIRED, t0,
                 t0);
    EXPECT_EQ(fence.Find("default", "k-stale", "w-stale", t0), std::nullopt);

    fence.Record("default", "k0", "w0", ErrorCode::INVALID_VERSION,
                 t0 + std::chrono::seconds(5), t0);
    EXPECT_EQ(fence.Find("default", "k0", "w0", t0 + std::chrono::seconds(4)),
              std::optional<ErrorCode>(ErrorCode::INVALID_VERSION));
    EXPECT_EQ(fence.Find("default", "k0", "w0", t0 + std::chrono::seconds(6)),
              std::nullopt);

    // A longer-lived entry ahead in the same shard does not block Prune() from
    // expiring shorter-lived entries behind it.
    fence.Record("default", "k-mix", "w-live", ErrorCode::INVALID_VERSION,
                 t0 + std::chrono::seconds(20), t0);
    constexpr size_t kExpiredCount = 24;
    for (size_t i = 0; i < kExpiredCount; ++i) {
        fence.Record("default", "k-mix", "w-exp-" + std::to_string(i),
                     ErrorCode::LEASE_EXPIRED, t0 + std::chrono::seconds(5),
                     t0);
    }
    fence.Prune(t0 + std::chrono::seconds(6));
    EXPECT_EQ(
        fence.Find("default", "k-mix", "w-exp-0", t0 + std::chrono::seconds(6)),
        std::nullopt);
    EXPECT_EQ(
        fence.Find("default", "k-mix", "w-live", t0 + std::chrono::seconds(6)),
        std::optional<ErrorCode>(ErrorCode::INVALID_VERSION));
    fence.Prune(t0 + std::chrono::seconds(21));
    EXPECT_EQ(
        fence.Find("default", "k-mix", "w-live", t0 + std::chrono::seconds(21)),
        std::nullopt);

    // Filling a single shard past capacity evicts older entries and accepts
    // fresh ones.
    for (size_t i = 0; i <= AbortedPieceWriteFence::kMaxEntriesPerShard; ++i) {
        fence.Record("default", "k-cap", "w-cap-" + std::to_string(i),
                     ErrorCode::INVALID_VERSION, t0 + std::chrono::seconds(60),
                     t0);
    }
    EXPECT_EQ(fence.Find("default", "k-cap", "w-cap-0", t0), std::nullopt);
    EXPECT_EQ(
        fence.Find("default", "k-cap",
                   "w-cap-" + std::to_string(
                                  AbortedPieceWriteFence::kMaxEntriesPerShard),
                   t0),
        std::optional<ErrorCode>(ErrorCode::INVALID_VERSION));
}

}  // namespace
}  // namespace mooncake::test
