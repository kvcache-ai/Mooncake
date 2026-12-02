#include <gtest/gtest.h>

#include <optional>
#include <string>
#include <vector>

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

    Client::PutItem item{"k", multi, {0, 16, "w1"}};
    EXPECT_EQ(item.Validate(), (tl::expected<uint64_t, ErrorCode>(16u)));
    auto oob = item;
    oob.target.offset = 8;
    EXPECT_EQ(oob.Validate().error(), ErrorCode::INVALID_PARAMS);

    const std::string long_id(kMaxPieceWriteIdLength + 1, 'x');
    auto overlong = item;
    overlong.target.write_id = long_id;
    EXPECT_EQ(overlong.Validate().error(), ErrorCode::INVALID_PARAMS);
    auto empty_key = item;
    empty_key.key.clear();
    EXPECT_EQ(empty_key.Validate().error(), ErrorCode::INVALID_PARAMS);

    Replica::Descriptor tcp_rep, disk_rep;
    tcp_rep.id = 1;
    tcp_rep.status = ReplicaStatus::PROCESSING;
    MemoryDescriptor mem;
    mem.buffer_descriptor.size_ = 16;
    mem.buffer_descriptor.protocol_ = "tcp";
    mem.buffer_descriptor.transport_endpoint_ = "127.0.0.1:9000";
    tcp_rep.descriptor_variant = mem;
    disk_rep.descriptor_variant = DiskDescriptor{};

    auto check_rep = [](const std::vector<Replica::Descriptor>& reps,
                        uint64_t len, std::optional<int> proto) {
        return detail::ValidateAllocatedWriteReplicas(
            reps, len, [proto](const std::string&) { return proto; });
    };
    EXPECT_EQ(check_rep({}, 16, 2), ErrorCode::INVALID_REPLICA);
    EXPECT_EQ(check_rep({disk_rep}, 16, 2), ErrorCode::INVALID_REPLICA);
    EXPECT_EQ(check_rep({tcp_rep}, 32, 2), ErrorCode::INVALID_REPLICA);
    EXPECT_EQ(check_rep({tcp_rep}, 16, 1), ErrorCode::NOT_SUPPORTED);
    EXPECT_EQ(check_rep({tcp_rep}, 16, std::nullopt), ErrorCode::NOT_SUPPORTED);
    EXPECT_EQ(check_rep({tcp_rep}, 16, 2), ErrorCode::OK);
}

}  // namespace
}  // namespace mooncake::test
