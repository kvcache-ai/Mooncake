// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "replica_handle.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "master_service.h"
#include "real_client.h"
#include "test_server_helpers.h"

namespace mooncake::replica_handle {
namespace {

Replica::Descriptor MakeMemoryReplica(ReplicaID id, uintptr_t addr,
                                      uint64_t size,
                                      const std::string& endpoint,
                                      const std::string& protocol) {
    MemoryDescriptor mem_desc{};
    mem_desc.buffer_descriptor.size_ = size;
    mem_desc.buffer_descriptor.buffer_address_ = addr;
    mem_desc.buffer_descriptor.protocol_ = protocol;
    mem_desc.buffer_descriptor.transport_endpoint_ = endpoint;

    Replica::Descriptor desc{};
    desc.id = id;
    desc.descriptor_variant = std::move(mem_desc);
    desc.status = ReplicaStatus::COMPLETE;
    return desc;
}

TEST(ReplicaHandleTest, EncodeDecodeRoundTrip) {
    const std::string key = "aux/salt0/block_42";
    const auto rep = MakeMemoryReplica(77, 0x7f1234560000ULL, 262144,
                                       "10.0.0.1:21100", "rdma");
    const std::string raw =
        EncodeReplicaHandle(key, {rep}, 60000, "tenant_a", 0xdeadbeef1234ULL,
                            /*now_ms=*/1000000);
    ASSERT_FALSE(raw.empty());

    const auto decoded =
        DecodeReplicaHandle(key, raw, "tenant_a", /*now_ms=*/1001000);
    ASSERT_TRUE(decoded.has_value());
    ASSERT_EQ(decoded->replicas.size(), 1u);
    EXPECT_FALSE(decoded->IsLeaseExpired());
    ASSERT_TRUE(decoded->object_checksum.has_value());
    EXPECT_EQ(*decoded->object_checksum, 0xdeadbeef1234ULL);
    const auto& out = decoded->replicas[0];
    EXPECT_EQ(out.id, 77u);
    EXPECT_EQ(out.status, ReplicaStatus::COMPLETE);
    ASSERT_TRUE(out.is_memory_replica());
    const auto& bd = out.get_memory_descriptor().buffer_descriptor;
    EXPECT_EQ(bd.buffer_address_, 0x7f1234560000ULL);
    EXPECT_EQ(bd.size_, 262144u);
    EXPECT_EQ(bd.transport_endpoint_, "10.0.0.1:21100");
    EXPECT_EQ(bd.protocol_, "rdma");
}

TEST(ReplicaHandleTest, ForwardCompatLargerHeaderSize) {
    const std::string key = "k_fwd";
    const auto rep =
        MakeMemoryReplica(11, 0x100000ULL, 4096, "10.0.0.1:21100", "rdma");
    const std::string raw =
        EncodeReplicaHandle(key, {rep}, 60000, "t", std::nullopt, 1000);
    ASSERT_GT(raw.size(), kHeaderV1Size + sizeof(uint32_t));

    // Simulate a future writer that appends 8 extra header bytes.
    const uint16_t ext_header_size = kHeaderV1Size + 8;
    std::string ext;
    ext.append(raw.data(), kHeaderV1Size);
    ext.append(8, '\x5a');
    ext.append(raw.data() + kHeaderV1Size,
               raw.size() - kHeaderV1Size - sizeof(uint32_t));
    detail::WriteLE16(ext.data() + 6, ext_header_size);
    const uint32_t crc = Crc32cValue(ext.data(), ext.size());
    char crc_buf[4];
    detail::WriteLE32(crc_buf, crc);
    ext.append(crc_buf, 4);

    const auto decoded = DecodeReplicaHandle(key, ext, "t", 1001);
    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(decoded->replicas[0].id, 11u);
}

TEST(ReplicaHandleTest, RejectsCrc32cBitFlip) {
    const std::string key = "k_crc";
    const auto rep =
        MakeMemoryReplica(1, 0x10000ULL, 65536, "10.0.0.2:21101", "rdma");
    std::string raw =
        EncodeReplicaHandle(key, {rep}, 60000, "", std::nullopt, 1000);
    ASSERT_GT(raw.size(), 20u);

    raw[16] ^= static_cast<char>(0xFF);
    EXPECT_FALSE(DecodeReplicaHandle(key, raw, "", 1001).has_value());
}

TEST(ReplicaHandleTest, RejectsKeyAndTenantBoundaryMismatch) {
    const auto rep =
        MakeMemoryReplica(2, 0x20000ULL, 65536, "10.0.0.2:21101", "rdma");
    const std::string raw =
        EncodeReplicaHandle("c", {rep}, 60000, "ab", std::nullopt, 1000);
    ASSERT_FALSE(raw.empty());

    EXPECT_TRUE(DecodeReplicaHandle("c", raw, "ab", 1001).has_value());
    EXPECT_FALSE(DecodeReplicaHandle("bc", raw, "a", 1001).has_value());
    EXPECT_FALSE(DecodeReplicaHandle("d", raw, "ab", 1001).has_value());
    EXPECT_FALSE(DecodeReplicaHandle("c", raw, "xy", 1001).has_value());
}

TEST(ReplicaHandleTest, EffectiveLeaseTtlAppliesClockSkewMargin) {
    EXPECT_EQ(EffectiveLeaseTtlMs(0), 0);
    EXPECT_EQ(EffectiveLeaseTtlMs(-100), 0);
    EXPECT_EQ(EffectiveLeaseTtlMs(1000), 0);
    EXPECT_EQ(EffectiveLeaseTtlMs(5000), 4000);
    EXPECT_EQ(EffectiveLeaseTtlMs(300000), 295000);
}

TEST(ReplicaHandleTest, RejectsExpiredLeaseAndOverflow) {
    const std::string key = "key_ttl";
    const auto rep =
        MakeMemoryReplica(3, 0x30000ULL, 65536, "10.0.0.2:21101", "rdma");
    EXPECT_TRUE(
        EncodeReplicaHandle(key, {rep}, 0, "", std::nullopt, 1000).empty());
    EXPECT_TRUE(
        EncodeReplicaHandle(key, {rep}, -5, "", std::nullopt, 1000).empty());

    std::string raw =
        EncodeReplicaHandle(key, {rep}, 10, "", std::nullopt, 1000);
    ASSERT_FALSE(raw.empty());
    EXPECT_TRUE(DecodeReplicaHandle(key, raw, "", 1009).has_value());
    EXPECT_FALSE(DecodeReplicaHandle(key, raw, "", 1010).has_value());

    // Forge INT64_MIN deadline with valid CRC to verify no signed overflow UB.
    detail::WriteLE64(
        raw.data() + 40,
        static_cast<uint64_t>(std::numeric_limits<int64_t>::min()));
    const uint32_t crc = Crc32cValue(raw.data(), raw.size() - sizeof(uint32_t));
    detail::WriteLE32(raw.data() + raw.size() - sizeof(uint32_t), crc);
    EXPECT_FALSE(DecodeReplicaHandle(key, raw, "", 1000).has_value());
}

TEST(ReplicaHandleTest, RejectsInvalidAddressFlagsCxlAndNonMemoryReplica) {
    EXPECT_FALSE(DecodeReplicaHandle("k", "").has_value());
    EXPECT_FALSE(DecodeReplicaHandle("k", "MKH1short").has_value());

    const auto zero_addr =
        MakeMemoryReplica(4, 0, 4096, "10.0.0.2:21101", "rdma");
    EXPECT_TRUE(EncodeReplicaHandle("k", {zero_addr}, 60000).empty());

    const auto wrap_addr =
        MakeMemoryReplica(5, std::numeric_limits<uint64_t>::max() - 10, 4096,
                          "10.0.0.2:21101", "rdma");
    EXPECT_TRUE(EncodeReplicaHandle("k", {wrap_addr}, 60000).empty());

    const auto cxl_rep =
        MakeMemoryReplica(6, 0x40000ULL, 4096, "10.0.0.2:21101", "cxl");
    EXPECT_TRUE(EncodeReplicaHandle("k", {cxl_rep}, 60000).empty());

    Replica::Descriptor disk_rep{};
    disk_rep.id = 9;
    disk_rep.descriptor_variant = DiskDescriptor{"/tmp/f", 4096};
    disk_rep.status = ReplicaStatus::COMPLETE;
    EXPECT_TRUE(EncodeReplicaHandle("k_disk", {disk_rep}, 60000).empty());
}

TEST(ReplicaHandleTest, MasterBatchPutEndWithLeaseProtectsRemoveAndUpsert) {
    MasterServiceConfig cfg;
    cfg.default_kv_lease_ttl = 5000;
    MasterService master(cfg);

    const UUID client_id = generate_uuid();
    Segment seg;
    seg.id = generate_uuid();
    seg.name = "10.0.0.1:21100";
    seg.base = 0x10000000ULL;
    seg.size = 16 * 1024 * 1024;
    seg.te_endpoint = "10.0.0.1:21100";
    seg.protocol = "rdma";
    ASSERT_TRUE(master.MountSegment(seg, client_id).has_value());

    const TenantId tenant = TenantId::Default();
    ReplicateConfig rep_cfg;
    rep_cfg.replica_num = 1;

    // Put with authoritative Master read lease requested (capped at 5000 ms).
    const std::string leased_key = "leased_obj";
    auto start_res =
        master.PutStart(client_id, leased_key, tenant, 4096, rep_cfg);
    ASSERT_TRUE(start_res.has_value());

    ObjectMeta meta;
    meta.key = leased_key;
    meta.read_lease_ttl_ms = 300000;
    auto end_res = master.BatchPutEndWithLease(client_id, {meta}, tenant,
                                               ReplicaType::ALL);
    ASSERT_EQ(end_res.size(), 1u);
    ASSERT_TRUE(end_res[0].has_value());
    EXPECT_EQ(end_res[0].value(), 5000);

    // During the Master-granted read lease, non-force Remove MUST be rejected.
    auto rm_res = master.Remove(leased_key, tenant, /*force=*/false);
    ASSERT_FALSE(rm_res.has_value());
    EXPECT_EQ(rm_res.error(), ErrorCode::OBJECT_HAS_LEASE);

    // During the Master-granted read lease, Upsert MUST go out-of-place (new
    // buffer address), never overwriting the leased chunk in-place.
    const auto orig_addr = start_res.value()[0]
                               .get_memory_descriptor()
                               .buffer_descriptor.buffer_address_;
    auto upsert_res =
        master.UpsertStart(client_id, leased_key, tenant, 4096, rep_cfg);
    ASSERT_TRUE(upsert_res.has_value());
    ASSERT_FALSE(upsert_res.value().empty());
    EXPECT_NE(upsert_res.value()[0]
                  .get_memory_descriptor()
                  .buffer_descriptor.buffer_address_,
              orig_addr);
    ASSERT_TRUE(
        master.UpsertRevoke(client_id, leased_key, tenant, ReplicaType::ALL)
            .has_value());

    // Control: Put with read_lease_ttl_ms = 0 has no read lease and can be
    // removed immediately.
    const std::string unleased_key = "unleased_obj";
    ASSERT_TRUE(master.PutStart(client_id, unleased_key, tenant, 4096, rep_cfg)
                    .has_value());
    ObjectMeta unleased_meta;
    unleased_meta.key = unleased_key;
    auto end_unleased = master.BatchPutEndWithLease(client_id, {unleased_meta},
                                                    tenant, ReplicaType::ALL);
    ASSERT_EQ(end_unleased.size(), 1u);
    ASSERT_TRUE(end_unleased[0].has_value());
    EXPECT_EQ(end_unleased[0].value(), 0);
    EXPECT_TRUE(
        master.Remove(unleased_key, tenant, /*force=*/false).has_value());
}

TEST(ReplicaHandleTest, LongKeyAndTenantHashExceedingStackBuffer) {
    const std::string long_tenant(150, 't');
    const std::string long_key(200, 'k');
    const auto rep =
        MakeMemoryReplica(21, 0x50000ULL, 4096, "10.0.0.1:21100", "rdma");
    const std::string raw = EncodeReplicaHandle(long_key, {rep}, 60000,
                                                long_tenant, 0x1234ULL, 1000);
    ASSERT_FALSE(raw.empty());
    const auto decoded = DecodeReplicaHandle(long_key, raw, long_tenant, 1001);
    ASSERT_TRUE(decoded.has_value());
    EXPECT_EQ(decoded->replicas[0].id, 21u);
    EXPECT_FALSE(DecodeReplicaHandle(long_key + "x", raw, long_tenant, 1001)
                     .has_value());
}

TEST(ReplicaHandleTest, TimeoutClassificationDoesNotFallback) {
    EXPECT_FALSE(
        ShouldFallbackToMasterOnHandleReadError(ErrorCode::TRANSFER_TIMEOUT));
    EXPECT_TRUE(
        ShouldFallbackToMasterOnHandleReadError(ErrorCode::TRANSFER_FAIL));
    EXPECT_TRUE(
        ShouldFallbackToMasterOnHandleReadError(ErrorCode::CHECKSUM_MISMATCH));
}

TEST(ReplicaHandleTest,
     RealClientMixedFastFallbackStaleP2PLocalAndDuplicatePut) {
    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(
        InProcMasterConfigBuilder().set_default_kv_lease_ttl(10000).build()));

    auto client = RealClient::create();
    ASSERT_EQ(client->setup_real("127.0.0.1", master.metadata_url(),
                                 16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                                 master.master_address()),
              0);

    const size_t sz = 4096;
    std::vector<std::string> keys = {"rk0", "rk1", "rk2", "rk3"};
    std::vector<std::vector<char>> src(4, std::vector<char>(sz));
    std::vector<void*> src_ptrs(4);
    std::vector<size_t> sizes(4, sz);
    for (size_t i = 0; i < 4; ++i) {
        std::memset(src[i].data(), static_cast<int>('A' + i), sz);
        src_ptrs[i] = src[i].data();
    }

    auto [put_rc, handles] = client->batch_put_from_with_handles(
        keys, src_ptrs, sizes, ReplicateConfig{}, 60000);
    ASSERT_EQ(put_rc.size(), 4u);
    ASSERT_EQ(handles.size(), 4u);
    for (size_t i = 0; i < 4; ++i) {
        EXPECT_EQ(put_rc[i], 0);
        EXPECT_FALSE(handles[i].empty());
    }

    // Duplicate put (OBJECT_ALREADY_EXISTS) is idempotent (rc == 0) in
    // BatchPut and emits an empty handle since no new replica was written.
    auto [dup_rc, dup_handles] = client->batch_put_from_with_handles(
        {"rk0"}, {src_ptrs[0]}, {sz}, ReplicateConfig{}, 60000);
    ASSERT_EQ(dup_rc.size(), 1u);
    EXPECT_EQ(dup_rc[0], 0);
    EXPECT_TRUE(dup_handles[0].empty());

    // Mixed batch: valid + expired + wrong-key + empty handle.
    const auto dummy_rep = MakeMemoryReplica(
        99, 0x10000ULL, sz, client->client_->GetTransportEndpoint(), "tcp");
    const std::string expired_h = EncodeReplicaHandle(
        "rk1", {dummy_rep}, 10, client->client_->tenant_id(), std::nullopt, 1);
    std::vector<std::string> mixed_handles = {handles[0], expired_h, handles[0],
                                              ""};
    std::vector<std::vector<char>> dst(4, std::vector<char>(sz, 0));
    std::vector<void*> dst_ptrs = {dst[0].data(), dst[1].data(), dst[2].data(),
                                   dst[3].data()};
    auto get_rc =
        client->batch_get_into_by_handles(keys, mixed_handles, dst_ptrs, sizes);
    ASSERT_EQ(get_rc.size(), 4u);
    for (size_t i = 0; i < 4; ++i) {
        EXPECT_EQ(get_rc[i], static_cast<int64_t>(sz));
        EXPECT_EQ(std::memcmp(dst[i].data(), src[i].data(), sz), 0);
    }

    // Forged P2P local-endpoint handle with unmounted address MUST NOT SIGSEGV;
    // IsLocalEndpoint + IsAddressInMountedSegments rejects it to Master.
    const auto stale_local_rep =
        MakeMemoryReplica(100, 0xdeadbeef0000ULL, sz,
                          client->client_->GetTransportEndpoint(), "tcp");
    const std::string stale_local_h = EncodeReplicaHandle(
        "rk0", {stale_local_rep}, 60000, client->client_->tenant_id());
    ASSERT_FALSE(stale_local_h.empty());
    std::vector<char> stale_dst(sz, 0);
    auto stale_rc = client->batch_get_into_by_handles({"rk0"}, {stale_local_h},
                                                      {stale_dst.data()}, {sz});
    ASSERT_EQ(stale_rc.size(), 1u);
    EXPECT_EQ(stale_rc[0], static_cast<int64_t>(sz));
    EXPECT_EQ(std::memcmp(stale_dst.data(), src[0].data(), sz), 0);

    client->tearDownAll();
    master.Stop();
}

TEST(ReplicaHandleTest, RealClientChecksumMismatchFallsBackToMaster) {
    setenv("MOONCAKE_STORE_CHECKSUM", "1", 1);
    mooncake::testing::InProcMaster master;
    ASSERT_TRUE(master.Start(
        InProcMasterConfigBuilder().set_default_kv_lease_ttl(10000).build()));

    auto client = RealClient::create();
    ASSERT_EQ(client->setup_real("127.0.0.1", master.metadata_url(),
                                 16 * 1024 * 1024, 16 * 1024 * 1024, "tcp", "",
                                 master.master_address()),
              0);

    const size_t sz = 4096;
    std::vector<char> src(sz, 'Z');
    auto [put_rc, handles] = client->batch_put_from_with_handles(
        {"chk_k"}, {src.data()}, {sz}, ReplicateConfig{}, 60000);
    ASSERT_EQ(put_rc[0], 0);
    ASSERT_FALSE(handles[0].empty());

    // Tamper object_checksum in handle and recompute handle CRC32C so decode
    // succeeds with a wrong checksum, triggering CHECKSUM_MISMATCH -> fallback.
    std::string bad_chk_h = handles[0];
    const uint64_t orig_chk = detail::ReadLE64(bad_chk_h.data() + 48);
    detail::WriteLE64(bad_chk_h.data() + 48, orig_chk ^ 0xFFULL);
    const uint32_t crc =
        Crc32cValue(bad_chk_h.data(), bad_chk_h.size() - sizeof(uint32_t));
    detail::WriteLE32(bad_chk_h.data() + bad_chk_h.size() - sizeof(uint32_t),
                      crc);

    std::vector<char> dst(sz, 0);
    auto get_rc = client->batch_get_into_by_handles({"chk_k"}, {bad_chk_h},
                                                    {dst.data()}, {sz});
    ASSERT_EQ(get_rc.size(), 1u);
    EXPECT_EQ(get_rc[0], static_cast<int64_t>(sz));
    EXPECT_EQ(std::memcmp(dst.data(), src.data(), sz), 0);

    client->tearDownAll();
    master.Stop();
    unsetenv("MOONCAKE_STORE_CHECKSUM");
}

}  // namespace
}  // namespace mooncake::replica_handle
