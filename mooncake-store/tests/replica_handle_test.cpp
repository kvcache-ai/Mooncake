// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "replica_handle.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>
#include <limits>
#include <string>
#include <vector>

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

TEST(ReplicaHandleTest, RejectsKeyAndTenantMismatch) {
    const auto rep =
        MakeMemoryReplica(2, 0x20000ULL, 65536, "10.0.0.2:21101", "rdma");
    const std::string raw = EncodeReplicaHandle("key_a", {rep}, 60000,
                                                "tenant_a", std::nullopt, 1000);
    ASSERT_FALSE(raw.empty());

    EXPECT_TRUE(
        DecodeReplicaHandle("key_a", raw, "tenant_a", 1001).has_value());
    EXPECT_FALSE(
        DecodeReplicaHandle("key_b", raw, "tenant_a", 1001).has_value());
    EXPECT_FALSE(
        DecodeReplicaHandle("key_a", raw, "tenant_b", 1001).has_value());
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
    HeaderV1 hdr{};
    std::memcpy(&hdr, raw.data(), sizeof(HeaderV1));
    hdr.lease_deadline_epoch_ms = std::numeric_limits<int64_t>::min();
    std::memcpy(raw.data(), &hdr, sizeof(HeaderV1));
    const uint32_t crc = Crc32cValue(raw.data(), raw.size() - sizeof(uint32_t));
    std::memcpy(raw.data() + raw.size() - sizeof(uint32_t), &crc,
                sizeof(uint32_t));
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

}  // namespace
}  // namespace mooncake::replica_handle
