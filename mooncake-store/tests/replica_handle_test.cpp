// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0

#include "replica_handle.h"

#include <gtest/gtest.h>

#include <chrono>
#include <string>
#include <thread>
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
    const std::string raw = EncodeReplicaHandle(key, {rep}, 60000);
    ASSERT_FALSE(raw.empty());

    const auto decoded = DecodeReplicaHandle(key, raw);
    ASSERT_TRUE(decoded.has_value());
    ASSERT_EQ(decoded->replicas.size(), 1u);
    EXPECT_FALSE(decoded->IsLeaseExpired());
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
    std::string raw = EncodeReplicaHandle(key, {rep}, 60000);
    ASSERT_GT(raw.size(), 20u);

    raw[16] ^= static_cast<char>(0xFF);
    EXPECT_FALSE(DecodeReplicaHandle(key, raw).has_value());
}

TEST(ReplicaHandleTest, RejectsKeyMismatch) {
    const auto rep =
        MakeMemoryReplica(2, 0x20000ULL, 65536, "10.0.0.2:21101", "rdma");
    const std::string raw = EncodeReplicaHandle("key_a", {rep}, 60000);
    ASSERT_FALSE(raw.empty());

    EXPECT_TRUE(DecodeReplicaHandle("key_a", raw).has_value());
    EXPECT_FALSE(DecodeReplicaHandle("key_b", raw).has_value());
}

TEST(ReplicaHandleTest, RejectsExpiredLease) {
    const std::string key = "key_ttl";
    const auto rep =
        MakeMemoryReplica(3, 0x30000ULL, 65536, "10.0.0.2:21101", "rdma");
    const std::string raw = EncodeReplicaHandle(key, {rep}, 5);
    ASSERT_FALSE(raw.empty());

    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    EXPECT_FALSE(DecodeReplicaHandle(key, raw).has_value());
}

TEST(ReplicaHandleTest, RejectsTruncatedBadMagicAndNonMemoryReplica) {
    EXPECT_FALSE(DecodeReplicaHandle("k", "").has_value());
    EXPECT_FALSE(DecodeReplicaHandle("k", "MCH1short").has_value());

    Replica::Descriptor disk_rep{};
    disk_rep.id = 9;
    disk_rep.descriptor_variant = DiskDescriptor{"/tmp/f", 4096};
    disk_rep.status = ReplicaStatus::COMPLETE;
    EXPECT_TRUE(EncodeReplicaHandle("k_disk", {disk_rep}, 60000).empty());
}

}  // namespace
}  // namespace mooncake::replica_handle
