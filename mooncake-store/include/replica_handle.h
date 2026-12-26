// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "client_service.h"
#include "crc32c.h"
#include "replica.h"

namespace mooncake {

// Compact cross-process serializable fast-read handle ("MKH1") carrying a
// memory replica descriptor, validity deadline, tenant-scoped key hash,
// optional object checksum, and CRC32C integrity check. Enables
// zero-Master-RPC RDMA reads via batch_get_into_by_handles() with automatic
// fallback to Master on expiry, corruption, key/tenant/checksum mismatch, or
// RDMA error.
//
// Note: lease_deadline_epoch_ms is a client-side validity bound for
// write-once/pinned pools rather than a Master-held read lease; enable
// object checksums when payload reuse detection is required.
namespace replica_handle {

inline constexpr char kMagic[4] = {'M', 'K', 'H', '1'};
inline constexpr uint8_t kVersion = 1;
inline constexpr uint8_t kFlagHasChecksum = 0x01;
inline constexpr uint8_t kKnownFlagsMask = kFlagHasChecksum;
inline constexpr int64_t kDefaultLeaseTtlMs = 300000;
inline constexpr int64_t kMaxLeaseTtlMs = 86400000;  // 24h cap against overflow

struct __attribute__((packed)) HeaderV1 {
    char magic[4];
    uint8_t version;
    uint8_t flags;
    uint16_t ep_len;
    uint16_t proto_len;
    uint16_t reserved;
    uint64_t replica_id;
    uint64_t buffer_address;
    uint64_t size;
    int64_t lease_deadline_epoch_ms;
    uint64_t object_checksum;
    uint32_t key_hash;
};
static_assert(sizeof(HeaderV1) == 56, "HeaderV1 wire layout must be 56 bytes");

inline int64_t NowEpochMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

inline uint32_t ComputeScopedKeyHash(std::string_view tenant_id,
                                     std::string_view key) {
    Crc32c crc;
    crc.Extend(tenant_id.data(), tenant_id.size());
    const char sep = '\0';
    crc.Extend(&sep, 1);
    crc.Extend(key.data(), key.size());
    return crc.Final();
}

inline std::string EncodeReplicaHandle(
    std::string_view key, const std::vector<Replica::Descriptor>& replicas,
    int64_t lease_ttl_ms = kDefaultLeaseTtlMs, std::string_view tenant_id = {},
    std::optional<uint64_t> object_checksum = std::nullopt,
    int64_t now_ms = NowEpochMs()) {
    if (lease_ttl_ms <= 0) return {};
    const int64_t clamped_ttl_ms = std::min(lease_ttl_ms, kMaxLeaseTtlMs);
    if (now_ms > std::numeric_limits<int64_t>::max() - clamped_ttl_ms) {
        return {};
    }
    for (const auto& replica : replicas) {
        if (!replica.is_memory_replica()) continue;
        const auto& bd = replica.get_memory_descriptor().buffer_descriptor;
        const uint64_t addr = static_cast<uint64_t>(bd.buffer_address_);
        if (bd.transport_endpoint_.empty() || bd.protocol_.empty() ||
            bd.protocol_ == "cxl" || addr == 0 || bd.size_ == 0 ||
            addr > std::numeric_limits<uint64_t>::max() - bd.size_ ||
            bd.transport_endpoint_.size() > 65535 ||
            bd.protocol_.size() > 65535) {
            continue;
        }
        HeaderV1 hdr{};
        std::memcpy(hdr.magic, kMagic, 4);
        hdr.version = kVersion;
        hdr.flags = object_checksum.has_value() ? kFlagHasChecksum : 0;
        hdr.ep_len = static_cast<uint16_t>(bd.transport_endpoint_.size());
        hdr.proto_len = static_cast<uint16_t>(bd.protocol_.size());
        hdr.reserved = 0;
        hdr.replica_id = replica.id;
        hdr.buffer_address = addr;
        hdr.size = bd.size_;
        hdr.lease_deadline_epoch_ms = now_ms + clamped_ttl_ms;
        hdr.object_checksum = object_checksum.value_or(0);
        hdr.key_hash = ComputeScopedKeyHash(tenant_id, key);

        const size_t total_len =
            sizeof(HeaderV1) + hdr.ep_len + hdr.proto_len + sizeof(uint32_t);
        std::string out(total_len, '\0');
        char* p = out.data();
        std::memcpy(p, &hdr, sizeof(HeaderV1));
        p += sizeof(HeaderV1);
        std::memcpy(p, bd.transport_endpoint_.data(), hdr.ep_len);
        p += hdr.ep_len;
        std::memcpy(p, bd.protocol_.data(), hdr.proto_len);
        p += hdr.proto_len;
        const uint32_t crc =
            Crc32cValue(out.data(), total_len - sizeof(uint32_t));
        std::memcpy(p, &crc, sizeof(uint32_t));
        return out;
    }
    return {};
}

inline std::optional<QueryResult> DecodeReplicaHandle(
    std::string_view key, std::string_view raw_handle,
    std::string_view tenant_id = {}, int64_t now_ms = NowEpochMs()) {
    if (raw_handle.size() < sizeof(HeaderV1) + sizeof(uint32_t)) {
        return std::nullopt;
    }
    HeaderV1 hdr{};
    std::memcpy(&hdr, raw_handle.data(), sizeof(HeaderV1));
    if (std::memcmp(hdr.magic, kMagic, 4) != 0 || hdr.version != kVersion ||
        (hdr.flags & ~kKnownFlagsMask) != 0 || hdr.reserved != 0) {
        return std::nullopt;
    }
    const size_t expected_len =
        sizeof(HeaderV1) + hdr.ep_len + hdr.proto_len + sizeof(uint32_t);
    if (raw_handle.size() != expected_len || hdr.ep_len == 0 ||
        hdr.proto_len == 0 || hdr.buffer_address == 0 || hdr.size == 0 ||
        hdr.buffer_address > std::numeric_limits<uint64_t>::max() - hdr.size) {
        return std::nullopt;
    }
    uint32_t stored_crc = 0;
    std::memcpy(&stored_crc,
                raw_handle.data() + expected_len - sizeof(uint32_t),
                sizeof(uint32_t));
    const uint32_t calc_crc =
        Crc32cValue(raw_handle.data(), expected_len - sizeof(uint32_t));
    if (stored_crc != calc_crc) {
        return std::nullopt;
    }
    if (hdr.key_hash != ComputeScopedKeyHash(tenant_id, key)) {
        return std::nullopt;
    }
    if (hdr.lease_deadline_epoch_ms <= now_ms) {
        return std::nullopt;
    }
    const int64_t remaining_ms =
        std::min(hdr.lease_deadline_epoch_ms - now_ms, kMaxLeaseTtlMs);

    const char* p = raw_handle.data() + sizeof(HeaderV1);
    std::string ep(p, hdr.ep_len);
    std::string proto(p + hdr.ep_len, hdr.proto_len);
    if (proto == "cxl") {
        return std::nullopt;
    }

    MemoryDescriptor mem_desc{};
    mem_desc.buffer_descriptor.size_ = hdr.size;
    mem_desc.buffer_descriptor.buffer_address_ =
        static_cast<uintptr_t>(hdr.buffer_address);
    mem_desc.buffer_descriptor.protocol_ = std::move(proto);
    mem_desc.buffer_descriptor.transport_endpoint_ = std::move(ep);

    Replica::Descriptor desc{};
    desc.id = hdr.replica_id;
    desc.descriptor_variant = std::move(mem_desc);
    desc.status = ReplicaStatus::COMPLETE;

    std::vector<Replica::Descriptor> replicas;
    replicas.push_back(std::move(desc));
    std::optional<uint64_t> checksum = std::nullopt;
    if ((hdr.flags & kFlagHasChecksum) != 0) {
        const uint64_t val = hdr.object_checksum;
        checksum = val;
    }
    return QueryResult(std::move(replicas),
                       std::chrono::steady_clock::now() +
                           std::chrono::milliseconds(remaining_ms),
                       checksum);
}

}  // namespace replica_handle
}  // namespace mooncake
