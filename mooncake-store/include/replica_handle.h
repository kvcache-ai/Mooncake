// Copyright 2026 KVCache.AI
// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <xxhash.h>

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
// serialized QueryResult: memory replica descriptor, Master-backed read-lease
// deadline (capped by Master default_kv_lease_ttl, default 10000 ms), 64-bit
// tenant-scoped key hash, optional object checksum, and CRC32C integrity check.
//
// Semantics match a normal QueryResult: Master protects the lease against
// eviction, Remove(force=false), and in-place Upsert; HA failover, writer
// restart, or UnmountSegment (which does not wait on read leases) behave
// identically to normal Get—enable MOONCAKE_STORE_CHECKSUM=1 to detect reuse.
namespace replica_handle {

inline constexpr char kMagic[4] = {'M', 'K', 'H', '1'};
inline constexpr uint8_t kVersion = 1;
inline constexpr uint8_t kFlagHasChecksum = 0x01;
inline constexpr uint8_t kKnownFlagsMask = kFlagHasChecksum;
inline constexpr uint16_t kHeaderV1Size = 64;
inline constexpr int64_t kDefaultLeaseTtlMs = 300000;
inline constexpr int64_t kMaxLeaseTtlMs = 86400000;  // 24h cap against overflow

namespace detail {

inline void WriteLE16(char* p, uint16_t v) {
    p[0] = static_cast<char>(v & 0xFFu);
    p[1] = static_cast<char>((v >> 8) & 0xFFu);
}

inline void WriteLE32(char* p, uint32_t v) {
    for (int i = 0; i < 4; ++i) {
        p[i] = static_cast<char>((v >> (i * 8)) & 0xFFu);
    }
}

inline void WriteLE64(char* p, uint64_t v) {
    for (int i = 0; i < 8; ++i) {
        p[i] = static_cast<char>((v >> (i * 8)) & 0xFFu);
    }
}

inline uint16_t ReadLE16(const char* p) {
    return static_cast<uint16_t>(static_cast<uint8_t>(p[0])) |
           (static_cast<uint16_t>(static_cast<uint8_t>(p[1])) << 8);
}

inline uint32_t ReadLE32(const char* p) {
    uint32_t v = 0;
    for (int i = 0; i < 4; ++i) {
        v |= static_cast<uint32_t>(static_cast<uint8_t>(p[i])) << (i * 8);
    }
    return v;
}

inline uint64_t ReadLE64(const char* p) {
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) {
        v |= static_cast<uint64_t>(static_cast<uint8_t>(p[i])) << (i * 8);
    }
    return v;
}

}  // namespace detail

inline int64_t NowEpochMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

// Compute 64-bit XXH64 over length-prefixed (tenant_id, key) to prevent
// cross-tenant and boundary collisions without heap allocation for typical
// keys.
inline uint64_t ComputeScopedKeyHash(std::string_view tenant_id,
                                     std::string_view key) {
    const size_t total = 8 + tenant_id.size() + key.size();
    char stack_buf[256];
    std::string heap_buf;
    char* dst = stack_buf;
    if (total > sizeof(stack_buf)) {
        heap_buf.resize(total);
        dst = heap_buf.data();
    }
    detail::WriteLE32(dst, static_cast<uint32_t>(tenant_id.size()));
    char* p = dst + 4;
    if (!tenant_id.empty()) {
        std::memcpy(p, tenant_id.data(), tenant_id.size());
        p += tenant_id.size();
    }
    detail::WriteLE32(p, static_cast<uint32_t>(key.size()));
    p += 4;
    if (!key.empty()) {
        std::memcpy(p, key.data(), key.size());
    }
    return XXH64(dst, total, 0);
}

// Conservative clock-skew margin subtracted from a Master-granted lease TTL.
// Returns 0 (forcing Master fallback) when the granted TTL is too short to
// absorb cross-host clock skew safely.
inline int64_t EffectiveLeaseTtlMs(int64_t master_granted_ttl_ms) {
    if (master_granted_ttl_ms <= 0) return 0;
    const int64_t clamped = std::min(master_granted_ttl_ms, kMaxLeaseTtlMs);
    const int64_t margin = std::clamp<int64_t>(clamped / 10, 1000, 5000);
    return clamped > margin ? (clamped - margin) : 0;
}

// Timed-out RDMA READs may still complete into the caller's buffer; never reuse
// the buffer for a Master fallback on TRANSFER_TIMEOUT.
inline bool ShouldFallbackToMasterOnHandleReadError(ErrorCode err) {
    return err != ErrorCode::TRANSFER_TIMEOUT;
}

// Wire layout (explicit little-endian, forward-compatible via header_size):
//   [0..3]   magic ("MKH1")
//   [4]      version (1)
//   [5]      flags (bit 0: has_checksum)
//   [6..7]   header_size (>= 64, allows additive fields in future versions)
//   [8..9]   ep_len
//   [10..11] proto_len
//   [12..15] reserved (0)
//   [16..23] replica_id
//   [24..31] buffer_address
//   [32..39] size
//   [40..47] lease_deadline_epoch_ms (signed int64_t)
//   [48..55] object_checksum
//   [56..63] key_hash (64-bit XXH64)
//   [header_size .. header_size+ep_len)           transport_endpoint
//   [header_size+ep_len .. +proto_len)            protocol
//   [end-4 .. end)                                CRC32C (LE)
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
        const uint16_t ep_len =
            static_cast<uint16_t>(bd.transport_endpoint_.size());
        const uint16_t proto_len = static_cast<uint16_t>(bd.protocol_.size());
        const size_t total_len =
            kHeaderV1Size + ep_len + proto_len + sizeof(uint32_t);
        std::string out(total_len, '\0');
        char* p = out.data();
        std::memcpy(p, kMagic, 4);
        p[4] = static_cast<char>(kVersion);
        p[5] = static_cast<char>(object_checksum.has_value() ? kFlagHasChecksum
                                                             : 0);
        detail::WriteLE16(p + 6, kHeaderV1Size);
        detail::WriteLE16(p + 8, ep_len);
        detail::WriteLE16(p + 10, proto_len);
        detail::WriteLE32(p + 12, 0);
        detail::WriteLE64(p + 16, replica.id);
        detail::WriteLE64(p + 24, addr);
        detail::WriteLE64(p + 32, bd.size_);
        detail::WriteLE64(p + 40,
                          static_cast<uint64_t>(now_ms + clamped_ttl_ms));
        detail::WriteLE64(p + 48, object_checksum.value_or(0));
        detail::WriteLE64(p + 56, ComputeScopedKeyHash(tenant_id, key));
        std::memcpy(p + kHeaderV1Size, bd.transport_endpoint_.data(), ep_len);
        std::memcpy(p + kHeaderV1Size + ep_len, bd.protocol_.data(), proto_len);
        const uint32_t crc =
            Crc32cValue(out.data(), total_len - sizeof(uint32_t));
        detail::WriteLE32(p + total_len - sizeof(uint32_t), crc);
        return out;
    }
    return {};
}

inline std::optional<QueryResult> DecodeReplicaHandle(
    std::string_view key, std::string_view raw_handle,
    std::string_view tenant_id = {}, int64_t now_ms = NowEpochMs()) {
    if (raw_handle.size() < kHeaderV1Size + sizeof(uint32_t)) {
        return std::nullopt;
    }
    const char* p = raw_handle.data();
    if (std::memcmp(p, kMagic, 4) != 0 ||
        static_cast<uint8_t>(p[4]) != kVersion) {
        return std::nullopt;
    }
    const uint8_t flags = static_cast<uint8_t>(p[5]);
    const uint16_t header_size = detail::ReadLE16(p + 6);
    const uint16_t ep_len = detail::ReadLE16(p + 8);
    const uint16_t proto_len = detail::ReadLE16(p + 10);
    const uint32_t reserved = detail::ReadLE32(p + 12);
    if ((flags & ~kKnownFlagsMask) != 0 || header_size < kHeaderV1Size ||
        reserved != 0 || ep_len == 0 || proto_len == 0) {
        return std::nullopt;
    }
    const size_t expected_len = static_cast<size_t>(header_size) + ep_len +
                                proto_len + sizeof(uint32_t);
    if (raw_handle.size() != expected_len) {
        return std::nullopt;
    }
    const uint32_t stored_crc =
        detail::ReadLE32(p + expected_len - sizeof(uint32_t));
    const uint32_t calc_crc = Crc32cValue(p, expected_len - sizeof(uint32_t));
    if (stored_crc != calc_crc) {
        return std::nullopt;
    }

    const uint64_t replica_id = detail::ReadLE64(p + 16);
    const uint64_t buffer_address = detail::ReadLE64(p + 24);
    const uint64_t size = detail::ReadLE64(p + 32);
    const int64_t deadline_ms = static_cast<int64_t>(detail::ReadLE64(p + 40));
    const uint64_t object_checksum = detail::ReadLE64(p + 48);
    const uint64_t key_hash = detail::ReadLE64(p + 56);

    if (buffer_address == 0 || size == 0 ||
        buffer_address > std::numeric_limits<uint64_t>::max() - size) {
        return std::nullopt;
    }
    if (key_hash != ComputeScopedKeyHash(tenant_id, key)) {
        return std::nullopt;
    }
    if (deadline_ms <= now_ms) {
        return std::nullopt;
    }
    const int64_t remaining_ms = std::min(deadline_ms - now_ms, kMaxLeaseTtlMs);

    const char* var = p + header_size;
    std::string ep(var, ep_len);
    std::string proto(var + ep_len, proto_len);
    if (proto == "cxl") {
        return std::nullopt;
    }

    MemoryDescriptor mem_desc{};
    mem_desc.buffer_descriptor.size_ = size;
    mem_desc.buffer_descriptor.buffer_address_ =
        static_cast<uintptr_t>(buffer_address);
    mem_desc.buffer_descriptor.protocol_ = std::move(proto);
    mem_desc.buffer_descriptor.transport_endpoint_ = std::move(ep);

    Replica::Descriptor desc{};
    desc.id = replica_id;
    desc.descriptor_variant = std::move(mem_desc);
    desc.status = ReplicaStatus::COMPLETE;

    std::vector<Replica::Descriptor> replicas;
    replicas.push_back(std::move(desc));
    std::optional<uint64_t> checksum = std::nullopt;
    if ((flags & kFlagHasChecksum) != 0) {
        checksum = object_checksum;
    }
    return QueryResult(std::move(replicas),
                       std::chrono::steady_clock::now() +
                           std::chrono::milliseconds(remaining_ms),
                       checksum);
}

}  // namespace replica_handle
}  // namespace mooncake
