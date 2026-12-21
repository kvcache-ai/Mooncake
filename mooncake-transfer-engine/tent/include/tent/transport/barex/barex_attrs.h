// Copyright 2025 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#pragma once

#include <arpa/inet.h>

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <limits>
#include <span>
#include <string>
#include <string_view>

namespace mooncake::tent::barex {

// A fixed stride lets both peers find a key without scanning the buffer's
// full MR list. Every SDK scatter entry also fits in its 32-bit length.
inline constexpr uint64_t kChunkBytes = 64ull << 20;

inline uint64_t chunkCount(uint64_t bytes) {
    return bytes ? 1 + (bytes - 1) / kChunkBytes : 0;
}

inline bool contains(uint64_t base, uint64_t size, uint64_t addr,
                     uint64_t len) {
    return size <= std::numeric_limits<uint64_t>::max() - base && len &&
           len <= size && addr >= base && addr - base <= size - len;
}

inline bool validIp(const std::string& ip) {
    in_addr addr{};
    return ip.find('\0') == ip.npos &&
           inet_pton(AF_INET, ip.c_str(), &addr) == 1 &&
           addr.s_addr != INADDR_ANY;
}

struct Peer {
    std::string ip;
    uint16_t port{};
    int nic{};
    uint32_t rkey{};

    bool sameEndpoint(const Peer& other) const {
        return port == other.port && nic == other.nic && ip == other.ip;
    }

    std::string encode() const {
        return ip + ":" + std::to_string(port) + ":" + std::to_string(nic) +
               ":" + std::to_string(rkey);
    }

    bool decode(std::string_view input) {
        auto next = [&]() {
            auto pos = input.find(':');
            auto field = input.substr(0, pos);
            input.remove_prefix(pos == input.npos ? input.size() : pos + 1);
            return field;
        };
        auto number = [](std::string_view field, auto& value) {
            if (field.empty()) return false;
            auto end = field.data() + field.size();
            auto result = std::from_chars(field.data(), end, value);
            return result.ec == std::errc{} && result.ptr == end;
        };
        ip = next();
        return validIp(ip) && number(next(), port) && port &&
               number(next(), nic) && nic >= 0 && number(input, rkey) && rkey;
    }
};

// Preserve the original single-MR encoding. Larger registrations append
// fixed-width hexadecimal keys for chunks 1..N. Older readers reject the
// suffix rather than accidentally using the first key for the whole range.
inline std::string encodeKeys(Peer peer, std::span<const uint32_t> keys) {
    if (keys.empty()) return {};
    peer.rkey = keys.front();
    auto encoded = peer.encode();
    if (keys.size() == 1) return encoded;
    encoded += ":v1:";
    for (uint32_t key : keys.subspan(1)) {
        for (int shift = 28; shift >= 0; shift -= 4)
            encoded += "0123456789abcdef"[(key >> shift) & 15];
    }
    return encoded;
}

// A view of the descriptor, valid only while the segment snapshot is pinned.
struct RemoteKeys {
    Peer peer;
    std::string_view extra;

    bool decode(std::string_view encoded, uint64_t bytes) {
        extra = {};
        if (!bytes) return false;
        if (bytes <= kChunkBytes) return peer.decode(encoded);
        const auto tail = (chunkCount(bytes) - 1) * 8;
        if (encoded.size() <= tail + 4) return false;
        const auto split = encoded.size() - tail - 4;
        if (encoded.substr(split, 4) != ":v1:" ||
            !peer.decode(encoded.substr(0, split)))
            return false;
        extra = encoded.substr(split + 4);
        return true;
    }

    uint32_t key(uint64_t index) const {
        if (!index) return peer.rkey;
        if (index > extra.size() / 8) return 0;
        const auto* p = extra.data() + (index - 1) * 8;
        uint32_t value = 0;
        const auto res = std::from_chars(p, p + 8, value, 16);
        return res.ec == std::errc{} && res.ptr == p + 8 ? value : 0;
    }
};

// Offsets are relative to independently registered buffers. The next local
// and remote boundaries need not coincide. Nothing is posted during planning.
template <class Emit>
bool planSpans(std::span<const uint32_t> local, const RemoteKeys& remote,
               uint64_t src, uint64_t dst, uint64_t bytes, Emit emit) {
    if (!bytes || src > UINT64_MAX - bytes || dst > UINT64_MAX - bytes)
        return false;
    for (uint64_t pos = 0; pos < bytes;) {
        const auto index = src / kChunkBytes;
        const auto rkey = remote.key(dst / kChunkBytes);
        if (index >= local.size() || !local[index] || !rkey) return false;
        const auto step =
            std::min({bytes - pos, kChunkBytes - src % kChunkBytes,
                      kChunkBytes - dst % kChunkBytes});
        emit(pos, static_cast<uint32_t>(step), local[index], rkey);
        pos += step;
        src += step;
        dst += step;
    }
    return true;
}

// Zero marks a released MR. Retain failed chunks for isolated cleanup and
// never retry a chunk already released by the SDK.
template <class Release>
bool releaseChunks(std::span<uint32_t> keys, Release release) {
    bool complete = true;
    for (size_t i = keys.size(); i-- > 0;) {
        if (!keys[i]) continue;
        if (release(i * kChunkBytes))
            keys[i] = 0;
        else
            complete = false;
    }
    return complete;
}

}  // namespace mooncake::tent::barex
