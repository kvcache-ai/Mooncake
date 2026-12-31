#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "conductor/prefixindex/types.h"
#include "conductor/zmq/event_type.h"

namespace mooncake::conductor::kvevent {

std::string NormalizeExternalHashes(
    const std::vector<zmq::ExternalHash>& external_hashes,
    std::vector<prefixindex::ProjectedPrefix>* output);

struct ParsedSglangObjectKey {
    // The key prefix through the logical hash, excluding physical suffixes
    // such as _0_k/_0_v or _0_temporal.
    std::string logical_key;
    std::string full_hash;
    std::string namespace_prefix;
    std::string component_suffix;
    prefixindex::ProjectedPrefix prefix;
};

// Parse a SGLang Mooncake object key.  SGLang keys contain a complete
// lower/upper-case SHA-256 digest followed by an optional physical component
// suffix.  The projected hash is the first 64 bits of the digest, represented
// as an unsigned bit pattern.
std::string ParseSglangObjectKey(const std::string& object_key,
                                 ParsedSglangObjectKey* result);

// Compatibility parser for vLLM and vLLM-Ascend connector keys when a
// Mooncake publisher has been configured to forward only the raw key.
std::string ParseVllmObjectKey(const std::string& object_key,
                               ParsedSglangObjectKey* result);

enum class MemcacheKeyParseStatus {
    kOk,
    kIgnored,
    kError,
};

struct MemcacheKeyParseResult {
    MemcacheKeyParseStatus status = MemcacheKeyParseStatus::kError;
    ParsedSglangObjectKey parsed;
    std::string error;
};

// Parse a MemCache object key across vllm-ascend whole-block PoolKey,
// layerwise LayerPoolKey, MemCache layerwise GVA (with optional @layout:,
// @pcp_size:/@pcp_rank:, and @dcp_size:/@dcp_rank: suffixes), and legacy
// @pcp<N>@dcp<N> formats. Request-private @partial@ snapshot keys return
// kIgnored.
MemcacheKeyParseResult ParseMemcacheObjectKey(std::string_view object_key);

// Validates optional seq_hashes against a parsed MemCache object key prefix.
// Empty seq_hashes is permitted because MemCache may omit hashes for keys
// carrying CP/layout suffixes.
std::string ValidateMemcacheSeqHash(const std::vector<uint64_t>& seq_hashes,
                                    size_t key_index, size_t key_count,
                                    prefixindex::ProjectedPrefix prefix);

}  // namespace mooncake::conductor::kvevent
