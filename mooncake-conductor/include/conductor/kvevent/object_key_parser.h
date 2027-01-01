#pragma once

#include <cstdint>
#include <optional>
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

// Returns true when a SGLang Mooncake object key's component suffix belongs to
// an ordinary full-KV or MLA layout: empty string, numeric rank segments
// ("_0", "_0_1"), and an optional terminal "_k", "_v", or "_mla" (including
// SGLang's empty-rank double-underscore forms "__k", "__v", "__mla").
// Exact ASCII match for ^(_[0-9]+)*(_{1,2}(k|v|mla))?$.
bool IsOrdinarySglangKvSuffix(std::string_view suffix);

enum class VllmKeyFormat {
    kMooncakeHybridV1,
    kCompactGva,
    kVllmLabelled,
    kAscendLabelled,
};

struct ParsedVllmObjectKey {
    VllmKeyFormat format = VllmKeyFormat::kVllmLabelled;
    std::string logical_key;
    std::string full_hash;
    std::string namespace_prefix;
    prefixindex::ProjectedPrefix prefix;
    std::string physical_model;
    std::optional<std::string> hybrid_schema_digest;
    std::optional<int64_t> group_id;
    std::optional<int64_t> block_tokens;
    std::optional<std::string> cache_role;
    std::optional<std::string> cache_family;
    std::optional<int64_t> rank_id;
    std::optional<int64_t> layer_id;
};

// Structured parser for vLLM and vLLM-Ascend Mooncake Store object keys.
std::string ParseVllmObjectKey(const std::string& object_key,
                               ParsedVllmObjectKey* result);

}  // namespace mooncake::conductor::kvevent
