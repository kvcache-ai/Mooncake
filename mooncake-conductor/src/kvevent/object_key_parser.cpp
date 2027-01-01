#include "conductor/kvevent/object_key_parser.h"

#include <charconv>
#include <optional>
#include <string_view>
#include <vector>

#include "ascii_string.h"
#include "integer_parser.h"

namespace mooncake::conductor::kvevent {
namespace {

bool IsHex(char value) {
    return (value >= '0' && value <= '9') || (value >= 'a' && value <= 'f') ||
           (value >= 'A' && value <= 'F');
}

std::vector<std::string_view> SplitAt(std::string_view value, char separator) {
    std::vector<std::string_view> parts;
    size_t begin = 0;
    while (begin <= value.size()) {
        const size_t end = value.find(separator, begin);
        if (end == std::string_view::npos) {
            parts.emplace_back(value.substr(begin));
            break;
        }
        parts.emplace_back(value.substr(begin, end - begin));
        begin = end + 1;
    }
    return parts;
}

std::string JoinParts(const std::vector<std::string_view>& parts, size_t begin,
                      size_t end) {
    std::string result;
    for (size_t index = begin; index < end; ++index) {
        if (!result.empty()) result.push_back('@');
        result.append(parts[index]);
    }
    return result;
}

std::optional<int64_t> TryParseNonNegativeInt64(std::string_view value) {
    // Reject leading '-' (including "-0"); TryParseInteger with default options
    // rejects leading '+', surrounding whitespace, and signed 64-bit overflow.
    if (value.empty() || value.front() == '-') {
        return std::nullopt;
    }
    return TryParseInteger<int64_t>(value);
}

std::optional<int64_t> TryParseDecimalLabel(std::string_view value,
                                            std::string_view label) {
    if (!value.starts_with(label)) {
        return std::nullopt;
    }
    return TryParseNonNegativeInt64(value.substr(label.size()));
}

std::optional<std::string_view> TryParseStringLabel(std::string_view value,
                                                    std::string_view label) {
    if (!value.starts_with(label) || value.size() <= label.size()) {
        return std::nullopt;
    }
    return value.substr(label.size());
}

bool IsHashText(std::string_view value) {
    if (value.size() < 16 || value.size() % 2 != 0) return false;
    for (char character : value) {
        if (!IsHex(character)) return false;
    }
    return true;
}

std::string_view StripOptionalHexPrefix(std::string_view value) {
    if (value.starts_with("0x") || value.starts_with("0X")) {
        value.remove_prefix(2);
    }
    return value;
}

bool IsVllmHashText(std::string_view value) {
    return IsHashText(StripOptionalHexPrefix(value));
}

std::string FillProjectedHash(std::string_view hash,
                              ParsedVllmObjectKey* result) {
    hash = StripOptionalHexPrefix(hash);
    if (!IsHashText(hash)) return "object key hash is not valid hex";
    // IsHashText has restricted the input to hex digits, where ASCII lowering
    // only touches A-F.
    result->full_hash = AsciiToLower(hash);
    result->prefix.value = 0;
    // The index projection is the low 64 bits of the digest, so only the last
    // sixteen hex digits contribute.
    const size_t offset = result->full_hash.size() - 16;
    for (size_t index = offset; index < offset + 16; ++index) {
        const char character = result->full_hash[index];
        const uint64_t nibble =
            character <= '9' ? static_cast<uint64_t>(character - '0')
                             : static_cast<uint64_t>(character - 'a' + 10);
        result->prefix.value = (result->prefix.value << 4) | nibble;
    }
    return "";
}

}  // namespace

std::string ParseSglangObjectKey(const std::string& object_key,
                                 ParsedSglangObjectKey* result) {
    if (result == nullptr) {
        return "result is null";
    }
    *result = {};
    constexpr size_t kSha256HexLength = 64;
    size_t hash_start = std::string::npos;
    for (size_t start = 0; start + kSha256HexLength <= object_key.size();
         ++start) {
        if (start != 0 && IsHex(object_key[start - 1])) {
            continue;
        }
        bool valid = true;
        for (size_t index = 0; index < kSha256HexLength; ++index) {
            if (!IsHex(object_key[start + index])) {
                valid = false;
                break;
            }
        }
        if (!valid || (start + kSha256HexLength < object_key.size() &&
                       IsHex(object_key[start + kSha256HexLength]))) {
            continue;
        }
        hash_start = start;
        break;
    }
    if (hash_start == std::string::npos) {
        return "SGLang object_key does not contain an isolated 64-hex hash";
    }

    const size_t hash_end = hash_start + kSha256HexLength;
    if (hash_start > 0 && object_key[hash_start - 1] != '_') {
        return "SGLang hash must be separated from its namespace by '_'";
    }
    if (hash_end < object_key.size() && object_key[hash_end] != '_') {
        return "SGLang hash must be followed by a component suffix";
    }

    // The scan above accepted only hex digits, so lowering touches A-F alone.
    result->full_hash = AsciiToLower(
        std::string_view(object_key).substr(hash_start, kSha256HexLength));
    result->namespace_prefix = object_key.substr(0, hash_start);
    if (!result->namespace_prefix.empty() &&
        result->namespace_prefix.back() == '_') {
        result->namespace_prefix.pop_back();
    }
    result->logical_key = object_key.substr(0, hash_end);
    result->component_suffix = object_key.substr(hash_end);

    // Base 16, so std::from_chars is used directly: TryParseInteger is
    // decimal-only and would also reject the trailing hex digits left unread.
    uint64_t projected = 0;
    const auto [end, error] = std::from_chars(
        result->full_hash.data(), result->full_hash.data() + 16, projected, 16);
    if (error != std::errc{} || end != result->full_hash.data() + 16) {
        return "failed to project SGLang hash";
    }
    result->prefix.value = projected;
    return "";
}

bool IsOrdinarySglangKvSuffix(std::string_view suffix) {
    // Exact ASCII match for ^(_[0-9]+)*(_{1,2}(k|v|mla))?$.
    size_t pos = 0;
    while (pos < suffix.size()) {
        if (suffix[pos] != '_') {
            return false;
        }
        ++pos;
        if (pos >= suffix.size()) {
            return false;
        }
        if (suffix[pos] >= '0' && suffix[pos] <= '9') {
            while (pos < suffix.size() && suffix[pos] >= '0' &&
                   suffix[pos] <= '9') {
                ++pos;
            }
            continue;
        }
        if (suffix[pos] == '_') {
            ++pos;
        }
        const std::string_view tail = suffix.substr(pos);
        return tail == "k" || tail == "v" || tail == "mla";
    }
    return true;
}

std::string ParseVllmObjectKey(const std::string& object_key,
                               ParsedVllmObjectKey* result) {
    if (result == nullptr) return "result is null";
    *result = {};
    const auto parts = SplitAt(object_key, '@');

    // Mooncake's hybrid layerwise object contains the whole stage-local
    // group. The final rank is a physical shard, not part of its hash.
    // Model prefixes may themselves contain '@', so locate the schema tag at
    // parts.size() - 5 (satisfying idx >= 1 && parts.size() == idx + 5).
    if (parts.size() >= 6 && !parts[0].empty()) {
        constexpr std::string_view kHybridPrefix = "mooncake_hybrid_v1:";
        const size_t idx = parts.size() - 5;
        if (parts[idx].starts_with(kHybridPrefix)) {
            const std::string_view digest =
                parts[idx].substr(kHybridPrefix.size());
            const auto group_id =
                TryParseDecimalLabel(parts[idx + 1], "group:");
            const auto block_tokens =
                TryParseDecimalLabel(parts[idx + 2], "block:");
            const auto rank_id = TryParseNonNegativeInt64(parts[idx + 4]);
            if (digest.size() == 64 && IsHashText(digest) &&
                group_id.has_value() && block_tokens.has_value() &&
                *block_tokens > 0 && IsVllmHashText(parts[idx + 3]) &&
                rank_id.has_value()) {
                result->format = VllmKeyFormat::kMooncakeHybridV1;
                result->logical_key = object_key;
                result->namespace_prefix = JoinParts(parts, 0, idx + 3);
                result->physical_model = JoinParts(parts, 0, idx);
                result->hybrid_schema_digest = AsciiToLower(digest);
                result->group_id = *group_id;
                result->block_tokens = *block_tokens;
                result->rank_id = *rank_id;
                return FillProjectedHash(parts[idx + 3], result);
            }
        }
    }

    // Current vLLM-Ascend layerwise GVA keys use a compact layout without
    // field labels: model@hash@head_or_tp_rank, or
    // model@group_id@hash@head_or_tp_rank for multi-group models.
    // Handle this before the labelled layouts.
    if (parts.size() == 3 || parts.size() == 4) {
        const size_t hash_index = parts.size() == 3 ? 1 : 2;
        const size_t rank_index = parts.size() - 1;
        const auto group_id = parts.size() == 4
                                  ? TryParseNonNegativeInt64(parts[1])
                                  : std::nullopt;
        const bool valid_group = parts.size() == 3 || group_id.has_value();
        const auto rank_id = TryParseNonNegativeInt64(parts[rank_index]);
        if (!parts[0].empty() && valid_group &&
            IsVllmHashText(parts[hash_index]) && rank_id.has_value()) {
            result->format = VllmKeyFormat::kCompactGva;
            result->logical_key = object_key;
            result->namespace_prefix = parts.size() == 3
                                           ? std::string(parts[0])
                                           : JoinParts(parts, 0, hash_index);
            result->physical_model = std::string(parts[0]);
            result->group_id = group_id;
            result->rank_id = *rank_id;
            return FillProjectedHash(parts[hash_index], result);
        }
    }

    if (parts.size() < 4) {
        return "vLLM object_key has too few fields";
    }

    // vLLM keys put the connector hash last.  Newer connectors may append
    // cache namespace metadata (group/cache_role/cache_family) before it;
    // consume those labels when present while retaining the older layout.
    if (parts.size() >= 6) {
        for (size_t index = 1; index < parts.size(); ++index) {
            const auto tp_rank = TryParseDecimalLabel(parts[index], "tp_rank:");
            if (!tp_rank) {
                continue;
            }
            const size_t hash_index = parts.size() - 1;
            if (index + 3 >= hash_index || parts[index - 1].empty() ||
                !TryParseDecimalLabel(parts[index + 1], "pcp") ||
                !TryParseDecimalLabel(parts[index + 2], "dcp") ||
                !TryParseDecimalLabel(parts[index + 3], "pp_rank:")) {
                continue;
            }
            size_t cursor = index + 4;
            std::optional<int64_t> group_id;
            if (cursor < hash_index) {
                if (auto parsed =
                        TryParseDecimalLabel(parts[cursor], "group:")) {
                    group_id = *parsed;
                    ++cursor;
                }
            }
            std::optional<std::string_view> cache_role;
            if (cursor < hash_index) {
                if (auto parsed =
                        TryParseStringLabel(parts[cursor], "cache_role:")) {
                    cache_role = *parsed;
                    ++cursor;
                }
            }
            std::optional<std::string_view> cache_family;
            if (cursor < hash_index) {
                if (auto parsed =
                        TryParseStringLabel(parts[cursor], "cache_family:")) {
                    cache_family = *parsed;
                    ++cursor;
                }
            }
            if (cursor != hash_index || !IsVllmHashText(parts[hash_index])) {
                continue;
            }
            result->format = VllmKeyFormat::kVllmLabelled;
            result->logical_key = object_key;
            result->namespace_prefix =
                index > 1 ? JoinParts(parts, 0, index - 1) : "";
            result->physical_model = std::string(parts[index - 1]);
            result->group_id = group_id;
            if (cache_role) result->cache_role = std::string(*cache_role);
            if (cache_family) result->cache_family = std::string(*cache_family);
            result->rank_id = *tp_rank;
            return FillProjectedHash(parts[hash_index], result);
        }
    }

    // Ascend model names can contain '@'. Locate DCP by the following head
    // rank and keep the entire prefix preceding the rank fields.
    for (size_t dcp = 1; dcp + 2 < parts.size(); ++dcp) {
        const auto head_or_tp_rank =
            TryParseDecimalLabel(parts[dcp + 1], "head_or_tp_rank:");
        if (!head_or_tp_rank) {
            continue;
        }
        // Match pcpN@dcpN, pcp:N@dcp:N or dcp:N. A malformed pcp:
        // field must not be consumed as part of the model name.
        const auto prev = parts[dcp - 1];
        const bool legacy = TryParseDecimalLabel(prev, "pcp").has_value();
        if (!TryParseDecimalLabel(parts[dcp], legacy ? "dcp" : "dcp:")) {
            continue;
        }
        const bool colon_pcp = TryParseDecimalLabel(prev, "pcp:").has_value();
        if (prev.starts_with("pcp:") && !colon_pcp) {
            continue;
        }
        const size_t prefix_end = legacy || colon_pcp ? dcp - 1 : dcp;
        if (prefix_end == 0 || parts[0].empty()) {
            continue;
        }

        const size_t final_part = parts.size() - 1;
        struct ParsedAscendTail {
            std::optional<int64_t> group_id;
            std::optional<std::string_view> cache_role;
            std::optional<std::string_view> cache_family;
            std::optional<int64_t> layer_id;
        };
        auto parse_layout = [&](size_t hash_index,
                                ParsedAscendTail* tail) -> bool {
            *tail = {};
            if (hash_index <= dcp + 1 || !IsVllmHashText(parts[hash_index])) {
                return false;
            }
            size_t cursor = dcp + 2;
            if (cursor < hash_index &&
                TryParseDecimalLabel(parts[cursor], "pp_rank:")) {
                ++cursor;
            }
            if (cursor < hash_index) {
                if (auto parsed =
                        TryParseDecimalLabel(parts[cursor], "group:")) {
                    tail->group_id = *parsed;
                    ++cursor;
                }
            }
            if (cursor < hash_index) {
                if (auto parsed =
                        TryParseStringLabel(parts[cursor], "cache_role:")) {
                    tail->cache_role = *parsed;
                    ++cursor;
                }
            }
            if (cursor < hash_index) {
                if (auto parsed =
                        TryParseStringLabel(parts[cursor], "cache_family:")) {
                    tail->cache_family = *parsed;
                    ++cursor;
                }
            }
            if (cursor < hash_index) {
                if (auto parsed =
                        TryParseDecimalLabel(parts[cursor], "layer_id:")) {
                    tail->layer_id = *parsed;
                    ++cursor;
                }
            }
            return cursor == hash_index;
        };

        ParsedAscendTail tail;
        size_t hash_index = final_part;
        if (!parse_layout(hash_index, &tail)) {
            // Older layerwise keys end in hash@N instead of layer_id:N@hash.
            const auto trailing_layer =
                TryParseNonNegativeInt64(parts[final_part]);
            if (!trailing_layer || !parse_layout(final_part - 1, &tail) ||
                tail.layer_id.has_value()) {
                continue;
            }
            tail.layer_id = *trailing_layer;
            --hash_index;
        }
        result->format = VllmKeyFormat::kAscendLabelled;
        result->logical_key = object_key;
        result->namespace_prefix = JoinParts(parts, 0, prefix_end);
        result->physical_model = result->namespace_prefix;
        result->group_id = tail.group_id;
        if (tail.cache_role) result->cache_role = std::string(*tail.cache_role);
        if (tail.cache_family) {
            result->cache_family = std::string(*tail.cache_family);
        }
        result->rank_id = *head_or_tp_rank;
        result->layer_id = tail.layer_id;
        return FillProjectedHash(parts[hash_index], result);
    }

    return "unrecognized vLLM/vLLM-Ascend object_key";
}

}  // namespace mooncake::conductor::kvevent
