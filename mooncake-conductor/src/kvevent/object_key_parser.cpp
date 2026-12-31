#include "conductor/kvevent/object_key_parser.h"

#include <charconv>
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

bool HasLabel(std::string_view value, std::string_view label) {
    return value.starts_with(label) && value.size() > label.size();
}

bool IsNonNegativeDecimal(std::string_view value) {
    // Unsigned target, so a leading sign is rejected; the default options
    // reject surrounding whitespace and require the whole view to be consumed.
    return TryParseInteger<uint64_t>(value).has_value();
}

bool HasDecimalLabel(std::string_view value, std::string_view label) {
    return value.starts_with(label) &&
           IsNonNegativeDecimal(value.substr(label.size()));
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
                              ParsedSglangObjectKey* result) {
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

std::string ParseVllmObjectKey(const std::string& object_key,
                               ParsedSglangObjectKey* result) {
    if (result == nullptr) return "result is null";
    *result = {};
    const auto parts = SplitAt(object_key, '@');

    // Mooncake's hybrid layerwise object contains the whole stage-local
    // group. The final rank is a physical shard, not part of its hash.
    if (parts.size() == 6 && !parts[0].empty() &&
        parts[1].starts_with("mooncake_hybrid_v1:") &&
        parts[1].size() ==
            std::string_view("mooncake_hybrid_v1:").size() + 64 &&
        IsHashText(
            parts[1].substr(std::string_view("mooncake_hybrid_v1:").size())) &&
        HasDecimalLabel(parts[2], "group:") &&
        HasDecimalLabel(parts[3], "block:") &&
        TryParseInteger<uint64_t>(parts[3].substr(6)).value_or(0) > 0 &&
        IsVllmHashText(parts[4]) && IsNonNegativeDecimal(parts[5])) {
        result->logical_key = object_key;
        result->namespace_prefix = JoinParts(parts, 0, 4);
        return FillProjectedHash(parts[4], result);
    }

    // Current vLLM-Ascend layerwise GVA keys use a compact layout without
    // field labels: model@hash@head_or_tp_rank, or
    // model@group_id@hash@head_or_tp_rank for multi-group models.
    // Handle this before the labelled layouts, which have six or more parts.
    if (parts.size() == 3 || parts.size() == 4) {
        const size_t hash_index = parts.size() == 3 ? 1 : 2;
        const size_t rank_index = parts.size() - 1;
        const bool valid_group =
            parts.size() == 3 || IsNonNegativeDecimal(parts[1]);
        if (!parts[0].empty() && valid_group &&
            IsVllmHashText(parts[hash_index]) &&
            IsNonNegativeDecimal(parts[rank_index])) {
            result->logical_key = object_key;
            result->namespace_prefix = parts.size() == 3
                                           ? std::string(parts[0])
                                           : JoinParts(parts, 0, hash_index);
            return FillProjectedHash(parts[hash_index], result);
        }
    }

    if (parts.size() < 6) {
        return "vLLM object_key has too few fields";
    }

    // vLLM keys put the connector hash last.  Newer connectors may append
    // cache namespace metadata (group/cache_role/cache_family) before it;
    // consume those labels when present while retaining the older layout.
    for (size_t index = 1; index < parts.size(); ++index) {
        if (!HasDecimalLabel(parts[index], "tp_rank:")) {
            continue;
        }
        const size_t hash_index = parts.size() - 1;
        if (index + 3 >= hash_index ||
            !HasDecimalLabel(parts[index + 1], "pcp") ||
            !HasDecimalLabel(parts[index + 2], "dcp") ||
            !HasDecimalLabel(parts[index + 3], "pp_rank:")) {
            continue;
        }
        size_t cursor = index + 4;
        if (cursor < hash_index && HasDecimalLabel(parts[cursor], "group:")) {
            ++cursor;
        }
        if (cursor < hash_index && HasLabel(parts[cursor], "cache_role:")) {
            ++cursor;
        }
        if (cursor < hash_index && HasLabel(parts[cursor], "cache_family:")) {
            ++cursor;
        }
        if (cursor != hash_index || !IsVllmHashText(parts[hash_index])) {
            continue;
        }
        result->logical_key = object_key;
        result->namespace_prefix =
            index > 1 ? JoinParts(parts, 0, index - 1) : "";
        return FillProjectedHash(parts[hash_index], result);
    }

    // Ascend model names can contain '@'. Locate DCP by the following head
    // rank and keep the entire prefix preceding the rank fields.
    for (size_t dcp = 1; dcp + 2 < parts.size(); ++dcp) {
        if (!HasDecimalLabel(parts[dcp + 1], "head_or_tp_rank:")) {
            continue;
        }
        // Match pcpN@dcpN, pcp:N@dcp:N or dcp:N. A malformed pcp:
        // field must not be consumed as part of the model name.
        const auto prev = parts[dcp - 1];
        const bool legacy = HasDecimalLabel(prev, "pcp");
        if (!HasDecimalLabel(parts[dcp], legacy ? "dcp" : "dcp:")) {
            continue;
        }
        const bool colon_pcp = HasDecimalLabel(prev, "pcp:");
        if (prev.starts_with("pcp:") && !colon_pcp) {
            continue;
        }
        const size_t prefix_end = legacy || colon_pcp ? dcp - 1 : dcp;
        if (prefix_end == 0 || parts[0].empty()) {
            continue;
        }

        const size_t final_part = parts.size() - 1;
        auto matches_layout = [&](size_t hash_index) {
            if (hash_index <= dcp + 1 || !IsVllmHashText(parts[hash_index])) {
                return false;
            }
            size_t cursor = dcp + 2;
            if (cursor < hash_index &&
                HasDecimalLabel(parts[cursor], "pp_rank:")) {
                ++cursor;
            }
            if (cursor < hash_index &&
                HasDecimalLabel(parts[cursor], "group:")) {
                ++cursor;
            }
            if (cursor < hash_index && HasLabel(parts[cursor], "cache_role:")) {
                ++cursor;
            }
            if (cursor < hash_index &&
                HasLabel(parts[cursor], "cache_family:")) {
                ++cursor;
            }
            if (cursor < hash_index &&
                HasDecimalLabel(parts[cursor], "layer_id:")) {
                ++cursor;
            }
            return cursor == hash_index;
        };

        size_t hash_index = final_part;
        if (!matches_layout(hash_index)) {
            // Older layerwise keys end in hash@N instead of layer_id:N@hash.
            if (!IsNonNegativeDecimal(parts[final_part]) ||
                !matches_layout(final_part - 1)) {
                continue;
            }
            --hash_index;
        }
        result->logical_key = object_key;
        result->namespace_prefix = JoinParts(parts, 0, prefix_end);
        return FillProjectedHash(parts[hash_index], result);
    }

    return "unrecognized vLLM/vLLM-Ascend object_key";
}

MemcacheKeyParseResult ParseMemcacheObjectKey(std::string_view object_key) {
    if (object_key.empty()) {
        return {.status = MemcacheKeyParseStatus::kError,
                .parsed = {},
                .error = "MemCache object_key is empty"};
    }
    if (object_key.find("@partial@") != std::string_view::npos) {
        return {.status = MemcacheKeyParseStatus::kIgnored,
                .parsed = {},
                .error = ""};
    }

    const auto parts = SplitAt(object_key, '@');
    if (parts.empty() || parts[0].empty()) {
        return {.status = MemcacheKeyParseStatus::kError,
                .parsed = {},
                .error = "MemCache object_key missing model prefix"};
    }

    // 1. Current vllm-ascend whole-block PoolKey and LayerPoolKey:
    //    {model}[@pcp:<N>]@dcp:<N>@head_or_tp_rank:<N>[@pp_rank:<N>][@group:<N>]
    //    [@cache_role:<str>][@cache_family:<str>][@layer_id:<N>]@{hash}
    for (size_t index = 1; index < parts.size(); ++index) {
        if (!HasDecimalLabel(parts[index], "dcp:") ||
            index + 2 >= parts.size() ||
            !HasDecimalLabel(parts[index + 1], "head_or_tp_rank:")) {
            continue;
        }
        const auto prev = parts[index - 1];
        const bool colon_pcp = HasDecimalLabel(prev, "pcp:");
        if (HasDecimalLabel(prev, "pcp") ||
            (prev.starts_with("pcp:") && !colon_pcp)) {
            continue;
        }
        const size_t prefix_end = colon_pcp ? index - 1 : index;
        if (prefix_end == 0) {
            continue;
        }
        const size_t hash_index = parts.size() - 1;
        if (hash_index <= index + 1 || !IsVllmHashText(parts[hash_index])) {
            continue;
        }
        size_t cursor = index + 2;
        if (cursor < hash_index && HasDecimalLabel(parts[cursor], "pp_rank:")) {
            ++cursor;
        }
        if (cursor < hash_index && HasDecimalLabel(parts[cursor], "group:")) {
            ++cursor;
        }
        if (cursor < hash_index && HasLabel(parts[cursor], "cache_role:")) {
            ++cursor;
        }
        if (cursor < hash_index && HasLabel(parts[cursor], "cache_family:")) {
            ++cursor;
        }
        if (cursor < hash_index &&
            HasDecimalLabel(parts[cursor], "layer_id:")) {
            ++cursor;
        }
        if (cursor != hash_index) {
            continue;
        }
        ParsedSglangObjectKey parsed;
        parsed.logical_key = std::string(object_key);
        parsed.namespace_prefix = JoinParts(parts, 0, prefix_end);
        if (std::string err = FillProjectedHash(parts[hash_index], &parsed);
            !err.empty()) {
            return {.status = MemcacheKeyParseStatus::kError,
                    .parsed = {},
                    .error = std::move(err)};
        }
        return {.status = MemcacheKeyParseStatus::kOk,
                .parsed = std::move(parsed),
                .error = ""};
    }

    // 2. MemCache layerwise GVA:
    //    {model}[@{group}][@pp{pp}]@{hash}@{rank}
    //    with optional trailing @layout:<ns>, @pcp_size:<P>@pcp_rank:<p>,
    //    and @dcp_size:<D>@dcp_rank:<d>.
    {
        size_t end = parts.size();
        if (end >= 2 && HasDecimalLabel(parts[end - 2], "dcp_size:") &&
            HasDecimalLabel(parts[end - 1], "dcp_rank:") &&
            TryParseInteger<uint64_t>(parts[end - 2].substr(9)).value_or(0) >
                0) {
            end -= 2;
        }
        if (end >= 2 && HasDecimalLabel(parts[end - 2], "pcp_size:") &&
            HasDecimalLabel(parts[end - 1], "pcp_rank:") &&
            TryParseInteger<uint64_t>(parts[end - 2].substr(9)).value_or(0) >
                0) {
            end -= 2;
        }
        if (end >= 1 && HasLabel(parts[end - 1], "layout:")) {
            end -= 1;
        }

        if (end >= 3 && end <= 5) {
            const size_t hash_index = end - 2;
            const size_t rank_index = end - 1;
            const bool valid_middle =
                (end == 3) ||
                (end == 4 && (IsNonNegativeDecimal(parts[1]) ||
                              HasDecimalLabel(parts[1], "pp"))) ||
                (end == 5 && IsNonNegativeDecimal(parts[1]) &&
                 HasDecimalLabel(parts[2], "pp"));
            if (valid_middle && IsVllmHashText(parts[hash_index]) &&
                IsNonNegativeDecimal(parts[rank_index])) {
                ParsedSglangObjectKey parsed;
                parsed.logical_key = std::string(object_key);
                parsed.namespace_prefix = JoinParts(parts, 0, hash_index);
                if (std::string err =
                        FillProjectedHash(parts[hash_index], &parsed);
                    !err.empty()) {
                    return {.status = MemcacheKeyParseStatus::kError,
                            .parsed = {},
                            .error = std::move(err)};
                }
                return {.status = MemcacheKeyParseStatus::kOk,
                        .parsed = std::move(parsed),
                        .error = ""};
            }
        }
    }

    // 3. Legacy vLLM / vLLM-Ascend keys (@pcp<N>@dcp<N>@head_or_tp_rank:<N>,
    //    @tp_rank:<N>@pcp<N>@dcp<N>@pp_rank:<N>, etc.).
    ParsedSglangObjectKey fallback;
    if (std::string err =
            ParseVllmObjectKey(std::string(object_key), &fallback);
        err.empty()) {
        return {.status = MemcacheKeyParseStatus::kOk,
                .parsed = std::move(fallback),
                .error = ""};
    }

    return {.status = MemcacheKeyParseStatus::kError,
            .parsed = {},
            .error = "unrecognized MemCache object_key"};
}

std::string ValidateMemcacheSeqHash(const std::vector<uint64_t>& seq_hashes,
                                    size_t key_index, size_t key_count,
                                    prefixindex::ProjectedPrefix prefix) {
    if (seq_hashes.empty()) {
        return "";
    }
    if (seq_hashes.size() != key_count) {
        return "seq_hashes length conflicts with object_keys length";
    }
    if (seq_hashes[key_index] != prefix.value) {
        return "seq_hashes conflicts with MemCache object_key low64";
    }
    return "";
}

}  // namespace mooncake::conductor::kvevent
