#include "conductor/prefixindex/layout_parser.h"

#include <string>

namespace mooncake::conductor::prefixindex {
namespace {

bool KindMatchesDeclared(std::string_view declared, std::string_view actual) {
    if (declared == actual) return true;
    if (IsVllmWindowKind(declared)) return IsVllmWindowKind(actual);
    if (IsVllmFullAttentionKind(declared))
        return IsVllmFullAttentionKind(actual);
    return false;
}

}  // namespace

bool IsVllmFullAttentionKind(std::string_view kind) {
    return kind == "full_attention" || kind == "mla_attention" ||
           kind == "sink_full_attention";
}

bool IsVllmWindowKind(std::string_view kind) {
    return kind == "sliding_window" || kind == "sliding_window_mla";
}

std::string ValidateVllmGroup(std::optional<int64_t> group) {
    if (group.has_value() && *group != 0) {
        return "only cache group zero is supported";
    }
    return "";
}

std::string ValidateVllmStoredAssertions(const zmq::VllmStoredEvent& event,
                                         const common::ServiceConfig& service) {
    if (event.block_size != service.block_size) {
        return "block_size mismatch: expected " +
               std::to_string(service.block_size) + ", got " +
               std::to_string(event.block_size);
    }
    if (event.lora_id.has_value()) {
        // Modern vLLM hashes the adapter name, but still publishes the legacy
        // numeric ID. It need not match an ID on another engine. ID-only
        // events cannot establish the name used by our query hash strategy.
        if (*event.lora_id <= 0) {
            return "lora_id must be positive when provided";
        }
        if (event.lora_name.value_or("").empty()) {
            return "lora_name is required when lora_id is provided";
        }
    }
    if (event.lora_name.value_or("") != service.lora_name) {
        return "lora_name conflicts with trusted registration";
    }
    if (std::string error = ValidateVllmGroup(event.group_idx);
        !error.empty()) {
        return error;
    }
    // MLA shares the full-attention prefix lifecycle. Static sink blocks are
    // separate from request blocks and do not participate in their events.
    if (event.kv_cache_spec_kind.has_value() &&
        !IsVllmFullAttentionKind(*event.kv_cache_spec_kind)) {
        return "unsupported kv_cache_spec_kind assertion: " +
               *event.kv_cache_spec_kind;
    }
    if (event.kv_cache_spec_sliding_window.has_value()) {
        return "sliding-window cache specs are not supported";
    }
    return "";
}

std::string ValidateVllmGroupedStoredAssertions(
    const zmq::VllmStoredEvent& event, const common::ServiceConfig& service,
    const CacheLayout& layout, const CacheGroupLayout& group,
    StorageTier tier) {
    if (group.trailing_blocks > 0 &&
        (group.window_tokens <= 0 ||
         group.trailing_blocks != RequiredWindowTrailingBlocks(
                                      group.window_tokens, group.block_tokens)))
        return "retained-page policy is not a native vLLM sliding window";
    if (event.block_size <= 0)
        return "placeholder event cannot prove cache residency";
    // Native vLLM also advertises fine-grained aliases for an existing dense
    // page. Keep their endpoint hashes; Query still accepts only complete
    // physical-group/alignment boundaries, never the partial alias itself.
    const bool dense_alias = tier == StorageTier::kDevice &&
                             group.match == MatchPolicy::kDense &&
                             event.block_size <= group.block_tokens &&
                             event.block_size % layout.hash_unit_tokens == 0;
    if (group.match != MatchPolicy::kCheckpoint &&
        event.block_size != group.block_tokens && !dense_alias)
        return "event block_size conflicts with group logical span";
    if (group.match == MatchPolicy::kCheckpoint &&
        (event.block_size > kMaxBlockTokens ||
         event.block_size % layout.hash_unit_tokens != 0))
        return "checkpoint block_size must align with producer hash unit";
    const auto lora_name = event.lora_name.value_or("");
    if (lora_name != service.lora_name ||
        (event.lora_id && (*event.lora_id <= 0 || lora_name.empty())))
        return "event LoRA conflicts with registration";
    if (event.kv_cache_spec_kind) {
        const auto& kind = *event.kv_cache_spec_kind;
        const bool accepted =
            !group.event_kind.empty()
                ? KindMatchesDeclared(group.event_kind, kind)
            : group.match == MatchPolicy::kCheckpoint ? kind == "mamba"
            : group.match == MatchPolicy::kWindow
                ? IsVllmWindowKind(kind)
                : IsVllmFullAttentionKind(kind);
        if (!accepted) return "event kind conflicts with group match policy";
    }
    if (event.kv_cache_spec_sliding_window &&
        (group.match != MatchPolicy::kWindow ||
         *event.kv_cache_spec_sliding_window != group.window_tokens))
        return "event window conflicts with layout";
    return "";
}

}  // namespace mooncake::conductor::prefixindex
