#pragma once

#include <cstdint>
#include <string>

namespace mooncake {

// Publisher transport, identity, and fixed model context for the optional KV
// Events ZMQ socket (RFC #1527). One publisher serves one model/block-size/
// LoRA/DP context. Per-object fields such as tenant_id, parent_hash, and
// token_ids are not interpreted by the storage publisher.
struct KvEventConfig {
    bool enabled{false};
    // ZMQ PUB bind address, e.g. "tcp://0.0.0.0:5557".
    std::string bind_endpoint;
    // Identifies the cache owner stream (storage daemon / pool node).
    std::string backend_id;
    // Emit legacy vLLM/SGLang field names alongside RFC #1527 fields.
    bool emit_legacy_compat_fields{true};
    // Emit Mooncake object_key for consumers that match on store key format.
    bool emit_object_key{true};
    // Also publish `accessed` (client replica reads) and `lookup` (existence
    // queries) events, and add size_bytes to `stored`. Off by default so
    // existing subscribers see unchanged frames.
    bool emit_access_events{false};
    // Max pending events in the async publisher queue; oldest dropped when
    // full.
    uint32_t queue_capacity{65536};
    // Coalesce removals for at most this long, or until 64 events are queued.
    // Stored/cleared events and shutdown flush without waiting. Zero disables
    // the coalescing delay.
    uint32_t removal_batch_timeout_us{100};

    // Fixed publisher context supplied by the Master configuration.
    std::string model_name;
    // Retained for config compatibility. Published tenant_id comes from each
    // object operation so one publisher can preserve tenant isolation.
    std::string tenant_id{"default"};
    std::string additional_salt;
    // Empty means the base model.
    std::string lora_name;
    // Zero means unknown and is emitted as nil.
    uint32_t block_size{0};
    uint32_t dp_rank{0};
};

}  // namespace mooncake
