#pragma once

#include <boost/multi_index/member.hpp>
#include <boost/multi_index/ordered_index.hpp>
#include <boost/multi_index_container.hpp>
#include <ylt/util/tl/expected.hpp>

#include <chrono>
#include <compare>
#include <cstdint>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "types.h"

namespace mooncake {

// schema_id identifies a checkpoint and a version of its opaque slot format.
// layer_offsets contains the start of each layer in bytes, in storage order.
struct StateLayout {
    std::string schema_id;
    uint64_t alignment_tokens = 0;
    uint64_t window_tokens = 0;
    uint64_t rollback_tokens = 0;
    std::vector<uint64_t> layer_offsets;
    uint64_t slot_bytes = 0;

    bool operator==(const StateLayout&) const = default;
};

struct StateKey {
    std::string prefix_content_hash;
    uint64_t aligned_length = 0;
    std::string schema_id;

    auto operator<=>(const StateKey&) const = default;
};

struct StateProbe {
    bool present = false;
    uint64_t window_tokens = 0;
};

// In-process presence directory for one tenant. The payload owner publishes
// only completed writes and invalidates entries when releasing their slots.
// A probe is a point-in-time observation and does not pin the payload.
class HybridStateRegistry {
   public:
    using Clock = std::chrono::steady_clock;

    explicit HybridStateRegistry(TenantId tenant_id = {})
        : tenant_id_(std::move(tenant_id)) {}

    const TenantId& tenant_id() const { return tenant_id_; }

    // Re-registering the same layout is safe. Schema IDs cannot be rebound.
    [[nodiscard]] tl::expected<void, ErrorCode> RegisterLayout(
        const StateLayout& layout);

    // No implicit TTL. A zero TTL expires immediately, including on refresh.
    [[nodiscard]] tl::expected<void, ErrorCode> Put(
        const StateKey& key, uint64_t payload_bytes,
        std::optional<Clock::duration> ttl = std::nullopt);

    [[nodiscard]] tl::expected<StateProbe, ErrorCode> Probe(
        const StateKey& key) const;
    bool Evict(const StateKey& key);

   private:
    struct Entry {
        StateKey key;
        Clock::time_point expires_at;
    };
    // One entry per key, also ordered by deadline so refresh and eviction
    // cannot leave stale timers behind. Writers reclaim expired entries.
    using Entries = boost::multi_index_container<
        Entry,
        boost::multi_index::indexed_by<
            boost::multi_index::ordered_unique<
                boost::multi_index::member<Entry, StateKey, &Entry::key>>,
            boost::multi_index::ordered_non_unique<boost::multi_index::member<
                Entry, Clock::time_point, &Entry::expires_at>>>>;

    const TenantId tenant_id_;
    mutable std::shared_mutex mutex_;  // Protects both layouts_ and entries_.
    std::unordered_map<std::string, StateLayout> layouts_;
    Entries entries_;
};

}  // namespace mooncake
