#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "conductor/prefixindex/cache_layout.h"
#include "conductor/zmq/event_type.h"

namespace mooncake::conductor::prefixindex {

// Producer-specific event assertions share the common CacheLayout
// representation used by the grouped matcher.
bool IsVllmFullAttentionKind(std::string_view kind);
bool IsVllmWindowKind(std::string_view kind);

// Ordinary contexts accept only the default full-prefix cache group.
std::string ValidateVllmGroup(std::optional<int64_t> group);
std::string ValidateVllmStoredAssertions(const zmq::VllmStoredEvent& event,
                                         const common::ServiceConfig& service);

// The caller resolves the group and medium before checking its layout.
std::string ValidateVllmGroupedStoredAssertions(
    const zmq::VllmStoredEvent& event, const common::ServiceConfig& service,
    const CacheLayout& layout, const CacheGroupLayout& group, StorageTier tier);

}  // namespace mooncake::conductor::prefixindex
