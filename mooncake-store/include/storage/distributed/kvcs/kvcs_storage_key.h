#pragma once

#include <charconv>
#include <optional>
#include <string>
#include <string_view>

#include "types.h"

namespace mooncake {

// Tenant IDs cannot start with '_', so versioned keys never alias a legacy
// tenant-scoped key. The provider adapter encodes both with the existing codec.
inline constexpr std::string_view kKvcsVersionedKeyPrefix = "_kvcs/";

inline std::string MakeKvcsStorageKey(std::string_view cluster_id,
                                      ViewVersionId view_version,
                                      uint64_t replica_id) {
    while (cluster_id.ends_with('/')) cluster_id.remove_suffix(1);
    std::string key(kKvcsVersionedKeyPrefix);
    key.append(cluster_id).append("/").append(std::to_string(view_version));
    key.append("/").append(std::to_string(replica_id));
    return key;
}

inline std::optional<uint64_t> KvcsStorageKeyReplicaId(std::string_view key) {
    if (!key.starts_with(kKvcsVersionedKeyPrefix)) return std::nullopt;
    key.remove_prefix(kKvcsVersionedKeyPrefix.size());
    const auto cluster_end = key.find('/');
    if (cluster_end == std::string_view::npos ||
        !IsValidClusterIdComponent(std::string(key.substr(0, cluster_end)))) {
        return std::nullopt;
    }
    key.remove_prefix(cluster_end + 1);
    const auto end = key.data() + key.size();
    ViewVersionId view_version = 0;
    const auto [slash, view_error] =
        std::from_chars(key.data(), end, view_version);
    if (view_error != std::errc{} || view_version <= 0 || slash == end ||
        *slash != '/') {
        return std::nullopt;
    }
    uint64_t replica_id = 0;
    const auto [id_end, id_error] = std::from_chars(slash + 1, end, replica_id);
    if (id_error != std::errc{} || id_end != end || replica_id == 0) {
        return std::nullopt;
    }
    return replica_id;
}

inline bool IsVersionedKvcsStorageKey(std::string_view key) {
    if (KvcsStorageKeyReplicaId(key).has_value()) return true;
    if (!key.starts_with(kKvcsVersionedKeyPrefix)) return false;

    // The earlier UUID format may still be referenced by replicas and
    // pending deletes when a deployment upgrades.
    key.remove_prefix(kKvcsVersionedKeyPrefix.size());
    const auto end = key.data() + key.size();
    uint64_t half = 0;
    const auto [dash, first_error] = std::from_chars(key.data(), end, half);
    if (first_error != std::errc{} || dash == end || *dash != '-') return false;
    const auto [second_end, second_error] =
        std::from_chars(dash + 1, end, half);
    return second_error == std::errc{} && second_end == end;
}

}  // namespace mooncake
