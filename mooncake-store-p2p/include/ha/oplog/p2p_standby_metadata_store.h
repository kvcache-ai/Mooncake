#pragma once

#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include <boost/functional/hash.hpp>
#include <ylt/reflection/user_reflect_macro.hpp>

#include "common/types.h"

namespace mooncake {

/// Client registration info stored in P2PStandbyMetadataStore.
struct P2PStandbyClientInfo {
    UUID client_id{0, 0};
    std::string ip_address;
    uint16_t rpc_port = 0;
    // Segments owned by this client.
    std::vector<P2PSegment> segments;

    YLT_REFL(P2PStandbyClientInfo, client_id, ip_address, rpc_port, segments);
};

struct P2PStandbyRouteEntry {
    uint64_t object_size{0};
    std::vector<P2PRouteLocation> locations;
    uint64_t last_sequence_id{0};

    bool operator==(const P2PStandbyRouteEntry&) const = default;
};
YLT_REFL(P2PStandbyRouteEntry, object_size, locations, last_sequence_id);

/** @brief P2P-only standby state for clients, segments and routes. */
class P2PStandbyMetadataStore final {
   public:
    bool publish_route(const std::string& key, const P2PRouteLocation& location,
                       uint64_t object_size, uint64_t sequence_id);
    void withdraw_route(const std::string& key,
                        const P2PRouteLocation& location);

    /// Register or update a client.
    void register_client(const UUID& client_id, const std::string& ip_address,
                         uint16_t rpc_port,
                         const std::vector<P2PSegment>& segments);

    /// Unregister a client.
    /// Also removes all replicas owned by this client from their objects
    /// (cascade delete).
    void unregister_client(const UUID& client_id);
    void mount_segment(const UUID& client_id, const P2PSegment& segment);
    void unmount_segment(const P2PRouteLocation& location);
    void remove_all_metadata();

    // ========================================================================
    // Export for Promotion
    // ========================================================================

    /// Export all metadata for promotion to Primary.
    /// This is used when Standby is promoted to Primary — the exported
    /// data is used to initialize a new P2PMasterService.
    struct ExportedMetadata {
        std::unordered_map<std::string, P2PStandbyRouteEntry> routes;
        std::unordered_map<UUID, P2PStandbyClientInfo, boost::hash<UUID>>
            clients;
    };

    ExportedMetadata export_metadata() const;
    void restore_metadata(ExportedMetadata metadata);

    std::vector<std::string> list_route_keys() const;
    std::vector<UUID> list_client_ids() const;
    std::optional<P2PStandbyClientInfo> get_client_info(
        const UUID& client_id) const;
    std::optional<P2PStandbyRouteEntry> get_route(const std::string& key) const;
    bool route_exists(const std::string& key) const;
    size_t get_route_key_count() const;
    void restore_route(const std::string& key,
                       const P2PStandbyRouteEntry& route);

    // ========================================================================
    // Query helpers
    // ========================================================================

    /// Get all routes. For testing/diagnostics only.
    std::unordered_map<std::string, P2PStandbyRouteEntry> get_routes() const;
    /// Get all clients. For testing/diagnostics only.
    std::unordered_map<UUID, P2PStandbyClientInfo, boost::hash<UUID>>
    get_clients() const;

   private:
    void remove_location_locked_(const P2PRouteLocation& location);

    std::unordered_map<std::string, P2PStandbyRouteEntry> routes_;
    std::unordered_map<UUID, P2PStandbyClientInfo, boost::hash<UUID>> clients_;

    mutable std::mutex mutex_;
};

}  // namespace mooncake
