#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "common/types.h"
#include "common/utils.h"

namespace mooncake {

/**
 * @brief Unsynchronized in-memory index for one P2P route shard.
 */
class P2PRouteTable final {
   private:
    using RouteMap = std::unordered_map<std::string, P2PRouteEntry, StringHash,
                                        std::equal_to<>>;

   public:
    struct MutationResult {
        bool created_key{false};
        bool removed_key{false};
    };

    struct CleanupResult {
        size_t removed_routes{0};
        size_t removed_key_count{0};
    };

    using Mutation = tl::expected<MutationResult, ErrorCode>;
    using PreWithdraw = std::function<ErrorCode()>;

    auto publish(std::string_view key, uint64_t object_size,
                 const P2PRouteLocation& location,
                 uint64_t max_client_per_key = 0) -> Mutation;

    auto withdraw(std::string_view key, const P2PRouteLocation& location)
        -> Mutation;
    auto withdraw(std::string_view key, const P2PRouteLocation& location,
                  const PreWithdraw& pre_withdraw) -> Mutation;

    bool route_exists(std::string_view key) const;
    std::optional<P2PRouteEntry> get_route(std::string_view key) const;
    std::vector<std::string> list_route_keys() const;
    size_t get_route_key_count() const;

    CleanupResult remove_location(const P2PRouteLocation& location);
    bool remove_key(std::string_view key);
    size_t clear();

   private:
    static size_t count_owner_clients_(const P2PRouteEntry& entry);
    void remove_reverse_index_(std::string_view key,
                               const P2PRouteLocation& location);
    void remove_all_reverse_indexes_(std::string_view key,
                                     const P2PRouteEntry& entry);

    RouteMap routes_;
    std::unordered_map<P2PRouteLocation, std::unordered_set<std::string_view>,
                       P2PRouteLocationHash>
        keys_by_location_;
};

}  // namespace mooncake
