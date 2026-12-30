#pragma once

#include <chrono>
#include <optional>
#include <string>
#include <vector>

#include "replica.h"
#include "types.h"

namespace mooncake {

/**
 * @brief Result of a query operation containing replica information and lease
 * timeout
 */
class QueryResult {
   public:
    /** @brief List of available replicas for the queried key */
    const std::vector<Replica::Descriptor> replicas;
    /** @brief Time point when the lease for this key expires */
    const std::chrono::steady_clock::time_point lease_timeout;
    /** @brief Optional full-object checksum */
    const std::optional<uint64_t> object_checksum;
    /** @brief Tenant scope the master resolved the query to, when the master
     * reports it; readers forward it to disk-replica verify requests */
    const std::optional<std::string> resolved_tenant_id;
    /** @brief Local cache state before fetching these replica descriptors. */
    const HotCachePutToken hot_cache_token;

    QueryResult(
        std::vector<Replica::Descriptor>&& replicas_param,
        std::chrono::steady_clock::time_point lease_timeout_param,
        std::optional<uint64_t> object_checksum_param = std::nullopt,
        std::optional<std::string> resolved_tenant_id_param = std::nullopt,
        HotCachePutToken hot_cache_token_param = {})
        : replicas(std::move(replicas_param)),
          lease_timeout(lease_timeout_param),
          object_checksum(object_checksum_param),
          resolved_tenant_id(std::move(resolved_tenant_id_param)),
          hot_cache_token(hot_cache_token_param) {}

    bool IsLeaseExpired() const {
        return std::chrono::steady_clock::now() >= lease_timeout;
    }

    bool IsLeaseExpired(std::chrono::steady_clock::time_point& now) const {
        return now >= lease_timeout;
    }
};

}  // namespace mooncake
