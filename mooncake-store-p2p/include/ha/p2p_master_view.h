#pragma once

#include <functional>
#include <string>
#include <string_view>

#include "common/types.h"
#include "ha/etcd_helper.h"
#ifdef STORE_USE_REDIS
#include "ha/redis_election_helper.h"
#endif

namespace mooncake {

std::string BuildP2PEtcdMasterViewKey(std::string_view cluster_id);

class P2PMasterView {
   public:
    virtual ~P2PMasterView() = default;

    virtual void elect_leader(const std::string& master_address,
                              ViewVersionId& version,
                              EtcdLeaseId& lease_id) = 0;
    virtual void keep_leader(EtcdLeaseId lease_id) = 0;
    virtual void cancel_keep_alive(EtcdLeaseId lease_id) = 0;
    virtual void set_should_elect(std::function<bool()> should_elect) {}
    // The etcd view currently inherits this no-op; it does not cancel a
    // blocking etcd election or watch.
    virtual void cancel_election() {}
    virtual ErrorCode release_leader() { return ErrorCode::OK; }
    virtual int get_leader_lease_ttl_seconds() const = 0;
    virtual ErrorCode get_master_view(std::string& master_address,
                                      ViewVersionId& version) = 0;
};

class P2PEtcdMasterView final : public P2PMasterView {
   public:
    explicit P2PEtcdMasterView(std::string_view cluster_id);

    ErrorCode connect(const std::string& etcd_endpoints);
    void elect_leader(const std::string& master_address, ViewVersionId& version,
                      EtcdLeaseId& lease_id) override;
    void keep_leader(EtcdLeaseId lease_id) override;
    void cancel_keep_alive(EtcdLeaseId lease_id) override;
    int get_leader_lease_ttl_seconds() const override;
    ErrorCode get_master_view(std::string& master_address,
                              ViewVersionId& version) override;

   private:
    std::string master_view_key_;
};

#ifdef STORE_USE_REDIS
class P2PRedisMasterView final : public P2PMasterView {
   public:
    P2PRedisMasterView(const std::string& cluster_id,
                       const std::string& redis_endpoint,
                       const std::string& password, int db_index,
                       int ttl_seconds, int heartbeat_interval_seconds,
                       const std::string& username = "",
                       const std::string& instance_id = "");

    ErrorCode connect();
    void elect_leader(const std::string& master_address, ViewVersionId& version,
                      EtcdLeaseId& lease_id) override;
    void keep_leader(EtcdLeaseId lease_id) override;
    void cancel_keep_alive(EtcdLeaseId lease_id) override;
    void set_should_elect(std::function<bool()> should_elect) override;
    void cancel_election() override;
    ErrorCode release_leader() override;
    int get_leader_lease_ttl_seconds() const override;
    ErrorCode get_master_view(std::string& master_address,
                              ViewVersionId& version) override;

   private:
    RedisElectionHelper redis_election_helper_;
    int ttl_seconds_;
};
#endif

}  // namespace mooncake
