#pragma once

#include <mutex>
#include <string>

#include "ha/common/redis/redis_cluster_client.h"
#include "ha/kv/ha_kv_backend.h"

namespace mooncake {

// Redis implementation of the OpLog KV contract. Logical `/oplog/{cluster}/...`
// keys are stored under one hash tag so a transaction stays on one slot.
// kCreateRevisionEquals is rejected until snapshot fencing is implemented.
class RedisHaKvBackend : public HaKvBackend {
   public:
    // The default is a fixed one-replica policy, not topology discovery or a
    // minimum ACK count. All writes, including the legacy methods, require
    // exactly this count; WAIT 1 returning 2 is an unknown outcome. Callers
    // supplying a policy must ensure it matches the deployment's membership.
    // Cluster mode validates the configured count against discovered
    // membership. A configured persistent profile requires the supplied
    // policy to require local AOF at Connect; explicit policies may strengthen
    // a memory profile but cannot weaken a persistent one. Configure HA
    // timeouts via the backend factory; direct callers can supply a timeout
    // policy.
    explicit RedisHaKvBackend(
        KvWriteDurabilityPolicy policy = {.replicas_required = 1})
        : write_policy_(policy) {}

    ErrorCode Connect(std::string connstring);
    KvWriteDurabilityPolicy GetWriteDurabilityPolicy() const override {
        return write_policy_;
    }

    bool RequiresNamespaceGate() const override { return true; }
    // expected_marker and expected_reset must be fresh observations (including
    // a resetting sentinel after lease expiry); initialized_marker must be a
    // new opaque incarnation. The reset gate check keeps a stale caller from
    // claiming after another owner published the same marker. Only OpLog keys
    // and its index are reset, never leadership.
    KvWriteResult ResetNamespace(
        std::string_view cluster_id,
        const NamespaceMarkerCompare& expected_marker,
        const NamespaceResetCompare& expected_reset,
        const std::string& initialized_marker) override;
    KvWriteResult ResetNamespace(std::string_view cluster_id,
                                 const NamespaceMarkerCompare& expected_marker,
                                 const NamespaceResetCompare& expected_reset,
                                 const std::string& initialized_marker,
                                 const CancelPredicate& cancelled) override;

    ErrorCode Get(std::string_view key, std::string& value) override;
    ErrorCode Put(std::string_view key, std::string_view value) override;
    KvWriteResult PutWithResult(std::string_view key,
                                std::string_view value) override;
    ErrorCode Range(std::string_view begin_key, std::string_view end_key,
                    size_t limit, std::vector<KvPair>& kvs) override;
    ErrorCode DeleteRange(std::string_view begin_key,
                          std::string_view end_key) override;
    KvWriteResult DeleteRangeWithResult(std::string_view begin_key,
                                        std::string_view end_key) override;
    bool SupportsTxn() const override;
    ErrorCode Txn(const KvTxn& txn) override;
    KvWriteResult TxnWithResult(const KvTxn& txn) override;

   private:
    ErrorCode EnsureConnectedLocked();
    KvWriteResult ExecuteWriteLocked(const std::vector<std::string>& command,
                                     const char* operation,
                                     const std::string& cluster_id);

    const KvWriteDurabilityPolicy write_policy_;
    std::mutex mu_;
    std::string connstring_;
    std::unique_ptr<ha::common::redis::RedisClusterClient> client_;
};

}  // namespace mooncake
