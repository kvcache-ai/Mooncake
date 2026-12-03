#include "ha/snapshot/batch_oplog/batch_oplog_snapshot_publisher.h"

#include <utility>

#include "ha/kv/ha_kv_backend.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/snapshot_maintenance_lease.h"

namespace mooncake {
namespace {

ErrorCode ReadPointer(HaKvBackend& backend, const std::string& key,
                      std::string& value, bool& exists) {
    const ErrorCode err = backend.Get(key, value);
    if (err == ErrorCode::ETCD_KEY_NOT_EXIST) {
        value.clear();
        exists = false;
        return ErrorCode::OK;
    }
    if (err != ErrorCode::OK) {
        return err;
    }
    exists = true;
    return ErrorCode::OK;
}

}  // namespace

BatchOpLogSnapshotPublisher::BatchOpLogSnapshotPublisher(HaKvBackend& backend,
                                                         std::string cluster_id)
    : backend_(backend), cluster_id_(std::move(cluster_id)) {}

ErrorCode BatchOpLogSnapshotPublisher::Publish(
    const SnapshotMaintenanceLease& lease, std::string_view descriptor_json,
    std::optional<std::string>* expected_fallback) {
    if (!lease.IsHeld()) {
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    }
    return PublishImpl(lease.owner_token(), descriptor_json, lease,
                       expected_fallback);
}

ErrorCode BatchOpLogSnapshotPublisher::PublishImpl(
    std::string_view owner_token, std::string_view descriptor_json,
    const SnapshotMaintenanceLease& lease,  // 快照 maintenance 的 lease 锁
    std::optional<std::string>* expected_fallback) {
    if (owner_token.empty() || !lease.IsHeld() || !backend_.SupportsTxn() ||
        cluster_id_.empty()) {
        return ErrorCode::INVALID_PARAMS;
    }

    auto candidate = ha::DecodeBatchOpLogSnapshotDescriptor(descriptor_json);
    if (!candidate) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (candidate->snapshot_id !=
        std::to_string(candidate->last_included_batch_id) + "-" +
            std::string(owner_token)) {
        return ErrorCode::INVALID_PARAMS;
    }

    const std::string latest_key =
        ha::BuildBatchOpLogSnapshotLatestKey(cluster_id_);
    const std::string fallback_key =
        ha::BuildBatchOpLogSnapshotFallbackKey(cluster_id_);
    const std::string maintenance_key =  // 快照维护持有者的 maintenance_key
                                         // 避免多个 standby
                                         // 同时做快照的生成、发布快照和执行清理
        ha::BuildBatchOpLogSnapshotMaintenanceKey(cluster_id_);
    if (latest_key.empty() || fallback_key.empty() || maintenance_key.empty()) {
        return ErrorCode::INVALID_PARAMS;
    }

    // 读取两代的 snapshot key
    std::string latest;
    std::string fallback;
    bool latest_exists = false;
    bool fallback_exists = false;
    ErrorCode err = ReadPointer(backend_, latest_key, latest, latest_exists);
    if (err != ErrorCode::OK) {
        return err;
    }
    err = ReadPointer(backend_, fallback_key, fallback, fallback_exists);
    if (err != ErrorCode::OK) {
        return err;
    }
    bool fallback_valid = false;
    uint64_t fallback_batch_id = 0;
    if (fallback_exists) {
        auto decoded_fallback =
            ha::DecodeBatchOpLogSnapshotDescriptor(fallback);
        if (!decoded_fallback) {
            return ErrorCode::INTERNAL_ERROR;
        }
        fallback_valid = true;
        fallback_batch_id = decoded_fallback->last_included_batch_id;
    }

    bool latest_valid = false;
    uint64_t latest_batch_id = 0;
    if (latest_exists) {
        auto decoded_latest = ha::DecodeBatchOpLogSnapshotDescriptor(latest);
        if (decoded_latest) {
            latest_valid = true;
            latest_batch_id = decoded_latest->last_included_batch_id;
        }
    }
    if (latest_valid && candidate->last_included_batch_id <= latest_batch_id) {
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    }
    if (!latest_valid && fallback_valid &&
        candidate->last_included_batch_id <= fallback_batch_id) {
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    }

    // Re-check immediately before the fenced transaction. A keepalive can
    // stop while object metadata is being read; the compare remains the final
    // etcd-side fence.
    if (!lease.IsHeld()) {
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    }
    KvTxn txn;
    txn.compares.push_back({.key = maintenance_key,
                            .kind = KvCompareKind::kValueEquals,
                            .expected_value = std::string(owner_token)});
    txn.compares.push_back({.key = maintenance_key,
                            .kind = KvCompareKind::kCreateRevisionEquals,
                            .expected_value = "",
                            .expected_revision = lease.lock_create_revision()});
    txn.compares.push_back({.key = latest_key,
                            .kind = latest_exists
                                        ? KvCompareKind::kValueEquals
                                        : KvCompareKind::kKeyNotExists,
                            .expected_value = latest});
    txn.compares.push_back({.key = fallback_key,
                            .kind = fallback_exists
                                        ? KvCompareKind::kValueEquals
                                        : KvCompareKind::kKeyNotExists,
                            .expected_value = fallback});
    if (latest_valid) {
        txn.puts.push_back({.key = fallback_key, .value = latest});
    }
    txn.puts.push_back(
        {.key = latest_key, .value = std::string(descriptor_json)});
    err = backend_.Txn(txn);
    if (err == ErrorCode::OK && expected_fallback) {
        *expected_fallback =
            latest_valid
                ? std::optional<std::string>(latest)
                : (fallback_exists ? std::optional<std::string>(fallback)
                                   : std::nullopt);
    }
    return err;
}

}  // namespace mooncake
