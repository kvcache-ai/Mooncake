#include "ha/oplog/oplog_batch_storage.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <string_view>

#include <glog/logging.h>

#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_types.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
#include "metrics/ha_metrics.h"
#endif

namespace mooncake {

#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
MC_DEFINE_HISTOGRAM(
    ha_batch_record_batch_bytes, "ha_batch_record_batch_bytes",
    "Encoded bytes per durable batch-record batch",
    store::metrics::Histogram::BucketLayout::Pow2(/*min_shift=*/8,
                                                  /*bucket_count=*/8,
                                                  /*step_shift=*/2));
MC_DEFINE_HISTOGRAM(
    ha_batch_record_encode_latency_us, "ha_batch_record_encode_latency_us",
    "OpLog batch JSON encoding and checksum latency in microseconds",
    store::metrics::Histogram::BucketLayout::Explicit(
        {10, 50, 100, 500, 1000, 5000, 10000, 50000, 100000}));
MC_DEFINE_HISTOGRAM(
    ha_batch_record_decode_latency_us, "ha_batch_record_decode_latency_us",
    "Successful OpLog batch JSON decoding and validation latency in "
    "microseconds",
    store::metrics::Histogram::BucketLayout::Explicit(
        {10, 50, 100, 500, 1000, 5000, 10000, 50000, 100000}));
MC_DEFINE_HISTOGRAM(ha_batch_record_backend_txn_latency_us,
                    "ha_batch_record_backend_txn_latency_us",
                    "HA KV backend Txn attempt latency in microseconds",
                    store::metrics::Histogram::BucketLayout::Explicit(
                        {100, 500, 1000, 5000, 10000, 50000, 100000, 500000,
                         1000000}));
#endif

namespace {

bool SameBatchRecord(const OpLogBatchRecord& lhs, const OpLogBatchRecord& rhs) {
    if (lhs.schema_version != rhs.schema_version ||
        lhs.batch_id != rhs.batch_id || lhs.first_seq != rhs.first_seq ||
        lhs.last_seq != rhs.last_seq ||
        lhs.entries.size() != rhs.entries.size()) {
        return false;
    }
    for (size_t i = 0; i < lhs.entries.size(); ++i) {
        const auto& a = lhs.entries[i];
        const auto& b = rhs.entries[i];
        if (a.sequence_id != b.sequence_id || a.op_type != b.op_type ||
            a.tenant_id != b.tenant_id || a.object_key != b.object_key ||
            a.payload != b.payload) {
            return false;
        }
    }
    return true;
}

bool TryParseBatchIdFromKey(const std::string& key, uint64_t& batch_id) {
    const size_t slash = key.rfind('/');
    if (slash == std::string::npos || key.size() - slash - 1 != 20) {
        return false;
    }
    const std::string_view suffix(key.data() + slash + 1, 20);
    for (char c : suffix) {
        if (c < '0' || c > '9') {
            return false;
        }
    }
    auto result =
        std::from_chars(suffix.data(), suffix.data() + suffix.size(), batch_id);
    return result.ec == std::errc() &&
           result.ptr == suffix.data() + suffix.size();
}

bool TryParseProducerView(std::string_view value,
                          ViewVersionId& producer_view_version) {
    ViewVersionId parsed = 0;
    const auto result =
        std::from_chars(value.data(), value.data() + value.size(), parsed);
    if (result.ec != std::errc() || result.ptr != value.data() + value.size() ||
        parsed <= 0 || std::to_string(parsed) != value) {
        return false;
    }
    producer_view_version = parsed;
    return true;
}

bool IsAmbiguousTxnError(ErrorCode error) {
    return error == ErrorCode::ETCD_OPERATION_ERROR;
}

}  // namespace

OpLogBatchStorage::OpLogBatchStorage(std::string cluster_id,
                                     HaKvBackend& backend)
    : cluster_id_(std::move(cluster_id)), backend_(backend) {
    cluster_id_valid_ =
        NormalizeAndValidateClusterId(cluster_id_) && !cluster_id_.empty();
}

ErrorCode OpLogBatchStorage::InitDurablePrefix(DurablePrefix& prefix) {
    if (!IsValidClusterId()) {
        return ErrorCode::INVALID_PARAMS;
    }
    ErrorCode err = RejectLegacyLayout();
    if (err != ErrorCode::OK) {
        return err;
    }
    err = ReadDurablePrefix(prefix);
    if (err == ErrorCode::OK) {
        return ValidateDurablePrefixAtStartup(prefix);
    }
    if (err != ErrorCode::ETCD_KEY_NOT_EXIST) {
        return err;
    }
    if (!backend_.SupportsTxn()) {
        return ErrorCode::INVALID_PARAMS;
    }

    auto batch_range = BuildBatchRecordRange(cluster_id_, 0);
    std::vector<KvPair> existing_batches;
    err = backend_.Range(batch_range.begin_key, batch_range.end_key,
                         /*limit=*/1, existing_batches);
    if (err != ErrorCode::OK) {
        return err;
    }
    if (!existing_batches.empty()) {
        LOG(ERROR) << "Durable prefix is missing but OpLog batch records exist";
        return ErrorCode::INTERNAL_ERROR;
    }

    const std::string durable_key = BuildDurablePrefixKey(cluster_id_);
    DurablePrefix initial{.batch_id = 0, .last_seq = 0};
    KvTxn txn;
    txn.compares.push_back({.key = durable_key,
                            .kind = KvCompareKind::kKeyNotExists,
                            .expected_value = ""});
    txn.puts.push_back(
        {.key = durable_key, .value = EncodeDurablePrefix(initial)});
    const ErrorCode txn_err = backend_.Txn(txn);
    if (txn_err == ErrorCode::OK) {
        prefix = initial;
        return ErrorCode::OK;
    }
    if (txn_err != ErrorCode::ETCD_TRANSACTION_FAIL &&
        !IsAmbiguousTxnError(txn_err)) {
        return txn_err;
    }

    err = ReadDurablePrefix(prefix);
    if (err != ErrorCode::OK) {
        return IsAmbiguousTxnError(txn_err) &&
                       err == ErrorCode::ETCD_KEY_NOT_EXIST
                   ? txn_err
                   : err;
    }
    return ValidateDurablePrefixAtStartup(prefix);
}

ErrorCode OpLogBatchStorage::ReadDurablePrefix(DurablePrefix& prefix) {
    if (!IsValidClusterId()) {
        return ErrorCode::INVALID_PARAMS;
    }
    std::string value;
    const std::string key = BuildDurablePrefixKey(cluster_id_);
    ErrorCode err = backend_.Get(key, value);
    if (err != ErrorCode::OK) {
        return err;
    }
    std::string reason;
    if (!DecodeDurablePrefix(value, &prefix, &reason)) {
        LOG(ERROR) << "Failed to decode durable prefix: " << reason;
        return ErrorCode::INTERNAL_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode OpLogBatchStorage::ReadProducerView(
    ViewVersionId& producer_view_version) const {
    if (!IsValidClusterId()) {
        return ErrorCode::INVALID_PARAMS;
    }
    std::string value;
    ErrorCode err = backend_.Get(BuildProducerViewKey(cluster_id_), value);
    if (err != ErrorCode::OK) {
        return err;
    }
    if (!TryParseProducerView(value, producer_view_version)) {
        LOG(ERROR) << "Invalid producer view value: cluster=" << cluster_id_;
        return ErrorCode::INTERNAL_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode OpLogBatchStorage::ReadCompactionFloor(uint64_t& floor) const {
    if (!IsValidClusterId()) return ErrorCode::INVALID_PARAMS;
    std::string value;
    const auto err = backend_.Get(
        ha::BuildBatchOpLogSnapshotCompactionFloorKey(cluster_id_), value);
    if (err != ErrorCode::OK) return err;
    uint64_t parsed = 0;
    const auto result =
        std::from_chars(value.data(), value.data() + value.size(), parsed);
    if (result.ec != std::errc() || result.ptr != value.data() + value.size())
        return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
    floor = parsed;
    return ErrorCode::OK;
}

ErrorCode OpLogBatchStorage::ClaimProducerView(
    ViewVersionId producer_view_version) {
    if (!IsValidClusterId() || producer_view_version <= 0 ||
        !backend_.SupportsTxn()) {
        return ErrorCode::INVALID_PARAMS;
    }

    const std::string key = BuildProducerViewKey(cluster_id_);
    const std::string requested_value = std::to_string(producer_view_version);
    while (true) {
        std::string current_value;
        ErrorCode err = backend_.Get(key, current_value);
        if (err != ErrorCode::OK && err != ErrorCode::ETCD_KEY_NOT_EXIST) {
            return err;
        }

        const bool key_missing = err == ErrorCode::ETCD_KEY_NOT_EXIST;
        if (!key_missing) {
            ViewVersionId current_view = 0;
            if (!TryParseProducerView(current_value, current_view)) {
                LOG(ERROR) << "Invalid producer view value while claiming: "
                           << "cluster=" << cluster_id_;
                return ErrorCode::INTERNAL_ERROR;
            }
            if (current_view > producer_view_version) {
                LOG(WARNING)
                    << "Producer view claim fenced: cluster=" << cluster_id_
                    << ", requested=" << producer_view_version
                    << ", current=" << current_view;
                return ErrorCode::ETCD_TRANSACTION_FAIL;
            }
            if (current_view == producer_view_version) {
                return ErrorCode::OK;
            }
        }

        KvTxn txn;
        txn.compares.push_back(
            {.key = key,
             .kind = key_missing ? KvCompareKind::kKeyNotExists
                                 : KvCompareKind::kValueEquals,
             .expected_value = key_missing ? "" : current_value});
        txn.puts.push_back({.key = key, .value = requested_value});
        err = backend_.Txn(txn);
        if (err == ErrorCode::OK) {
            return ErrorCode::OK;
        }
        if (IsAmbiguousTxnError(err)) {
            ViewVersionId current_view = 0;
            ErrorCode read_err = ReadProducerView(current_view);
            if (read_err == ErrorCode::OK) {
                if (current_view == producer_view_version) {
                    return ErrorCode::OK;
                }
                if (current_view > producer_view_version) {
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
                }
            } else if (read_err != ErrorCode::ETCD_KEY_NOT_EXIST &&
                       !IsAmbiguousTxnError(read_err)) {
                return read_err;
            }
            return err;
        }
        if (err != ErrorCode::ETCD_TRANSACTION_FAIL) {
            return err;
        }
    }
}

ErrorCode OpLogBatchStorage::ValidateProducerView(
    ViewVersionId producer_view_version) const {
    if (!IsValidClusterId() || producer_view_version <= 0) {
        return ErrorCode::INVALID_PARAMS;
    }
    ViewVersionId current_view = 0;
    ErrorCode err = ReadProducerView(current_view);
    if (err != ErrorCode::OK) {
        return err;
    }
    if (current_view != producer_view_version) {
        LOG(WARNING) << "Producer view validation failed: cluster="
                     << cluster_id_ << ", expected=" << producer_view_version
                     << ", current=" << current_view;
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    }
    return ErrorCode::OK;
}

ErrorCode OpLogBatchStorage::ValidateDurablePrefixAtStartup(
    const DurablePrefix& prefix) {
    if ((prefix.batch_id == 0) != (prefix.last_seq == 0)) {
        LOG(ERROR) << "Durable prefix has inconsistent zero fields: cluster="
                   << cluster_id_ << ", batch_id=" << prefix.batch_id
                   << ", last_seq=" << prefix.last_seq;
        return ErrorCode::INTERNAL_ERROR;
    }
    if (prefix.batch_id == 0) {
        const auto range = BuildBatchRecordRange(cluster_id_, 0);
        std::vector<KvPair> batches;
        ErrorCode err =
            backend_.Range(range.begin_key, range.end_key, 1, batches);
        if (err != ErrorCode::OK) {
            return err;
        }
        if (!batches.empty()) {
            LOG(ERROR) << "Zero durable prefix has batch records: cluster="
                       << cluster_id_;
            return ErrorCode::INTERNAL_ERROR;
        }
        return ErrorCode::OK;
    }

    OpLogBatchRecord batch;
    ErrorCode err = ReadBatch(prefix.batch_id, batch);
    if (err == ErrorCode::ETCD_KEY_NOT_EXIST) {
        LOG(ERROR) << "Durable prefix terminal batch is missing: cluster="
                   << cluster_id_ << ", batch_id=" << prefix.batch_id;
        return ErrorCode::INTERNAL_ERROR;
    }
    if (err != ErrorCode::OK) {
        return err;
    }
    if (batch.last_seq != prefix.last_seq) {
        LOG(ERROR) << "Durable prefix last sequence does not match batch: "
                   << "cluster=" << cluster_id_
                   << ", batch_id=" << prefix.batch_id
                   << ", prefix_last_seq=" << prefix.last_seq
                   << ", batch_last_seq=" << batch.last_seq;
        return ErrorCode::INTERNAL_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode OpLogBatchStorage::WriteBatchAndAdvancePrefix(
    const OpLogBatchRecord& batch, const DurablePrefix& expected_prefix) {
    return WriteBatchAndAdvancePrefixImpl(batch, expected_prefix, nullptr);
}

ErrorCode OpLogBatchStorage::WriteBatchAndAdvancePrefix(
    const OpLogBatchRecord& batch, const DurablePrefix& expected_prefix,
    ViewVersionId producer_view_version) {
    if (producer_view_version <= 0) {
        return ErrorCode::INVALID_PARAMS;
    }
    return WriteBatchAndAdvancePrefixImpl(batch, expected_prefix,
                                          &producer_view_version);
}

ErrorCode OpLogBatchStorage::WriteBatchAndAdvancePrefixImpl(
    const OpLogBatchRecord& batch, const DurablePrefix& expected_prefix,
    const ViewVersionId* producer_view_version) {
    if (!IsValidClusterId()) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (!backend_.SupportsTxn()) {
        return ErrorCode::INVALID_PARAMS;
    }
    std::string reason;
    if (!ValidateOpLogBatchRecordShape(batch, &reason)) {
        LOG(ERROR) << "Invalid OpLog batch record: " << reason;
        return ErrorCode::INVALID_PARAMS;
    }
    if (expected_prefix.batch_id == UINT64_MAX ||
        expected_prefix.last_seq == UINT64_MAX) {
        return ErrorCode::INVALID_PARAMS;
    }
    const uint64_t expected_batch_id = expected_prefix.batch_id + 1;
    const uint64_t expected_first_seq = expected_prefix.last_seq + 1;
    if (batch.batch_id != expected_batch_id ||
        batch.first_seq != expected_first_seq) {
        LOG(ERROR) << "OpLog batch does not advance durable prefix "
                      "contiguously: expected_batch_id="
                   << expected_batch_id
                   << ", actual_batch_id=" << batch.batch_id
                   << ", expected_first_seq=" << expected_first_seq
                   << ", actual_first_seq=" << batch.first_seq;
        return ErrorCode::INVALID_PARAMS;
    }

    const std::string durable_key = BuildDurablePrefixKey(cluster_id_);
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
    const auto encode_started_at = std::chrono::steady_clock::now();
#endif
    const std::string encoded_batch = EncodeOpLogBatchRecord(batch);
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
    ha_batch_record_encode_latency_us.Observe(
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - encode_started_at)
            .count());
    ha_batch_record_batch_bytes.Observe(
        static_cast<int64_t>(encoded_batch.size()));
#endif
    KvTxn txn;
    if (producer_view_version != nullptr) {
        txn.compares.push_back(
            {.key = BuildProducerViewKey(cluster_id_),
             .kind = KvCompareKind::kValueEquals,
             .expected_value = std::to_string(*producer_view_version)});
    }
    const size_t durable_compare_index = txn.compares.size();
    txn.compares.push_back(
        {.key = durable_key,
         .kind = KvCompareKind::kValueEquals,
         .expected_value = EncodeDurablePrefix(expected_prefix)});
    txn.puts.push_back({.key = BuildBatchRecordKey(cluster_id_, batch.batch_id),
                        .value = encoded_batch});
    txn.puts.push_back({.key = durable_key,
                        .value = EncodeDurablePrefix({
                            .batch_id = batch.batch_id,
                            .last_seq = batch.last_seq,
                        })});
    auto execute_txn = [&] {
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
        const auto txn_started_at = std::chrono::steady_clock::now();
#endif
        const auto result = backend_.Txn(txn);
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
        ha_batch_record_backend_txn_latency_us.Observe(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - txn_started_at)
                .count());
#endif
        return result;
    };
    ErrorCode err = execute_txn();
    if (err == ErrorCode::ETCD_TRANSACTION_FAIL) {
        std::string raw_prefix;
        DurablePrefix decoded_prefix;
        if (backend_.Get(durable_key, raw_prefix) == ErrorCode::OK &&
            raw_prefix != txn.compares[durable_compare_index].expected_value &&
            DecodeDurablePrefix(raw_prefix, &decoded_prefix) &&
            decoded_prefix == expected_prefix) {
            txn.compares[durable_compare_index].expected_value = raw_prefix;
            err = execute_txn();
        }
    }
    if (err != ErrorCode::ETCD_TRANSACTION_FAIL && !IsAmbiguousTxnError(err)) {
        return err;
    }

    if (producer_view_version != nullptr) {
        ViewVersionId current_view = 0;
        ErrorCode view_err = ReadProducerView(current_view);
        if (view_err == ErrorCode::ETCD_KEY_NOT_EXIST ||
            (view_err == ErrorCode::OK &&
             current_view != *producer_view_version)) {
            return ErrorCode::ETCD_TRANSACTION_FAIL;
        }
        if (view_err != ErrorCode::OK) {
            return view_err;
        }
    }

    DurablePrefix current_prefix;
    if (ReadDurablePrefix(current_prefix) != ErrorCode::OK ||
        current_prefix != DurablePrefix{.batch_id = batch.batch_id,
                                        .last_seq = batch.last_seq}) {
        return err;
    }
    OpLogBatchRecord current_batch;
    if (ReadBatch(batch.batch_id, current_batch) != ErrorCode::OK ||
        !SameBatchRecord(batch, current_batch)) {
        return err;
    }
    return ErrorCode::OK;
}

ErrorCode OpLogBatchStorage::ReadBatch(uint64_t batch_id,
                                       OpLogBatchRecord& batch) {
    if (!IsValidClusterId()) {
        return ErrorCode::INVALID_PARAMS;
    }
    std::string value;
    ErrorCode err =
        backend_.Get(BuildBatchRecordKey(cluster_id_, batch_id), value);
    if (err != ErrorCode::OK) {
        return err;
    }
    std::string reason;
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
    const auto decode_started_at = std::chrono::steady_clock::now();
#endif
    if (!DecodeOpLogBatchRecord(value, &batch, &reason)) {
        LOG(ERROR) << "Failed to decode OpLog batch record: " << reason;
        return ErrorCode::INTERNAL_ERROR;
    }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
    ha_batch_record_decode_latency_us.Observe(
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - decode_started_at)
            .count());
#endif
    if (batch.batch_id != batch_id) {
        LOG(ERROR) << "OpLog batch id does not match key: requested="
                   << batch_id << ", payload=" << batch.batch_id;
        return ErrorCode::INTERNAL_ERROR;
    }
    return ErrorCode::OK;
}

ErrorCode OpLogBatchStorage::ReadBatchesAfter(
    uint64_t after_batch_id, size_t limit,
    std::vector<OpLogBatchRecord>& batches, bool serializable) {
    batches.clear();
    if (!IsValidClusterId()) {
        return ErrorCode::INVALID_PARAMS;
    }
    auto range = BuildBatchRecordRange(cluster_id_, after_batch_id);
    std::string begin_key = range.begin_key;
    do {
        std::vector<KvPair> kvs;
        const size_t remaining = limit == 0 ? 0 : limit - batches.size();
        ErrorCode err =
            serializable
                ? backend_.RangeSerializable(begin_key, range.end_key,
                                             remaining, kvs)
                : backend_.Range(begin_key, range.end_key, remaining, kvs);
        if (err != ErrorCode::OK) {
            return err;
        }
        for (const auto& kv : kvs) {
            uint64_t key_batch_id = 0;
            if (!TryParseBatchIdFromKey(kv.key, key_batch_id)) {
                continue;
            }
            OpLogBatchRecord batch;
            std::string reason;
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
            const auto decode_started_at = std::chrono::steady_clock::now();
#endif
            if (!DecodeOpLogBatchRecord(kv.value, &batch, &reason)) {
                LOG(ERROR) << "Failed to decode OpLog batch record at key="
                           << kv.key << ": " << reason;
                return ErrorCode::INTERNAL_ERROR;
            }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
            ha_batch_record_decode_latency_us.Observe(
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::steady_clock::now() - decode_started_at)
                    .count());
#endif
            if (batch.batch_id != key_batch_id) {
                LOG(ERROR) << "OpLog batch id does not match key at key="
                           << kv.key;
                return ErrorCode::INTERNAL_ERROR;
            }
            batches.push_back(std::move(batch));
        }
        if (limit == 0 || batches.size() >= limit || kvs.size() < remaining) {
            break;
        }
        begin_key = kvs.back().key + '\0';
    } while (begin_key < range.end_key);
    return ErrorCode::OK;
}

ErrorCode OpLogBatchStorage::FindOldestBatchId(
    std::optional<uint64_t>& batch_id) {
    batch_id.reset();
    if (!IsValidClusterId()) {
        return ErrorCode::INVALID_PARAMS;
    }

    const auto range = BuildBatchRecordRange(cluster_id_, 0);
    std::vector<KvPair> kvs;
    ErrorCode err = backend_.Range(range.begin_key, range.end_key, 1, kvs);
    if (err != ErrorCode::OK || kvs.empty()) {
        return err;
    }
    std::string expected_prefix = BuildBatchRecordKey(cluster_id_, 0);
    expected_prefix.resize(expected_prefix.size() - kOpLogBatchIdWidth);
    uint64_t parsed_batch_id = 0;
    if (kvs.front().key.size() != expected_prefix.size() + kOpLogBatchIdWidth ||
        kvs.front().key.compare(0, expected_prefix.size(), expected_prefix) !=
            0 ||
        !TryParseBatchIdFromKey(kvs.front().key, parsed_batch_id) ||
        parsed_batch_id == 0) {
        LOG(ERROR) << "Invalid oldest OpLog batch key: cluster=" << cluster_id_
                   << ", key=" << kvs.front().key;
        return ErrorCode::INTERNAL_ERROR;
    }
    batch_id = parsed_batch_id;
    return ErrorCode::OK;
}

ErrorCode OpLogBatchStorage::DeleteBatchesInRange(uint64_t first_id,
                                                  uint64_t last_id) {
    if (!IsValidClusterId() || first_id == 0 || first_id > last_id) {
        return ErrorCode::INVALID_PARAMS;
    }
    const auto end = BuildBatchRecordRange(cluster_id_, last_id);
    return backend_.DeleteRange(BuildBatchRecordKey(cluster_id_, first_id),
                                end.begin_key);
}

bool OpLogBatchStorage::IsValidClusterId() const { return cluster_id_valid_; }

ErrorCode OpLogBatchStorage::RejectLegacyLayout() const {
    const std::string root = "/oplog/" + cluster_id_ + "/";
    std::string ignored;
    ErrorCode err = backend_.Get(root + "latest", ignored);
    if (err == ErrorCode::OK) {
        LOG(ERROR) << "Legacy OpLog latest key exists for cluster="
                   << cluster_id_
                   << "; clear the legacy OpLog namespace before enabling "
                      "batch-record OpLog";
        return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
    }
    if (err != ErrorCode::ETCD_KEY_NOT_EXIST) {
        return err;
    }

    std::vector<KvPair> entries;
    err = backend_.Range(root + "00000000000000000000", root + ":",
                         /*limit=*/1, entries);
    if (err != ErrorCode::OK) {
        return err;
    }
    if (!entries.empty()) {
        LOG(ERROR) << "Legacy per-entry OpLog key exists for cluster="
                   << cluster_id_
                   << "; clear the legacy OpLog namespace before enabling "
                      "batch-record OpLog";
        return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
    }

    entries.clear();
    const std::string snapshot_prefix = root + "snapshot/";
    constexpr std::array<std::string_view, 4> kBatchSnapshotControlKeys{
        "latest", "fallback", "maintenance", "compaction_floor"};
    err = backend_.Range(snapshot_prefix, root + "snapshot0",
                         kBatchSnapshotControlKeys.size() + 1, entries);
    if (err != ErrorCode::OK) {
        return err;
    }
    for (const auto& entry : entries) {
        const std::string_view key(entry.key);
        const std::string_view suffix = key.substr(snapshot_prefix.size());
        if (std::find(kBatchSnapshotControlKeys.begin(),
                      kBatchSnapshotControlKeys.end(),
                      suffix) == kBatchSnapshotControlKeys.end()) {
            LOG(ERROR) << "Legacy OpLog snapshot sidecar exists for cluster="
                       << cluster_id_
                       << "; clear the legacy OpLog namespace before enabling "
                          "batch-record OpLog";
            return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
        }
    }
    return ErrorCode::OK;
}

}  // namespace mooncake
