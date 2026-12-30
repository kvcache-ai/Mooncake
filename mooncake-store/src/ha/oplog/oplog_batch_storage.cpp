#include "ha/oplog/oplog_batch_storage.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <exception>
#include <limits>
#include <mutex>
#include <string_view>

#include <glog/logging.h>
#include <xxhash.h>

#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_types.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "random.h"
#include "thread_pool.h"
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
#include "ha_metric_manager.h"
#endif

namespace mooncake {
namespace {

constexpr size_t kMaxExternalIoWorkers = 16;
constexpr size_t kExternalPrefetchWindow = 16;

std::string BuildExternalBatchBodyKey(const std::string& cluster_id,
                                      uint64_t batch_id) {
    const uint64_t nonce =
        randomUniform<uint64_t>(0, std::numeric_limits<uint64_t>::max());
    char hex[17];
    std::snprintf(hex, sizeof(hex), "%016llx",
                  static_cast<unsigned long long>(nonce));
    return cluster_id + "/oplog_batches/" + FormatOpLogBatchId(batch_id) + "-" +
           hex + ".mcob";
}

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

bool IsRetryableCommitError(ErrorCode error) {
    return error == ErrorCode::ETCD_OPERATION_ERROR ||
           error == ErrorCode::ETCD_CTX_CANCELLED ||
           error == ErrorCode::PERSISTENT_FAIL;
}

}  // namespace

OpLogBatchStorage::OpLogBatchStorage(std::string cluster_id,
                                     HaKvBackend& backend,
                                     OpLogBatchEncoding batch_encoding)
    : cluster_id_(std::move(cluster_id)),
      backend_(backend),
      batch_encoding_(batch_encoding) {
    cluster_id_valid_ =
        NormalizeAndValidateClusterId(cluster_id_) && !cluster_id_.empty();
}

OpLogBatchStorage::OpLogBatchStorage(
    std::string cluster_id, HaKvBackend& backend,
    SnapshotObjectStore& external_body_store,
    std::optional<size_t> external_body_threshold_bytes,
    OpLogBatchEncoding batch_encoding)
    : cluster_id_(std::move(cluster_id)),
      backend_(backend),
      external_body_store_(&external_body_store),
      external_body_threshold_bytes_(external_body_threshold_bytes),
      batch_encoding_(batch_encoding) {
    cluster_id_valid_ =
        NormalizeAndValidateClusterId(cluster_id_) && !cluster_id_.empty();
}

OpLogBatchStorage::~OpLogBatchStorage() = default;

ThreadPool& OpLogBatchStorage::EnsureIoPool() {
    std::call_once(io_pool_once_, [this] {
        io_pool_ = std::make_unique<ThreadPool>(kMaxExternalIoWorkers);
    });
    return *io_pool_;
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

ErrorCode OpLogBatchStorage::ValidateBatchAdvance(
    const OpLogBatchRecord& batch, const DurablePrefix& expected_prefix,
    std::optional<ViewVersionId> producer_view_version) const {
    if (!IsValidClusterId() || !backend_.SupportsTxn()) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (producer_view_version.has_value() && *producer_view_version <= 0) {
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
    return ErrorCode::OK;
}

class OpLogBatchStorage::StorageWriteTxn final : public OpLogBatchWriteTxn {
   public:
    StorageWriteTxn(OpLogBatchStorage& storage, StagedBatch staged,
                    std::optional<ViewVersionId> producer_view_version)
        : storage_(storage),
          staged_(std::move(staged)),
          producer_view_version_(producer_view_version) {}

    ~StorageWriteTxn() override {
        // Only delete unconditionally when KV Txn was never attempted. Once a
        // Txn outcome is ambiguous, fail safe and leave the external object
        // intact because a delayed Raft proposal may still commit it.
        if (state_ == TxnState::kStaged) {
            storage_.CleanupStagedBatch(staged_, /*check_if_committed=*/false);
        }
    }

    ErrorCode Commit(const OpLogBatchRecord& batch,
                     const DurablePrefix& expected_prefix) override {
        return storage_.CommitPreparedBatch(batch, staged_, expected_prefix,
                                            producer_view_version_, state_);
    }

   private:
    OpLogBatchStorage& storage_;
    StagedBatch staged_;
    std::optional<ViewVersionId> producer_view_version_;
    TxnState state_{TxnState::kStaged};
};

ErrorCode OpLogBatchStorage::WriteBatchAndAdvancePrefix(
    const OpLogBatchRecord& batch, const DurablePrefix& expected_prefix,
    std::optional<ViewVersionId> producer_view_version) {
    const ErrorCode valid =
        ValidateBatchAdvance(batch, expected_prefix, producer_view_version);
    if (valid != ErrorCode::OK) {
        return valid;
    }
    auto txn = PrepareWriteTxn(batch, producer_view_version);
    if (!txn) {
        return txn.error();
    }
    return (*txn)->Commit(batch, expected_prefix);
}

tl::expected<std::unique_ptr<OpLogBatchWriteTxn>, ErrorCode>
OpLogBatchStorage::PrepareWriteTxn(
    const OpLogBatchRecord& batch,
    std::optional<ViewVersionId> producer_view_version) {
    auto staged = PrepareBatchPayload(batch);
    if (!staged) {
        return tl::make_unexpected(staged.error());
    }
    return std::make_unique<StorageWriteTxn>(*this, std::move(*staged),
                                             producer_view_version);
}

tl::expected<OpLogBatchStorage::StagedBatch, ErrorCode>
OpLogBatchStorage::PrepareBatchPayload(const OpLogBatchRecord& batch) const {
    if (!IsValidClusterId()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    std::string reason;
    if (!ValidateOpLogBatchRecordShape(batch, &reason)) {
        LOG(ERROR) << "Invalid OpLog batch record: " << reason;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }

#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
    const auto encode_started_at = std::chrono::steady_clock::now();
#endif
    std::string encoded_batch = EncodeOpLogBatchRecord(batch, batch_encoding_);
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
    HAMetricManager::instance().observe_batch_record_encode_latency_us(
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - encode_started_at)
            .count());
    HAMetricManager::instance().observe_batch_record_batch_bytes(
        encoded_batch.size());
#endif

    StagedBatch staged;
    staged.batch_id = batch.batch_id;
    staged.first_seq = batch.first_seq;
    staged.last_seq = batch.last_seq;
    if (external_body_store_ != nullptr &&
        external_body_threshold_bytes_.has_value() &&
        encoded_batch.size() >= *external_body_threshold_bytes_) {
        if (encoded_batch.size() > std::numeric_limits<uint32_t>::max()) {
            LOG(ERROR) << "Encoded OpLog batch exceeds 4 GiB external limit";
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        }
        staged.uploaded_body_key =
            BuildExternalBatchBodyKey(cluster_id_, batch.batch_id);
        auto uploaded = external_body_store_->UploadBytes(
            staged.uploaded_body_key, encoded_batch);
        if (!uploaded) {
            LOG(WARNING) << "Failed to upload external OpLog batch body key="
                         << staged.uploaded_body_key << ": "
                         << uploaded.error();
            return tl::make_unexpected(ErrorCode::PERSISTENT_FAIL);
        }
        const uint32_t body_checksum = static_cast<uint32_t>(
            XXH32(encoded_batch.data(), encoded_batch.size(), 0));
        staged.kv_value = EncodeOpLogBatchPointer(OpLogBatchPointer{
            .batch_id = batch.batch_id,
            .first_seq = batch.first_seq,
            .last_seq = batch.last_seq,
            .body_size = static_cast<uint32_t>(encoded_batch.size()),
            .body_checksum = body_checksum,
            .body_key = staged.uploaded_body_key,
        });
    } else {
        staged.kv_value = std::move(encoded_batch);
    }
    return staged;
}

bool OpLogBatchStorage::CleanupStagedBatch(const StagedBatch& staged,
                                           bool check_if_committed) const {
    if (staged.uploaded_body_key.empty() || external_body_store_ == nullptr) {
        return true;
    }
    if (check_if_committed && IsValidClusterId() && staged.batch_id > 0) {
        std::string committed_raw;
        const ErrorCode get_err = backend_.Get(
            BuildBatchRecordKey(cluster_id_, staged.batch_id), committed_raw);
        if (get_err == ErrorCode::OK && committed_raw == staged.kv_value) {
            return false;
        }
        // Fail safe on uncertain KV read: avoid deleting an object whose
        // pointer might already be durable in etcd.
        if (get_err != ErrorCode::OK &&
            get_err != ErrorCode::ETCD_KEY_NOT_EXIST) {
            return false;
        }
    }
    auto del = external_body_store_->DeleteObject(staged.uploaded_body_key);
    if (!del && !external_body_store_->IsNotFoundError(del.error())) {
        LOG(WARNING) << "Failed to clean up uncommitted OpLog body key="
                     << staged.uploaded_body_key << ": " << del.error();
    }
    return true;
}

ErrorCode OpLogBatchStorage::CommitPreparedBatch(
    const OpLogBatchRecord& batch, const StagedBatch& staged,
    const DurablePrefix& expected_prefix,
    std::optional<ViewVersionId> producer_view_version, TxnState& state) {
    auto cleanup_if_staged = [&] {
        if (state == TxnState::kStaged) {
            CleanupStagedBatch(staged, /*check_if_committed=*/false);
            state = TxnState::kCleanedUp;
        }
    };
    const ErrorCode valid =
        ValidateBatchAdvance(batch, expected_prefix, producer_view_version);
    if (valid != ErrorCode::OK) {
        cleanup_if_staged();
        return valid;
    }
    if (staged.batch_id != batch.batch_id ||
        staged.first_seq != batch.first_seq ||
        staged.last_seq != batch.last_seq) {
        cleanup_if_staged();
        return ErrorCode::INVALID_PARAMS;
    }

    const std::string durable_key = BuildDurablePrefixKey(cluster_id_);
    const std::string batch_record_key =
        BuildBatchRecordKey(cluster_id_, batch.batch_id);
    KvTxn txn;
    if (producer_view_version.has_value()) {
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
    txn.puts.push_back({.key = batch_record_key, .value = staged.kv_value});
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
        HAMetricManager::instance().observe_batch_record_backend_txn_latency_us(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - txn_started_at)
                .count());
#endif
        return result;
    };
    const bool had_prior_ambiguous_attempt =
        (state == TxnState::kCommitAmbiguous);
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
    if (err == ErrorCode::OK) {
        state = TxnState::kCommitted;
        return ErrorCode::OK;
    }
    if (state != TxnState::kCommitted) {
        state = TxnState::kCommitAmbiguous;
    }
    if (err != ErrorCode::ETCD_TRANSACTION_FAIL && !IsAmbiguousTxnError(err)) {
        return err;
    }

    auto cleanup_when_definitively_uncommitted = [&](bool check_if_committed) {
        if (state != TxnState::kCommitted &&
            CleanupStagedBatch(staged, check_if_committed)) {
            state = TxnState::kCleanedUp;
        }
    };

    if (producer_view_version.has_value()) {
        ViewVersionId current_view = 0;
        ErrorCode view_err = ReadProducerView(current_view);
        if (view_err == ErrorCode::ETCD_KEY_NOT_EXIST ||
            (view_err == ErrorCode::OK &&
             current_view != *producer_view_version)) {
            // If producer_view has moved, our compare can never succeed later;
            // still verify batch_record_key in case our Txn committed right
            // before fencing. Otherwise only clean up on a fresh compare fail.
            const bool view_moved = view_err == ErrorCode::OK &&
                                    current_view != *producer_view_version;
            if (view_moved || (err == ErrorCode::ETCD_TRANSACTION_FAIL &&
                               !had_prior_ambiguous_attempt)) {
                cleanup_when_definitively_uncommitted(
                    /*check_if_committed=*/true);
            }
            return ErrorCode::ETCD_TRANSACTION_FAIL;
        }
        if (view_err != ErrorCode::OK) {
            if (err == ErrorCode::ETCD_TRANSACTION_FAIL &&
                !had_prior_ambiguous_attempt &&
                !IsRetryableCommitError(view_err)) {
                cleanup_when_definitively_uncommitted(
                    /*check_if_committed=*/true);
            }
            return view_err;
        }
    }

    DurablePrefix current_prefix;
    const ErrorCode prefix_err = ReadDurablePrefix(current_prefix);
    if (prefix_err != ErrorCode::OK) {
        if (err == ErrorCode::ETCD_TRANSACTION_FAIL &&
            !had_prior_ambiguous_attempt &&
            !IsRetryableCommitError(prefix_err)) {
            cleanup_when_definitively_uncommitted(/*check_if_committed=*/true);
        }
        return IsRetryableCommitError(prefix_err) ? prefix_err : err;
    }
    if (current_prefix !=
        DurablePrefix{.batch_id = batch.batch_id, .last_seq = batch.last_seq}) {
        // After an ambiguous Txn error while producer_view has not moved, a
        // delayed Raft proposal may still commit if durable_prefix is still at
        // expected_prefix; only clean up when compare definitively failed.
        if (err == ErrorCode::ETCD_TRANSACTION_FAIL &&
            (!had_prior_ambiguous_attempt ||
             current_prefix != expected_prefix)) {
            cleanup_when_definitively_uncommitted(/*check_if_committed=*/true);
        }
        return err;
    }
    std::string committed_raw;
    const ErrorCode get_err = backend_.Get(batch_record_key, committed_raw);
    if (get_err != ErrorCode::OK) {
        return IsRetryableCommitError(get_err) ? get_err : err;
    }
    // Fast path: our exact staged value won in etcd, so skip downloading and
    // decoding the external body (avoiding extra S3 GETs or transient S3
    // failures falsely fencing an already-committed Stage-2 retry).
    if (committed_raw == staged.kv_value) {
        state = TxnState::kCommitted;
        return ErrorCode::OK;
    }
    OpLogBatchRecord current_batch;
    const ErrorCode decode_err =
        DecodeStoredRecord(committed_raw, batch.batch_id, current_batch);
    if (decode_err != ErrorCode::OK) {
        if (IsRetryableCommitError(decode_err)) {
            return decode_err;
        }
        if (!IsRetryableCommitError(err)) {
            cleanup_when_definitively_uncommitted(/*check_if_committed=*/false);
        }
        return err;
    }
    if (!SameBatchRecord(batch, current_batch)) {
        // committed_raw was just read from batch_record_key and proven
        // != staged.kv_value; only delete on non-retryable failures.
        if (!IsRetryableCommitError(err)) {
            cleanup_when_definitively_uncommitted(/*check_if_committed=*/false);
        }
        return err;
    }
    // Another attempt already committed an identical batch with a different
    // raw value (e.g. a different external body key); reclaim our duplicate.
    cleanup_when_definitively_uncommitted(/*check_if_committed=*/false);
    return ErrorCode::OK;
}

ErrorCode OpLogBatchStorage::DecodeStoredRecord(std::string_view raw_value,
                                                uint64_t expected_batch_id,
                                                OpLogBatchRecord& batch) const {
    std::string reason;
    if (IsOpLogBatchPointer(raw_value)) {
        if (external_body_store_ == nullptr) {
            LOG(ERROR) << "Encountered external OpLog batch pointer for "
                          "batch_id="
                       << expected_batch_id
                       << " without an external body object store configured";
            return ErrorCode::INTERNAL_ERROR;
        }
        OpLogBatchPointer pointer;
        if (!DecodeOpLogBatchPointer(raw_value, &pointer, &reason)) {
            LOG(ERROR) << "Failed to decode OpLog batch pointer for batch_id="
                       << expected_batch_id << ": " << reason;
            return ErrorCode::INTERNAL_ERROR;
        }
        if (pointer.batch_id != expected_batch_id) {
            LOG(ERROR) << "OpLog batch pointer id mismatch: expected="
                       << expected_batch_id << ", pointer=" << pointer.batch_id;
            return ErrorCode::INTERNAL_ERROR;
        }
        std::string body_bytes;
        auto downloaded =
            external_body_store_->DownloadBytes(pointer.body_key, body_bytes);
        if (!downloaded) {
            LOG(ERROR) << "Failed to download external OpLog batch body key="
                       << pointer.body_key << ": " << downloaded.error();
            return external_body_store_->IsNotFoundError(downloaded.error())
                       ? ErrorCode::ETCD_KEY_NOT_EXIST
                       : ErrorCode::ETCD_OPERATION_ERROR;
        }
        if (body_bytes.size() != pointer.body_size) {
            LOG(ERROR) << "External OpLog batch body size mismatch for key="
                       << pointer.body_key << ": expected=" << pointer.body_size
                       << ", actual=" << body_bytes.size();
            return ErrorCode::INTERNAL_ERROR;
        }
        const uint32_t computed_checksum = static_cast<uint32_t>(
            XXH32(body_bytes.data(), body_bytes.size(), 0));
        if (computed_checksum != pointer.body_checksum) {
            LOG(ERROR) << "External OpLog batch body checksum mismatch for key="
                       << pointer.body_key;
            return ErrorCode::INTERNAL_ERROR;
        }
        const std::string_view body_view(body_bytes);
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
        const auto decode_started_at = std::chrono::steady_clock::now();
#endif
        if (!DecodeOpLogBatchRecord(body_view, &batch, &reason)) {
            LOG(ERROR) << "Failed to decode external OpLog batch record key="
                       << pointer.body_key << ": " << reason;
            return ErrorCode::INTERNAL_ERROR;
        }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
        HAMetricManager::instance().observe_batch_record_decode_latency_us(
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now() - decode_started_at)
                .count());
#endif
        if (batch.batch_id != pointer.batch_id ||
            batch.first_seq != pointer.first_seq ||
            batch.last_seq != pointer.last_seq) {
            LOG(ERROR) << "External OpLog batch header mismatch with pointer "
                          "for batch_id="
                       << expected_batch_id;
            return ErrorCode::INTERNAL_ERROR;
        }
        return ErrorCode::OK;
    }

#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
    const auto decode_started_at = std::chrono::steady_clock::now();
#endif
    if (!DecodeOpLogBatchRecord(raw_value, &batch, &reason)) {
        LOG(ERROR) << "Failed to decode OpLog batch record for batch_id="
                   << expected_batch_id << ": " << reason;
        return ErrorCode::INTERNAL_ERROR;
    }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
    HAMetricManager::instance().observe_batch_record_decode_latency_us(
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - decode_started_at)
            .count());
#endif
    if (batch.batch_id != expected_batch_id) {
        LOG(ERROR) << "OpLog batch id does not match key: requested="
                   << expected_batch_id << ", payload=" << batch.batch_id;
        return ErrorCode::INTERNAL_ERROR;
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
    return DecodeStoredRecord(value, batch_id, batch);
}

struct OpLogBatchStorage::BatchStream::Impl {
    struct PageItem {
        size_t kv_index{0};
        uint64_t batch_id{0};
    };
    struct PrefetchSlot {
        OpLogBatchRecord batch;
        ErrorCode error{ErrorCode::OK};
        bool ready{false};
    };

    Impl(OpLogBatchStorage& storage_ref, uint64_t after_batch_id,
         size_t max_limit, bool use_serializable)
        : storage(storage_ref),
          limit(max_limit),
          serializable(use_serializable) {
        if (!storage.IsValidClusterId()) {
            status = ErrorCode::INVALID_PARAMS;
            done = true;
            return;
        }
        auto range = BuildBatchRecordRange(storage.cluster_id_, after_batch_id);
        begin_key = std::move(range.begin_key);
        end_key = std::move(range.end_key);
        if (begin_key >= end_key) {
            done = true;
        }
    }

    ~Impl() { StopPrefetch(); }

    void StopPrefetch() {
        if (!page_prefetching) {
            return;
        }
        {
            std::unique_lock<std::mutex> lock(state_mutex);
            cancelled = true;
            drain_cv.wait(lock, [&] { return in_flight == 0; });
        }
        page_prefetching = false;
        dispatch_stopped = false;
        slots.clear();
    }

    bool EnqueuePrefetchItem(size_t idx) {
        {
            std::lock_guard<std::mutex> lock(state_mutex);
            ++in_flight;
        }
        try {
            storage.EnsureIoPool().enqueue([this, idx] {
                bool skip = false;
                {
                    std::lock_guard<std::mutex> lock(state_mutex);
                    skip = cancelled;
                }
                OpLogBatchRecord decoded;
                ErrorCode dec_err = ErrorCode::INTERNAL_ERROR;
                if (!skip) {
                    const auto& item = items[idx];
                    try {
                        dec_err = storage.DecodeStoredRecord(
                            kvs[item.kv_index].value, item.batch_id, decoded);
                    } catch (const std::exception& e) {
                        LOG(ERROR)
                            << "Unhandled exception decoding OpLog batch_id="
                            << item.batch_id << ": " << e.what();
                        dec_err = ErrorCode::INTERNAL_ERROR;
                    } catch (...) {
                        LOG(ERROR)
                            << "Unhandled unknown exception decoding OpLog "
                               "batch_id="
                            << item.batch_id;
                        dec_err = ErrorCode::INTERNAL_ERROR;
                    }
                }
                std::lock_guard<std::mutex> lock(state_mutex);
                if (!cancelled) {
                    auto& slot = slots[idx % window];
                    slot.batch = std::move(decoded);
                    slot.error = dec_err;
                    slot.ready = true;
                    if (idx == next_consume) {
                        consumer_cv.notify_one();
                    }
                }
                if (--in_flight == 0) {
                    drain_cv.notify_one();
                }
            });
            return true;
        } catch (const std::exception& e) {
            LOG(ERROR) << "Failed to enqueue OpLog prefetch task for index="
                       << idx << ": " << e.what();
        } catch (...) {
            LOG(ERROR) << "Failed to enqueue OpLog prefetch task for index="
                       << idx;
        }
        std::lock_guard<std::mutex> lock(state_mutex);
        if (!cancelled) {
            auto& slot = slots[idx % window];
            slot.batch = OpLogBatchRecord{};
            slot.error = ErrorCode::INTERNAL_ERROR;
            slot.ready = true;
            if (idx == next_consume) {
                consumer_cv.notify_one();
            }
        }
        if (--in_flight == 0) {
            drain_cv.notify_one();
        }
        return false;
    }

    bool LoadNextPage() {
        StopPrefetch();
        while (!done && begin_key < end_key) {
            kvs.clear();
            items.clear();
            page_pos = 0;
            const size_t remaining = limit == 0 ? 0 : limit - fetched_count;
            ErrorCode err = serializable
                                ? storage.backend_.RangeSerializable(
                                      begin_key, end_key, remaining, kvs)
                                : storage.backend_.Range(begin_key, end_key,
                                                         remaining, kvs);
            if (err != ErrorCode::OK) {
                status = err;
                done = true;
                return false;
            }
            items.reserve(kvs.size());
            size_t external_count = 0;
            for (size_t i = 0; i < kvs.size(); ++i) {
                uint64_t key_batch_id = 0;
                if (!TryParseBatchIdFromKey(kvs[i].key, key_batch_id)) {
                    continue;
                }
                if (IsOpLogBatchPointer(kvs[i].value)) {
                    ++external_count;
                }
                items.push_back({i, key_batch_id});
            }
            fetched_count += items.size();

            more_pages_after_current = limit != 0 && fetched_count < limit &&
                                       !kvs.empty() && kvs.size() >= remaining;
            if (more_pages_after_current) {
                begin_key = kvs.back().key + '\0';
                if (begin_key >= end_key) {
                    more_pages_after_current = false;
                }
            }
            if (items.empty()) {
                if (!more_pages_after_current) {
                    done = true;
                    return false;
                }
                continue;
            }
            if (external_count >= 2 &&
                storage.external_body_store_ != nullptr) {
                window = std::min(kExternalPrefetchWindow, items.size());
                slots.assign(window, PrefetchSlot{});
                next_dispatch = 0;
                next_consume = 0;
                in_flight = 0;
                cancelled = false;
                dispatch_stopped = false;
                page_prefetching = true;
                while (next_dispatch < window) {
                    if (!EnqueuePrefetchItem(next_dispatch++)) {
                        StopPrefetch();
                        status = ErrorCode::INTERNAL_ERROR;
                        done = true;
                        return false;
                    }
                }
            }
            return true;
        }
        done = true;
        return false;
    }

    std::optional<OpLogBatchRecord> Next() {
        if (status != ErrorCode::OK) {
            return std::nullopt;
        }
        while (page_pos >= items.size()) {
            if (done || !LoadNextPage()) {
                return std::nullopt;
            }
        }
        if (page_prefetching) {
            OpLogBatchRecord batch;
            ErrorCode dec_err = ErrorCode::OK;
            std::optional<size_t> to_dispatch;
            {
                std::unique_lock<std::mutex> lock(state_mutex);
                auto& slot = slots[page_pos % window];
                consumer_cv.wait(lock, [&] { return slot.ready; });
                batch = std::move(slot.batch);
                dec_err = slot.error;
                slot.ready = false;
                slot.error = ErrorCode::OK;
                if (dec_err != ErrorCode::OK) {
                    cancelled = true;
                } else {
                    ++page_pos;
                    next_consume = page_pos;
                    if (!dispatch_stopped && next_dispatch < items.size()) {
                        to_dispatch = next_dispatch++;
                    }
                }
            }
            if (dec_err != ErrorCode::OK) {
                StopPrefetch();
                status = dec_err;
                done = true;
                return std::nullopt;
            }
            if (to_dispatch.has_value() && !EnqueuePrefetchItem(*to_dispatch)) {
                dispatch_stopped = true;
            }
            if (page_pos >= items.size()) {
                StopPrefetch();
                if (!more_pages_after_current) {
                    done = true;
                }
            }
            return batch;
        }
        const auto& item = items[page_pos++];
        OpLogBatchRecord batch;
        const ErrorCode dec_err = storage.DecodeStoredRecord(
            kvs[item.kv_index].value, item.batch_id, batch);
        if (dec_err != ErrorCode::OK) {
            status = dec_err;
            done = true;
            return std::nullopt;
        }
        if (page_pos >= items.size() && !more_pages_after_current) {
            done = true;
        }
        return batch;
    }

    OpLogBatchStorage& storage;
    std::string begin_key;
    std::string end_key;
    size_t limit{0};
    bool serializable{false};
    ErrorCode status{ErrorCode::OK};
    size_t fetched_count{0};
    bool done{false};
    bool more_pages_after_current{false};

    std::vector<KvPair> kvs;
    std::vector<PageItem> items;
    size_t page_pos{0};

    bool page_prefetching{false};
    bool dispatch_stopped{false};
    size_t window{0};
    std::vector<PrefetchSlot> slots;
    std::mutex state_mutex;
    std::condition_variable consumer_cv;
    std::condition_variable drain_cv;
    size_t next_dispatch{0};
    size_t next_consume{0};
    size_t in_flight{0};
    bool cancelled{false};
};

OpLogBatchStorage::BatchStream::BatchStream(std::unique_ptr<Impl> impl) noexcept
    : impl_(std::move(impl)) {}

OpLogBatchStorage::BatchStream::~BatchStream() = default;
OpLogBatchStorage::BatchStream::BatchStream(BatchStream&&) noexcept = default;
OpLogBatchStorage::BatchStream& OpLogBatchStorage::BatchStream::operator=(
    BatchStream&&) noexcept = default;

std::optional<OpLogBatchRecord> OpLogBatchStorage::BatchStream::Next() {
    return impl_ ? impl_->Next() : std::nullopt;
}

ErrorCode OpLogBatchStorage::BatchStream::status() const noexcept {
    return impl_ ? impl_->status : ErrorCode::OK;
}

size_t OpLogBatchStorage::BatchStream::fetched_count() const noexcept {
    return impl_ ? impl_->fetched_count : 0;
}

OpLogBatchStorage::BatchStream OpLogBatchStorage::ScanBatchesAfter(
    uint64_t after_batch_id, size_t limit, bool serializable) {
    return BatchStream(std::make_unique<BatchStream::Impl>(
        *this, after_batch_id, limit, serializable));
}

ErrorCode OpLogBatchStorage::ReadBatchesAfter(
    uint64_t after_batch_id, size_t limit,
    std::vector<OpLogBatchRecord>& batches, bool serializable) {
    batches.clear();
    auto stream = ScanBatchesAfter(after_batch_id, limit, serializable);
    while (auto batch = stream.Next()) {
        batches.push_back(std::move(*batch));
    }
    return stream.status();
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
    const std::string begin_key = BuildBatchRecordKey(cluster_id_, first_id);
    const auto end = BuildBatchRecordRange(cluster_id_, last_id);
    if (external_body_store_ != nullptr) {
        std::vector<KvPair> kvs;
        ErrorCode range_err =
            backend_.Range(begin_key, end.begin_key, /*limit=*/0, kvs);
        if (range_err != ErrorCode::OK) {
            return range_err;
        }
        std::vector<std::string> body_keys;
        for (const auto& kv : kvs) {
            if (!IsOpLogBatchPointer(kv.value)) {
                continue;
            }
            OpLogBatchPointer ptr;
            if (DecodeOpLogBatchPointer(kv.value, &ptr)) {
                body_keys.push_back(std::move(ptr.body_key));
            }
        }
        if (!body_keys.empty()) {
            std::atomic<bool> failed{false};
            auto delete_one = [&](size_t idx) {
                try {
                    auto del =
                        external_body_store_->DeleteObject(body_keys[idx]);
                    if (!del &&
                        !external_body_store_->IsNotFoundError(del.error())) {
                        LOG(WARNING)
                            << "Failed to delete external OpLog body key="
                            << body_keys[idx] << ": " << del.error();
                        failed.store(true, std::memory_order_release);
                    }
                } catch (const std::exception& e) {
                    LOG(ERROR) << "Unhandled exception deleting external OpLog "
                                  "body key="
                               << body_keys[idx] << ": " << e.what();
                    failed.store(true, std::memory_order_release);
                } catch (...) {
                    LOG(ERROR) << "Unhandled unknown exception deleting "
                                  "external OpLog body key="
                               << body_keys[idx];
                    failed.store(true, std::memory_order_release);
                }
            };
            if (body_keys.size() == 1) {
                delete_one(0);
            } else {
                EnsureIoPool().parallelFor(body_keys.size(), delete_one);
            }
            if (failed.load(std::memory_order_acquire)) {
                return ErrorCode::PERSISTENT_FAIL;
            }
        }
    }
    return backend_.DeleteRange(begin_key, end.begin_key);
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
