#include "ha/oplog/oplog_batch_storage.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <limits>
#include <string_view>

#include <glog/logging.h>

#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_types.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
#include "ha_metric_manager.h"
#endif

namespace mooncake {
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

constexpr size_t kNamespaceValidationPageSize = 256;
constexpr size_t kNamespaceValidationAttempts = 3;

bool ParseCanonicalDecimal(std::string_view value, uint64_t& parsed) {
    if (value.empty()) return false;
    const auto result =
        std::from_chars(value.data(), value.data() + value.size(), parsed);
    return result.ec == std::errc() &&
           result.ptr == value.data() + value.size() &&
           std::to_string(parsed) == value;
}

bool ReadOptionalValue(HaKvBackend& backend, const std::string& key,
                       std::optional<std::string>& value, ErrorCode& error) {
    std::string read;
    error = backend.Get(key, read);
    if (error == ErrorCode::ETCD_KEY_NOT_EXIST) {
        value.reset();
        return true;
    }
    if (error != ErrorCode::OK) return false;
    value = std::move(read);
    return true;
}

}  // namespace

OpLogBatchStorage::OpLogBatchStorage(std::string cluster_id,
                                     HaKvBackend& backend)
    : cluster_id_(std::move(cluster_id)), backend_(backend) {
    cluster_id_valid_ =
        NormalizeAndValidateClusterId(cluster_id_) && !cluster_id_.empty();
}

NamespaceInitResult OpLogBatchStorage::ValidateNamespaceState(
    NamespaceMarkerCompare& marker, DurablePrefix* prefix_out,
    bool validate_history, NamespaceResetCompare* reset,
    const CancelPredicate& cancelled) const {
    using Disposition = NamespaceInitDisposition;
    const std::array<std::string, 7> keys{
        BuildNamespaceMarkerKey(cluster_id_),
        BuildNamespaceResetKey(cluster_id_),
        BuildDurablePrefixKey(cluster_id_),
        BuildProducerViewKey(cluster_id_),
        ha::BuildBatchOpLogSnapshotCompactionFloorKey(cluster_id_),
        ha::BuildBatchOpLogSnapshotLatestKey(cluster_id_),
        ha::BuildBatchOpLogSnapshotFallbackKey(cluster_id_)};
    using Controls = std::array<std::optional<std::string>, 7>;
    for (size_t attempt = 0; attempt < kNamespaceValidationAttempts;
         ++attempt) {
        Controls before;
        std::array<ErrorCode, 7> before_errors{};
        ErrorCode error = ErrorCode::OK;
        for (size_t i = 0; i < keys.size(); ++i) {
            if (!ReadOptionalValue(backend_, keys[i], before[i], error) &&
                error != ErrorCode::INCOMPLETE_OPLOG_CATCH_UP) {
                return {Disposition::kRetryableFailure, error};
            }
            before_errors[i] = error;
            if ((i < 5 && !before[i]) ||
                error == ErrorCode::INCOMPLETE_OPLOG_CATCH_UP) {
                cold_start_required_ = true;
            }
            if (i == 0 && before[i]) {
                NamespaceMarker decoded;
                if (!DecodeNamespaceMarker(*before[i], &decoded) ||
                    decoded.cluster_id != cluster_id_)
                    cold_start_required_ = true;
            }
        }
        if (before_errors[0] == ErrorCode::INCOMPLETE_OPLOG_CATCH_UP) {
            marker.kind = NamespaceMarkerCompare::Kind::kWrongType;
        } else if (before[0]) {
            marker.kind = NamespaceMarkerCompare::Kind::kValue;
        } else {
            marker.kind = NamespaceMarkerCompare::Kind::kAbsent;
        }
        marker.value = before[0].value_or("");
        if (reset != nullptr) {
            if (before_errors[1] == ErrorCode::INCOMPLETE_OPLOG_CATCH_UP) {
                reset->kind = NamespaceResetCompare::Kind::kWrongType;
            } else if (before[1]) {
                reset->kind = NamespaceResetCompare::Kind::kValue;
            } else {
                reset->kind = NamespaceResetCompare::Kind::kAbsent;
            }
            reset->value = before[1].value_or("");
        }
        DurablePrefix prefix;
        bool read_failed = false;
        std::optional<uint64_t> tail_batch;
        const auto validate = [&]() -> ErrorCode {
            for (const auto read_error : before_errors) {
                if (read_error == ErrorCode::INCOMPLETE_OPLOG_CATCH_UP)
                    return read_error;
            }
            NamespaceMarker decoded_marker;
            if (!before[0] ||
                !DecodeNamespaceMarker(*before[0], &decoded_marker) ||
                decoded_marker.cluster_id != cluster_id_ || !before[1] ||
                *before[1] != "initialized") {
                return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
            }
            if (!namespace_marker_.empty() && *before[0] != namespace_marker_) {
                return ErrorCode::ETCD_TRANSACTION_FAIL;
            }
            uint64_t producer_view = 0;
            uint64_t floor = 0;
            if (!before[2] || !DecodeDurablePrefix(*before[2], &prefix) ||
                (prefix.batch_id == 0) != (prefix.last_seq == 0) ||
                !before[3] ||
                !ParseCanonicalDecimal(*before[3], producer_view) ||
                producer_view >
                    static_cast<uint64_t>(
                        std::numeric_limits<ViewVersionId>::max()) ||
                (prefix.batch_id != 0 && producer_view == 0) || !before[4] ||
                !ParseCanonicalDecimal(*before[4], floor) ||
                floor > prefix.batch_id) {
                return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
            }
            std::array<std::optional<ha::BatchOpLogSnapshotDescriptor>, 2>
                snapshots;
            for (size_t i = 0; i < snapshots.size(); ++i) {
                if (!before[5 + i]) continue;
                auto snapshot =
                    ha::DecodeBatchOpLogSnapshotDescriptor(*before[5 + i]);
                if (!snapshot ||
                    snapshot->last_included_batch_id > prefix.batch_id ||
                    snapshot->last_included_seq > prefix.last_seq ||
                    static_cast<uint64_t>(snapshot->producer_view_version) >
                        producer_view ||
                    (snapshot->last_included_batch_id == prefix.batch_id &&
                     snapshot->last_included_seq != prefix.last_seq)) {
                    return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
                }
                snapshots[i] = std::move(*snapshot);
            }
            const auto& latest = snapshots[0];
            const auto& fallback = snapshots[1];
            if ((fallback &&
                 (!latest || fallback->snapshot_id == latest->snapshot_id ||
                  fallback->last_included_batch_id >=
                      latest->last_included_batch_id ||
                  fallback->last_included_seq >= latest->last_included_seq)) ||
                (floor != 0 &&
                 (!fallback || fallback->last_included_batch_id < floor))) {
                return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
            }
            if (!validate_history) return ErrorCode::OK;
            const ErrorCode legacy_error = RejectLegacyLayout();
            if (legacy_error != ErrorCode::OK) {
                read_failed =
                    legacy_error != ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
                return legacy_error;
            }
            uint64_t last_batch = floor;
            std::optional<uint64_t> last_seq;
            if (floor == 0) last_seq = 0;
            for (const auto& snapshot : snapshots) {
                if (snapshot && snapshot->last_included_batch_id == floor) {
                    last_seq = snapshot->last_included_seq;
                }
            }
            const auto range = BuildBatchRecordRange(cluster_id_, floor);
            std::string begin = range.begin_key;
            const std::string end =
                BuildBatchRecordKey(cluster_id_, prefix.batch_id) + '\0';
            std::vector<KvPair> page;
            while (last_batch < prefix.batch_id && begin < end) {
                if (cancelled && cancelled()) {
                    return ErrorCode::ETCD_CTX_CANCELLED;
                }
                page.clear();
                const ErrorCode range_error = backend_.Range(
                    begin, end, kNamespaceValidationPageSize, page);
                if (range_error != ErrorCode::OK) {
                    read_failed =
                        range_error != ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
                    return range_error;
                }
                if (page.empty()) break;
                for (const auto& kv : page) {
                    uint64_t id = 0;
                    OpLogBatchRecord batch;
                    if (!TryParseBatchIdFromKey(kv.key, id) ||
                        kv.key != BuildBatchRecordKey(cluster_id_, id) ||
                        last_batch == UINT64_MAX || id != last_batch + 1 ||
                        id > prefix.batch_id ||
                        !DecodeOpLogBatchRecord(kv.value, &batch) ||
                        batch.batch_id != id ||
                        (last_seq && (*last_seq == UINT64_MAX ||
                                      batch.first_seq != *last_seq + 1))) {
                        return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
                    }
                    for (const auto& snapshot : snapshots) {
                        if (snapshot &&
                            snapshot->last_included_batch_id == id &&
                            snapshot->last_included_seq != batch.last_seq) {
                            return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
                        }
                    }
                    last_batch = id;
                    last_seq = batch.last_seq;
                }
                begin = page.back().key + '\0';
            }
            if (last_batch != prefix.batch_id || !last_seq ||
                *last_seq != prefix.last_seq)
                return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;

            // Probe only one record beyond the observed prefix. Read controls
            // afterwards so a concurrent atomic append can account for this
            // tail without extending the history scan or waiting for idleness.
            page.clear();
            const auto tail_error = backend_.Range(end, range.end_key, 1, page);
            if (tail_error != ErrorCode::OK) {
                read_failed =
                    tail_error != ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
                return tail_error;
            }
            if (!page.empty()) {
                uint64_t id = 0;
                if (!TryParseBatchIdFromKey(page.front().key, id) ||
                    page.front().key != BuildBatchRecordKey(cluster_id_, id))
                    return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
                tail_batch = id;
            }
            return ErrorCode::OK;
        };
        error = validate();
        if (error == ErrorCode::ETCD_CTX_CANCELLED) {
            return {Disposition::kRetryableFailure, error};
        }
        if (read_failed) return {Disposition::kRetryableFailure, error};

        // Bound the scan by the prefix observed above: appends never extend it.
        // Pruning or snapshot rotation may invalidate that observation; retry
        // those changes rather than mistaking a concurrently deleted batch for
        // corruption. A monotonic prefix/view advance alone does not heal a
        // missing mid-history batch, so it must not hide corruption forever.
        Controls after;
        std::array<ErrorCode, 7> after_errors{};
        for (size_t i = keys.size(); i-- > 0;) {
            ErrorCode read_error = ErrorCode::OK;
            if (!ReadOptionalValue(backend_, keys[i], after[i], read_error) &&
                read_error != ErrorCode::INCOMPLETE_OPLOG_CATCH_UP) {
                return {Disposition::kRetryableFailure, read_error};
            }
            after_errors[i] = read_error;
            if (i == 0 && !after[i]) cold_start_required_ = true;
        }
        if (before_errors != after_errors) continue;
        const bool immutable_controls_changed =
            before[0] != after[0] || before[1] != after[1] ||
            before[4] != after[4] || before[5] != after[5] ||
            before[6] != after[6];
        DurablePrefix advanced;
        uint64_t view_before = 0, view_after = 0;
        // A snapshot or compaction floor published while the controls were
        // being read can fail validation without a stable before/after
        // difference. Retry only when a parsed descriptor is ahead of the
        // observed prefix; malformed controls are corruption and fall through
        // to reset.
        const auto controls_match_prefix = [&] {
            if (!before[4]) return true;
            uint64_t floor = 0;
            if (!ParseCanonicalDecimal(*before[4], floor)) return true;
            if (floor > prefix.batch_id) return false;
            for (size_t i = 5; i < before.size(); ++i) {
                if (!before[i]) continue;
                const auto snapshot =
                    ha::DecodeBatchOpLogSnapshotDescriptor(*before[i]);
                if (!snapshot) return true;
                if (snapshot->last_included_batch_id > prefix.batch_id ||
                    snapshot->last_included_seq > prefix.last_seq) {
                    return false;
                }
            }
            return true;
        };
        const bool advanced_valid =
            after[2] && DecodeDurablePrefix(*after[2], &advanced) &&
            (advanced.batch_id == 0) == (advanced.last_seq == 0) &&
            advanced.batch_id >= prefix.batch_id &&
            advanced.last_seq >= prefix.last_seq &&
            (advanced.batch_id == prefix.batch_id
                 ? advanced.last_seq == prefix.last_seq
                 : advanced.last_seq > prefix.last_seq) &&
            after[3] && before[3] &&
            ParseCanonicalDecimal(*before[3], view_before) &&
            ParseCanonicalDecimal(*after[3], view_after) &&
            view_after >= view_before &&
            view_after <= static_cast<uint64_t>(
                              std::numeric_limits<ViewVersionId>::max()) &&
            (advanced.batch_id == 0 || view_after != 0);
        if (error != ErrorCode::OK) {
            if (before != after &&
                (immutable_controls_changed ||
                 error == ErrorCode::ETCD_TRANSACTION_FAIL ||
                 !advanced_valid || !controls_match_prefix())) {
                continue;
            }
            cold_start_required_ = true;
            return {error == ErrorCode::ETCD_TRANSACTION_FAIL
                        ? Disposition::kRetryableFailure
                        : Disposition::kResetRequired,
                    error};
        }
        if (immutable_controls_changed || !advanced_valid) continue;
        if (tail_batch && *tail_batch > advanced.batch_id) {
            if (advanced.batch_id != prefix.batch_id) continue;
            cold_start_required_ = true;
            return {Disposition::kResetRequired,
                    ErrorCode::INCOMPLETE_OPLOG_CATCH_UP};
        }
        if (prefix_out != nullptr) *prefix_out = prefix;
        return {Disposition::kValidatedExisting, ErrorCode::OK};
    }
    return {Disposition::kRetryableFailure, ErrorCode::ETCD_TRANSACTION_FAIL};
}

NamespaceInitResult OpLogBatchStorage::EnsureNamespaceReady(
    const CancelPredicate& cancelled) {
    using Disposition = NamespaceInitDisposition;
    if (!IsValidClusterId())
        return {Disposition::kResetFailed, ErrorCode::INVALID_PARAMS};
    if (!backend_.RequiresNamespaceGate()) {
        return {Disposition::kValidatedExisting, ErrorCode::OK};
    }
    const auto finish = [&](NamespaceInitResult result,
                            const char* operation) -> NamespaceInitResult {
        if (result.disposition == Disposition::kValidatedExisting &&
            cold_start_required_) {
            result.disposition = Disposition::kInitializedFresh;
        }
        switch (result.disposition) {
            case Disposition::kInitializedFresh:
                LOG(INFO) << "OpLog namespace state=Initialized cluster="
                          << cluster_id_ << " operation=" << operation;
                [[fallthrough]];
            case Disposition::kValidatedExisting:
                LOG(INFO) << "OpLog namespace state=Ready cluster="
                          << cluster_id_ << " operation=" << operation;
                break;
            case Disposition::kRetryableFailure:
                LOG(WARNING) << "OpLog namespace state=RetryableError cluster="
                             << cluster_id_ << " operation=" << operation
                             << " error=" << static_cast<int>(result.error);
                break;
            case Disposition::kResetRequired:
                LOG(ERROR) << "OpLog namespace state=UnsafeHistory cluster="
                           << cluster_id_ << " operation=" << operation
                           << " error=" << static_cast<int>(result.error);
                break;
            case Disposition::kResetFailed:
                LOG(ERROR) << "OpLog namespace state=ResetFailed cluster="
                           << cluster_id_ << " operation=" << operation
                           << " error=" << static_cast<int>(result.error);
                break;
        }
        return result;
    };
    LOG(INFO) << "OpLog namespace state=Uninitialized cluster=" << cluster_id_;
    if (!namespace_marker_.empty()) {
        const auto error = ValidateNamespaceIncarnation();
        if (error != ErrorCode::OK) {
            return finish({Disposition::kRetryableFailure, error},
                          "cached-incarnation-fence");
        }
    }
    std::optional<std::string> observed_marker;
    ErrorCode read_error = ErrorCode::OK;
    if (!ReadOptionalValue(backend_, BuildNamespaceMarkerKey(cluster_id_),
                           observed_marker, read_error) &&
        read_error != ErrorCode::INCOMPLETE_OPLOG_CATCH_UP) {
        return finish({Disposition::kRetryableFailure, read_error},
                      "marker-read");
    }
    if (!observed_marker) {
        cold_start_required_ = true;
        LOG(INFO) << "OpLog namespace state=MarkerAbsent cluster="
                  << cluster_id_;
    }
    if (observed_marker) {
        NamespaceMarker decoded;
        if (!DecodeNamespaceMarker(*observed_marker, &decoded) ||
            decoded.cluster_id != cluster_id_)
            cold_start_required_ = true;
    }
    LOG(INFO) << "OpLog namespace state=Validating cluster=" << cluster_id_;
    NamespaceMarkerCompare expected_marker;
    NamespaceResetCompare expected_reset;
    auto result = ValidateNamespaceState(expected_marker, nullptr, true,
                                        &expected_reset, cancelled);
    if (result.disposition == Disposition::kValidatedExisting) {
        const auto error = BindNamespaceMarker(expected_marker.value);
        if (!observed_marker || expected_marker.value != *observed_marker)
            cold_start_required_ = true;
        return finish(
            error == ErrorCode::OK
                ? result
                : NamespaceInitResult{Disposition::kRetryableFailure, error},
            "validated-incarnation-fence");
    }
    if (result.disposition != Disposition::kResetRequired) {
        return finish(result, "namespace-validation");
    }
    cold_start_required_ = true;
    if (!namespace_marker_.empty()) {
        return finish(result, "reset-blocked-by-cached-incarnation");
    }
    if (expected_marker.kind != NamespaceMarkerCompare::Kind::kAbsent) {
        LOG(WARNING) << "OpLog namespace state=UnsafeHistory cluster="
                     << cluster_id_
                     << " error=" << static_cast<int>(result.error)
                     << "; full reset required";
    } else if (observed_marker) {
        LOG(INFO) << "OpLog namespace state=MarkerAbsent cluster="
                  << cluster_id_;
    }
    LOG(INFO) << "OpLog namespace state=Resetting cluster=" << cluster_id_;
    const std::string initialized =
        EncodeNamespaceMarker({.cluster_id = cluster_id_,
                               .incarnation = UuidToString(generate_uuid())});
    const auto reset = backend_.ResetNamespace(cluster_id_, expected_marker,
                                              expected_reset, initialized,
                                              cancelled);
    if (reset.error == ErrorCode::ETCD_CTX_CANCELLED) {
        return finish({Disposition::kRetryableFailure, reset.error},
                      "reset-cancelled");
    }
    if (reset.status == KvWriteStatus::kRejected) {
        return finish({Disposition::kResetFailed, reset.ToLegacyError()},
                      "reset-rejected");
    }
    if (reset.status == KvWriteStatus::kOutcomeUnknown ||
        reset.status == KvWriteStatus::kFailedBeforeCommit) {
        return finish({Disposition::kRetryableFailure, reset.ToLegacyError()},
                      "reset-unconfirmed");
    }

    // A competing owner may have completed an ACK-gated baseline. Validate
    // that incarnation without assuming our compare-failed reset succeeded.
    LOG(INFO) << "OpLog namespace state=Validating cluster=" << cluster_id_
              << " operation=reset-reconciliation outcome="
              << static_cast<int>(reset.status);
    NamespaceMarkerCompare current_marker;
    result = ValidateNamespaceState(current_marker, nullptr, true, nullptr,
                                    cancelled);
    if (result.disposition == Disposition::kValidatedExisting &&
        (current_marker.kind != expected_marker.kind ||
         current_marker.value != expected_marker.value)) {
        const auto error = BindNamespaceMarker(current_marker.value);
        return finish({error == ErrorCode::OK ? Disposition::kInitializedFresh
                                              : Disposition::kRetryableFailure,
                       error},
                      "reset-incarnation-fence");
    }
    if (result.disposition == Disposition::kRetryableFailure) {
        return finish(result, "reset-reconciliation");
    }
    if (reset.status == KvWriteStatus::kCommitted) {
        return finish(
            {Disposition::kResetFailed, ErrorCode::INCOMPLETE_OPLOG_CATCH_UP},
            "reset-baseline-validation");
    }
    return finish({Disposition::kRetryableFailure, reset.ToLegacyError()},
                  "reset-incomplete-or-contended");
}

ErrorCode OpLogBatchStorage::BindNamespaceMarker(const std::string& marker) {
    if (!backend_.RequiresNamespaceGate()) return ErrorCode::OK;
    NamespaceMarker decoded;
    if (!IsValidClusterId() || !DecodeNamespaceMarker(marker, &decoded) ||
        decoded.cluster_id != cluster_id_ ||
        (!namespace_marker_.empty() && namespace_marker_ != marker)) {
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    }
    if (namespace_marker_.empty()) namespace_marker_ = marker;
    return ValidateNamespaceIncarnation();
}

ErrorCode OpLogBatchStorage::CaptureNamespaceIncarnation() {
    if (!backend_.RequiresNamespaceGate()) return ErrorCode::OK;
    if (!namespace_marker_.empty()) return ValidateNamespaceIncarnation();
    std::string marker;
    const auto error =
        backend_.Get(BuildNamespaceMarkerKey(cluster_id_), marker);
    if (error != ErrorCode::OK) {
        if (error == ErrorCode::ETCD_KEY_NOT_EXIST ||
            error == ErrorCode::INCOMPLETE_OPLOG_CATCH_UP)
            cold_start_required_ = true;
        return error == ErrorCode::ETCD_KEY_NOT_EXIST
                   ? ErrorCode::ETCD_TRANSACTION_FAIL
                   : error;
    }
    return BindNamespaceMarker(marker);
}

ErrorCode OpLogBatchStorage::ValidateNamespaceIncarnation() const {
    if (!backend_.RequiresNamespaceGate()) return ErrorCode::OK;
    if (namespace_marker_.empty()) return ErrorCode::ETCD_TRANSACTION_FAIL;
    std::string value;
    auto error = backend_.Get(BuildNamespaceResetKey(cluster_id_), value);
    if (error == ErrorCode::ETCD_KEY_NOT_EXIST ||
        (error == ErrorCode::OK && value != "initialized")) {
        cold_start_required_ = true;
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    }
    if (error == ErrorCode::INCOMPLETE_OPLOG_CATCH_UP)
        cold_start_required_ = true;
    if (error != ErrorCode::OK) return error;
    error = backend_.Get(BuildNamespaceMarkerKey(cluster_id_), value);
    if (error == ErrorCode::ETCD_KEY_NOT_EXIST ||
        (error == ErrorCode::OK && value != namespace_marker_)) {
        cold_start_required_ = true;
        return ErrorCode::ETCD_TRANSACTION_FAIL;
    }
    if (error == ErrorCode::INCOMPLETE_OPLOG_CATCH_UP)
        cold_start_required_ = true;
    return error;
}

ErrorCode OpLogBatchStorage::ValidateNamespaceControls() const {
    if (!IsValidClusterId()) return ErrorCode::INVALID_PARAMS;
    if (!backend_.RequiresNamespaceGate()) return ErrorCode::OK;
    if (namespace_marker_.empty()) return ErrorCode::ETCD_TRANSACTION_FAIL;
    NamespaceMarkerCompare marker;
    return ValidateNamespaceState(marker, nullptr, false).error;
}

void OpLogBatchStorage::AddNamespaceCompares(KvTxn& txn) const {
    if (!backend_.RequiresNamespaceGate()) return;
    txn.compares.push_back({.key = BuildNamespaceMarkerKey(cluster_id_),
                            .kind = KvCompareKind::kValueEquals,
                            .expected_value = namespace_marker_});
    txn.compares.push_back({.key = BuildNamespaceResetKey(cluster_id_),
                            .kind = KvCompareKind::kValueEquals,
                            .expected_value = "initialized"});
}

ErrorCode OpLogBatchStorage::InitDurablePrefix(DurablePrefix& prefix) {
    if (!IsValidClusterId()) {
        return ErrorCode::INVALID_PARAMS;
    }
    if (backend_.RequiresNamespaceGate()) {
        auto error = CaptureNamespaceIncarnation();
        if (error != ErrorCode::OK) return error;
        NamespaceMarkerCompare marker;
        const auto result = ValidateNamespaceState(marker, &prefix);
        if (result.error != ErrorCode::OK) return result.error;
        return marker.value == namespace_marker_
                   ? ValidateNamespaceIncarnation()
                   : ErrorCode::ETCD_TRANSACTION_FAIL;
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
    if (backend_.RequiresNamespaceGate() && value == "0") {
        producer_view_version = 0;
        return ErrorCode::OK;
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
    ErrorCode namespace_error = CaptureNamespaceIncarnation();
    if (namespace_error != ErrorCode::OK) return namespace_error;

    const std::string key = BuildProducerViewKey(cluster_id_);
    const std::string requested_value = std::to_string(producer_view_version);
    while (true) {
        namespace_error = ValidateNamespaceIncarnation();
        if (namespace_error != ErrorCode::OK) return namespace_error;
        std::string current_value;
        ErrorCode err = backend_.Get(key, current_value);
        if (err != ErrorCode::OK && err != ErrorCode::ETCD_KEY_NOT_EXIST) {
            return err;
        }

        const bool key_missing = err == ErrorCode::ETCD_KEY_NOT_EXIST;
        if (key_missing && backend_.RequiresNamespaceGate()) {
            return ErrorCode::ETCD_TRANSACTION_FAIL;
        }
        if (!key_missing) {
            ViewVersionId current_view = 0;
            if (!(backend_.RequiresNamespaceGate() && current_value == "0") &&
                !TryParseProducerView(current_value, current_view)) {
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
                return ValidateNamespaceIncarnation();
            }
        }

        KvTxn txn;
        AddNamespaceCompares(txn);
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
                    return ValidateNamespaceIncarnation();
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
    return ValidateNamespaceIncarnation();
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
    if (backend_.RequiresNamespaceGate() &&
        (producer_view_version == nullptr || namespace_marker_.empty())) {
        return ErrorCode::ETCD_TRANSACTION_FAIL;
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
    HAMetricManager::instance().observe_batch_record_encode_latency_us(
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - encode_started_at)
            .count());
    HAMetricManager::instance().observe_batch_record_batch_bytes(
        encoded_batch.size());
#endif
    KvTxn txn;
    AddNamespaceCompares(txn);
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
        HAMetricManager::instance().observe_batch_record_backend_txn_latency_us(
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
    const ErrorCode namespace_error = ValidateNamespaceIncarnation();
    if (namespace_error != ErrorCode::OK) return namespace_error;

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
    return ValidateNamespaceIncarnation();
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
    HAMetricManager::instance().observe_batch_record_decode_latency_us(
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
            HAMetricManager::instance().observe_batch_record_decode_latency_us(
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
