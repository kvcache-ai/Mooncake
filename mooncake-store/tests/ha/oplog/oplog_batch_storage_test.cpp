#include "ha/oplog/oplog_batch_storage.h"

#include <gtest/gtest.h>
#include <xxhash.h>

#include <unistd.h>

#include <cstdlib>
#include <functional>
#include <limits>
#include <map>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "etcd_helper.h"
#include "ha/kv/etcd_ha_kv_backend.h"
#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_types.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha_metric_manager.h"

namespace mooncake::test {
namespace {

class FakeHaKvBackend : public HaKvBackend {
   public:
    ErrorCode Get(std::string_view key, std::string& value) override {
        if (next_get_key_error_ != ErrorCode::OK &&
            key == next_get_error_key_) {
            ErrorCode err = next_get_key_error_;
            next_get_key_error_ = ErrorCode::OK;
            next_get_error_key_.clear();
            return err;
        }
        if (next_get_error_ != ErrorCode::OK) {
            ErrorCode err = next_get_error_;
            next_get_error_ = ErrorCode::OK;
            return err;
        }
        auto it = kvs_.find(std::string(key));
        if (it == kvs_.end()) {
            return ErrorCode::ETCD_KEY_NOT_EXIST;
        }
        value = it->second;
        return ErrorCode::OK;
    }

    ErrorCode Put(std::string_view key, std::string_view value) override {
        kvs_[std::string(key)] = std::string(value);
        return ErrorCode::OK;
    }

    ErrorCode Range(std::string_view begin_key, std::string_view end_key,
                    size_t limit, std::vector<KvPair>& kvs) override {
        range_limits_.push_back(limit);
        if (next_range_error_ != ErrorCode::OK) {
            ErrorCode err = next_range_error_;
            next_range_error_ = ErrorCode::OK;
            return err;
        }
        kvs.clear();
        for (auto it = kvs_.lower_bound(std::string(begin_key));
             it != kvs_.end() && it->first < end_key; ++it) {
            kvs.push_back({.key = it->first, .value = it->second});
            if (limit != 0 && kvs.size() >= limit) {
                break;
            }
        }
        return ErrorCode::OK;
    }

    bool SupportsTxn() const override { return supports_txn_; }

    ErrorCode DeleteRange(std::string_view begin_key,
                          std::string_view end_key) override {
        delete_ranges.push_back({std::string(begin_key), std::string(end_key)});
        if (before_delete) {
            auto callback = std::move(before_delete);
            before_delete = nullptr;
            callback();
        }
        size_t deleted = 0;
        auto it = kvs_.lower_bound(std::string(begin_key));
        while (it != kvs_.end() && it->first < end_key) {
            if (deleted == delete_fail_after) {
                return ErrorCode::ETCD_OPERATION_ERROR;
            }
            it = kvs_.erase(it);
            ++deleted;
        }
        return delete_result;
    }

    std::vector<BatchRecordRange> delete_ranges;
    std::function<void()> before_delete;
    size_t delete_fail_after{std::numeric_limits<size_t>::max()};
    ErrorCode delete_result{ErrorCode::OK};

    ErrorCode Txn(const KvTxn& txn) override {
        if (!supports_txn_) {
            return ErrorCode::INVALID_PARAMS;
        }
        if (next_txn_error_ != ErrorCode::OK) {
            ErrorCode err = next_txn_error_;
            next_txn_error_ = ErrorCode::OK;
            return err;
        }
        if (race_before_next_txn_) {
            kvs_[race_key_] = race_value_;
            race_before_next_txn_ = false;
        }
        for (const auto& compare : txn.compares) {
            auto it = kvs_.find(compare.key);
            if (compare.kind == KvCompareKind::kKeyNotExists) {
                if (it != kvs_.end()) {
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
                }
            } else if (it == kvs_.end() ||
                       it->second != compare.expected_value) {
                return ErrorCode::ETCD_TRANSACTION_FAIL;
            }
        }
        for (const auto& put : txn.puts) {
            kvs_[put.key] = put.value;
        }
        if (next_committed_txn_error_ != ErrorCode::OK) {
            ErrorCode err = next_committed_txn_error_;
            next_committed_txn_error_ = ErrorCode::OK;
            return err;
        }
        return ErrorCode::OK;
    }

    void SetSupportsTxn(bool supports_txn) { supports_txn_ = supports_txn; }
    void CreateBeforeNextTxn(std::string key, std::string value) {
        race_before_next_txn_ = true;
        race_key_ = std::move(key);
        race_value_ = std::move(value);
    }
    void FailNextGet(ErrorCode err) { next_get_error_ = err; }
    void FailNextGetForKey(std::string key, ErrorCode err) {
        next_get_error_key_ = std::move(key);
        next_get_key_error_ = err;
    }
    void FailNextRange(ErrorCode err) { next_range_error_ = err; }
    void FailNextTxn(ErrorCode err) { next_txn_error_ = err; }
    void FailNextCommittedTxn(ErrorCode err) {
        next_committed_txn_error_ = err;
    }
    const std::vector<size_t>& range_limits() const { return range_limits_; }

   private:
    std::map<std::string, std::string> kvs_;
    bool supports_txn_{true};
    bool race_before_next_txn_{false};
    std::string race_key_;
    std::string race_value_;
    ErrorCode next_get_error_{ErrorCode::OK};
    std::string next_get_error_key_;
    ErrorCode next_get_key_error_{ErrorCode::OK};
    ErrorCode next_range_error_{ErrorCode::OK};
    ErrorCode next_txn_error_{ErrorCode::OK};
    ErrorCode next_committed_txn_error_{ErrorCode::OK};
    std::vector<size_t> range_limits_;
};

class NamespaceHaKvBackend : public FakeHaKvBackend {
   public:
    bool RequiresNamespaceGate() const override { return true; }

    ErrorCode Get(std::string_view key, std::string& value) override {
        if (before_get) before_get(key);
        if (wrong_types.count(std::string(key)))
            return ErrorCode::INCOMPLETE_OPLOG_CATCH_UP;
        return FakeHaKvBackend::Get(key, value);
    }

    ErrorCode Range(std::string_view begin, std::string_view end, size_t limit,
                    std::vector<KvPair>& values) override {
        if (before_range) before_range(begin);
        return FakeHaKvBackend::Range(begin, end, limit, values);
    }

    ErrorCode Put(std::string_view key, std::string_view value) override {
        ++puts;
        return FakeHaKvBackend::Put(key, value);
    }

    ErrorCode Txn(const KvTxn& txn) override {
        ++txns;
        if (before_txn) {
            auto callback = std::move(before_txn);
            before_txn = nullptr;
            callback();
        }
        const auto error = FakeHaKvBackend::Txn(txn);
        if (after_txn) {
            auto callback = std::move(after_txn);
            after_txn = nullptr;
            callback();
        }
        return error;
    }

    KvWriteResult ResetNamespace(std::string_view cluster,
                                 const NamespaceMarkerCompare& expected,
                                 const NamespaceResetCompare& expected_reset,
                                 const std::string& initialized) override {
        ++reset_attempts;
        if (before_reset) {
            auto callback = std::move(before_reset);
            before_reset = nullptr;
            callback();
        }
        const std::string cluster_id(cluster);
        const auto marker_key = BuildNamespaceMarkerKey(cluster_id);
        const auto reset_key = BuildNamespaceResetKey(cluster_id);
        std::string marker;
        const auto error = wrong_types.count(marker_key)
                               ? ErrorCode::INCOMPLETE_OPLOG_CATCH_UP
                               : FakeHaKvBackend::Get(marker_key, marker);
        const bool matches =
            expected.kind == NamespaceMarkerCompare::Kind::kWrongType
                ? error == ErrorCode::INCOMPLETE_OPLOG_CATCH_UP
            : expected.kind == NamespaceMarkerCompare::Kind::kAbsent
                ? error == ErrorCode::ETCD_KEY_NOT_EXIST
                : error == ErrorCode::OK && marker == expected.value;
        std::string reset_value;
        const auto reset_error =
            wrong_types.count(reset_key)
                ? ErrorCode::INCOMPLETE_OPLOG_CATCH_UP
                : FakeHaKvBackend::Get(reset_key, reset_value);
        const bool reset_matches =
            expected_reset.kind == NamespaceResetCompare::Kind::kWrongType
                ? reset_error == ErrorCode::INCOMPLETE_OPLOG_CATCH_UP
            : expected_reset.kind == NamespaceResetCompare::Kind::kAbsent
                ? reset_error == ErrorCode::ETCD_KEY_NOT_EXIST
                : reset_error == ErrorCode::OK &&
                      reset_value == expected_reset.value;
        if (reset_owner_live || !matches || !reset_matches) {
            return KvWriteResult::FromError(ErrorCode::ETCD_TRANSACTION_FAIL);
        }
        if (reject_reset) {
            return KvWriteResult::FromError(ErrorCode::NOT_SUPPORTED);
        }
        reset_owner_live = true;
        wrong_types.erase(marker_key);
        wrong_types.erase(reset_key);
        const auto owner = "owner-" + std::to_string(reset_attempts);
        FakeHaKvBackend::Put(marker_key, "resetting:" + owner);
        FakeHaKvBackend::Put(reset_key, owner);
        if (after_reset_claim) {
            auto callback = std::move(after_reset_claim);
            after_reset_claim = nullptr;
            callback();
        }
        const std::string root = "/oplog/" + cluster_id + "/";
        std::vector<KvPair> keys;
        FakeHaKvBackend::Range(root, "/oplog/" + cluster_id + "0", 0, keys);
        for (const auto& key : keys) {
            if (key.key == marker_key || key.key == reset_key) continue;
            wrong_types.erase(key.key);
            FakeHaKvBackend::DeleteRange(key.key, key.key + '\0');
        }
        ++reset_deletions;
        if (interrupt_reset) {
            interrupt_reset = false;
            return KvWriteResult::FromError(ErrorCode::ETCD_OPERATION_ERROR);
        }
        FakeHaKvBackend::Put(BuildDurablePrefixKey(cluster_id),
                             EncodeDurablePrefix({0, 0}));
        FakeHaKvBackend::Put(BuildProducerViewKey(cluster_id), "0");
        FakeHaKvBackend::Put(
            ha::BuildBatchOpLogSnapshotCompactionFloorKey(cluster_id), "0");
        FakeHaKvBackend::Put(marker_key, initialized);
        if (baseline_ack_unknown) {
            return KvWriteResult::FromError(ErrorCode::ETCD_OPERATION_ERROR);
        }
        FakeHaKvBackend::Put(reset_key, "initialized");
        reset_owner_live = false;
        if (after_reset) {
            auto callback = std::move(after_reset);
            after_reset = nullptr;
            callback();
        }
        return reset_result;
    }

    void Erase(const std::string& key) {
        ASSERT_EQ(ErrorCode::OK, FakeHaKvBackend::DeleteRange(key, key + '\0'));
    }

    void SetWrongType(const std::string& key) {
        wrong_types.insert(key);
        FakeHaKvBackend::Put(key, "wrong-type");
    }
    size_t puts{0};
    size_t txns{0};
    size_t reset_attempts{0};
    size_t reset_deletions{0};
    bool reset_owner_live{false};
    bool interrupt_reset{false};
    bool reject_reset{false};
    bool baseline_ack_unknown{false};
    std::set<std::string> wrong_types;
    KvWriteResult reset_result{KvWriteResult::Committed()};
    std::function<void(std::string_view)> before_get;
    std::function<void(std::string_view)> before_range;
    std::function<void()> before_txn;
    std::function<void()> after_txn;
    std::function<void()> before_reset;
    std::function<void()> after_reset_claim;
    std::function<void()> after_reset;
};

OpLogEntry MakeEntry(uint64_t seq) {
    OpLogEntry entry;
    entry.sequence_id = seq;
    entry.timestamp_ms = 1234567890;
    entry.op_type = OpType::PUT_END;
    entry.tenant_id = "tenant";
    entry.object_key = "key" + std::to_string(seq);
    entry.payload = "value" + std::to_string(seq);
    entry.checksum = static_cast<uint32_t>(
        XXH32(entry.payload.data(), entry.payload.size(), 0));
    entry.prefix_hash = static_cast<uint32_t>(
        XXH32(entry.object_key.data(), entry.object_key.size(), 0));
    return entry;
}

OpLogBatchRecord MakeBatch(uint64_t batch_id, uint64_t first_seq,
                           size_t count) {
    OpLogBatchRecord batch;
    batch.batch_id = batch_id;
    batch.first_seq = first_seq;
    batch.last_seq = first_seq + count - 1;
    for (size_t i = 0; i < count; ++i) {
        batch.entries.push_back(MakeEntry(first_seq + i));
    }
    return batch;
}

std::string NamespaceMarkerValue(const std::string& cluster = "clusterA",
                                 const std::string& token = "incarnation-old") {
    return EncodeNamespaceMarker({.cluster_id = cluster, .incarnation = token});
}

void SeedNamespace(NamespaceHaKvBackend& backend, uint64_t batches = 0,
                   const std::string& cluster = "clusterA") {
    ASSERT_EQ(ErrorCode::OK, backend.Put(BuildNamespaceMarkerKey(cluster),
                                         NamespaceMarkerValue(cluster)));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildNamespaceResetKey(cluster), "initialized"));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey(cluster),
                          EncodeDurablePrefix({batches, batches})));
    ASSERT_EQ(ErrorCode::OK, backend.Put(BuildProducerViewKey(cluster),
                                         batches == 0 ? "0" : "7"));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(
                  ha::BuildBatchOpLogSnapshotCompactionFloorKey(cluster), "0"));
    for (uint64_t id = 1; id <= batches; ++id) {
        ASSERT_EQ(ErrorCode::OK,
                  backend.Put(BuildBatchRecordKey(cluster, id),
                              EncodeOpLogBatchRecord(MakeBatch(id, id, 1))));
    }
}

std::string NamespaceSnapshot(uint64_t batch) {
    ha::BatchOpLogSnapshotDescriptor descriptor;
    descriptor.snapshot_id = ha::BuildBatchOpLogSnapshotId(batch, 1);
    descriptor.last_included_batch_id = batch;
    descriptor.last_included_seq = batch;
    descriptor.producer_view_version = 7;
    descriptor.manifest_key =
        "snapshots/" + descriptor.snapshot_id + "/manifest";
    descriptor.manifest_size = 1;
    return ha::EncodeBatchOpLogSnapshotDescriptor(descriptor);
}

#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
uint64_t HistogramCount(const std::string& name) {
    std::istringstream lines(HAMetricManager::instance().serialize_metrics());
    std::string line;
    const auto prefix = name + "_count ";
    while (std::getline(lines, line)) {
        if (line.rfind(prefix, 0) == 0) {
            return std::stoull(line.substr(prefix.size()));
        }
    }
    return 0;
}
#endif

}  // namespace

TEST(OpLogBatchStorageTest, InitializesEmptyNamespaceAtZero) {
    FakeHaKvBackend backend;
    OpLogBatchStorage storage("clusterA", backend);

    DurablePrefix prefix;
    EXPECT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));

    EXPECT_EQ(0u, prefix.batch_id);
    EXPECT_EQ(0u, prefix.last_seq);
    std::string encoded;
    ASSERT_EQ(ErrorCode::OK,
              backend.Get("/oplog/clusterA/durable_prefix", encoded));
    DurablePrefix stored;
    ASSERT_TRUE(DecodeDurablePrefix(encoded, &stored));
    EXPECT_EQ(prefix.batch_id, stored.batch_id);
    EXPECT_EQ(prefix.last_seq, stored.last_seq);
}

TEST(OpLogBatchStorageTest, ResolvesCommittedInitTxnError) {
    FakeHaKvBackend backend;
    backend.FailNextCommittedTxn(ErrorCode::ETCD_OPERATION_ERROR);
    OpLogBatchStorage storage("clusterA", backend);

    DurablePrefix prefix;
    EXPECT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));
    EXPECT_EQ((DurablePrefix{.batch_id = 0, .last_seq = 0}), prefix);
}

TEST(OpLogBatchStorageTest, ClaimProducerViewCreatesIndependentKey) {
    FakeHaKvBackend backend;
    OpLogBatchStorage storage("clusterA", backend);

    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST, storage.ValidateProducerView(7));
    ASSERT_EQ(ErrorCode::OK, storage.ClaimProducerView(7));
    EXPECT_EQ(ErrorCode::OK, storage.ValidateProducerView(7));

    std::string stored;
    ASSERT_EQ(ErrorCode::OK,
              backend.Get("/oplog/clusterA/producer_view", stored));
    EXPECT_EQ("7", stored);
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST,
              backend.Get("/oplog/clusterA/durable_prefix", stored));
}

TEST(OpLogBatchStorageTest, ClaimProducerViewIsIdempotent) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK, backend.Put("/oplog/clusterA/producer_view", "7"));
    OpLogBatchStorage storage("clusterA", backend);

    EXPECT_EQ(ErrorCode::OK, storage.ClaimProducerView(7));
    EXPECT_EQ(ErrorCode::OK, storage.ValidateProducerView(7));
}

TEST(OpLogBatchStorageTest, ClaimProducerViewAcceptsMaxView) {
    FakeHaKvBackend backend;
    OpLogBatchStorage storage("clusterA", backend);
    const auto max_view = std::numeric_limits<ViewVersionId>::max();

    EXPECT_EQ(ErrorCode::OK, storage.ClaimProducerView(max_view));
    EXPECT_EQ(ErrorCode::OK, storage.ValidateProducerView(max_view));
}

TEST(OpLogBatchStorageTest, ClaimProducerViewRejectsStaleView) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK, backend.Put("/oplog/clusterA/producer_view", "8"));
    OpLogBatchStorage storage("clusterA", backend);

    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, storage.ClaimProducerView(7));
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              storage.ValidateProducerView(7));
    EXPECT_EQ(ErrorCode::OK, storage.ValidateProducerView(8));
}

TEST(OpLogBatchStorageTest, ClaimProducerViewIgnoresDurablePrefixRace) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK, backend.Put("/oplog/clusterA/producer_view", "7"));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/durable_prefix",
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 3})));
    backend.CreateBeforeNextTxn(
        "/oplog/clusterA/durable_prefix",
        EncodeDurablePrefix({.batch_id = 2, .last_seq = 6}));
    OpLogBatchStorage storage("clusterA", backend);

    ASSERT_EQ(ErrorCode::OK, storage.ClaimProducerView(8));
    EXPECT_EQ(ErrorCode::OK, storage.ValidateProducerView(8));
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    EXPECT_EQ((DurablePrefix{.batch_id = 2, .last_seq = 6}), prefix);
}

TEST(OpLogBatchStorageTest, ClaimProducerViewLosesRaceToNewerView) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK, backend.Put("/oplog/clusterA/producer_view", "7"));
    backend.CreateBeforeNextTxn("/oplog/clusterA/producer_view", "9");
    OpLogBatchStorage storage("clusterA", backend);

    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, storage.ClaimProducerView(8));
    EXPECT_EQ(ErrorCode::OK, storage.ValidateProducerView(9));
}

TEST(OpLogBatchStorageTest, ClaimProducerViewPropagatesBackendTxnError) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK, backend.Put("/oplog/clusterA/producer_view", "7"));
    backend.FailNextTxn(ErrorCode::ETCD_OPERATION_ERROR);
    OpLogBatchStorage storage("clusterA", backend);

    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, storage.ClaimProducerView(8));
    EXPECT_EQ(ErrorCode::OK, storage.ValidateProducerView(7));
}

TEST(OpLogBatchStorageTest, ClaimProducerViewResolvesCommittedTxnError) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK, backend.Put("/oplog/clusterA/producer_view", "7"));
    backend.FailNextCommittedTxn(ErrorCode::ETCD_OPERATION_ERROR);
    OpLogBatchStorage storage("clusterA", backend);

    EXPECT_EQ(ErrorCode::OK, storage.ClaimProducerView(8));
    EXPECT_EQ(ErrorCode::OK, storage.ValidateProducerView(8));
}

TEST(OpLogBatchStorageTest, ClaimProducerViewRejectsZeroAndNonTxnBackend) {
    FakeHaKvBackend backend;
    OpLogBatchStorage storage("clusterA", backend);

    EXPECT_EQ(ErrorCode::INVALID_PARAMS, storage.ClaimProducerView(0));
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, storage.ValidateProducerView(0));
    backend.SetSupportsTxn(false);
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, storage.ClaimProducerView(1));
}

TEST(OpLogBatchStorageTest, RejectsMalformedProducerView) {
    for (const std::string value :
         {"", "0", "-1", "07", "7x", " 7", "8.0", "9223372036854775808"}) {
        SCOPED_TRACE(value);
        FakeHaKvBackend backend;
        ASSERT_EQ(ErrorCode::OK,
                  backend.Put("/oplog/clusterA/producer_view", value));
        OpLogBatchStorage storage("clusterA", backend);

        EXPECT_EQ(ErrorCode::INTERNAL_ERROR, storage.ClaimProducerView(8));
        EXPECT_EQ(ErrorCode::INTERNAL_ERROR, storage.ValidateProducerView(8));
    }
}

TEST(OpLogBatchStorageTest, RejectsLegacyLatest) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK, backend.Put("/oplog/clusterA/latest", "42"));
    OpLogBatchStorage storage("clusterA", backend);

    DurablePrefix prefix;
    EXPECT_NE(ErrorCode::OK, storage.InitDurablePrefix(prefix));
}

TEST(OpLogBatchStorageTest, RejectsLegacyEntry) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/00000000000000000042", "entry"));
    OpLogBatchStorage storage("clusterA", backend);

    DurablePrefix prefix;
    EXPECT_NE(ErrorCode::OK, storage.InitDurablePrefix(prefix));
}

TEST(OpLogBatchStorageTest, RejectsLegacySnapshotSidecar) {
    FakeHaKvBackend backend;
    for (const std::string_view key :
         {"compaction_floor", "fallback", "latest", "maintenance"}) {
        ASSERT_EQ(ErrorCode::OK,
                  backend.Put("/oplog/clusterA/snapshot/" + std::string(key),
                              "control"));
    }
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/snapshot/old/sequence_id", "42"));
    OpLogBatchStorage storage("clusterA", backend);

    DurablePrefix prefix;
    EXPECT_NE(ErrorCode::OK, storage.InitDurablePrefix(prefix));
}

TEST(OpLogBatchStorageTest, AllowsBatchSnapshotControlKeys) {
    FakeHaKvBackend backend;
    for (const std::string_view key :
         {"compaction_floor", "fallback", "latest", "maintenance"}) {
        ASSERT_EQ(ErrorCode::OK,
                  backend.Put("/oplog/clusterA/snapshot/" + std::string(key),
                              "control"));
    }
    OpLogBatchStorage storage("clusterA", backend);

    DurablePrefix prefix;
    EXPECT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));
    EXPECT_EQ((DurablePrefix{.batch_id = 0, .last_seq = 0}), prefix);
}

TEST(OpLogBatchStorageTest, InitDurablePrefixFailsClosedWhenBatchesExist) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/batches/00000000000000000001",
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    OpLogBatchStorage storage("clusterA", backend);

    DurablePrefix prefix;
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, storage.InitDurablePrefix(prefix));
}

TEST(OpLogBatchStorageTest, RejectsInvalidClusterId) {
    FakeHaKvBackend backend;
    OpLogBatchStorage storage("bad/cluster", backend);

    DurablePrefix prefix;
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, storage.InitDurablePrefix(prefix));
    ViewVersionId producer_view = 0;
    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              storage.ReadProducerView(producer_view));
}

TEST(OpLogBatchStorageTest, RereadsDurablePrefixWhenCreateIfAbsentLosesRace) {
    FakeHaKvBackend backend;
    backend.CreateBeforeNextTxn(
        "/oplog/clusterA/durable_prefix",
        EncodeDurablePrefix({.batch_id = 0, .last_seq = 0}));
    OpLogBatchStorage storage("clusterA", backend);

    DurablePrefix prefix;
    EXPECT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));

    EXPECT_EQ(0u, prefix.batch_id);
    EXPECT_EQ(0u, prefix.last_seq);
}

TEST(OpLogBatchStorageTest, ValidatesExistingDurablePrefix) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/batches/00000000000000000003",
                          EncodeOpLogBatchRecord(MakeBatch(3, 7, 3))));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/durable_prefix",
                          EncodeDurablePrefix({.batch_id = 3, .last_seq = 9})));
    OpLogBatchStorage storage("clusterA", backend);

    DurablePrefix prefix;
    EXPECT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));

    EXPECT_EQ(3u, prefix.batch_id);
    EXPECT_EQ(9u, prefix.last_seq);
}

TEST(OpLogBatchStorageTest, RejectsZeroPrefixWithExistingBatch) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/durable_prefix",
                          EncodeDurablePrefix({.batch_id = 0, .last_seq = 0})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/batches/00000000000000000001",
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    OpLogBatchStorage storage("clusterA", backend);

    DurablePrefix prefix;
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, storage.InitDurablePrefix(prefix));
}

TEST(OpLogBatchStorageTest, RejectsInconsistentDurablePrefixZeroFields) {
    for (const DurablePrefix stored :
         {DurablePrefix{.batch_id = 0, .last_seq = 9},
          DurablePrefix{.batch_id = 3, .last_seq = 0}}) {
        SCOPED_TRACE("batch_id=" + std::to_string(stored.batch_id) +
                     " last_seq=" + std::to_string(stored.last_seq));
        FakeHaKvBackend backend;
        ASSERT_EQ(ErrorCode::OK, backend.Put("/oplog/clusterA/durable_prefix",
                                             EncodeDurablePrefix(stored)));
        OpLogBatchStorage storage("clusterA", backend);

        DurablePrefix prefix;
        EXPECT_EQ(ErrorCode::INTERNAL_ERROR, storage.InitDurablePrefix(prefix));
    }
}

TEST(OpLogBatchStorageTest, RejectsPrefixWithoutTerminalBatch) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/durable_prefix",
                          EncodeDurablePrefix({.batch_id = 3, .last_seq = 9})));
    OpLogBatchStorage storage("clusterA", backend);

    DurablePrefix prefix;
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, storage.InitDurablePrefix(prefix));
}

TEST(OpLogBatchStorageTest, RejectsTerminalBatchIdMismatch) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/batches/00000000000000000003",
                          EncodeOpLogBatchRecord(MakeBatch(2, 7, 3))));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/durable_prefix",
                          EncodeDurablePrefix({.batch_id = 3, .last_seq = 9})));
    OpLogBatchStorage storage("clusterA", backend);

    DurablePrefix prefix;
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, storage.InitDurablePrefix(prefix));
}

TEST(OpLogBatchStorageTest, RejectsTerminalBatchLastSequenceMismatch) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/batches/00000000000000000003",
                          EncodeOpLogBatchRecord(MakeBatch(3, 7, 3))));
    ASSERT_EQ(
        ErrorCode::OK,
        backend.Put("/oplog/clusterA/durable_prefix",
                    EncodeDurablePrefix({.batch_id = 3, .last_seq = 10})));
    OpLogBatchStorage storage("clusterA", backend);

    DurablePrefix prefix;
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, storage.InitDurablePrefix(prefix));
}

TEST(OpLogBatchStorageTest, RejectsCorruptedTerminalBatch) {
    FakeHaKvBackend backend;
    std::string encoded = EncodeOpLogBatchRecord(MakeBatch(1, 1, 1));
    const auto pos =
        encoded.find_first_of("0123456789", encoded.rfind(',') + 1);
    ASSERT_NE(std::string::npos, pos);
    encoded[pos] = encoded[pos] == '0' ? '1' : '0';
    ASSERT_EQ(
        ErrorCode::OK,
        backend.Put("/oplog/clusterA/batches/00000000000000000001", encoded));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/durable_prefix",
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    OpLogBatchStorage storage("clusterA", backend);

    DurablePrefix prefix;
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, storage.InitDurablePrefix(prefix));
}

TEST(OpLogBatchStorageTest, RejectsInvalidTerminalBatchSequenceRange) {
    FakeHaKvBackend backend;
    auto batch = MakeBatch(1, 1, 1);
    batch.last_seq = 2;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/batches/00000000000000000001",
                          EncodeOpLogBatchRecord(batch)));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/durable_prefix",
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 2})));
    OpLogBatchStorage storage("clusterA", backend);

    DurablePrefix prefix;
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, storage.InitDurablePrefix(prefix));
}

TEST(OpLogBatchStorageTest, WriteBatchAndAdvancePrefixCommitsAtomically) {
    FakeHaKvBackend backend;
    const auto old_prefix = EncodeDurablePrefix({.batch_id = 1, .last_seq = 3});
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/durable_prefix", old_prefix));
    OpLogBatchStorage storage("clusterA", backend);

    auto batch = MakeBatch(/*batch_id=*/2, /*first_seq=*/4, /*count=*/2);
    EXPECT_EQ(ErrorCode::OK, storage.WriteBatchAndAdvancePrefix(
                                 batch, {.batch_id = 1, .last_seq = 3}));

    OpLogBatchRecord stored_batch;
    ASSERT_EQ(ErrorCode::OK, storage.ReadBatch(2, stored_batch));
    EXPECT_EQ(2u, stored_batch.batch_id);
    EXPECT_EQ(4u, stored_batch.first_seq);
    EXPECT_EQ(5u, stored_batch.last_seq);

    std::string encoded_prefix;
    ASSERT_EQ(ErrorCode::OK,
              backend.Get("/oplog/clusterA/durable_prefix", encoded_prefix));
    DurablePrefix prefix;
    ASSERT_TRUE(DecodeDurablePrefix(encoded_prefix, &prefix));
    EXPECT_EQ(2u, prefix.batch_id);
    EXPECT_EQ(5u, prefix.last_seq);
}

#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
TEST(OpLogBatchStorageTest, CollectsPhaseLatenciesAcrossReadsAndTxnAttempts) {
    FakeHaKvBackend backend;
    const DurablePrefix old_prefix{.batch_id = 1, .last_seq = 3};
    // A different JSON representation forces a compare retry on the first
    // write, even though the durable cursor has not changed.
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          " " + EncodeDurablePrefix(old_prefix)));
    OpLogBatchStorage storage("clusterA", backend);
    const std::string encode = "ha_batch_record_encode_latency_us";
    const std::string decode = "ha_batch_record_decode_latency_us";
    const std::string txn = "ha_batch_record_backend_txn_latency_us";
    const auto encode_before = HistogramCount(encode);
    const auto decode_before = HistogramCount(decode);
    const auto txn_before = HistogramCount(txn);

    ASSERT_EQ(ErrorCode::OK, storage.WriteBatchAndAdvancePrefix(
                                 MakeBatch(2, 4, 2), old_prefix));
    EXPECT_EQ(encode_before + 1, HistogramCount(encode));
    EXPECT_EQ(decode_before, HistogramCount(decode));
    EXPECT_EQ(txn_before + 2, HistogramCount(txn));

    OpLogBatchRecord batch;
    ASSERT_EQ(ErrorCode::OK, storage.ReadBatch(2, batch));
    EXPECT_EQ(decode_before + 1, HistogramCount(decode));
    std::vector<OpLogBatchRecord> batches;
    ASSERT_EQ(ErrorCode::OK, storage.ReadBatchesAfter(1, 10, batches));
    ASSERT_EQ(1u, batches.size());
    EXPECT_EQ(decode_before + 2, HistogramCount(decode));

    backend.FailNextTxn(ErrorCode::ETCD_OPERATION_ERROR);
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR,
              storage.WriteBatchAndAdvancePrefix(
                  MakeBatch(3, 6, 1), {.batch_id = 2, .last_seq = 5}));
    EXPECT_EQ(encode_before + 2, HistogramCount(encode));
    EXPECT_EQ(txn_before + 3, HistogramCount(txn));
    EXPECT_EQ(decode_before + 2, HistogramCount(decode));
}
#endif

TEST(OpLogBatchStorageTest, FencedAdvanceDoesNotModifyProducerView) {
    FakeHaKvBackend backend;
    const DurablePrefix expected_prefix{.batch_id = 1, .last_seq = 3};
    ASSERT_EQ(ErrorCode::OK, backend.Put("/oplog/clusterA/durable_prefix",
                                         EncodeDurablePrefix(expected_prefix)));
    ASSERT_EQ(ErrorCode::OK, backend.Put("/oplog/clusterA/producer_view", "7"));
    OpLogBatchStorage storage("clusterA", backend);

    auto batch = MakeBatch(/*batch_id=*/2, /*first_seq=*/4, /*count=*/2);
    ASSERT_EQ(ErrorCode::OK,
              storage.WriteBatchAndAdvancePrefix(batch, expected_prefix, 7));

    std::string encoded_prefix;
    ASSERT_EQ(ErrorCode::OK,
              backend.Get("/oplog/clusterA/durable_prefix", encoded_prefix));
    DurablePrefix prefix;
    ASSERT_TRUE(DecodeDurablePrefix(encoded_prefix, &prefix));
    EXPECT_EQ(2u, prefix.batch_id);
    EXPECT_EQ(5u, prefix.last_seq);
    std::string producer_view;
    ASSERT_EQ(ErrorCode::OK,
              backend.Get("/oplog/clusterA/producer_view", producer_view));
    EXPECT_EQ("7", producer_view);
}

TEST(OpLogBatchStorageTest, FencedAdvanceResolvesCommittedTxnError) {
    FakeHaKvBackend backend;
    const DurablePrefix expected_prefix{.batch_id = 1, .last_seq = 3};
    ASSERT_EQ(ErrorCode::OK, backend.Put("/oplog/clusterA/durable_prefix",
                                         EncodeDurablePrefix(expected_prefix)));
    ASSERT_EQ(ErrorCode::OK, backend.Put("/oplog/clusterA/producer_view", "7"));
    backend.FailNextCommittedTxn(ErrorCode::ETCD_OPERATION_ERROR);
    OpLogBatchStorage storage("clusterA", backend);

    auto batch = MakeBatch(/*batch_id=*/2, /*first_seq=*/4, /*count=*/2);
    EXPECT_EQ(ErrorCode::OK,
              storage.WriteBatchAndAdvancePrefix(batch, expected_prefix, 7));

    OpLogBatchRecord stored_batch;
    EXPECT_EQ(ErrorCode::OK, storage.ReadBatch(2, stored_batch));
    EXPECT_EQ(EncodeOpLogBatchRecord(batch),
              EncodeOpLogBatchRecord(stored_batch));
}

TEST(OpLogBatchStorageTest, HigherProducerViewFencesStaleWriter) {
    FakeHaKvBackend backend;
    OpLogBatchStorage storage("clusterA", backend);

    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));
    ASSERT_EQ(ErrorCode::OK, storage.ClaimProducerView(7));
    ASSERT_EQ(ErrorCode::OK, storage.ClaimProducerView(8));

    auto batch = MakeBatch(/*batch_id=*/1, /*first_seq=*/1, /*count=*/1);
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              storage.WriteBatchAndAdvancePrefix(batch, prefix, 7));
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST, storage.ReadBatch(1, batch));
    EXPECT_EQ(ErrorCode::OK,
              storage.WriteBatchAndAdvancePrefix(
                  MakeBatch(/*batch_id=*/1, /*first_seq=*/1, /*count=*/1),
                  prefix, 8));
}

TEST(OpLogBatchStorageTest, FencedAdvanceRequiresClaimedViewKey) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/durable_prefix",
                          EncodeDurablePrefix({.batch_id = 0, .last_seq = 0})));
    OpLogBatchStorage storage("clusterA", backend);

    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              storage.WriteBatchAndAdvancePrefix(
                  MakeBatch(/*batch_id=*/1, /*first_seq=*/1, /*count=*/1),
                  {.batch_id = 0, .last_seq = 0}, 7));
    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              storage.WriteBatchAndAdvancePrefix(
                  MakeBatch(/*batch_id=*/1, /*first_seq=*/1, /*count=*/1),
                  {.batch_id = 0, .last_seq = 0}, 0));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/producer_view", "invalid"));
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR,
              storage.WriteBatchAndAdvancePrefix(
                  MakeBatch(/*batch_id=*/1, /*first_seq=*/1, /*count=*/1),
                  {.batch_id = 0, .last_seq = 0}, 7));
}

TEST(OpLogBatchStorageTest, CompareFailureDoesNotWriteBatchOrAdvancePrefix) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/durable_prefix",
                          EncodeDurablePrefix({.batch_id = 2, .last_seq = 6})));
    OpLogBatchStorage storage("clusterA", backend);

    auto batch = MakeBatch(/*batch_id=*/2, /*first_seq=*/4, /*count=*/1);
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              storage.WriteBatchAndAdvancePrefix(
                  batch, {.batch_id = 1, .last_seq = 3}));

    OpLogBatchRecord missing;
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST, storage.ReadBatch(2, missing));
    std::string encoded_prefix;
    ASSERT_EQ(ErrorCode::OK,
              backend.Get("/oplog/clusterA/durable_prefix", encoded_prefix));
    DurablePrefix prefix;
    ASSERT_TRUE(DecodeDurablePrefix(encoded_prefix, &prefix));
    EXPECT_EQ(2u, prefix.batch_id);
    EXPECT_EQ(6u, prefix.last_seq);
}

TEST(OpLogBatchStorageTest, CompareFailureIsOkWhenTargetBatchAlreadyDurable) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/durable_prefix",
                          EncodeDurablePrefix({.batch_id = 2, .last_seq = 5})));
    auto batch = MakeBatch(/*batch_id=*/2, /*first_seq=*/4, /*count=*/2);
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/batches/00000000000000000002",
                          EncodeOpLogBatchRecord(batch)));
    backend.FailNextTxn(ErrorCode::ETCD_TRANSACTION_FAIL);
    OpLogBatchStorage storage("clusterA", backend);

    EXPECT_EQ(ErrorCode::OK, storage.WriteBatchAndAdvancePrefix(
                                 batch, {.batch_id = 1, .last_seq = 3}));
}

TEST(OpLogBatchStorageTest, FencedBatchIsNotIdempotentSuccess) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/durable_prefix",
                          EncodeDurablePrefix({.batch_id = 2, .last_seq = 5})));
    ASSERT_EQ(ErrorCode::OK, backend.Put("/oplog/clusterA/producer_view", "8"));
    auto batch = MakeBatch(/*batch_id=*/2, /*first_seq=*/4, /*count=*/2);
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/batches/00000000000000000002",
                          EncodeOpLogBatchRecord(batch)));
    backend.FailNextTxn(ErrorCode::ETCD_TRANSACTION_FAIL);
    OpLogBatchStorage storage("clusterA", backend);

    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              storage.WriteBatchAndAdvancePrefix(
                  batch, {.batch_id = 1, .last_seq = 3}, 7));
}

TEST(OpLogBatchStorageTest, RejectsSkippedBatchId) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/durable_prefix",
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 3})));
    OpLogBatchStorage storage("clusterA", backend);

    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              storage.WriteBatchAndAdvancePrefix(
                  MakeBatch(/*batch_id=*/3, /*first_seq=*/4, /*count=*/1),
                  {.batch_id = 1, .last_seq = 3}));
}

TEST(OpLogBatchStorageTest, RejectsSkippedSequenceRange) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/durable_prefix",
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 3})));
    OpLogBatchStorage storage("clusterA", backend);

    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              storage.WriteBatchAndAdvancePrefix(
                  MakeBatch(/*batch_id=*/2, /*first_seq=*/5, /*count=*/1),
                  {.batch_id = 1, .last_seq = 3}));
}

TEST(OpLogBatchStorageTest, RejectsRegressedSequenceRange) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/durable_prefix",
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 3})));
    OpLogBatchStorage storage("clusterA", backend);

    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              storage.WriteBatchAndAdvancePrefix(
                  MakeBatch(/*batch_id=*/2, /*first_seq=*/3, /*count=*/1),
                  {.batch_id = 1, .last_seq = 3}));
}

TEST(OpLogBatchStorageTest, RejectsMaxDurablePrefixAdvance) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/durable_prefix",
                          EncodeDurablePrefix({.batch_id = UINT64_MAX,
                                               .last_seq = UINT64_MAX})));
    OpLogBatchStorage storage("clusterA", backend);

    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              storage.WriteBatchAndAdvancePrefix(
                  MakeBatch(/*batch_id=*/0, /*first_seq=*/1, /*count=*/1),
                  {.batch_id = UINT64_MAX, .last_seq = UINT64_MAX}));
}

TEST(OpLogBatchStorageTest, NonTxnBackendRejectsWriteBatchAndAdvancePrefix) {
    FakeHaKvBackend backend;
    backend.SetSupportsTxn(false);
    OpLogBatchStorage storage("clusterA", backend);

    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              storage.WriteBatchAndAdvancePrefix(
                  MakeBatch(/*batch_id=*/1, /*first_seq=*/1, /*count=*/1),
                  {.batch_id = 0, .last_seq = 0}));
}

TEST(OpLogBatchStorageTest, ReadBatchRejectsCorruptedRecord) {
    FakeHaKvBackend backend;
    auto batch = MakeBatch(/*batch_id=*/1, /*first_seq=*/1, /*count=*/1);
    std::string encoded = EncodeOpLogBatchRecord(batch);
    auto pos = encoded.find_first_of("0123456789", encoded.rfind(',') + 1);
    ASSERT_NE(std::string::npos, pos);
    encoded[pos] = encoded[pos] == '0' ? '1' : '0';
    ASSERT_EQ(
        ErrorCode::OK,
        backend.Put("/oplog/clusterA/batches/00000000000000000001", encoded));
    OpLogBatchStorage storage("clusterA", backend);

    OpLogBatchRecord out;
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, storage.ReadBatch(1, out));
}

TEST(OpLogBatchStorageTest, ReadBatchRejectsMismatchedPayloadBatchId) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/batches/00000000000000000001",
                          EncodeOpLogBatchRecord(MakeBatch(2, 1, 1))));
    OpLogBatchStorage storage("clusterA", backend);

    OpLogBatchRecord out;
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, storage.ReadBatch(1, out));
}

TEST(OpLogBatchStorageTest, ReadBatchesAfterReturnsOrderedBatches) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/batches/00000000000000000002",
                          EncodeOpLogBatchRecord(MakeBatch(2, 4, 2))));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/batches/00000000000000000001",
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 3))));
    OpLogBatchStorage storage("clusterA", backend);

    std::vector<OpLogBatchRecord> batches;
    EXPECT_EQ(ErrorCode::OK, storage.ReadBatchesAfter(/*after_batch_id=*/0,
                                                      /*limit=*/10, batches));

    ASSERT_EQ(2u, batches.size());
    EXPECT_EQ(1u, batches[0].batch_id);
    EXPECT_EQ(2u, batches[1].batch_id);
}

TEST(OpLogBatchStorageTest, ReadBatchesAfterSkipsNonBatchKeysInRange) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/batches/00000000000000000001",
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/batches/sidecar", "not a batch"));
    OpLogBatchStorage storage("clusterA", backend);

    std::vector<OpLogBatchRecord> batches;
    EXPECT_EQ(ErrorCode::OK, storage.ReadBatchesAfter(/*after_batch_id=*/0,
                                                      /*limit=*/10, batches));

    ASSERT_EQ(1u, batches.size());
    EXPECT_EQ(1u, batches[0].batch_id);
}

TEST(OpLogBatchStorageTest, ReadBatchesAfterLimitCountsOnlyBatchKeys) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/batches/00000000000000000001",
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/batches/00000000000000000002",
                          EncodeOpLogBatchRecord(MakeBatch(2, 2, 1))));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/batches/00000000000000000001.meta",
                          "sidecar"));
    OpLogBatchStorage storage("clusterA", backend);

    std::vector<OpLogBatchRecord> batches;
    EXPECT_EQ(ErrorCode::OK, storage.ReadBatchesAfter(/*after_batch_id=*/0,
                                                      /*limit=*/2, batches));

    ASSERT_EQ(2u, batches.size());
    EXPECT_EQ(1u, batches[0].batch_id);
    EXPECT_EQ(2u, batches[1].batch_id);
    ASSERT_EQ(2u, backend.range_limits().size());
    EXPECT_EQ(2u, backend.range_limits()[0]);
    EXPECT_EQ(1u, backend.range_limits()[1]);
}

TEST(OpLogBatchStorageTest, ReadBatchesAfterHonorsLimit) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/batches/00000000000000000001",
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/batches/00000000000000000002",
                          EncodeOpLogBatchRecord(MakeBatch(2, 2, 1))));
    OpLogBatchStorage storage("clusterA", backend);

    std::vector<OpLogBatchRecord> batches;
    EXPECT_EQ(ErrorCode::OK, storage.ReadBatchesAfter(/*after_batch_id=*/0,
                                                      /*limit=*/1, batches));

    ASSERT_EQ(1u, batches.size());
    EXPECT_EQ(1u, batches[0].batch_id);
}

TEST(OpLogBatchStorageBackendErrorTest, PropagatesReadDurablePrefixError) {
    FakeHaKvBackend backend;
    backend.FailNextGet(ErrorCode::ETCD_OPERATION_ERROR);
    OpLogBatchStorage storage("clusterA", backend);

    DurablePrefix prefix;
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR,
              storage.InitDurablePrefix(prefix));
}

TEST(OpLogBatchStorageBackendErrorTest,
     PropagatesZeroPrefixValidationRangeError) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/durable_prefix",
                          EncodeDurablePrefix({.batch_id = 0, .last_seq = 0})));
    backend.FailNextRange(ErrorCode::ETCD_OPERATION_ERROR);
    OpLogBatchStorage storage("clusterA", backend);

    DurablePrefix prefix;
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR,
              storage.InitDurablePrefix(prefix));
}

TEST(OpLogBatchStorageBackendErrorTest,
     PropagatesTerminalBatchReadErrorAtStartup) {
    FakeHaKvBackend backend;
    const std::string batch_key =
        "/oplog/clusterA/batches/00000000000000000001";
    ASSERT_EQ(
        ErrorCode::OK,
        backend.Put(batch_key, EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/durable_prefix",
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    backend.FailNextGetForKey(batch_key, ErrorCode::ETCD_OPERATION_ERROR);
    OpLogBatchStorage storage("clusterA", backend);

    DurablePrefix prefix;
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR,
              storage.InitDurablePrefix(prefix));
}

TEST(OpLogBatchStorageBackendErrorTest, PropagatesRangeError) {
    FakeHaKvBackend backend;
    backend.FailNextRange(ErrorCode::ETCD_OPERATION_ERROR);
    OpLogBatchStorage storage("clusterA", backend);

    std::vector<OpLogBatchRecord> batches;
    EXPECT_EQ(
        ErrorCode::ETCD_OPERATION_ERROR,
        storage.ReadBatchesAfter(/*after_batch_id=*/0, /*limit=*/1, batches));
    EXPECT_TRUE(batches.empty());
}

TEST(OpLogBatchStorageBackendErrorTest, TxnErrorDoesNotAdvanceDurablePrefix) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/durable_prefix",
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 3})));
    backend.FailNextTxn(ErrorCode::ETCD_OPERATION_ERROR);
    OpLogBatchStorage storage("clusterA", backend);

    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR,
              storage.WriteBatchAndAdvancePrefix(
                  MakeBatch(/*batch_id=*/2, /*first_seq=*/4, /*count=*/1),
                  {.batch_id = 1, .last_seq = 3}));

    std::string encoded_prefix;
    ASSERT_EQ(ErrorCode::OK,
              backend.Get("/oplog/clusterA/durable_prefix", encoded_prefix));
    DurablePrefix prefix;
    ASSERT_TRUE(DecodeDurablePrefix(encoded_prefix, &prefix));
    EXPECT_EQ(1u, prefix.batch_id);
    EXPECT_EQ(3u, prefix.last_seq);
}

TEST(OpLogBatchStorageDeleteTest, InclusiveBoundariesAndProtectedKeys) {
    FakeHaKvBackend backend;
    OpLogBatchStorage storage("clusterA", backend);
    const std::vector<uint64_t> ids{1, 2, 9, 10, UINT64_MAX - 1, UINT64_MAX};
    const std::vector<std::string> protected_keys{
        BuildDurablePrefixKey("clusterA"),
        BuildProducerViewKey("clusterA"),
        ha::BuildBatchOpLogSnapshotLatestKey("clusterA"),
        ha::BuildBatchOpLogSnapshotFallbackKey("clusterA"),
        ha::BuildBatchOpLogSnapshotCompactionFloorKey("clusterA"),
        ha::BuildBatchOpLogSnapshotMaintenanceKey("clusterA"),
        BuildBatchRecordKey("clusterAB", 1),
        BuildBatchRecordKey("clusterB", 0)};
    for (const auto& key : protected_keys) {
        ASSERT_EQ(ErrorCode::OK, backend.Put(key, "protected"));
    }
    for (auto id : ids) {
        ASSERT_EQ(ErrorCode::OK,
                  backend.Put(BuildBatchRecordKey("clusterA", id), "record"));
    }
    for (auto cutoff : ids) {
        ASSERT_EQ(ErrorCode::OK, storage.DeleteBatchesInRange(1, cutoff));
        ASSERT_EQ(ErrorCode::OK, storage.DeleteBatchesInRange(1, cutoff));
        std::string value;
        for (auto id : ids) {
            EXPECT_EQ(
                id <= cutoff ? ErrorCode::ETCD_KEY_NOT_EXIST : ErrorCode::OK,
                backend.Get(BuildBatchRecordKey("clusterA", id), value));
        }
        for (const auto& key : protected_keys) {
            ASSERT_EQ(ErrorCode::OK, backend.Get(key, value)) << key;
            EXPECT_EQ("protected", value);
        }
    }
}

TEST(OpLogBatchStorageDeleteTest, EmptyNamespaceAndInvalidCluster) {
    FakeHaKvBackend backend;
    OpLogBatchStorage storage("clusterA", backend);
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, storage.DeleteBatchesInRange(1, 0));
    EXPECT_EQ(ErrorCode::OK, storage.DeleteBatchesInRange(1, UINT64_MAX));
    backend.delete_ranges.clear();
    for (const auto* cluster : {"", "/", "a/b"}) {
        OpLogBatchStorage invalid(cluster, backend);
        EXPECT_EQ(ErrorCode::INVALID_PARAMS,
                  invalid.DeleteBatchesInRange(1, 1));
    }
    EXPECT_TRUE(backend.delete_ranges.empty());
}

TEST(OpLogBatchStorageDeleteTest, AppendInterleavedBeforeDeleteSurvives) {
    FakeHaKvBackend backend;
    OpLogBatchStorage storage("clusterA", backend);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));
    ASSERT_EQ(ErrorCode::OK,
              storage.WriteBatchAndAdvancePrefix(MakeBatch(1, 1, 1), prefix));
    backend.before_delete = [&] {
        EXPECT_EQ(ErrorCode::OK,
                  storage.WriteBatchAndAdvancePrefix(
                      MakeBatch(2, 2, 1), {.batch_id = 1, .last_seq = 1}));
    };
    ASSERT_EQ(ErrorCode::OK, storage.DeleteBatchesInRange(1, 1));
    OpLogBatchRecord record;
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST, storage.ReadBatch(1, record));
    EXPECT_EQ(ErrorCode::OK, storage.ReadBatch(2, record));
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    EXPECT_EQ(2u, prefix.batch_id);
}

TEST(OpLogBatchStorageDeleteTest, FailureDoesNotRetryOrExpandRange) {
    // Before mutation, partial deletion, and committed-but-response-lost.
    for (size_t fail_after : {0u, 1u, 3u}) {
        FakeHaKvBackend backend;
        OpLogBatchStorage storage("clusterA", backend);
        for (uint64_t id = 1; id <= 4; ++id) {
            ASSERT_EQ(
                ErrorCode::OK,
                backend.Put(BuildBatchRecordKey("clusterA", id), "record"));
        }
        backend.delete_fail_after = fail_after;
        backend.delete_result = ErrorCode::ETCD_OPERATION_ERROR;
        EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR,
                  storage.DeleteBatchesInRange(1, 3));
        ASSERT_EQ(1u, backend.delete_ranges.size());
        const auto attempted = backend.delete_ranges.front();
        EXPECT_EQ(BuildBatchRecordKey("clusterA", 1), attempted.begin_key);
        EXPECT_EQ(BuildBatchRecordKey("clusterA", 4), attempted.end_key);
        std::string value;
        for (uint64_t id = 1; id <= 4; ++id) {
            EXPECT_EQ(id <= fail_after ? ErrorCode::ETCD_KEY_NOT_EXIST
                                       : ErrorCode::OK,
                      backend.Get(BuildBatchRecordKey("clusterA", id), value));
        }
        backend.delete_fail_after = std::numeric_limits<size_t>::max();
        backend.delete_result = ErrorCode::OK;
        EXPECT_EQ(ErrorCode::OK, storage.DeleteBatchesInRange(1, 3));
        ASSERT_EQ(2u, backend.delete_ranges.size());
        EXPECT_EQ(attempted.begin_key, backend.delete_ranges.back().begin_key);
        EXPECT_EQ(attempted.end_key, backend.delete_ranges.back().end_key);
        EXPECT_EQ(ErrorCode::OK,
                  backend.Get(BuildBatchRecordKey("clusterA", 4), value));
    }
}

TEST(EtcdHaKvBackendDeleteTest, RejectsUnboundedAndReversedRanges) {
    EtcdHaKvBackend backend;
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, backend.DeleteRange("", "z"));
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, backend.DeleteRange("a", ""));
    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              backend.DeleteRange("a", std::string_view("\0", 1)));
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, backend.DeleteRange("z", "a"));
    EXPECT_EQ(ErrorCode::OK, backend.DeleteRange("a", "a"));
}

#ifdef STORE_USE_ETCD
TEST(EtcdHaKvBackendDeleteTest, RealEtcdDeleteWhileAppending) {
    const char* endpoints = std::getenv("MOONCAKE_N10_TEST_ETCD_ENDPOINTS");
    if (endpoints == nullptr) {
        GTEST_SKIP()
            << "Set MOONCAKE_N10_TEST_ETCD_ENDPOINTS for isolated etcd";
    }
    ASSERT_EQ(ErrorCode::OK, EtcdHelper::ConnectToEtcdStoreClient(endpoints));
    EtcdHaKvBackend backend;
    const std::string cluster = "n10-delete-" + std::to_string(getpid());
    OpLogBatchStorage storage(cluster, backend);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));
    ASSERT_EQ(ErrorCode::OK, storage.ClaimProducerView(1));
    ASSERT_EQ(ErrorCode::OK, storage.WriteBatchAndAdvancePrefix(
                                 MakeBatch(1, 1, 1), prefix, 1));
    const std::vector<std::string> protected_keys{
        ha::BuildBatchOpLogSnapshotLatestKey(cluster),
        ha::BuildBatchOpLogSnapshotFallbackKey(cluster),
        ha::BuildBatchOpLogSnapshotMaintenanceKey(cluster),
        ha::BuildBatchOpLogSnapshotCompactionFloorKey(cluster),
        BuildBatchRecordKey(cluster + "-other", 1)};
    for (const auto& key : protected_keys) {
        ASSERT_EQ(ErrorCode::OK, backend.Put(key, "protected"));
    }
    std::thread append([&] {
        for (uint64_t id = 2; id <= 16; ++id) {
            EXPECT_EQ(ErrorCode::OK,
                      storage.WriteBatchAndAdvancePrefix(
                          MakeBatch(id, id, 1),
                          {.batch_id = id - 1, .last_seq = id - 1}, 1));
        }
    });
    for (int i = 0; i < 16; ++i) {
        EXPECT_EQ(ErrorCode::OK, storage.DeleteBatchesInRange(1, 1));
    }
    append.join();
    OpLogBatchRecord record;
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST, storage.ReadBatch(1, record));
    for (uint64_t id = 2; id <= 16; ++id) {
        EXPECT_EQ(ErrorCode::OK, storage.ReadBatch(id, record));
    }
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    EXPECT_EQ(16u, prefix.batch_id);
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey(cluster, UINT64_MAX), "record"));
    EXPECT_EQ(ErrorCode::OK,
              storage.DeleteBatchesInRange(UINT64_MAX, UINT64_MAX));
    EXPECT_EQ(ErrorCode::OK,
              storage.DeleteBatchesInRange(UINT64_MAX, UINT64_MAX));
    std::string value;
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST,
              backend.Get(BuildBatchRecordKey(cluster, UINT64_MAX), value));
    EXPECT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    ViewVersionId view = 0;
    EXPECT_EQ(ErrorCode::OK, storage.ReadProducerView(view));
    EXPECT_EQ(1, view);
    for (const auto& key : protected_keys) {
        EXPECT_EQ(ErrorCode::OK, backend.Get(key, value));
        EXPECT_EQ("protected", value);
    }
}
#endif

TEST(NamespaceMarkerTest, RejectsInvalidIdentityAndPartialEncoding) {
    NamespaceMarker decoded;
    ASSERT_TRUE(DecodeNamespaceMarker(NamespaceMarkerValue(), &decoded));
    EXPECT_EQ("clusterA", decoded.cluster_id);
    EXPECT_EQ("incarnation-old", decoded.incarnation);
    EXPECT_TRUE(decoded.initialized);
    EXPECT_EQ("/oplog/clusterA/namespace-marker",
              BuildNamespaceMarkerKey("clusterA"));
    EXPECT_EQ("/oplog/clusterA/namespace-reset",
              BuildNamespaceResetKey("clusterA"));
    for (const auto& invalid :
         {std::string("{}"), NamespaceMarkerValue() + " trailing",
          std::string("{\"schema_version\":1,\"cluster_id\":\"clusterA\","
                      "\"initialized\":true,\"incarnation\":\"a\","
                      "\"incarnation\":\"b\"}"),
          EncodeNamespaceMarker({.schema_version = 2,
                                 .cluster_id = "clusterA",
                                 .incarnation = "a"}),
          EncodeNamespaceMarker(
              {.cluster_id = "clusterA/other", .incarnation = "a"}),
          EncodeNamespaceMarker({.cluster_id = "clusterA",
                                 .initialized = false,
                                 .incarnation = "a"}),
          EncodeNamespaceMarker(
              {.cluster_id = "clusterA", .incarnation = ""})}) {
        EXPECT_FALSE(DecodeNamespaceMarker(invalid, &decoded)) << invalid;
    }
}

TEST(OpLogNamespaceTest, MissingMarkerResetsEntireClusterOnly) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend, 3);
    SeedNamespace(backend, 2, "clusterB");
    backend.Erase(BuildNamespaceMarkerKey("clusterA"));
    ASSERT_EQ(ErrorCode::OK, backend.Put("/oplog/clusterA/snapshot/latest",
                                         NamespaceSnapshot(3)));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put("/oplog/clusterA/snapshot/maintenance", "old-owner"));
    OpLogBatchStorage storage("clusterA", backend);
    const auto result = storage.EnsureNamespaceReady();
    EXPECT_EQ(NamespaceInitDisposition::kInitializedFresh, result.disposition);
    EXPECT_EQ(ErrorCode::OK, result.error);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));
    EXPECT_EQ((DurablePrefix{0, 0}), prefix);
    ViewVersionId view = -1;
    ASSERT_EQ(ErrorCode::OK, storage.ReadProducerView(view));
    EXPECT_EQ(0, view);
    std::string value;
    for (const auto& key :
         {BuildBatchRecordKey("clusterA", 1),
          std::string("/oplog/clusterA/snapshot/latest"),
          std::string("/oplog/clusterA/snapshot/maintenance")}) {
        EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST, backend.Get(key, value));
    }
    ASSERT_EQ(ErrorCode::OK,
              backend.Get(BuildNamespaceMarkerKey("clusterB"), value));
    EXPECT_EQ(NamespaceMarkerValue("clusterB"), value);
    ASSERT_EQ(ErrorCode::OK,
              backend.Get(BuildBatchRecordKey("clusterB", 2), value));
    EXPECT_EQ(EncodeOpLogBatchRecord(MakeBatch(2, 2, 1)), value);
}

TEST(OpLogNamespaceTest, MatchingCompactedNamespaceIsStrictlyReadOnly) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend, 3);
    backend.Erase(BuildBatchRecordKey("clusterA", 1));
    ASSERT_EQ(
        ErrorCode::OK,
        backend.Put(ha::BuildBatchOpLogSnapshotCompactionFloorKey("clusterA"),
                    "1"));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(ha::BuildBatchOpLogSnapshotLatestKey("clusterA"),
                          NamespaceSnapshot(2)));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(ha::BuildBatchOpLogSnapshotFallbackKey("clusterA"),
                          NamespaceSnapshot(1)));
    const auto puts = backend.puts;
    const auto txns = backend.txns;
    const auto deletes = backend.delete_ranges.size();
    OpLogBatchStorage storage("clusterA", backend);
    const auto result = storage.EnsureNamespaceReady();
    EXPECT_EQ(NamespaceInitDisposition::kValidatedExisting, result.disposition);
    EXPECT_EQ(ErrorCode::OK, result.error);
    EXPECT_EQ(puts, backend.puts);
    EXPECT_EQ(txns, backend.txns);
    EXPECT_EQ(deletes, backend.delete_ranges.size());
    EXPECT_EQ(0u, backend.reset_attempts);
    EXPECT_EQ(NamespaceMarkerValue(), storage.namespace_marker());
    std::string view;
    ASSERT_EQ(ErrorCode::OK,
              backend.Get(BuildProducerViewKey("clusterA"), view));
    EXPECT_EQ("7", view);
}

TEST(OpLogNamespaceTest, UnsafePartialHistoriesResetRatherThanRepair) {
    const std::vector<std::function<void(NamespaceHaKvBackend&)>> corruptions{
        [](auto& b) {
            b.Put(BuildNamespaceMarkerKey("clusterA"),
                  NamespaceMarkerValue("wrong-cluster"));
        },
        [](auto& b) {
            b.Put(BuildNamespaceMarkerKey("clusterA"),
                  EncodeNamespaceMarker({.schema_version = 2,
                                         .cluster_id = "clusterA",
                                         .incarnation = "old"}));
        },
        [](auto& b) {
            b.Put(BuildNamespaceMarkerKey("clusterA"), "partial-json");
        },
        [](auto& b) { b.Erase(BuildDurablePrefixKey("clusterA")); },
        [](auto& b) { b.Erase(BuildProducerViewKey("clusterA")); },
        [](auto& b) {
            b.Erase(ha::BuildBatchOpLogSnapshotCompactionFloorKey("clusterA"));
        },
        [](auto& b) { b.Erase(BuildNamespaceResetKey("clusterA")); },
        [](auto& b) { b.Put(BuildProducerViewKey("clusterA"), "0"); },
        [](auto& b) { b.Put(BuildProducerViewKey("clusterA"), "07"); },
        [](auto& b) { b.Erase(BuildBatchRecordKey("clusterA", 2)); },
        [](auto& b) {
            b.Put(BuildBatchRecordKey("clusterA", 2),
                  EncodeOpLogBatchRecord(MakeBatch(2, 9, 1)));
        },
        [](auto& b) {
            b.Put(ha::BuildBatchOpLogSnapshotCompactionFloorKey("clusterA"),
                  "4");
        },
        [](auto& b) {
            b.Put(ha::BuildBatchOpLogSnapshotCompactionFloorKey("clusterA"),
                  "1");
        },
        [](auto& b) {
            b.Put(ha::BuildBatchOpLogSnapshotLatestKey("clusterA"),
                  "bad-descriptor");
        },
        [](auto& b) {
            b.Put(ha::BuildBatchOpLogSnapshotFallbackKey("clusterA"),
                  NamespaceSnapshot(1));
        },
        [](auto& b) {
            b.Put(ha::BuildBatchOpLogSnapshotLatestKey("clusterA"),
                  NamespaceSnapshot(4));
        },
        [](auto& b) {
            b.Put(ha::BuildBatchOpLogSnapshotLatestKey("clusterA"),
                  NamespaceSnapshot(1));
            b.Put(ha::BuildBatchOpLogSnapshotFallbackKey("clusterA"),
                  NamespaceSnapshot(2));
        },
    };
    for (size_t i = 0; i < corruptions.size(); ++i) {
        SCOPED_TRACE(i);
        NamespaceHaKvBackend backend;
        SeedNamespace(backend, 3);
        corruptions[i](backend);
        OpLogBatchStorage storage("clusterA", backend);
        const auto result = storage.EnsureNamespaceReady();
        ASSERT_EQ(NamespaceInitDisposition::kInitializedFresh,
                  result.disposition);
        EXPECT_EQ(ErrorCode::OK, result.error);
        EXPECT_EQ(1u, backend.reset_deletions);
        EXPECT_NE(NamespaceMarkerValue(), storage.namespace_marker());
        DurablePrefix prefix;
        ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
        EXPECT_EQ((DurablePrefix{0, 0}), prefix);
        OpLogBatchRecord batch;
        EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST, storage.ReadBatch(3, batch));
    }
}

TEST(OpLogNamespaceTest, TransientReadErrorsNeverAuthorizeReset) {
    const std::vector<std::string> keys{
        BuildNamespaceMarkerKey("clusterA"),
        BuildNamespaceResetKey("clusterA"),
        BuildDurablePrefixKey("clusterA"),
        BuildProducerViewKey("clusterA"),
        ha::BuildBatchOpLogSnapshotCompactionFloorKey("clusterA"),
        ha::BuildBatchOpLogSnapshotLatestKey("clusterA"),
        ha::BuildBatchOpLogSnapshotFallbackKey("clusterA")};
    for (const auto& key : keys) {
        SCOPED_TRACE(key);
        NamespaceHaKvBackend backend;
        SeedNamespace(backend, 1);
        backend.FailNextGetForKey(key, ErrorCode::ETCD_OPERATION_ERROR);
        OpLogBatchStorage storage("clusterA", backend);
        const auto result = storage.EnsureNamespaceReady();
        EXPECT_EQ(NamespaceInitDisposition::kRetryableFailure,
                  result.disposition);
        EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, result.error);
        EXPECT_EQ(0u, backend.reset_attempts);
    }
    NamespaceHaKvBackend backend;
    SeedNamespace(backend, 1);
    backend.FailNextRange(ErrorCode::ETCD_OPERATION_ERROR);
    OpLogBatchStorage storage("clusterA", backend);
    EXPECT_EQ(NamespaceInitDisposition::kRetryableFailure,
              storage.EnsureNamespaceReady().disposition);
    EXPECT_EQ(0u, backend.reset_attempts);
}

TEST(OpLogNamespaceTest, ConcurrentFirstResetCannotDeleteCompletedBaseline) {
    NamespaceHaKvBackend backend;
    OpLogBatchStorage first("clusterA", backend);
    OpLogBatchStorage second("clusterA", backend);
    backend.before_reset = [&] {
        ASSERT_EQ(NamespaceInitDisposition::kInitializedFresh,
                  second.EnsureNamespaceReady().disposition);
        ASSERT_EQ(ErrorCode::OK, second.ClaimProducerView(7));
        ASSERT_EQ(ErrorCode::OK, second.WriteBatchAndAdvancePrefix(
                                     MakeBatch(1, 1, 1), {0, 0}, 7));
    };
    const auto result = first.EnsureNamespaceReady();
    EXPECT_EQ(NamespaceInitDisposition::kInitializedFresh, result.disposition);
    EXPECT_EQ(ErrorCode::OK, result.error);
    EXPECT_EQ(1u, backend.reset_deletions);
    EXPECT_EQ(second.namespace_marker(), first.namespace_marker());
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, first.ReadDurablePrefix(prefix));
    EXPECT_EQ((DurablePrefix{1, 1}), prefix);
}

TEST(OpLogNamespaceTest,
     InterruptedResetWaitsForOwnerThenTakesOverExpiredLease) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend, 2);
    backend.Erase(BuildNamespaceMarkerKey("clusterA"));
    backend.interrupt_reset = true;
    OpLogBatchStorage first("clusterA", backend);
    EXPECT_EQ(NamespaceInitDisposition::kRetryableFailure,
              first.EnsureNamespaceReady().disposition);
    const auto deletes = backend.reset_deletions;
    OpLogBatchStorage second("clusterA", backend);
    EXPECT_EQ(NamespaceInitDisposition::kRetryableFailure,
              second.EnsureNamespaceReady().disposition);
    EXPECT_EQ(deletes, backend.reset_deletions);
    backend.reset_owner_live = false;
    EXPECT_EQ(NamespaceInitDisposition::kInitializedFresh,
              second.EnsureNamespaceReady().disposition);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, second.InitDurablePrefix(prefix));
    EXPECT_EQ((DurablePrefix{0, 0}), prefix);
}

TEST(OpLogNamespaceTest, UnconfirmedBaselineCannotAuthorizeReadiness) {
    NamespaceHaKvBackend backend;
    backend.baseline_ack_unknown = true;
    OpLogBatchStorage first("clusterA", backend);
    EXPECT_EQ(NamespaceInitDisposition::kRetryableFailure,
              first.EnsureNamespaceReady().disposition);
    EXPECT_TRUE(first.namespace_marker().empty());
    EXPECT_TRUE(first.cold_start_required());
    OpLogBatchStorage competitor("clusterA", backend);
    EXPECT_EQ(NamespaceInitDisposition::kRetryableFailure,
              competitor.EnsureNamespaceReady().disposition);
    EXPECT_EQ(NamespaceInitDisposition::kRetryableFailure,
              first.EnsureNamespaceReady().disposition);
    EXPECT_TRUE(competitor.namespace_marker().empty());
    EXPECT_EQ(1u, backend.reset_deletions);
    std::string prepared_marker;
    ASSERT_EQ(ErrorCode::OK, backend.Get(BuildNamespaceMarkerKey("clusterA"),
                                         prepared_marker));
    NamespaceMarker decoded;
    ASSERT_TRUE(DecodeNamespaceMarker(prepared_marker, &decoded));
    OpLogBatchStorage writer("clusterA", backend);
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              writer.BindNamespaceMarker(prepared_marker));
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, writer.ClaimProducerView(7));

    backend.reset_owner_live = false;
    backend.baseline_ack_unknown = false;
    EXPECT_EQ(NamespaceInitDisposition::kInitializedFresh,
              first.EnsureNamespaceReady().disposition);
    EXPECT_EQ(ErrorCode::OK, first.ValidateNamespaceControls());
}

TEST(OpLogNamespaceTest, UnknownPublicationRetriesWithoutLosingColdDecision) {
    NamespaceHaKvBackend backend;
    backend.reset_result =
        KvWriteResult::FromError(ErrorCode::ETCD_OPERATION_ERROR);
    OpLogBatchStorage storage("clusterA", backend);
    EXPECT_EQ(NamespaceInitDisposition::kRetryableFailure,
              storage.EnsureNamespaceReady().disposition);
    EXPECT_TRUE(storage.namespace_marker().empty());
    EXPECT_TRUE(storage.cold_start_required());
    EXPECT_EQ(NamespaceInitDisposition::kInitializedFresh,
              storage.EnsureNamespaceReady().disposition);
    EXPECT_EQ(1u, backend.reset_deletions);
}

TEST(OpLogNamespaceTest, CommittedResetReadFailureKeepsColdDecision) {
    NamespaceHaKvBackend backend;
    backend.after_reset = [&] {
        backend.FailNextGet(ErrorCode::ETCD_OPERATION_ERROR);
    };
    OpLogBatchStorage storage("clusterA", backend);
    EXPECT_EQ(NamespaceInitDisposition::kRetryableFailure,
              storage.EnsureNamespaceReady().disposition);
    EXPECT_TRUE(storage.cold_start_required());
    EXPECT_EQ(NamespaceInitDisposition::kInitializedFresh,
              storage.EnsureNamespaceReady().disposition);
    EXPECT_EQ(1u, backend.reset_deletions);
}

TEST(OpLogNamespaceTest, ConcurrentAppendDuringValidationDoesNotResetHistory) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend, 1);
    bool appended = false;
    backend.before_range = [&](std::string_view begin) {
        if (appended || begin.find("/batches/") == std::string_view::npos)
            return;
        appended = true;
        ASSERT_EQ(ErrorCode::OK,
                  backend.Put(BuildBatchRecordKey("clusterA", 2),
                              EncodeOpLogBatchRecord(MakeBatch(2, 2, 1))));
        ASSERT_EQ(ErrorCode::OK, backend.Put(BuildDurablePrefixKey("clusterA"),
                                             EncodeDurablePrefix({2, 2})));
    };
    OpLogBatchStorage storage("clusterA", backend);
    EXPECT_EQ(NamespaceInitDisposition::kValidatedExisting,
              storage.EnsureNamespaceReady().disposition);
    EXPECT_EQ(0u, backend.reset_attempts);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    EXPECT_EQ((DurablePrefix{2, 2}), prefix);
}

TEST(OpLogNamespaceTest,
     ConcurrentCompactionDuringValidationDoesNotResetHistory) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend, 3);
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(ha::BuildBatchOpLogSnapshotLatestKey("clusterA"),
                          NamespaceSnapshot(2)));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(ha::BuildBatchOpLogSnapshotFallbackKey("clusterA"),
                          NamespaceSnapshot(1)));
    bool compacted = false;
    backend.before_range = [&](std::string_view begin) {
        if (compacted || begin.find("/batches/") == std::string_view::npos)
            return;
        compacted = true;
        ASSERT_EQ(ErrorCode::OK,
                  backend.Put(
                      ha::BuildBatchOpLogSnapshotCompactionFloorKey("clusterA"),
                      "1"));
        backend.Erase(BuildBatchRecordKey("clusterA", 1));
    };
    OpLogBatchStorage storage("clusterA", backend);
    EXPECT_EQ(NamespaceInitDisposition::kValidatedExisting,
              storage.EnsureNamespaceReady().disposition);
    EXPECT_EQ(0u, backend.reset_attempts);
}

TEST(OpLogNamespaceTest, SustainedAppendsDoNotStarveBoundedValidation) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend, 257);
    uint64_t id = 257;
    backend.before_range = [&](std::string_view begin) {
        if (begin.find("/batches/") == std::string_view::npos) return;
        ++id;
        backend.Put(BuildProducerViewKey("clusterA"), "7");
        backend.Put(BuildBatchRecordKey("clusterA", id),
                    EncodeOpLogBatchRecord(MakeBatch(id, id, 1)));
        backend.Put(BuildDurablePrefixKey("clusterA"),
                    EncodeDurablePrefix({id, id}));
    };
    OpLogBatchStorage storage("clusterA", backend);
    EXPECT_EQ(NamespaceInitDisposition::kValidatedExisting,
              storage.EnsureNamespaceReady().disposition);
    EXPECT_EQ(0u, backend.reset_attempts);
    EXPECT_EQ(260u, id);
    EXPECT_FALSE(storage.cold_start_required());
}

TEST(OpLogNamespaceTest, CancellationStopsBetweenHistoryPages) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend, 513);
    size_t pages = 0;
    bool cancelled = false;
    backend.before_range = [&](std::string_view begin) {
        if (begin.find("/batches/") == std::string_view::npos) return;
        if (++pages == 2) cancelled = true;
    };
    OpLogBatchStorage storage("clusterA", backend);
    const auto result =
        storage.EnsureNamespaceReady([&] { return cancelled; });
    EXPECT_EQ(ErrorCode::ETCD_CTX_CANCELLED, result.error);
    EXPECT_EQ(NamespaceInitDisposition::kRetryableFailure, result.disposition);
    EXPECT_EQ(2u, pages);
    EXPECT_EQ(0u, backend.reset_attempts);
}

TEST(OpLogNamespaceTest, ProducerCannotInitializeOrWriteAnUngatedNamespace) {
    NamespaceHaKvBackend backend;
    OpLogBatchStorage storage("clusterA", backend);
    DurablePrefix prefix;
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              storage.InitDurablePrefix(prefix));
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, storage.ClaimProducerView(7));
    EXPECT_EQ(0u, backend.reset_attempts);
    SeedNamespace(backend);
    EXPECT_EQ(
        ErrorCode::ETCD_TRANSACTION_FAIL,
        storage.WriteBatchAndAdvancePrefix(MakeBatch(1, 1, 1), {0, 0}, 7));
    ASSERT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              storage.WriteBatchAndAdvancePrefix(MakeBatch(1, 1, 1), {0, 0}));
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, storage.ClaimProducerView(0));
    ASSERT_EQ(ErrorCode::OK, storage.ClaimProducerView(7));
    EXPECT_EQ(ErrorCode::OK, storage.WriteBatchAndAdvancePrefix(
                                 MakeBatch(1, 1, 1), {0, 0}, 7));
}

TEST(OpLogNamespaceTest, OldWriterCannotReclaimAfterResetWithReusedView) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend);
    OpLogBatchStorage old("clusterA", backend);
    ASSERT_EQ(ErrorCode::OK, old.ClaimProducerView(7));
    const auto old_marker = old.namespace_marker();
    backend.Erase(BuildNamespaceMarkerKey("clusterA"));
    OpLogBatchStorage fresh("clusterA", backend);
    ASSERT_EQ(NamespaceInitDisposition::kInitializedFresh,
              fresh.EnsureNamespaceReady().disposition);
    ASSERT_EQ(ErrorCode::OK, fresh.ClaimProducerView(7));
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, old.ClaimProducerView(7));
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              old.WriteBatchAndAdvancePrefix(MakeBatch(1, 1, 1), {0, 0}, 7));
    EXPECT_EQ(old_marker, old.namespace_marker());
    DurablePrefix prefix;
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, old.InitDurablePrefix(prefix));
    ASSERT_EQ(ErrorCode::OK, fresh.ReadDurablePrefix(prefix));
    EXPECT_EQ((DurablePrefix{0, 0}), prefix);
}

TEST(OpLogNamespaceTest, FailedFirstBindRetainsIncarnationAndRejectsRebinding) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend);
    const auto old_marker = NamespaceMarkerValue();
    const auto new_marker = NamespaceMarkerValue("clusterA", "new-incarnation");
    backend.Put(BuildNamespaceMarkerKey("clusterA"), new_marker);
    OpLogBatchStorage writer("clusterA", backend);
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              writer.BindNamespaceMarker(old_marker));
    EXPECT_EQ(old_marker, writer.namespace_marker());
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              writer.BindNamespaceMarker(new_marker));
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, writer.ClaimProducerView(7));
}

TEST(OpLogNamespaceTest, WriteTransactionComparesResetControlAndIncarnation) {
    for (const bool change_marker : {false, true}) {
        NamespaceHaKvBackend backend;
        SeedNamespace(backend);
        OpLogBatchStorage writer("clusterA", backend);
        ASSERT_EQ(ErrorCode::OK, writer.ClaimProducerView(7));
        backend.before_txn = [&] {
            if (change_marker) {
                backend.Put(
                    BuildNamespaceMarkerKey("clusterA"),
                    NamespaceMarkerValue("clusterA", "new-incarnation"));
            } else {
                backend.Put(BuildNamespaceResetKey("clusterA"), "reset-owner");
            }
        };
        EXPECT_EQ(
            ErrorCode::ETCD_TRANSACTION_FAIL,
            writer.WriteBatchAndAdvancePrefix(MakeBatch(1, 1, 1), {0, 0}, 7));
        DurablePrefix prefix;
        ASSERT_EQ(ErrorCode::OK, writer.ReadDurablePrefix(prefix));
        EXPECT_EQ((DurablePrefix{0, 0}), prefix);
    }
}

TEST(OpLogNamespaceTest, UnknownWriteCannotReconcileIdenticalBatchAcrossReset) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend);
    OpLogBatchStorage writer("clusterA", backend);
    ASSERT_EQ(ErrorCode::OK, writer.ClaimProducerView(7));
    backend.FailNextCommittedTxn(ErrorCode::ETCD_OPERATION_ERROR);
    backend.after_txn = [&] {
        backend.Erase(BuildNamespaceMarkerKey("clusterA"));
        OpLogBatchStorage replacement("clusterA", backend);
        ASSERT_EQ(NamespaceInitDisposition::kInitializedFresh,
                  replacement.EnsureNamespaceReady().disposition);
        ASSERT_EQ(ErrorCode::OK, replacement.ClaimProducerView(7));
        ASSERT_EQ(ErrorCode::OK, replacement.WriteBatchAndAdvancePrefix(
                                     MakeBatch(1, 1, 1), {0, 0}, 7));
    };
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              writer.WriteBatchAndAdvancePrefix(MakeBatch(1, 1, 1), {0, 0}, 7));
}

TEST(OpLogNamespaceTest,
     ObservedMissingMarkerRemainsFreshWhenAnotherOwnerFinishes) {
    NamespaceHaKvBackend backend;
    size_t marker_reads = 0;
    backend.before_get = [&](std::string_view key) {
        if (key == BuildNamespaceMarkerKey("clusterA") && ++marker_reads == 2) {
            SeedNamespace(backend);
        }
    };
    OpLogBatchStorage storage("clusterA", backend);
    EXPECT_EQ(NamespaceInitDisposition::kInitializedFresh,
              storage.EnsureNamespaceReady().disposition);
    EXPECT_EQ(0u, backend.reset_attempts);
}

TEST(OpLogNamespaceTest, ResetOwnerFencesOldWriterBeforeDeletingAnyBatches) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend);
    OpLogBatchStorage old("clusterA", backend);
    ASSERT_EQ(ErrorCode::OK, old.ClaimProducerView(7));
    backend.Erase(BuildNamespaceMarkerKey("clusterA"));
    backend.after_reset_claim = [&] {
        EXPECT_EQ(
            ErrorCode::ETCD_TRANSACTION_FAIL,
            old.WriteBatchAndAdvancePrefix(MakeBatch(1, 1, 1), {0, 0}, 7));
        OpLogBatchStorage competitor("clusterA", backend);
        EXPECT_EQ(NamespaceInitDisposition::kRetryableFailure,
                  competitor.EnsureNamespaceReady().disposition);
        EXPECT_EQ(0u, backend.reset_deletions);
    };
    OpLogBatchStorage standby("clusterA", backend);
    EXPECT_EQ(NamespaceInitDisposition::kInitializedFresh,
              standby.EnsureNamespaceReady().disposition);
    EXPECT_EQ(1u, backend.reset_deletions);
}

TEST(OpLogNamespaceTest,
     RejectedResetAndInvalidCommittedBaselineCannotBecomeReady) {
    NamespaceHaKvBackend backend;
    backend.reject_reset = true;
    OpLogBatchStorage storage("clusterA", backend);
    auto result = storage.EnsureNamespaceReady();
    EXPECT_EQ(NamespaceInitDisposition::kResetFailed, result.disposition);
    EXPECT_EQ(ErrorCode::NOT_SUPPORTED, result.error);
    EXPECT_EQ(0u, backend.reset_deletions);
    backend.reject_reset = false;
    backend.after_reset = [&] {
        backend.Erase(BuildDurablePrefixKey("clusterA"));
    };
    result = storage.EnsureNamespaceReady();
    EXPECT_EQ(NamespaceInitDisposition::kResetFailed, result.disposition);
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, result.error);
    EXPECT_TRUE(storage.namespace_marker().empty());
}

TEST(OpLogNamespaceTest, ProducerClaimCannotCrossResetTransactionBoundary) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend);
    OpLogBatchStorage writer("clusterA", backend);
    backend.before_txn = [&] {
        backend.Put(BuildNamespaceMarkerKey("clusterA"),
                    NamespaceMarkerValue("clusterA", "new-incarnation"));
    };
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, writer.ClaimProducerView(7));
    EXPECT_EQ(NamespaceMarkerValue(), writer.namespace_marker());
    ViewVersionId view = -1;
    ASSERT_EQ(ErrorCode::OK, writer.ReadProducerView(view));
    EXPECT_EQ(0, view);
}

TEST(OpLogNamespaceTest, PaginationDetectsGapBeyondFirstBatchPage) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend, 258);
    backend.Erase(BuildBatchRecordKey("clusterA", 257));
    OpLogBatchStorage storage("clusterA", backend);
    EXPECT_EQ(NamespaceInitDisposition::kInitializedFresh,
              storage.EnsureNamespaceReady().disposition);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    EXPECT_EQ((DurablePrefix{0, 0}), prefix);
}

TEST(OpLogNamespaceTest, ColdDecisionSurvivesTransientReadsAndOtherOwner) {
    for (const bool corrupt_marker : {false, true}) {
        NamespaceHaKvBackend backend;
        if (corrupt_marker) {
            SeedNamespace(backend);
            backend.Put(BuildNamespaceMarkerKey("clusterA"), "corrupt");
        }
        backend.FailNextGetForKey(BuildDurablePrefixKey("clusterA"),
                                  ErrorCode::ETCD_OPERATION_ERROR);
        OpLogBatchStorage storage("clusterA", backend);
        EXPECT_EQ(NamespaceInitDisposition::kRetryableFailure,
                  storage.EnsureNamespaceReady().disposition);
        EXPECT_TRUE(storage.cold_start_required());
        EXPECT_EQ(0u, backend.reset_attempts);
        SeedNamespace(backend, 1);
        EXPECT_EQ(NamespaceInitDisposition::kInitializedFresh,
                  storage.EnsureNamespaceReady().disposition);
        EXPECT_EQ(NamespaceInitDisposition::kInitializedFresh,
                  storage.EnsureNamespaceReady().disposition);
        EXPECT_EQ(0u, backend.reset_attempts);
    }
}

TEST(OpLogNamespaceTest, WrongTypedControlsResetRatherThanRetryForever) {
    const std::vector<std::string> keys{
        BuildNamespaceMarkerKey("clusterA"),
        BuildNamespaceResetKey("clusterA"),
        BuildDurablePrefixKey("clusterA"),
        BuildProducerViewKey("clusterA"),
        ha::BuildBatchOpLogSnapshotCompactionFloorKey("clusterA"),
        ha::BuildBatchOpLogSnapshotLatestKey("clusterA"),
        ha::BuildBatchOpLogSnapshotFallbackKey("clusterA")};
    for (const auto& key : keys) {
        SCOPED_TRACE(key);
        NamespaceHaKvBackend backend;
        SeedNamespace(backend, 2);
        backend.SetWrongType(key);
        OpLogBatchStorage storage("clusterA", backend);
        EXPECT_EQ(NamespaceInitDisposition::kInitializedFresh,
                  storage.EnsureNamespaceReady().disposition);
        EXPECT_TRUE(storage.cold_start_required());
        EXPECT_EQ(1u, backend.reset_deletions);
        EXPECT_EQ(ErrorCode::OK, storage.ValidateNamespaceControls());
    }
}

TEST(OpLogNamespaceTest, WrongTypedRangeIsUnsafeButTimeoutDoesNotReset) {
    for (const auto error : {ErrorCode::INCOMPLETE_OPLOG_CATCH_UP,
                             ErrorCode::ETCD_OPERATION_ERROR}) {
        NamespaceHaKvBackend backend;
        SeedNamespace(backend, 1);
        backend.FailNextRange(error);
        OpLogBatchStorage storage("clusterA", backend);
        EXPECT_EQ(error == ErrorCode::INCOMPLETE_OPLOG_CATCH_UP
                      ? NamespaceInitDisposition::kInitializedFresh
                      : NamespaceInitDisposition::kRetryableFailure,
                  storage.EnsureNamespaceReady().disposition);
        EXPECT_EQ(error == ErrorCode::INCOMPLETE_OPLOG_CATCH_UP ? 1u : 0u,
                  backend.reset_deletions);
    }
}

TEST(OpLogNamespaceTest, PollingRejectsLostControlsWithoutResetOrHistoryScan) {
    const std::vector<std::string> keys{
        BuildNamespaceMarkerKey("clusterA"), BuildNamespaceResetKey("clusterA"),
        BuildDurablePrefixKey("clusterA"), BuildProducerViewKey("clusterA"),
        ha::BuildBatchOpLogSnapshotCompactionFloorKey("clusterA")};
    for (const auto& key : keys) {
        for (const bool wrong_type : {false, true}) {
            SCOPED_TRACE(key);
            NamespaceHaKvBackend backend;
            SeedNamespace(backend, 1);
            OpLogBatchStorage storage("clusterA", backend);
            ASSERT_EQ(NamespaceInitDisposition::kValidatedExisting,
                      storage.EnsureNamespaceReady().disposition);
            if (wrong_type)
                backend.SetWrongType(key);
            else
                backend.Erase(key);
            const auto puts = backend.puts;
            const auto txns = backend.txns;
            const auto ranges = backend.range_limits().size();
            const auto deletes = backend.delete_ranges.size();
            EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP,
                      storage.ValidateNamespaceControls());
            EXPECT_EQ(puts, backend.puts);
            EXPECT_EQ(txns, backend.txns);
            EXPECT_EQ(ranges, backend.range_limits().size());
            EXPECT_EQ(deletes, backend.delete_ranges.size());
            EXPECT_EQ(0u, backend.reset_attempts);
        }
    }
}

TEST(OpLogNamespaceTest, PollingControlsTolerateContinuousPrefixAdvances) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend, 1);
    OpLogBatchStorage storage("clusterA", backend);
    ASSERT_EQ(NamespaceInitDisposition::kValidatedExisting,
              storage.EnsureNamespaceReady().disposition);
    uint64_t id = 1;
    backend.before_get = [&](std::string_view key) {
        if (key != BuildDurablePrefixKey("clusterA")) return;
        ++id;
        backend.Put(BuildBatchRecordKey("clusterA", id),
                    EncodeOpLogBatchRecord(MakeBatch(id, id, 1)));
        backend.Put(BuildDurablePrefixKey("clusterA"),
                    EncodeDurablePrefix({id, id}));
    };
    const auto ranges = backend.range_limits().size();
    EXPECT_EQ(ErrorCode::OK, storage.ValidateNamespaceControls());
    EXPECT_EQ(3u, id);
    EXPECT_EQ(ranges, backend.range_limits().size());
    EXPECT_EQ(0u, backend.reset_attempts);
    EXPECT_FALSE(storage.cold_start_required());
}

TEST(OpLogNamespaceTest, PollingControlsRejectInvalidShapesAndRelations) {
    const std::vector<KvPair> corruptions{
        {BuildDurablePrefixKey("clusterA"), "broken"},
        {BuildDurablePrefixKey("clusterA"), EncodeDurablePrefix({0, 1})},
        {BuildProducerViewKey("clusterA"), "0"},
        {BuildProducerViewKey("clusterA"), "07"},
        {ha::BuildBatchOpLogSnapshotCompactionFloorKey("clusterA"), "01"},
        {ha::BuildBatchOpLogSnapshotCompactionFloorKey("clusterA"), "2"},
        {ha::BuildBatchOpLogSnapshotCompactionFloorKey("clusterA"), "1"},
        {BuildNamespaceResetKey("clusterA"), "owner"}};
    for (const auto& corruption : corruptions) {
        SCOPED_TRACE(corruption.key + "=" + corruption.value);
        NamespaceHaKvBackend backend;
        SeedNamespace(backend, 1);
        OpLogBatchStorage storage("clusterA", backend);
        ASSERT_EQ(NamespaceInitDisposition::kValidatedExisting,
                  storage.EnsureNamespaceReady().disposition);
        backend.Put(corruption.key, corruption.value);
        EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP,
                  storage.ValidateNamespaceControls());
        EXPECT_EQ(0u, backend.reset_attempts);
    }
}

TEST(OpLogNamespaceTest, ContinuousPruningRetriesWithoutDestroyingHistory) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend, 10);
    uint64_t floor = 0;
    backend.before_range = [&](std::string_view begin) {
        if (begin.find("/batches/") == std::string_view::npos) return;
        ++floor;
        backend.Put(ha::BuildBatchOpLogSnapshotLatestKey("clusterA"),
                    NamespaceSnapshot(floor + 1));
        backend.Put(ha::BuildBatchOpLogSnapshotFallbackKey("clusterA"),
                    NamespaceSnapshot(floor));
        backend.Put(ha::BuildBatchOpLogSnapshotCompactionFloorKey("clusterA"),
                    std::to_string(floor));
        backend.Erase(BuildBatchRecordKey("clusterA", floor));
    };
    OpLogBatchStorage storage("clusterA", backend);
    EXPECT_EQ(NamespaceInitDisposition::kRetryableFailure,
              storage.EnsureNamespaceReady().disposition);
    EXPECT_EQ(0u, backend.reset_attempts);
    EXPECT_FALSE(storage.cold_start_required());
    backend.before_range = nullptr;
    EXPECT_EQ(NamespaceInitDisposition::kValidatedExisting,
              storage.EnsureNamespaceReady().disposition);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    EXPECT_EQ((DurablePrefix{10, 10}), prefix);
}

TEST(OpLogNamespaceTest, PollingFenceRejectsIncarnationReplacement) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend, 1);
    OpLogBatchStorage storage("clusterA", backend);
    ASSERT_EQ(NamespaceInitDisposition::kValidatedExisting,
              storage.EnsureNamespaceReady().disposition);
    backend.before_get = [&](std::string_view key) {
        if (key != BuildProducerViewKey("clusterA")) return;
        backend.Put(BuildNamespaceMarkerKey("clusterA"),
                    NamespaceMarkerValue("clusterA", "replacement"));
    };
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              storage.ValidateNamespaceControls());
    EXPECT_EQ(0u, backend.reset_attempts);
    EXPECT_EQ(NamespaceMarkerValue(), storage.namespace_marker());
}

TEST(OpLogNamespaceTest, PollingControlsPropagateTransientErrorsWithoutReset) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend, 1);
    OpLogBatchStorage storage("clusterA", backend);
    ASSERT_EQ(NamespaceInitDisposition::kValidatedExisting,
              storage.EnsureNamespaceReady().disposition);
    backend.FailNextGetForKey(BuildProducerViewKey("clusterA"),
                              ErrorCode::ETCD_OPERATION_ERROR);
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR,
              storage.ValidateNamespaceControls());
    EXPECT_FALSE(storage.cold_start_required());
    EXPECT_EQ(0u, backend.reset_attempts);
    EXPECT_EQ(ErrorCode::OK, storage.ValidateNamespaceControls());
}

TEST(OpLogNamespaceTest, TypedMarkerCompareCannotResetConcurrentGoodBaseline) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend, 1);
    backend.SetWrongType(BuildNamespaceMarkerKey("clusterA"));
    backend.before_reset = [&] {
        backend.wrong_types.clear();
        SeedNamespace(backend, 2);
    };
    OpLogBatchStorage storage("clusterA", backend);
    EXPECT_EQ(NamespaceInitDisposition::kInitializedFresh,
              storage.EnsureNamespaceReady().disposition);
    EXPECT_EQ(0u, backend.reset_deletions);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    EXPECT_EQ((DurablePrefix{2, 2}), prefix);
}

TEST(OpLogNamespaceTest, PollingControlsRetryConcurrentSnapshotPublication) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend, 1);
    OpLogBatchStorage storage("clusterA", backend);
    ASSERT_EQ(NamespaceInitDisposition::kValidatedExisting,
              storage.EnsureNamespaceReady().disposition);
    bool published = false;
    backend.before_get = [&](std::string_view key) {
        if (published ||
            key != ha::BuildBatchOpLogSnapshotCompactionFloorKey("clusterA"))
            return;
        published = true;
        backend.Put(BuildBatchRecordKey("clusterA", 2),
                    EncodeOpLogBatchRecord(MakeBatch(2, 2, 1)));
        backend.Put(BuildDurablePrefixKey("clusterA"),
                    EncodeDurablePrefix({2, 2}));
        backend.Put(ha::BuildBatchOpLogSnapshotLatestKey("clusterA"),
                    NamespaceSnapshot(2));
        backend.Put(ha::BuildBatchOpLogSnapshotFallbackKey("clusterA"),
                    NamespaceSnapshot(1));
        backend.Put(ha::BuildBatchOpLogSnapshotCompactionFloorKey("clusterA"),
                    "1");
        backend.Erase(BuildBatchRecordKey("clusterA", 1));
    };
    const auto ranges = backend.range_limits().size();
    EXPECT_EQ(ErrorCode::OK, storage.ValidateNamespaceControls());
    EXPECT_FALSE(storage.cold_start_required());
    EXPECT_EQ(ranges, backend.range_limits().size());
    EXPECT_EQ(0u, backend.reset_attempts);
}

TEST(OpLogNamespaceTest, MidHistoryGapResetsUnderContinuousAppends) {
    NamespaceHaKvBackend backend;
    SeedNamespace(backend, 3);
    backend.Erase(BuildBatchRecordKey("clusterA", 2));
    uint64_t next_batch = 4;
    bool appending = true;
    backend.before_range = [&](std::string_view begin) {
        if (!appending || begin.find("/batches/") == std::string_view::npos)
            return;
        backend.Put(
            BuildBatchRecordKey("clusterA", next_batch),
            EncodeOpLogBatchRecord(MakeBatch(next_batch, next_batch, 1)));
        backend.Put(BuildDurablePrefixKey("clusterA"),
                    EncodeDurablePrefix({next_batch, next_batch}));
        backend.Put(BuildProducerViewKey("clusterA"),
                    std::to_string(next_batch + 4));
        ++next_batch;
    };
    backend.before_reset = [&] { appending = false; };
    OpLogBatchStorage storage("clusterA", backend);
    const auto result = storage.EnsureNamespaceReady();
    EXPECT_EQ(NamespaceInitDisposition::kInitializedFresh, result.disposition);
    EXPECT_EQ(1u, backend.reset_attempts);
    EXPECT_EQ(1u, backend.reset_deletions);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    EXPECT_EQ((DurablePrefix{0, 0}), prefix);
}

TEST(OpLogNamespaceTest, StablePrefixRejectsOrphanTailIncludingEmptyHistory) {
    for (const uint64_t prefix_id : {0u, 1u}) {
        for (const uint64_t gap : {1u, 3u}) {
            SCOPED_TRACE(prefix_id);
            SCOPED_TRACE(gap);
            NamespaceHaKvBackend backend;
            SeedNamespace(backend, prefix_id);
            const auto orphan_id = prefix_id + gap;
            backend.Put(
                BuildBatchRecordKey("clusterA", orphan_id),
                EncodeOpLogBatchRecord(MakeBatch(orphan_id, orphan_id, 1)));
            OpLogBatchStorage storage("clusterA", backend);
            EXPECT_EQ(NamespaceInitDisposition::kInitializedFresh,
                      storage.EnsureNamespaceReady().disposition);
            EXPECT_EQ(1u, backend.reset_deletions);
            DurablePrefix prefix;
            ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
            EXPECT_EQ((DurablePrefix{0, 0}), prefix);
        }
    }
}

}  // namespace mooncake::test
