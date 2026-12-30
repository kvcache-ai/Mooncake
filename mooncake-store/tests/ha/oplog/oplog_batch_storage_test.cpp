#include "ha/oplog/oplog_batch_storage.h"

#include <gtest/gtest.h>
#include <xxhash.h>

#include <unistd.h>

#include <cstdlib>
#include <functional>
#include <limits>
#include <map>
#include <mutex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "etcd_helper.h"
#include "ha/kv/etcd_ha_kv_backend.h"
#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_types.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "ha/snapshot/object/snapshot_object_store.h"
#include "ha_metric_manager.h"

namespace mooncake::test {
namespace {

class FakeHaKvBackend : public HaKvBackend {
   public:
    ErrorCode Get(std::string_view key, std::string& value) override {
        if (next_get_key_error_ != ErrorCode::OK &&
            key == next_get_error_key_) {
            ErrorCode err = next_get_key_error_;
            if (--next_get_key_error_count_ == 0) {
                next_get_key_error_ = ErrorCode::OK;
                next_get_error_key_.clear();
            }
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
    void FailNextGetForKey(std::string key, ErrorCode err, size_t count = 1) {
        next_get_error_key_ = std::move(key);
        next_get_key_error_ = count > 0 ? err : ErrorCode::OK;
        next_get_key_error_count_ = count;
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
    size_t next_get_key_error_count_{0};
    ErrorCode next_range_error_{ErrorCode::OK};
    ErrorCode next_txn_error_{ErrorCode::OK};
    ErrorCode next_committed_txn_error_{ErrorCode::OK};
    std::vector<size_t> range_limits_;
};

class InMemorySnapshotObjectStore : public SnapshotObjectStore {
   public:
    tl::expected<void, std::string> UploadBytes(
        const std::string& key, std::string_view data) override {
        std::lock_guard<std::mutex> lock(mu_);
        if (fail_next_upload_) {
            fail_next_upload_ = false;
            return tl::make_unexpected("injected upload failure");
        }
        const auto* begin = reinterpret_cast<const uint8_t*>(data.data());
        objects_[key].assign(begin, begin + data.size());
        return {};
    }

    tl::expected<void, std::string> DownloadBytes(const std::string& key,
                                                  std::string& data) override {
        std::lock_guard<std::mutex> lock(mu_);
        ++download_count_;
        if (throw_next_download_) {
            throw_next_download_ = false;
            throw std::runtime_error("injected download exception");
        }
        if (fail_next_download_) {
            fail_next_download_ = false;
            return tl::make_unexpected("injected download failure");
        }
        auto it = objects_.find(key);
        if (it == objects_.end()) {
            return tl::make_unexpected("not_found: " + key);
        }
        data.assign(reinterpret_cast<const char*>(it->second.data()),
                    it->second.size());
        return {};
    }

    tl::expected<void, std::string> DeleteObject(
        const std::string& key) override {
        std::lock_guard<std::mutex> lock(mu_);
        if (fail_next_delete_) {
            fail_next_delete_ = false;
            return tl::make_unexpected("injected delete failure");
        }
        objects_.erase(key);
        return {};
    }

    tl::expected<void, std::string> DeleteObjectsWithPrefix(
        const std::string& prefix) override {
        std::lock_guard<std::mutex> lock(mu_);
        for (auto it = objects_.begin(); it != objects_.end();) {
            if (it->first.rfind(prefix, 0) == 0) {
                it = objects_.erase(it);
            } else {
                ++it;
            }
        }
        return {};
    }

    tl::expected<void, std::string> ListObjectsWithPrefix(
        const std::string& prefix,
        std::vector<std::string>& object_keys) override {
        std::lock_guard<std::mutex> lock(mu_);
        object_keys.clear();
        for (const auto& [k, _] : objects_) {
            if (k.rfind(prefix, 0) == 0) {
                object_keys.push_back(k);
            }
        }
        return {};
    }

    bool IsNotFoundError(const std::string& error) const override {
        return error.rfind("not_found:", 0) == 0;
    }

    std::string GetConnectionInfo() const override { return "in-memory"; }

    size_t ObjectCount() const {
        std::lock_guard<std::mutex> lock(mu_);
        return objects_.size();
    }

    bool HasObject(const std::string& key) const {
        std::lock_guard<std::mutex> lock(mu_);
        return objects_.count(key) > 0;
    }

    void MutateObject(const std::string& key,
                      const std::function<void(std::vector<uint8_t>&)>& fn) {
        std::lock_guard<std::mutex> lock(mu_);
        fn(objects_.at(key));
    }

    void FailNextUpload() {
        std::lock_guard<std::mutex> lock(mu_);
        fail_next_upload_ = true;
    }
    void FailNextDelete() {
        std::lock_guard<std::mutex> lock(mu_);
        fail_next_delete_ = true;
    }

    void FailNextDownload(bool enabled = true) {
        std::lock_guard<std::mutex> lock(mu_);
        fail_next_download_ = enabled;
    }
    void ThrowOnNextDownload(bool enabled = true) {
        std::lock_guard<std::mutex> lock(mu_);
        throw_next_download_ = enabled;
    }
    size_t DownloadCount() const {
        std::lock_guard<std::mutex> lock(mu_);
        return download_count_;
    }

   private:
    mutable std::mutex mu_;
    std::map<std::string, std::vector<uint8_t>> objects_;
    bool fail_next_upload_{false};
    bool fail_next_download_{false};
    bool throw_next_download_{false};
    bool fail_next_delete_{false};
    size_t download_count_{0};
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

TEST(OpLogBatchStorageExternalBodyTest,
     OffloadsBodiesAndRoundTripsMixedInlineAndExternalBatches) {
    FakeHaKvBackend backend;
    InMemorySnapshotObjectStore object_store;
    OpLogBatchStorage inline_writer("clusterA", backend);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, inline_writer.InitDurablePrefix(prefix));

    // Batch 1 written inline.
    const auto b1 = MakeBatch(/*batch_id=*/1, /*first_seq=*/1, /*count=*/2);
    ASSERT_EQ(ErrorCode::OK,
              inline_writer.WriteBatchAndAdvancePrefix(b1, prefix));
    prefix = {.batch_id = 1, .last_seq = 2};

    // Batches 2..6 offloaded to external object store.
    OpLogBatchStorage ext_writer("clusterA", backend, object_store,
                                 /*external_body_threshold_bytes=*/0);
    std::vector<OpLogBatchRecord> expected{b1};
    for (uint64_t id = 2; id <= 6; ++id) {
        auto batch = MakeBatch(id, prefix.last_seq + 1, /*count=*/4);
        ASSERT_EQ(ErrorCode::OK,
                  ext_writer.WriteBatchAndAdvancePrefix(batch, prefix));
        std::string raw_kv;
        ASSERT_EQ(ErrorCode::OK,
                  backend.Get(BuildBatchRecordKey("clusterA", id), raw_kv));
        EXPECT_TRUE(IsOpLogBatchPointer(raw_kv));
        EXPECT_LT(raw_kv.size(), 160u);
        prefix = {.batch_id = id, .last_seq = batch.last_seq};
        expected.push_back(std::move(batch));
    }
    EXPECT_EQ(5u, object_store.ObjectCount());

    // Reader without write threshold reads both inline and external batches
    // (including parallel external download path for >=2 pointers).
    OpLogBatchStorage reader("clusterA", backend, object_store);
    std::vector<OpLogBatchRecord> batches;
    ASSERT_EQ(ErrorCode::OK, reader.ReadBatchesAfter(0, 10, batches));
    ASSERT_EQ(expected.size(), batches.size());
    for (size_t i = 0; i < expected.size(); ++i) {
        EXPECT_EQ(expected[i].batch_id, batches[i].batch_id);
        EXPECT_EQ(expected[i].first_seq, batches[i].first_seq);
        EXPECT_EQ(expected[i].last_seq, batches[i].last_seq);
        ASSERT_EQ(expected[i].entries.size(), batches[i].entries.size());
        EXPECT_EQ(expected[i].entries.front().payload,
                  batches[i].entries.front().payload);
    }

    // Reader without an object store fails closed on external pointers.
    OpLogBatchStorage no_store_reader("clusterA", backend);
    OpLogBatchRecord single;
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, no_store_reader.ReadBatch(2, single));
}

TEST(OpLogBatchStorageExternalBodyTest,
     FailsClosedOnCorruptedOrMissingExternalBody) {
    FakeHaKvBackend backend;
    InMemorySnapshotObjectStore object_store;
    OpLogBatchStorage storage("clusterA", backend, object_store,
                              /*external_body_threshold_bytes=*/0);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));
    ASSERT_EQ(ErrorCode::OK,
              storage.WriteBatchAndAdvancePrefix(MakeBatch(1, 1, 3), prefix));

    std::string raw_ptr;
    ASSERT_EQ(ErrorCode::OK,
              backend.Get(BuildBatchRecordKey("clusterA", 1), raw_ptr));
    OpLogBatchPointer ptr;
    ASSERT_TRUE(DecodeOpLogBatchPointer(raw_ptr, &ptr));

    // Corrupt a byte -> checksum mismatch.
    object_store.MutateObject(
        ptr.body_key, [](std::vector<uint8_t>& buf) { buf.back() ^= 0xFFu; });
    OpLogBatchRecord out;
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, storage.ReadBatch(1, out));

    // Truncate -> size mismatch.
    object_store.MutateObject(
        ptr.body_key, [](std::vector<uint8_t>& buf) { buf.pop_back(); });
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, storage.ReadBatch(1, out));

    // Delete object -> missing body.
    ASSERT_TRUE(object_store.DeleteObject(ptr.body_key).has_value());
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST, storage.ReadBatch(1, out));
}

TEST(OpLogBatchStorageExternalBodyTest,
     CleansUpUncommittedBodyOnFenceAndPreservesWinnerOnAmbiguousCommit) {
    FakeHaKvBackend backend;
    InMemorySnapshotObjectStore object_store;
    OpLogBatchStorage storage("clusterA", backend, object_store,
                              /*external_body_threshold_bytes=*/0);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));
    ASSERT_EQ(ErrorCode::OK, storage.ClaimProducerView(8));

    // Stale producer view (7 < 8) is fenced -> uploaded orphan body cleaned up.
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              storage.WriteBatchAndAdvancePrefix(MakeBatch(1, 1, 2), prefix,
                                                 /*producer_view_version=*/7));
    EXPECT_EQ(0u, object_store.ObjectCount());

    // Ambiguous committed Txn error -> winner body must NOT be deleted.
    backend.FailNextCommittedTxn(ErrorCode::ETCD_OPERATION_ERROR);
    EXPECT_EQ(ErrorCode::OK,
              storage.WriteBatchAndAdvancePrefix(MakeBatch(1, 1, 2), prefix,
                                                 /*producer_view_version=*/8));
    EXPECT_EQ(1u, object_store.ObjectCount());
    OpLogBatchRecord round_tripped;
    EXPECT_EQ(ErrorCode::OK, storage.ReadBatch(1, round_tripped));
    EXPECT_EQ(2u, round_tripped.entries.size());
}

TEST(OpLogBatchStorageExternalBodyTest,
     DeleteBatchesInRangeDeletesExternalBodiesBeforeKvPointers) {
    FakeHaKvBackend backend;
    InMemorySnapshotObjectStore object_store;
    OpLogBatchStorage storage("clusterA", backend, object_store,
                              /*external_body_threshold_bytes=*/0);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));
    for (uint64_t id = 1; id <= 4; ++id) {
        auto batch = MakeBatch(id, id, 1);
        ASSERT_EQ(ErrorCode::OK,
                  storage.WriteBatchAndAdvancePrefix(batch, prefix));
        prefix = {.batch_id = id, .last_seq = id};
    }
    ASSERT_EQ(4u, object_store.ObjectCount());

    // If external object deletion fails, KV pointers remain intact so retry
    // succeeds without leaking external objects.
    object_store.FailNextDelete();
    EXPECT_EQ(ErrorCode::PERSISTENT_FAIL, storage.DeleteBatchesInRange(1, 3));
    std::string raw_kv;
    EXPECT_EQ(ErrorCode::OK,
              backend.Get(BuildBatchRecordKey("clusterA", 1), raw_kv));
    EXPECT_EQ(ErrorCode::OK,
              backend.Get(BuildBatchRecordKey("clusterA", 3), raw_kv));

    // Retry succeeds and leaves only batch 4 in both KV and object store.
    ASSERT_EQ(ErrorCode::OK, storage.DeleteBatchesInRange(1, 3));
    EXPECT_EQ(1u, object_store.ObjectCount());
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST,
              backend.Get(BuildBatchRecordKey("clusterA", 1), raw_kv));
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST,
              backend.Get(BuildBatchRecordKey("clusterA", 3), raw_kv));
    OpLogBatchRecord remaining;
    EXPECT_EQ(ErrorCode::OK, storage.ReadBatch(4, remaining));
    EXPECT_EQ(4u, remaining.batch_id);
}

TEST(OpLogBatchStorageExternalBodyTest,
     TwoStagePrepareCommitAndSafeCleanupPreserveCommittedWinner) {
    FakeHaKvBackend backend;
    InMemorySnapshotObjectStore object_store;
    OpLogBatchStorage storage("clusterA", backend, object_store,
                              /*external_body_threshold_bytes=*/0);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));

    const auto batch1 = MakeBatch(/*batch_id=*/1, /*first_seq=*/1, /*count=*/2);
    const auto batch2 = MakeBatch(/*batch_id=*/2, /*first_seq=*/3, /*count=*/2);
    auto txn1 = storage.PrepareWriteTxn(batch1);
    auto txn2 = storage.PrepareWriteTxn(batch2);
    ASSERT_TRUE(txn1.has_value());
    ASSERT_TRUE(txn2.has_value());
    EXPECT_EQ(2u, object_store.ObjectCount());

    // Commit batch 1 cleanly; destroying txn1 must NOT delete its object.
    ASSERT_EQ(ErrorCode::OK, (*txn1)->Commit(batch1, prefix));
    txn1->reset();
    EXPECT_EQ(2u, object_store.ObjectCount());

    // Destroying uncommitted txn2 automatically cleans up its external body.
    txn2->reset();
    EXPECT_EQ(1u, object_store.ObjectCount());

    OpLogBatchRecord read_back;
    ASSERT_EQ(ErrorCode::OK, storage.ReadBatch(1, read_back));
    EXPECT_EQ(2u, read_back.entries.size());
}

TEST(OpLogBatchStorageTest,
     ScanBatchesAfterStreamsExternalBatchesInOrderWithEarlyStop) {
    FakeHaKvBackend backend;
    InMemorySnapshotObjectStore object_store;
    OpLogBatchStorage storage("clusterA", backend, object_store,
                              /*external_body_threshold_bytes=*/0);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));

    constexpr uint64_t kTotalBatches = 24;
    for (uint64_t b = 1; b <= kTotalBatches; ++b) {
        auto batch = MakeBatch(b, (b - 1) * 2 + 1, 2);
        ASSERT_EQ(ErrorCode::OK,
                  storage.WriteBatchAndAdvancePrefix(batch, prefix));
        prefix = {.batch_id = b, .last_seq = b * 2};
    }

    // Stream all 24 external batches across the bounded sliding window (> 16)
    // and verify strict ascending batch_id order.
    std::vector<uint64_t> seen_all;
    {
        auto stream = storage.ScanBatchesAfter(0, /*limit=*/64,
                                               /*serializable=*/false);
        while (auto batch = stream.Next()) {
            seen_all.push_back(batch->batch_id);
        }
        ASSERT_EQ(ErrorCode::OK, stream.status());
        EXPECT_EQ(kTotalBatches, stream.fetched_count());
    }
    ASSERT_EQ(kTotalBatches, seen_all.size());
    for (uint64_t b = 1; b <= kTotalBatches; ++b) {
        EXPECT_EQ(b, seen_all[b - 1]);
    }

    // Delete batch 20's external object, then stop cleanly at batch 10: early
    // stream destruction must cancel prefetch without surfacing trailing
    // errors.
    std::string raw_ptr20;
    ASSERT_EQ(ErrorCode::OK,
              backend.Get(BuildBatchRecordKey("clusterA", 20), raw_ptr20));
    OpLogBatchPointer ptr20;
    ASSERT_TRUE(DecodeOpLogBatchPointer(raw_ptr20, &ptr20));
    ASSERT_TRUE(object_store.DeleteObject(ptr20.body_key).has_value());

    std::vector<uint64_t> seen_prefix;
    {
        auto stream = storage.ScanBatchesAfter(0, /*limit=*/64,
                                               /*serializable=*/false);
        while (auto batch = stream.Next()) {
            seen_prefix.push_back(batch->batch_id);
            if (batch->batch_id >= 10) {
                break;
            }
        }
        ASSERT_EQ(ErrorCode::OK, stream.status());
        EXPECT_EQ(kTotalBatches, stream.fetched_count());
    }
    ASSERT_EQ(10u, seen_prefix.size());
    EXPECT_EQ(10u, seen_prefix.back());
}

TEST(OpLogBatchStorageExternalBodyTest,
     PreservesCommittedBodyAcrossTransientErrorsAndUploadFailure) {
    FakeHaKvBackend backend;
    InMemorySnapshotObjectStore store;
    OpLogBatchStorage storage("clusterA", backend, store, 0);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));
    ASSERT_EQ(ErrorCode::OK, storage.ClaimProducerView(8));

    // Stage-1 upload failure fails without advancing KV.
    const auto b1 = MakeBatch(1, 1, 2);
    store.FailNextUpload();
    EXPECT_EQ(ErrorCode::PERSISTENT_FAIL,
              storage.WriteBatchAndAdvancePrefix(b1, prefix, 8));
    EXPECT_EQ(0u, store.ObjectCount());

    auto txn1 = storage.PrepareWriteTxn(b1, 8);
    ASSERT_TRUE(txn1.has_value());
    EXPECT_EQ(1u, store.ObjectCount());

    // Retryable Txn error and retryable ReadProducerView keep staged body.
    backend.FailNextTxn(ErrorCode::ETCD_CTX_CANCELLED);
    EXPECT_EQ(ErrorCode::ETCD_CTX_CANCELLED, (*txn1)->Commit(b1, prefix));
    EXPECT_EQ(1u, store.ObjectCount());

    backend.FailNextCommittedTxn(ErrorCode::ETCD_OPERATION_ERROR);
    backend.FailNextGetForKey(BuildProducerViewKey("clusterA"),
                              ErrorCode::ETCD_OPERATION_ERROR);
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, (*txn1)->Commit(b1, prefix));
    EXPECT_EQ(1u, store.ObjectCount());

    // Stage-2 idempotent retry skips S3 GET via exact kv_value fast path.
    store.FailNextDownload();
    const size_t dl_before = store.DownloadCount();
    EXPECT_EQ(ErrorCode::OK, (*txn1)->Commit(b1, prefix));
    EXPECT_EQ(dl_before, store.DownloadCount());
    store.FailNextDownload(false);
    txn1->reset();

    // Fencing after our batch committed must NOT delete the committed object.
    const auto b2 = MakeBatch(2, 3, 2);
    auto txn2 = storage.PrepareWriteTxn(b2, 8);
    ASSERT_TRUE(txn2.has_value());
    ASSERT_EQ(ErrorCode::OK, (*txn2)->Commit(b2, {1, 2}));
    ASSERT_EQ(ErrorCode::OK, storage.ClaimProducerView(9));
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, (*txn2)->Commit(b2, {1, 2}));
    txn2->reset();
    OpLogBatchRecord b2_read;
    ASSERT_EQ(ErrorCode::OK, storage.ReadBatch(2, b2_read));
    EXPECT_EQ(2u, b2_read.entries.size());

    // One-shot WriteBatchAndAdvancePrefix fails safe if Get fails after Txn.
    backend.FailNextCommittedTxn(ErrorCode::ETCD_OPERATION_ERROR);
    backend.FailNextGetForKey(BuildBatchRecordKey("clusterA", 3),
                              ErrorCode::ETCD_OPERATION_ERROR);
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR,
              storage.WriteBatchAndAdvancePrefix(MakeBatch(3, 5, 2), {2, 4}));
    OpLogBatchRecord recovered;
    ASSERT_EQ(ErrorCode::OK, storage.ReadBatch(3, recovered));
    EXPECT_EQ(2u, recovered.entries.size());
}

TEST(OpLogBatchStorageExternalBodyTest,
     AmbiguousCommitPreservesBodyOnMissingKvWhileStagedTxnCleansUp) {
    FakeHaKvBackend backend;
    InMemorySnapshotObjectStore store;
    OpLogBatchStorage storage("clusterA", backend, store, 0);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));
    ASSERT_EQ(ErrorCode::OK, storage.ClaimProducerView(8));

    // (a) Ambiguous ETCD_OPERATION_ERROR with unchanged producer_view and
    // missing batch_key (e.g. delayed Raft proposal not yet applied) must
    // preserve the uploaded .mcob when the txn is destroyed.
    const auto b1 = MakeBatch(1, 1, 2);
    auto txn1 = storage.PrepareWriteTxn(b1, 8);
    ASSERT_TRUE(txn1.has_value());
    ASSERT_EQ(1u, store.ObjectCount());

    backend.FailNextTxn(ErrorCode::ETCD_OPERATION_ERROR);
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, (*txn1)->Commit(b1, prefix));
    txn1->reset();
    EXPECT_EQ(1u, store.ObjectCount());

    // Same fail-safe invariant for one-shot WriteBatchAndAdvancePrefix.
    backend.FailNextTxn(ErrorCode::ETCD_OPERATION_ERROR);
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR,
              storage.WriteBatchAndAdvancePrefix(b1, prefix, 8));
    EXPECT_EQ(2u, store.ObjectCount());

    // (b) Destroying a never-committed kStaged txn deletes its .mcob.
    auto txn2 = storage.PrepareWriteTxn(MakeBatch(2, 3, 2), 8);
    ASSERT_TRUE(txn2.has_value());
    EXPECT_EQ(3u, store.ObjectCount());
    txn2->reset();
    EXPECT_EQ(2u, store.ObjectCount());
}

TEST(OpLogBatchStorageExternalBodyTest,
     CommitRetryReturnsTransientReadErrorsInsteadOfFalseFence) {
    FakeHaKvBackend backend;
    InMemorySnapshotObjectStore store;
    OpLogBatchStorage storage("clusterA", backend, store, 0);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));
    ASSERT_EQ(ErrorCode::OK, storage.ClaimProducerView(8));

    const auto b1 = MakeBatch(1, 1, 2);
    auto txn = storage.PrepareWriteTxn(b1, 8);
    ASSERT_TRUE(txn.has_value());
    ASSERT_EQ(1u, store.ObjectCount());

    // Attempt 1 commits in KV but fails ambiguously while ReadProducerView also
    // hits a transient error.
    backend.FailNextCommittedTxn(ErrorCode::ETCD_OPERATION_ERROR);
    backend.FailNextGetForKey(BuildProducerViewKey("clusterA"),
                              ErrorCode::ETCD_OPERATION_ERROR);
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, (*txn)->Commit(b1, prefix));
    EXPECT_EQ(1u, store.ObjectCount());

    // Attempt 2 fails compare (ETCD_TRANSACTION_FAIL because Attempt 1 already
    // committed); transient ReadDurablePrefix error must stay retryable instead
    // of returning ETCD_TRANSACTION_FAIL (which would falsely fence primary).
    // count=2 covers both the canonical-prefix recheck and ReadDurablePrefix.
    backend.FailNextGetForKey(BuildDurablePrefixKey("clusterA"),
                              ErrorCode::ETCD_OPERATION_ERROR, 2);
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, (*txn)->Commit(b1, prefix));
    EXPECT_EQ(1u, store.ObjectCount());

    // Attempt 3: transient Get on batch_record_key must also stay retryable.
    backend.FailNextGetForKey(BuildBatchRecordKey("clusterA", 1),
                              ErrorCode::ETCD_OPERATION_ERROR);
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, (*txn)->Commit(b1, prefix));
    EXPECT_EQ(1u, store.ObjectCount());

    // Attempt 4 resolves the already-committed batch cleanly.
    EXPECT_EQ(ErrorCode::OK, (*txn)->Commit(b1, prefix));
    txn->reset();
    OpLogBatchRecord read_back;
    ASSERT_EQ(ErrorCode::OK, storage.ReadBatch(1, read_back));
    EXPECT_EQ(2u, read_back.entries.size());
}

TEST(OpLogBatchStorageExternalBodyTest,
     ScanBatchesAfterHandlesDownloadExceptionWithoutDeadlock) {
    FakeHaKvBackend backend;
    InMemorySnapshotObjectStore store;
    OpLogBatchStorage storage("clusterA", backend, store, 0);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));

    for (uint64_t id = 1; id <= 4; ++id) {
        auto batch = MakeBatch(id, id, 1);
        ASSERT_EQ(ErrorCode::OK,
                  storage.WriteBatchAndAdvancePrefix(batch, prefix));
        prefix = {.batch_id = id, .last_seq = id};
    }

    store.ThrowOnNextDownload();
    auto stream = storage.ScanBatchesAfter(0, /*limit=*/16);
    while (stream.Next().has_value()) {
    }
    EXPECT_EQ(ErrorCode::INTERNAL_ERROR, stream.status());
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

}  // namespace mooncake::test
