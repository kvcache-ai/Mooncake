#include "ha/oplog/oplog_batch_standby_reader.h"

#include <gtest/gtest.h>
#include <xxhash.h>

#include <map>
#include <functional>
#include <string_view>
#include <string>
#include <vector>

#include "ha/kv/ha_kv_backend.h"
#include "ha/oplog/oplog_applier.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/standby_metadata_store.h"
#include "mock_metadata_store.h"

namespace mooncake::test {
namespace {

class FakeHaKvBackend : public HaKvBackend {
   public:
    ErrorCode DeleteRange(std::string_view, std::string_view) override {
        return ErrorCode::INVALID_PARAMS;
    }

    ErrorCode Get(std::string_view key, std::string& value) override {
        if (key.rfind("/oplog/clusterA/batches/", 0) == 0) {
            ++batch_get_calls_;
        }
        if (next_get_error_ != ErrorCode::OK) {
            auto error = next_get_error_;
            next_get_error_ = ErrorCode::OK;
            return error;
        }
        auto it = values_.find(std::string(key));
        if (it == values_.end()) {
            return ErrorCode::ETCD_KEY_NOT_EXIST;
        }
        value = it->second;
        return ErrorCode::OK;
    }
    ErrorCode Put(std::string_view key, std::string_view value) override {
        values_[std::string(key)] = std::string(value);
        return ErrorCode::OK;
    }
    ErrorCode Range(std::string_view begin_key, std::string_view end_key,
                    size_t limit, std::vector<KvPair>& kvs) override {
        ++range_calls_;
        return RangeFrom(values_, begin_key, end_key, limit, kvs);
    }
    ErrorCode RangeSerializable(std::string_view begin_key,
                                std::string_view end_key, size_t limit,
                                std::vector<KvPair>& kvs) {
        ++serializable_range_calls_;
        if (before_serializable_range) {
            auto callback = std::move(before_serializable_range);
            callback();
        }
        return RangeFrom(local_view_enabled_ ? local_values_ : values_,
                         begin_key, end_key, limit, kvs);
    }
    bool SupportsTxn() const override { return true; }
    ErrorCode Txn(const KvTxn&) override { return ErrorCode::OK; }

    int range_calls() const { return range_calls_; }
    int serializable_range_calls() const { return serializable_range_calls_; }
    int batch_get_calls() const { return batch_get_calls_; }
    size_t last_range_limit{0};
    std::function<void()> before_range;
    std::function<void()> before_serializable_range;
    void Erase(std::string_view key) { values_.erase(std::string(key)); }
    void FailNextGet(ErrorCode error) { next_get_error_ = error; }
    void FailNextRange(ErrorCode error) { next_range_error_ = error; }
    void PublishLocal(std::string_view key) {
        local_view_enabled_ = true;
        const auto it = values_.find(std::string(key));
        if (it != values_.end()) local_values_[it->first] = it->second;
    }

   private:
    ErrorCode RangeFrom(const std::map<std::string, std::string>& values,
                        std::string_view begin_key, std::string_view end_key,
                        size_t limit, std::vector<KvPair>& kvs) {
        last_range_limit = limit;
        if (before_range) {
            auto callback = std::move(before_range);
            callback();
        }
        if (next_range_error_ != ErrorCode::OK) {
            auto error = next_range_error_;
            next_range_error_ = ErrorCode::OK;
            return error;
        }
        kvs.clear();
        for (const auto& [key, value] : values) {
            if (key >= begin_key && key < end_key) {
                kvs.push_back({.key = key, .value = value});
                if (limit != 0 && kvs.size() >= limit) break;
            }
        }
        return ErrorCode::OK;
    }
    std::map<std::string, std::string> values_;
    std::map<std::string, std::string> local_values_;
    bool local_view_enabled_{false};
    int range_calls_{0};
    int serializable_range_calls_{0};
    int batch_get_calls_{0};
    ErrorCode next_get_error_{ErrorCode::OK};
    ErrorCode next_range_error_{ErrorCode::OK};
};

OpLogEntry MakeEntry(uint64_t sequence_id) {
    OpLogEntry entry;
    entry.sequence_id = sequence_id;
    entry.op_type = OpType::REMOVE;
    entry.tenant_id = "tenant";
    entry.object_key = "key" + std::to_string(sequence_id);
    entry.checksum = static_cast<uint32_t>(
        XXH32(entry.payload.data(), entry.payload.size(), 0));
    entry.prefix_hash = static_cast<uint32_t>(
        XXH32(entry.object_key.data(), entry.object_key.size(), 0));
    return entry;
}

OpLogBatchRecord MakeBatch(uint64_t batch_id, uint64_t first_seq,
                           uint64_t last_seq) {
    OpLogBatchRecord batch;
    batch.batch_id = batch_id;
    batch.first_seq = first_seq;
    batch.last_seq = last_seq;
    for (uint64_t seq = first_seq; seq <= last_seq; ++seq) {
        batch.entries.push_back(MakeEntry(seq));
    }
    return batch;
}

}  // namespace

TEST(OpLogBatchStandbyReaderTest, CompactionFloorBoundariesAndDeletion) {
    FakeHaKvBackend backend;
    const std::string floor_key = "/oplog/clusterA/snapshot/compaction_floor";
    backend.Put(BuildDurablePrefixKey("clusterA"),
                EncodeDurablePrefix({.batch_id = 2, .last_seq = 2}));
    backend.Put(BuildBatchRecordKey("clusterA", 2),
                EncodeOpLogBatchRecord(MakeBatch(2, 2, 2)));
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, "clusterA");
    applier.Recover(2);
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);
    ASSERT_EQ(ErrorCode::OK,
              reader.SetBaselineCursor({.batch_id = 2, .last_seq = 2}));
    EXPECT_EQ(ErrorCode::OK, reader.PollOnce().error);
    for (const auto* value : {"1", "2", "3", "18446744073709551615"}) {
        backend.Put(floor_key, value);
        if (std::string(value) == "2") {
            backend.Erase(BuildBatchRecordKey("clusterA", 2));
        }
        const auto poll = reader.PollOnce();
        if (std::string(value) == "1" || std::string(value) == "2") {
            EXPECT_EQ(OpLogBatchStandbyPollDisposition::OK, poll.disposition);
        } else {
            EXPECT_EQ(OpLogBatchStandbyPollDisposition::REBOOTSTRAP_REQUIRED,
                      poll.disposition);
            EXPECT_EQ(0u, poll.applied_entries);
        }
        EXPECT_EQ(3u, applier.GetExpectedSequenceId());
    }
    backend.Erase(floor_key);
    backend.Put(BuildBatchRecordKey("clusterA", 2),
                EncodeOpLogBatchRecord(MakeBatch(2, 2, 2)));
    EXPECT_EQ(ErrorCode::OK, reader.PollOnce().error);
}

TEST(OpLogBatchStandbyReaderTest, InvalidFloorFailsClosed) {
    for (const auto* value :
         {"", "-1", "+1", " 1", "1 ", "1x", "18446744073709551616"}) {
        SCOPED_TRACE(value);
        FakeHaKvBackend backend;
        backend.Put("/oplog/clusterA/snapshot/compaction_floor", value);
        MockMetadataStore metadata;
        OpLogApplier applier(&metadata, "clusterA");
        OpLogBatchStorage reader_storage("clusterA", backend);
        OpLogBatchStandbyReader reader(reader_storage, applier);
        EXPECT_EQ(OpLogBatchStandbyPollDisposition::FATAL,
                  reader.PollOnce().disposition);
    }
}

TEST(OpLogBatchStandbyReaderTest, FloorAdvancingDuringPollRequiresRebootstrap) {
    FakeHaKvBackend backend;
    backend.Put(BuildDurablePrefixKey("clusterA"),
                EncodeDurablePrefix({.batch_id = 3, .last_seq = 3}));
    backend.Put(BuildBatchRecordKey("clusterA", 3),
                EncodeOpLogBatchRecord(MakeBatch(3, 3, 3)));
    backend.before_range = [&] {
        backend.Put("/oplog/clusterA/snapshot/compaction_floor", "2");
    };
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, "clusterA");
    applier.Recover(1);
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);
    ASSERT_EQ(ErrorCode::OK,
              reader.SetBaselineCursor({.batch_id = 1, .last_seq = 1}));
    const auto result = reader.PollOnce();
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::REBOOTSTRAP_REQUIRED,
              result.disposition);
    EXPECT_EQ(2u, result.compaction_floor);
    EXPECT_EQ(0u, result.applied_entries);
    EXPECT_EQ(2u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest,
     FloorAdvancingPastPrefixWithNewerBatchesRequiresRebootstrap) {
    FakeHaKvBackend backend;
    backend.Put(BuildDurablePrefixKey("clusterA"),
                EncodeDurablePrefix({.batch_id = 3, .last_seq = 3}));
    backend.Put(BuildBatchRecordKey("clusterA", 4),
                EncodeOpLogBatchRecord(MakeBatch(4, 4, 4)));
    backend.Put(BuildBatchRecordKey("clusterA", 5),
                EncodeOpLogBatchRecord(MakeBatch(5, 5, 5)));
    bool compacted = false;
    backend.before_range = [&] {
        if (compacted) return;
        compacted = true;
        backend.Put("/oplog/clusterA/snapshot/compaction_floor", "3");
    };
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, "clusterA");
    applier.Recover(1);
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);
    ASSERT_EQ(ErrorCode::OK,
              reader.SetBaselineCursor({.batch_id = 1, .last_seq = 1}));
    const auto result = reader.PollOnce(/*max_batches=*/2);
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::REBOOTSTRAP_REQUIRED,
              result.disposition);
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, result.error);
    EXPECT_EQ(3u, result.compaction_floor);
    EXPECT_FALSE(result.has_more_pages);
    EXPECT_EQ(0u, result.applied_batches);
    EXPECT_EQ(2u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, FailsWhenRangeSkipsPastDurablePrefix) {
    for (const auto mode : {OpLogBatchStandbyReadMode::SERIALIZABLE,
                            OpLogBatchStandbyReadMode::LINEARIZABLE}) {
        SCOPED_TRACE(static_cast<int>(mode));
        FakeHaKvBackend backend;
        backend.Put(BuildDurablePrefixKey("clusterA"),
                    EncodeDurablePrefix({.batch_id = 3, .last_seq = 3}));
        backend.Put(BuildBatchRecordKey("clusterA", 2),
                    EncodeOpLogBatchRecord(MakeBatch(2, 2, 2)));
        backend.Put(BuildBatchRecordKey("clusterA", 4),
                    EncodeOpLogBatchRecord(MakeBatch(4, 4, 4)));
        backend.Put(BuildBatchRecordKey("clusterA", 5),
                    EncodeOpLogBatchRecord(MakeBatch(5, 5, 5)));
        MockMetadataStore metadata;
        OpLogApplier applier(&metadata, "clusterA");
        applier.Recover(1);
        OpLogBatchStorage reader_storage("clusterA", backend);
        OpLogBatchStandbyReader reader(reader_storage, applier);
        ASSERT_EQ(ErrorCode::OK,
                  reader.SetBaselineCursor({.batch_id = 1, .last_seq = 1}));
        const auto result = reader.PollOnce(/*max_batches=*/2, mode);
        EXPECT_EQ(OpLogBatchStandbyPollDisposition::FATAL, result.disposition);
        EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, result.error);
        EXPECT_FALSE(result.has_more_pages);
        EXPECT_EQ(1u, result.applied_batches);
        EXPECT_EQ(3u, applier.GetExpectedSequenceId());
    }
}

TEST(OpLogBatchStandbyReaderTest, FloorDoesNotHideUnknownSuffixGap) {
    FakeHaKvBackend backend;
    backend.Put("/oplog/clusterA/snapshot/compaction_floor", "1");
    backend.Put(BuildDurablePrefixKey("clusterA"),
                EncodeDurablePrefix({.batch_id = 3, .last_seq = 3}));
    backend.Put(BuildBatchRecordKey("clusterA", 3),
                EncodeOpLogBatchRecord(MakeBatch(3, 3, 3)));
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, "clusterA");
    applier.Recover(1);
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);
    ASSERT_EQ(ErrorCode::OK,
              reader.SetBaselineCursor({.batch_id = 1, .last_seq = 1}));
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::FATAL,
              reader.PollOnce().disposition);
    EXPECT_EQ(2u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest,
     CompactionRetryKeepsSuffixWaitDespiteAccumulatedProgress) {
    class FailOnceLeaseRemovalStore : public MockMetadataStore {
       public:
        std::function<void()> on_failure;

        bool RemoveWeightLease(uint64_t lease_id,
                               const WeightRevisionIdentity& identity,
                               uint64_t generation) override {
            if (on_failure) {
                auto callback = std::move(on_failure);
                callback();
                return false;
            }
            return MockMetadataStore::RemoveWeightLease(lease_id, identity,
                                                        generation);
        }
    } metadata;
    const WeightRevisionLease lease{
        .lease_id = 1,
        .identity = {.tenant_id = "tenant",
                     .name_space = "production",
                     .resource_id = "model",
                     .revision = "v1",
                     .weight_generation = 1},
        .holder = "reader",
        .expires_at_ms = 100,
        .fenced_metadata_generation = 1,
    };
    ASSERT_TRUE(metadata.PutWeightLease(lease));
    auto lease_batch = MakeBatch(2, 2, 2);
    auto& entry = lease_batch.entries.front();
    entry.op_type = OpType::WEIGHT_LEASE_DELETE;
    entry.object_key = MakeWeightLeaseMetadataKey(lease.lease_id);
    const auto payload = struct_pack::serialize(WeightLeaseDeleteOp{
        .lease_id = lease.lease_id,
        .identity = lease.identity,
        .fenced_metadata_generation = lease.fenced_metadata_generation,
    });
    entry.payload.assign(payload.begin(), payload.end());
    entry.checksum = static_cast<uint32_t>(
        XXH32(entry.payload.data(), entry.payload.size(), 0));
    entry.prefix_hash = static_cast<uint32_t>(
        XXH32(entry.object_key.data(), entry.object_key.size(), 0));

    FakeHaKvBackend backend;
    backend.Put(BuildDurablePrefixKey("clusterA"),
                EncodeDurablePrefix({.batch_id = 3, .last_seq = 3}));
    for (uint64_t id = 1; id <= 3; ++id) {
        backend.Put(BuildBatchRecordKey("clusterA", id),
                    EncodeOpLogBatchRecord(id == 2 ? lease_batch
                                                   : MakeBatch(id, id, id)));
    }
    backend.PublishLocal(BuildBatchRecordKey("clusterA", 1));
    backend.PublishLocal(BuildBatchRecordKey("clusterA", 2));
    // The first pass applies batch 1, then fails to apply batch 2 while
    // compaction advances to the applied cursor. The retry applies batch 2,
    // but the local view still lacks batch 3.
    metadata.on_failure = [&] {
        backend.Put("/oplog/clusterA/snapshot/compaction_floor", "1");
    };
    OpLogApplier applier(&metadata, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    const auto waiting = reader.PollOnce(/*max_batches=*/2);

    ASSERT_EQ(ErrorCode::OK, waiting.error);
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::WAITING_FOR_SUFFIX,
              waiting.disposition);
    EXPECT_EQ(2u, waiting.applied_batches);
    EXPECT_FALSE(waiting.has_more_pages);
    EXPECT_EQ(3u, applier.GetExpectedSequenceId());
    EXPECT_FALSE(metadata.GetWeightLease(lease.lease_id).has_value());
    const auto cursor = reader.GetLastAppliedDurablePrefix();
    ASSERT_TRUE(cursor.has_value());
    EXPECT_EQ(2u, cursor->batch_id);
    EXPECT_EQ(2u, cursor->last_seq);

    backend.PublishLocal(BuildBatchRecordKey("clusterA", 3));
    const auto complete = reader.PollOnce(/*max_batches=*/2);
    ASSERT_EQ(ErrorCode::OK, complete.error);
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::OK, complete.disposition);
    EXPECT_FALSE(complete.has_more_pages);
    EXPECT_EQ(4u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, MissingPrefixWaitsWithoutLegacyFallback) {
    FakeHaKvBackend backend;
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    auto result = reader.PollOnce();

    ASSERT_EQ(ErrorCode::OK, result.error);
    EXPECT_FALSE(result.durable_prefix_present);
    EXPECT_EQ(0u, result.applied_entries);
    EXPECT_EQ(1u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, ResumesAfterSnapshotBatchCursor) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 2, .last_seq = 2})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 2),
                          EncodeOpLogBatchRecord(MakeBatch(2, 2, 2))));

    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    applier.Recover(1);
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);
    ASSERT_EQ(ErrorCode::OK,
              reader.SetBaselineCursor({.batch_id = 1, .last_seq = 1}));

    const auto result = reader.PollOnce();
    EXPECT_EQ(ErrorCode::OK, result.error);
    EXPECT_EQ(1u, result.applied_entries);
    EXPECT_EQ(3u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest,
     UsesSerializableRangeAndWaitsForLocalFollowerToCatchUp) {
    FakeHaKvBackend backend;
    const auto first = MakeBatch(1, 1, 1);
    const auto second = MakeBatch(2, 2, 2);
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 2, .last_seq = 2})));
    ASSERT_EQ(ErrorCode::OK, backend.Put(BuildBatchRecordKey("clusterA", 1),
                                         EncodeOpLogBatchRecord(first)));
    ASSERT_EQ(ErrorCode::OK, backend.Put(BuildBatchRecordKey("clusterA", 2),
                                         EncodeOpLogBatchRecord(second)));
    backend.PublishLocal(BuildBatchRecordKey("clusterA", 1));

    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    const auto stale = reader.PollOnce(8);
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::WAITING_FOR_SUFFIX,
              stale.disposition);
    EXPECT_EQ(ErrorCode::OK, stale.error);
    EXPECT_EQ(1u, stale.applied_batches);
    EXPECT_FALSE(stale.has_more_pages);
    EXPECT_EQ(2u, applier.GetExpectedSequenceId());
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(1u, reader.GetLastAppliedDurablePrefix()->batch_id);
    EXPECT_EQ(1u, reader.GetLastAppliedDurablePrefix()->last_seq);
    EXPECT_EQ(1, backend.serializable_range_calls());
    EXPECT_EQ(0, backend.range_calls());
    EXPECT_EQ(0, backend.batch_get_calls());

    backend.PublishLocal(BuildBatchRecordKey("clusterA", 2));
    const auto caught_up = reader.PollOnce(8);
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::OK, caught_up.disposition);
    EXPECT_EQ(ErrorCode::OK, caught_up.error);
    EXPECT_EQ(1u, caught_up.applied_batches);
    EXPECT_EQ(3u, applier.GetExpectedSequenceId());
    EXPECT_EQ(2, backend.serializable_range_calls());
    EXPECT_EQ(0, backend.range_calls());
    EXPECT_EQ(0, backend.batch_get_calls());
    const auto steady = reader.PollOnce(8);
    EXPECT_EQ(ErrorCode::OK, steady.error);
    EXPECT_EQ(2, backend.serializable_range_calls());
    EXPECT_EQ(0, backend.range_calls());
    EXPECT_EQ(0, backend.batch_get_calls());
}

TEST(OpLogBatchStandbyReaderTest,
     StrongRevalidationFailsWhenDurableSuffixIsActuallyMissing) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 2, .last_seq = 2})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));

    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    auto waiting = reader.PollOnce(8);
    ASSERT_EQ(OpLogBatchStandbyPollDisposition::WAITING_FOR_SUFFIX,
              waiting.disposition);
    EXPECT_EQ(ErrorCode::OK, waiting.error);
    ASSERT_EQ(1u, waiting.applied_batches);

    auto verified = reader.PollOnce(8, OpLogBatchStandbyReadMode::LINEARIZABLE);
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::FATAL, verified.disposition);
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, verified.error);
    EXPECT_EQ(2u, applier.GetExpectedSequenceId());
    EXPECT_EQ(1, backend.serializable_range_calls());
    EXPECT_EQ(1, backend.range_calls());
}

TEST(OpLogBatchStandbyReaderTest,
     AdvancesSnapshotCursorAcrossCappedSerializablePages) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 2, .last_seq = 2})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 2),
                          EncodeOpLogBatchRecord(MakeBatch(2, 2, 2))));

    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    const auto first_page = reader.PollOnce(1);
    ASSERT_EQ(ErrorCode::OK, first_page.error);
    EXPECT_EQ(1u, first_page.applied_batches);
    EXPECT_TRUE(first_page.has_more_pages);
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(1u, reader.GetLastAppliedDurablePrefix()->batch_id);
    EXPECT_EQ(1u, reader.GetLastAppliedDurablePrefix()->last_seq);

    const auto second_page = reader.PollOnce(1);
    ASSERT_EQ(ErrorCode::OK, second_page.error);
    EXPECT_EQ(1u, second_page.applied_batches);
    EXPECT_FALSE(second_page.has_more_pages);
    ASSERT_TRUE(reader.GetLastAppliedDurablePrefix().has_value());
    EXPECT_EQ(2u, reader.GetLastAppliedDurablePrefix()->batch_id);
    EXPECT_EQ(2u, reader.GetLastAppliedDurablePrefix()->last_seq);
}

TEST(OpLogBatchStandbyReaderTest,
     RejectsBatchBeyondObservedDurablePrefixOnCappedPage) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 2, .last_seq = 2})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 3))));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 2),
                          EncodeOpLogBatchRecord(MakeBatch(2, 4, 4))));

    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    const auto result = reader.PollOnce(1);
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::FATAL, result.disposition);
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, result.error);
    EXPECT_FALSE(reader.GetLastAppliedDurablePrefix().has_value());
}

TEST(OpLogBatchStandbyReaderTest, MissingPrefixAfterObservationFailsClosed) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);
    ASSERT_EQ(ErrorCode::OK, reader.PollOnce().error);

    backend.Erase(BuildDurablePrefixKey("clusterA"));
    auto result = reader.PollOnce();

    EXPECT_NE(ErrorCode::OK, result.error);
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::FATAL, result.disposition);
}

TEST(OpLogBatchStandbyReaderTest, PrefixTransportErrorIsRetryable) {
    FakeHaKvBackend backend;
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    backend.FailNextGet(ErrorCode::ETCD_OPERATION_ERROR);
    auto result = reader.PollOnce();

    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, result.error);
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::RETRYABLE, result.disposition);
}

TEST(OpLogBatchStandbyReaderTest, RangeTransportErrorIsRetryable) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);
    backend.FailNextRange(ErrorCode::ETCD_OPERATION_ERROR);

    auto result = reader.PollOnce();

    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, result.error);
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::RETRYABLE, result.disposition);
}

TEST(OpLogBatchStandbyReaderTest,
     ReportsWaitingWhenSerializableRangeHasNotCaughtUp) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    auto result = reader.PollOnce();

    EXPECT_EQ(OpLogBatchStandbyPollDisposition::WAITING_FOR_SUFFIX,
              result.disposition);
    EXPECT_EQ(ErrorCode::OK, result.error);
    EXPECT_EQ(0u, result.applied_batches);
    EXPECT_EQ(1u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, DurablePrefixRegressionFailsClosed) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);
    ASSERT_EQ(ErrorCode::OK, reader.PollOnce().error);

    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 0, .last_seq = 0})));
    EXPECT_NE(ErrorCode::OK, reader.PollOnce().error);
}

TEST(OpLogBatchStandbyReaderTest, BatchZeroMustHaveZeroSequence) {
    FakeHaKvBackend backend;
    ASSERT_EQ(
        ErrorCode::OK,
        backend.Put(BuildDurablePrefixKey("clusterA"),
                    EncodeDurablePrefix({.batch_id = 0, .last_seq = 42})));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    auto result = reader.PollOnce();

    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, result.error);
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::FATAL, result.disposition);
}

TEST(OpLogBatchStandbyReaderTest, RangeReadsBatchesWhenDurablePrefixAdvances) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 2})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 2))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    auto result = reader.PollOnce();

    ASSERT_EQ(ErrorCode::OK, result.error);
    EXPECT_EQ(1, backend.serializable_range_calls());
    EXPECT_EQ(2u, result.applied_entries);
    EXPECT_EQ(3u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, DoesNothingWhenDurablePrefixDoesNotAdvance) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    ASSERT_EQ(ErrorCode::OK, reader.PollOnce().error);
    int range_calls_after_first_poll = backend.serializable_range_calls();
    auto second = reader.PollOnce();

    ASSERT_EQ(ErrorCode::OK, second.error);
    EXPECT_EQ(0u, second.applied_entries);
    EXPECT_EQ(range_calls_after_first_poll, backend.serializable_range_calls());
    EXPECT_EQ(2u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, FullPageContinuesOnNextPoll) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 3, .last_seq = 3})));
    for (uint64_t id = 1; id <= 3; ++id) {
        ASSERT_EQ(ErrorCode::OK,
                  backend.Put(BuildBatchRecordKey("clusterA", id),
                              EncodeOpLogBatchRecord(MakeBatch(id, id, id))));
    }
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    auto first = reader.PollOnce(/*max_batches=*/2);
    ASSERT_EQ(ErrorCode::OK, first.error);
    EXPECT_EQ(2u, first.applied_entries);
    EXPECT_EQ(2u, first.applied_batches);
    EXPECT_TRUE(first.has_more_pages);
    EXPECT_EQ(0, backend.batch_get_calls());
    EXPECT_EQ(3u, applier.GetExpectedSequenceId());
    auto first_page_prefix = reader.GetLastAppliedDurablePrefix();
    ASSERT_TRUE(first_page_prefix.has_value());
    EXPECT_EQ(2u, first_page_prefix->batch_id);
    EXPECT_EQ(2u, first_page_prefix->last_seq);

    auto second = reader.PollOnce(/*max_batches=*/2);
    ASSERT_EQ(ErrorCode::OK, second.error);
    EXPECT_EQ(1u, second.applied_entries);
    EXPECT_EQ(1u, second.applied_batches);
    EXPECT_FALSE(second.has_more_pages);
    EXPECT_EQ(0, backend.batch_get_calls());
    EXPECT_EQ(4u, applier.GetExpectedSequenceId());
    auto applied_prefix = reader.GetLastAppliedDurablePrefix();
    ASSERT_TRUE(applied_prefix.has_value());
    EXPECT_EQ(3u, applied_prefix->batch_id);
    EXPECT_EQ(3u, applied_prefix->last_seq);
}

TEST(OpLogBatchStandbyReaderTest, DefaultPageLimitBoundsPollProgress) {
    FakeHaKvBackend backend;
    backend.Put(BuildDurablePrefixKey("clusterA"),
                EncodeDurablePrefix({.batch_id = 257, .last_seq = 257}));
    for (uint64_t id = 1; id <= 257; ++id) {
        backend.Put(BuildBatchRecordKey("clusterA", id),
                    EncodeOpLogBatchRecord(MakeBatch(id, id, id)));
    }
    MockMetadataStore metadata;
    OpLogApplier applier(&metadata, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    const auto first = reader.PollOnce();

    ASSERT_EQ(ErrorCode::OK, first.error);
    EXPECT_EQ(256u, first.applied_batches);
    EXPECT_TRUE(first.has_more_pages);
    EXPECT_EQ(257u, applier.GetExpectedSequenceId());

    const auto second = reader.PollOnce();
    ASSERT_EQ(ErrorCode::OK, second.error);
    EXPECT_EQ(1u, second.applied_batches);
    EXPECT_FALSE(second.has_more_pages);
    EXPECT_EQ(258u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest,
     DoesNotAdvancePastPrefixObservedBeforeConcurrentAppend) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    backend.before_range = [&] {
        backend.Put(BuildBatchRecordKey("clusterA", 2),
                    EncodeOpLogBatchRecord(MakeBatch(2, 2, 2)));
        backend.Put(BuildDurablePrefixKey("clusterA"),
                    EncodeDurablePrefix({.batch_id = 2, .last_seq = 2}));
    };

    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    const auto first = reader.PollOnce(/*max_batches=*/2);
    ASSERT_EQ(ErrorCode::OK, first.error);
    EXPECT_EQ(1u, first.applied_entries);
    EXPECT_EQ(1u, first.applied_batches);
    EXPECT_EQ(2u, applier.GetExpectedSequenceId());

    const auto second = reader.PollOnce(/*max_batches=*/2);
    ASSERT_EQ(ErrorCode::OK, second.error);
    EXPECT_EQ(1u, second.applied_entries);
    EXPECT_EQ(1u, second.applied_batches);
    EXPECT_EQ(3u, applier.GetExpectedSequenceId());
    EXPECT_EQ(0, backend.batch_get_calls());
}

TEST(OpLogBatchStandbyReaderTest, ReportsValidZeroBoundaryAsComplete) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 0, .last_seq = 0})));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    ASSERT_EQ(ErrorCode::OK, reader.PollOnce().error);
    auto applied_prefix = reader.GetLastAppliedDurablePrefix();
    ASSERT_TRUE(applied_prefix.has_value());
    EXPECT_EQ(0u, applied_prefix->batch_id);
    EXPECT_EQ(0u, applied_prefix->last_seq);
}

TEST(OpLogBatchStandbyReaderTest, RejectsPrefixPointingIntoBatch) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 2})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 3))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    auto result = reader.PollOnce();

    EXPECT_NE(ErrorCode::OK, result.error);
    EXPECT_EQ(0u, result.applied_entries);
    EXPECT_EQ(1u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, AppliesExpandedEntriesInSequenceOrder) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 2, .last_seq = 3})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 2),
                          EncodeOpLogBatchRecord(MakeBatch(2, 2, 3))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    auto result = reader.PollOnce();

    ASSERT_EQ(ErrorCode::OK, result.error);
    EXPECT_EQ(3u, result.applied_entries);
    EXPECT_EQ(4u, applier.GetExpectedSequenceId());
    auto applied_prefix = reader.GetLastAppliedDurablePrefix();
    ASSERT_TRUE(applied_prefix.has_value());
    EXPECT_EQ(2u, applied_prefix->batch_id);
    EXPECT_EQ(3u, applied_prefix->last_seq);
}

TEST(OpLogBatchStandbyReaderTest, AcceptsFirstBatchAfterSnapshotBaseline) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 4})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 3, 4))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    applier.Recover(2);
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    auto result = reader.PollOnce();

    ASSERT_EQ(ErrorCode::OK, result.error);
    EXPECT_EQ(2u, result.applied_entries);
    EXPECT_EQ(5u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, FailsWhenLaterBatchHasSequenceGap) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 2, .last_seq = 4})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 2))));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 2),
                          EncodeOpLogBatchRecord(MakeBatch(2, 4, 4))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    auto result = reader.PollOnce();

    EXPECT_NE(ErrorCode::OK, result.error);
    EXPECT_EQ(2u, result.applied_entries);
    EXPECT_EQ(1u, result.applied_batches);
    EXPECT_EQ(3u, applier.GetExpectedSequenceId());
    auto applied_prefix = reader.GetLastAppliedDurablePrefix();
    ASSERT_TRUE(applied_prefix.has_value());
    EXPECT_EQ(1u, applied_prefix->batch_id);
    EXPECT_EQ(2u, applied_prefix->last_seq);
}

TEST(OpLogBatchStandbyReaderTest, MissingBatchMarksReaderUnhealthy) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 2, .last_seq = 2})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 2),
                          EncodeOpLogBatchRecord(MakeBatch(2, 2, 2))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    auto result = reader.PollOnce();

    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, result.error);
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::FATAL, result.disposition);
    EXPECT_EQ(0u, result.applied_entries);
    EXPECT_EQ(1u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, StartsFromEarliestExistingBatch) {
    FakeHaKvBackend backend;
    ASSERT_EQ(
        ErrorCode::OK,
        backend.Put(BuildDurablePrefixKey("clusterA"),
                    EncodeDurablePrefix({.batch_id = 42, .last_seq = 44})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 42),
                          EncodeOpLogBatchRecord(MakeBatch(42, 43, 44))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    applier.Recover(42);
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    auto result = reader.PollOnce();

    EXPECT_EQ(ErrorCode::OK, result.error);
    EXPECT_EQ(2u, result.applied_entries);
    EXPECT_EQ(45u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, RejectsEarlierBatchAtDurablePrefixSequence) {
    for (const auto mode : {OpLogBatchStandbyReadMode::SERIALIZABLE,
                            OpLogBatchStandbyReadMode::LINEARIZABLE}) {
        for (const size_t page_size : {1u, 2u}) {
            SCOPED_TRACE(static_cast<int>(mode));
            SCOPED_TRACE(page_size);
            FakeHaKvBackend backend;
            ASSERT_EQ(ErrorCode::OK,
                      backend.Put(
                          BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 3, .last_seq = 3})));
            ASSERT_EQ(ErrorCode::OK,
                      backend.Put(BuildBatchRecordKey("clusterA", 2),
                                  EncodeOpLogBatchRecord(MakeBatch(2, 2, 3))));
            MockMetadataStore metadata;
            OpLogApplier applier(&metadata, "clusterA");
            applier.Recover(1);
            OpLogBatchStorage reader_storage("clusterA", backend);
            OpLogBatchStandbyReader reader(reader_storage, applier);
            ASSERT_EQ(ErrorCode::OK,
                      reader.SetBaselineCursor({.batch_id = 1, .last_seq = 1}));

            const auto result = reader.PollOnce(page_size, mode);

            EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, result.error);
            EXPECT_EQ(OpLogBatchStandbyPollDisposition::FATAL,
                      result.disposition);
            EXPECT_EQ(0u, result.applied_entries);
            EXPECT_EQ(2u, applier.GetExpectedSequenceId());
            ASSERT_TRUE(reader.GetLastAppliedDurablePrefix());
            EXPECT_EQ(1u, reader.GetLastAppliedDurablePrefix()->batch_id);
            EXPECT_EQ(1u, reader.GetLastAppliedDurablePrefix()->last_seq);
        }
    }
}

TEST(OpLogBatchStandbyReaderTest, RejectsSequenceOverlapAcrossBatches) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 2, .last_seq = 3})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 2))));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 2),
                          EncodeOpLogBatchRecord(MakeBatch(2, 2, 3))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    auto result = reader.PollOnce();

    EXPECT_NE(ErrorCode::OK, result.error);
    EXPECT_EQ(2u, result.applied_entries);
    EXPECT_EQ(3u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, ChecksumFailureMarksReaderUnhealthy) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 1})));
    std::string encoded = EncodeOpLogBatchRecord(MakeBatch(1, 1, 1));
    encoded.back() = static_cast<char>(encoded.back() ^ 0x1);
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1), encoded));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    auto result = reader.PollOnce();

    EXPECT_NE(ErrorCode::OK, result.error);
    EXPECT_EQ(0u, result.applied_entries);
    EXPECT_EQ(1u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, RejectsFutureFirstSequence) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 2})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 2, 2))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    auto result = reader.PollOnce();
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, result.error);
    EXPECT_EQ(OpLogBatchStandbyPollDisposition::FATAL, result.disposition);
    EXPECT_EQ(0u, result.applied_entries);
    EXPECT_EQ(1u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest, AlreadyAppliedEntriesAreSkipped) {
    FakeHaKvBackend backend;
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix({.batch_id = 1, .last_seq = 3})));
    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildBatchRecordKey("clusterA", 1),
                          EncodeOpLogBatchRecord(MakeBatch(1, 1, 3))));
    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    applier.Recover(2);
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    auto result = reader.PollOnce();

    ASSERT_EQ(ErrorCode::OK, result.error);
    EXPECT_EQ(1u, result.applied_entries);
    EXPECT_EQ(4u, applier.GetExpectedSequenceId());
}

TEST(OpLogBatchStandbyReaderTest,
     ParallelBatchApplyPreservesPerKeyOrderAndBarriers) {
    FakeHaKvBackend backend;
    StandbyMetadataStore metadata_store;
    // Seed one pre-existing key so overwrite ordering is verified under
    // concurrent shard-partitioned batch apply.
    StandbyObjectMetadata initial_meta;
    initial_meta.size = 111;
    ASSERT_TRUE(metadata_store.PutMetadata("default", "hot-key", initial_meta));

    auto make_put_payload = [](uint64_t size) {
        MetadataPayload payload;
        payload.size = size;
        auto bytes = struct_pack::serialize(payload);
        return std::string(bytes.begin(), bytes.end());
    };
    auto make_entry = [](uint64_t seq, OpType type, std::string key,
                         std::string payload) {
        OpLogEntry entry;
        entry.sequence_id = seq;
        entry.op_type = type;
        entry.tenant_id = "default";
        entry.object_key = std::move(key);
        entry.payload = std::move(payload);
        entry.checksum = ComputeOpLogChecksum(entry.payload);
        return entry;
    };

    OpLogBatchRecord batch;
    batch.batch_id = 1;
    batch.first_seq = 1;
    uint64_t seq = 1;
    // First contiguous key-scoped run (> 64 entries): includes same-key
    // overwrite + remove + re-put to verify strict per-shard sequence order.
    for (int i = 0; i < 160; ++i) {
        batch.entries.push_back(
            make_entry(seq++, OpType::PUT_END, "k-" + std::to_string(i),
                       make_put_payload(static_cast<uint64_t>(1000 + i))));
    }
    batch.entries.push_back(
        make_entry(seq++, OpType::PUT_END, "hot-key", make_put_payload(222)));
    batch.entries.push_back(
        make_entry(seq++, OpType::REMOVE, "k-10", std::string()));
    batch.entries.push_back(
        make_entry(seq++, OpType::PUT_END, "k-10", make_put_payload(9999)));
    batch.entries.push_back(
        make_entry(seq++, OpType::REMOVE, "k-20", std::string()));

    // Mid-batch barrier op: SEGMENT_MOUNT.
    SegmentMountOp mount_op;
    mount_op.segment_name = "seg-0";
    mount_op.transport_endpoint = "127.0.0.1:12345";
    mount_op.capacity = 4096;
    mount_op.is_memory_segment = true;
    auto mount_bytes = struct_pack::serialize(mount_op);
    batch.entries.push_back(
        make_entry(seq++, OpType::SEGMENT_MOUNT, "seg-0",
                   std::string(mount_bytes.begin(), mount_bytes.end())));

    // Second contiguous key-scoped run (> 64 entries) after the barrier.
    for (int i = 160; i < 320; ++i) {
        batch.entries.push_back(
            make_entry(seq++, OpType::PUT_END, "k-" + std::to_string(i),
                       make_put_payload(static_cast<uint64_t>(1000 + i))));
    }
    batch.last_seq = seq - 1;

    ASSERT_EQ(ErrorCode::OK,
              backend.Put(BuildDurablePrefixKey("clusterA"),
                          EncodeDurablePrefix(
                              {.batch_id = 1, .last_seq = batch.last_seq})));
    ASSERT_EQ(ErrorCode::OK, backend.Put(BuildBatchRecordKey("clusterA", 1),
                                         EncodeOpLogBatchRecord(batch)));

    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    const auto poll = reader.PollOnce();
    ASSERT_EQ(ErrorCode::OK, poll.error);
    EXPECT_EQ(batch.last_seq, poll.applied_entries);
    EXPECT_EQ(batch.last_seq + 1, applier.GetExpectedSequenceId());
    EXPECT_TRUE(applier.GetSegmentRegistry().HasSegment("127.0.0.1:12345"));

    // Verify live store reflects final per-key states.
    auto hot_live = metadata_store.GetMetadata("default", "hot-key");
    ASSERT_TRUE(hot_live.has_value());
    EXPECT_EQ(222u, hot_live->size);
    auto k10_live = metadata_store.GetMetadata("default", "k-10");
    ASSERT_TRUE(k10_live.has_value());
    EXPECT_EQ(9999u, k10_live->size);
    EXPECT_FALSE(metadata_store.Exists("default", "k-20"));
    EXPECT_EQ(320u, metadata_store.GetKeyCount());  // 320 + hot-key - k-20
}

TEST(OpLogBatchStandbyReaderTest,
     ParallelBatchApplyPreservesExactPrefixOnChecksumFailure) {
    StandbyMetadataStore metadata_store;

    OpLogBatchRecord batch;
    batch.batch_id = 1;
    batch.first_seq = 1;
    constexpr uint64_t kCount = 240;
    constexpr uint64_t kCorruptSeq = 150;
    batch.last_seq = kCount;
    for (uint64_t seq = 1; seq <= kCount; ++seq) {
        MetadataPayload payload;
        payload.size = seq;
        auto bytes = struct_pack::serialize(payload);
        OpLogEntry entry;
        entry.sequence_id = seq;
        entry.op_type = OpType::PUT_END;
        entry.tenant_id = "default";
        entry.object_key = "k-" + std::to_string(seq);
        entry.payload.assign(bytes.begin(), bytes.end());
        entry.checksum = ComputeOpLogChecksum(entry.payload);
        if (seq == kCorruptSeq) {
            entry.checksum ^= 0x1u;
        }
        batch.entries.push_back(std::move(entry));
    }

    OpLogApplier applier(&metadata_store, "clusterA");
    size_t applied = 0;
    EXPECT_FALSE(
        applier.ApplyOpLogEntries(batch.entries, batch.last_seq, &applied));
    EXPECT_EQ(kCorruptSeq - 1, applied);
    EXPECT_EQ(kCorruptSeq, applier.GetExpectedSequenceId());
    EXPECT_EQ(kCorruptSeq - 1, metadata_store.GetKeyCount());
    EXPECT_TRUE(metadata_store.Exists("default", "k-149"));
    EXPECT_FALSE(metadata_store.Exists("default", "k-150"));
    EXPECT_FALSE(metadata_store.Exists("default", "k-240"));
}

TEST(OpLogBatchStandbyReaderTest, CapsRangeLimitToObservedDurablePrefix) {
    FakeHaKvBackend backend;
    auto put = [&](uint64_t id) {
        backend.Put(BuildBatchRecordKey("clusterA", id),
                    EncodeOpLogBatchRecord(MakeBatch(id, id, id)));
    };
    auto prefix = [&](uint64_t id) {
        backend.Put(BuildDurablePrefixKey("clusterA"),
                    EncodeDurablePrefix({id, id}));
    };
    put(1);
    put(2);
    // Corrupt newer batches beyond durable_prefix so any over-read fails.
    backend.Put(BuildBatchRecordKey("clusterA", 3), "corrupt-3");
    backend.Put(BuildBatchRecordKey("clusterA", 4), "corrupt-4");
    prefix(2);

    MockMetadataStore metadata_store;
    OpLogApplier applier(&metadata_store, "clusterA");
    OpLogBatchStorage reader_storage("clusterA", backend);
    OpLogBatchStandbyReader reader(reader_storage, applier);

    const auto r1 = reader.PollOnce(/*max_batches=*/16);
    EXPECT_EQ(ErrorCode::OK, r1.error);
    EXPECT_EQ(2u, r1.applied_batches);
    EXPECT_EQ(2u, backend.last_range_limit);

    put(3);
    prefix(3);
    const auto r2 = reader.PollOnce(/*max_batches=*/0);
    EXPECT_EQ(ErrorCode::OK, r2.error);
    EXPECT_EQ(1u, backend.last_range_limit);

    for (uint64_t id : {4u, 5u, 6u}) put(id);
    backend.Put(BuildBatchRecordKey("clusterA", 7), "corrupt-7");
    prefix(6);
    const auto p1 = reader.PollOnce(/*max_batches=*/2);
    EXPECT_TRUE(p1.error == ErrorCode::OK && p1.has_more_pages &&
                backend.last_range_limit == 2u);
    const auto p2 = reader.PollOnce(/*max_batches=*/2);
    EXPECT_TRUE(p2.error == ErrorCode::OK && !p2.has_more_pages &&
                backend.last_range_limit == 1u);
    EXPECT_EQ(7u, applier.GetExpectedSequenceId());
}

}  // namespace mooncake::test
