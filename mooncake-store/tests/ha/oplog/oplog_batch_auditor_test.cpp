#include <gtest/gtest.h>

#if __has_include(<jsoncpp/json/json.h>)
#include <jsoncpp/json/json.h>  // Ubuntu
#else
#include <json/json.h>  // CentOS
#endif

#include <algorithm>
#include <sstream>
#include <string_view>
#include <utility>

#include "ha/oplog/oplog_batch_codec.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "tools/oplog_batch_auditor.h"

namespace mooncake {
namespace {

class RangeBackend : public HaKvBackend {
   public:
    ErrorCode DeleteRange(std::string_view, std::string_view) override {
        return ErrorCode::INVALID_PARAMS;
    }

    explicit RangeBackend(std::vector<KvPair> values)
        : values_(std::move(values)) {}

    ErrorCode Get(std::string_view, std::string&) override {
        return ErrorCode::ETCD_KEY_NOT_EXIST;
    }
    ErrorCode Put(std::string_view, std::string_view) override {
        return ErrorCode::OK;
    }
    ErrorCode Range(std::string_view, std::string_view, size_t limit,
                    std::vector<KvPair>& kvs) override {
        observed_limit = limit;
        kvs.assign(values_.begin(),
                   values_.begin() + std::min(limit, values_.size()));
        return ErrorCode::OK;
    }
    bool SupportsTxn() const override { return false; }
    ErrorCode Txn(const KvTxn&) override { return ErrorCode::INVALID_PARAMS; }

    size_t observed_limit{0};

   private:
    std::vector<KvPair> values_;
};

OpLogBatchRecord MakeBatch(uint64_t batch_id, uint64_t first_seq,
                           size_t entry_count) {
    OpLogBatchRecord batch;
    batch.batch_id = batch_id;
    batch.first_seq = first_seq;
    batch.last_seq = first_seq + entry_count - 1;
    for (size_t i = 0; i < entry_count; ++i) {
        batch.entries.push_back({.sequence_id = first_seq + i,
                                 .op_type = OpType::REMOVE,
                                 .tenant_id = "default",
                                 .object_key = "key-" + std::to_string(i),
                                 .payload = ""});
    }
    return batch;
}

TEST(OpLogBatchAuditorTest, AcceptsContiguousHistoryAfterLegacyCutover) {
    const std::string cluster = "audit-test";
    std::vector<KvPair> kvs = {
        {.key = "/oplog/audit-test/00000000000000000007", .value = "legacy"},
        {.key = BuildDurablePrefixKey(cluster),
         .value = EncodeDurablePrefix({.batch_id = 2, .last_seq = 10})},
        {.key = BuildBatchRecordKey(cluster, 1),
         .value = EncodeOpLogBatchRecord(MakeBatch(1, 8, 2))},
        {.key = BuildBatchRecordKey(cluster, 2),
         .value = EncodeOpLogBatchRecord(MakeBatch(2, 10, 1))},
    };

    OpLogAuditReport report = AuditOpLogNamespace(cluster, kvs, 100);

    EXPECT_TRUE(report.ok);
    EXPECT_EQ(report.legacy_max_seq, 7);
    ASSERT_TRUE(report.durable_prefix.has_value());
    EXPECT_EQ(report.durable_prefix->batch_id, 2);
    EXPECT_EQ(report.durable_prefix->last_seq, 10);
    EXPECT_EQ(report.batch_count, 2);
    EXPECT_EQ(report.entry_count, 3);
    EXPECT_TRUE(report.errors.empty());
}

std::string SnapshotAt(uint64_t batch_id, uint64_t seq) {
    ha::BatchOpLogSnapshotDescriptor descriptor;
    descriptor.snapshot_id = ha::BuildBatchOpLogSnapshotId(batch_id, 10);
    descriptor.last_included_batch_id = batch_id;
    descriptor.last_included_seq = seq;
    descriptor.manifest_key = "snapshot/manifest.json";
    descriptor.manifest_size = 1;
    return ha::EncodeBatchOpLogSnapshotDescriptor(descriptor);
}

TEST(OpLogBatchAuditorTest, ChecksRetainedSuffixDuringAndAfterPruning) {
    const std::string cluster = "audit-test";
    std::vector<KvPair> kvs = {
        {BuildBatchRecordKey(cluster, 3),
         EncodeOpLogBatchRecord(MakeBatch(3, 6, 2))},
        {BuildDurablePrefixKey(cluster), EncodeDurablePrefix({3, 7})},
        {ha::BuildBatchOpLogSnapshotCompactionFloorKey(cluster), "2"},
        {ha::BuildBatchOpLogSnapshotFallbackKey(cluster), SnapshotAt(2, 5)},
        {ha::BuildBatchOpLogSnapshotMaintenanceKey(cluster), "101"},
    };
    auto report = AuditOpLogNamespace(cluster, kvs, 100);
    EXPECT_TRUE(report.ok);
    EXPECT_EQ(report.batch_count, 1);
    EXPECT_EQ(report.entry_count, 2);

    kvs.push_back({BuildBatchRecordKey(cluster, 2),
                   EncodeOpLogBatchRecord(MakeBatch(2, 3, 3))});
    EXPECT_TRUE(AuditOpLogNamespace(cluster, kvs, 100).ok);
    kvs.back().value = EncodeOpLogBatchRecord(MakeBatch(2, 3, 2));
    EXPECT_FALSE(AuditOpLogNamespace(cluster, kvs, 100).ok);
}

TEST(OpLogBatchAuditorTest, NeverInfersPruningFromTheFirstRemainingBatch) {
    const std::string cluster = "audit-test";
    std::vector<KvPair> kvs = {
        {BuildBatchRecordKey(cluster, 3),
         EncodeOpLogBatchRecord(MakeBatch(3, 6, 2))},
        {BuildDurablePrefixKey(cluster), EncodeDurablePrefix({3, 7})},
        {ha::BuildBatchOpLogSnapshotFallbackKey(cluster), SnapshotAt(2, 5)},
    };
    EXPECT_FALSE(AuditOpLogNamespace(cluster, kvs, 100).ok);
    kvs.push_back(
        {ha::BuildBatchOpLogSnapshotCompactionFloorKey(cluster), "1"});
    EXPECT_FALSE(AuditOpLogNamespace(cluster, kvs, 100).ok);
    kvs.back().value = "2";
    kvs.front().value = EncodeOpLogBatchRecord(MakeBatch(3, 7, 1));
    const auto report = AuditOpLogNamespace(cluster, kvs, 100);
    EXPECT_FALSE(report.ok);
    ASSERT_FALSE(report.errors.empty());
    EXPECT_EQ(report.errors.front(), "sequence gap before batch 3");
}

TEST(OpLogBatchAuditorTest, ChecksBatchesBetweenFloorAndRotatedFallback) {
    const std::string cluster = "audit-test";
    std::vector<KvPair> kvs = {
        {ha::BuildBatchOpLogSnapshotCompactionFloorKey(cluster), "1"},
        {ha::BuildBatchOpLogSnapshotFallbackKey(cluster), SnapshotAt(3, 7)},
        {BuildDurablePrefixKey(cluster), EncodeDurablePrefix({4, 8})},
        {BuildBatchRecordKey(cluster, 4),
         EncodeOpLogBatchRecord(MakeBatch(4, 8, 1))},
        {BuildBatchRecordKey(cluster, 3),
         EncodeOpLogBatchRecord(MakeBatch(3, 6, 2))},
        {BuildBatchRecordKey(cluster, 2),
         EncodeOpLogBatchRecord(MakeBatch(2, 3, 3))},
    };
    // The newer fallback cannot prove the sequence at the old floor.
    const auto report = AuditOpLogNamespace(cluster, kvs, 100);
    EXPECT_FALSE(report.ok);
    ASSERT_FALSE(report.errors.empty());
    EXPECT_TRUE(report.errors.front().starts_with(
        "cannot verify sequence at compaction_floor"));
    kvs.insert(kvs.begin(), {BuildBatchRecordKey(cluster, 1),
                             EncodeOpLogBatchRecord(MakeBatch(1, 1, 2))});
    EXPECT_TRUE(AuditOpLogNamespace(cluster, kvs, 100).ok);
    kvs.pop_back();
    EXPECT_FALSE(AuditOpLogNamespace(cluster, kvs, 100).ok);
}

TEST(OpLogBatchAuditorTest, RejectsInvalidFloorAndUnprovenEmptySuffix) {
    const std::string cluster = "audit-test";
    std::vector<KvPair> kvs = {
        {BuildDurablePrefixKey(cluster), EncodeDurablePrefix({1, 2})},
        {ha::BuildBatchOpLogSnapshotCompactionFloorKey(cluster), "1"},
        {ha::BuildBatchOpLogSnapshotFallbackKey(cluster), SnapshotAt(1, 2)},
    };
    EXPECT_TRUE(AuditOpLogNamespace(cluster, kvs, 100).ok);
    kvs.pop_back();
    EXPECT_FALSE(AuditOpLogNamespace(cluster, kvs, 100).ok);
    kvs.push_back({BuildBatchRecordKey(cluster, 1),
                   EncodeOpLogBatchRecord(MakeBatch(1, 1, 2))});
    kvs[1].value = "1x";
    EXPECT_FALSE(AuditOpLogNamespace(cluster, kvs, 100).ok);
}

TEST(OpLogBatchAuditorTest, SerializesMachineReadableReport) {
    OpLogAuditReport report;
    report.ok = false;
    report.cluster_id = "audit-test";
    report.legacy_max_seq = 7;
    report.durable_prefix = {.batch_id = 2, .last_seq = 10};
    report.batch_count = 2;
    report.entry_count = 3;
    report.orphan_batches = {3};
    report.warnings = {"warning"};
    report.errors = {"error"};
    report.truncated_errors = true;

    const std::string encoded = OpLogAuditReportToJson(report);
    Json::Value root;
    Json::CharReaderBuilder builder;
    std::string errors;
    std::istringstream input(encoded);

    ASSERT_TRUE(Json::parseFromStream(builder, input, &root, &errors))
        << errors;
    EXPECT_EQ(root["schema_version"].asUInt(), 1);
    EXPECT_FALSE(root["ok"].asBool());
    EXPECT_EQ(root["durable_prefix"]["last_seq"].asUInt64(), 10);
    EXPECT_EQ(root["orphan_batches"][0].asUInt64(), 3);
    EXPECT_EQ(root["warnings"][0].asString(), "warning");
    EXPECT_EQ(root["errors"][0].asString(), "error");
    EXPECT_TRUE(root["truncated_errors"].asBool());
}

TEST(OpLogBatchAuditorTest, ReportsUnknownSidecarWithoutFailingAudit) {
    std::vector<KvPair> kvs = {
        {.key = "/oplog/audit-test/custom-sidecar", .value = "value"},
    };

    OpLogAuditReport report = AuditOpLogNamespace("audit-test", kvs, 100);

    EXPECT_TRUE(report.ok);
    ASSERT_EQ(report.warnings.size(), 1);
    EXPECT_NE(report.warnings[0].find("custom-sidecar"), std::string::npos);
}

TEST(OpLogBatchAuditorTest, RejectsMalformedLegacyLikeKey) {
    std::vector<KvPair> kvs = {
        {.key = "/oplog/audit-test/0000000000000000000x", .value = "value"},
    };

    OpLogAuditReport report = AuditOpLogNamespace("audit-test", kvs, 100);

    EXPECT_FALSE(report.ok);
    ASSERT_EQ(report.errors.size(), 1);
    EXPECT_NE(report.errors[0].find("malformed legacy key"), std::string::npos);
}

TEST(OpLogBatchAuditorTest, CapsErrorsAndCountsMalformedBatchKeys) {
    std::vector<KvPair> kvs;
    for (size_t i = 0; i < 105; ++i) {
        kvs.push_back(
            {.key = "/oplog/audit-test/batches/bad-" + std::to_string(i),
             .value = "value"});
    }

    OpLogAuditReport report = AuditOpLogNamespace("audit-test", kvs, 100);

    EXPECT_FALSE(report.ok);
    EXPECT_EQ(report.batch_count, 105);
    EXPECT_EQ(report.errors.size(), 100);
    EXPECT_TRUE(report.truncated_errors);
}

TEST(OpLogBatchAuditorTest, ClassifiesBatchesWithoutPrefixAsOrphans) {
    const std::string cluster = "audit-test";
    std::vector<KvPair> kvs = {
        {.key = BuildBatchRecordKey(cluster, 1),
         .value = EncodeOpLogBatchRecord(MakeBatch(1, 1, 1))},
    };

    OpLogAuditReport report = AuditOpLogNamespace(cluster, kvs, 100);

    EXPECT_FALSE(report.ok);
    EXPECT_EQ(report.batch_count, 1);
    EXPECT_EQ(report.entry_count, 1);
    ASSERT_EQ(report.orphan_batches.size(), 1);
    EXPECT_EQ(report.orphan_batches[0], 1);
}

TEST(OpLogBatchAuditorTest, CapsNamespaceReadBeforeAudit) {
    std::vector<KvPair> values(3);
    RangeBackend backend(std::move(values));
    OpLogNamespaceRead result;

    ErrorCode err = ReadOpLogNamespace("audit-test", backend, 2, &result);

    EXPECT_EQ(err, ErrorCode::OK);
    EXPECT_EQ(backend.observed_limit, 3);
    EXPECT_TRUE(result.truncated);
    EXPECT_EQ(result.kvs.size(), 2);
}

TEST(OpLogBatchAuditorTest, RejectsOverflowingDumpRange) {
    EXPECT_FALSE(ComputeOpLogDumpLimit(1, UINT64_MAX, 100).has_value());
    EXPECT_EQ(ComputeOpLogDumpLimit(1, 0, 100), 100);
    EXPECT_EQ(ComputeOpLogDumpLimit(1, 2, 100), 2);
}

}  // namespace
}  // namespace mooncake
