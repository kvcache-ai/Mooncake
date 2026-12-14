#include "ha/kv/redis_ha_kv_backend.h"

#include <gtest/gtest.h>

#include <atomic>
#include <barrier>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>
#include <unistd.h>
#include <vector>

#include "ha/kv/ha_kv_backend_factory.h"
#include "ha/oplog/oplog_batch_codec.h"
#include "ha/oplog/oplog_batch_storage.h"
#include "ha/oplog/oplog_batch_types.h"
#include "ha/oplog/oplog_types.h"
#include "ha/snapshot/batch_oplog/metadata.h"
#include "rpc_service.h"

#ifdef STORE_USE_REDIS
#include <gflags/gflags.h>

#include "ha/common/redis/redis_test_utils.h"

DEFINE_string(redis_endpoint, "",
              "Redis primary endpoint with exactly one replica for OpLog KV "
              "tests, e.g. 127.0.0.1:6379");
#endif

namespace mooncake::test {
namespace {

OpLogEntry MakeEntry(uint64_t seq) {
    OpLogEntry entry;
    entry.sequence_id = seq;
    entry.timestamp_ms = 1234567890;
    entry.op_type = OpType::PUT_END;
    entry.tenant_id = "tenant";
    entry.object_key = "key" + std::to_string(seq);
    entry.payload = "value" + std::to_string(seq);
    entry.checksum = ComputeOpLogChecksum(entry.payload);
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

}  // namespace

TEST(RedisHaKvBackendTest, CreateRevisionCompareIsRejected) {
    RedisHaKvBackend backend;
    KvTxn txn;
    txn.compares.push_back({.key = "/oplog/clusterA/durable_prefix",
                            .kind = KvCompareKind::kCreateRevisionEquals,
                            .expected_value = "",
                            .expected_revision = 1});
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, backend.Txn(txn));
    EXPECT_EQ(KvWriteStatus::kRejected, backend.TxnWithResult(txn).status);
}

TEST(RedisHaKvBackendTest, CrossClusterTransactionIsRejectedBeforeConnecting) {
    RedisHaKvBackend backend;
    KvTxn txn;
    txn.compares.push_back({.key = "/oplog/clusterA/prefix",
                            .kind = KvCompareKind::kKeyNotExists,
                            .expected_value = ""});
    txn.puts.push_back({.key = "/oplog/clusterB/batch", .value = "batch"});
    const auto result = backend.TxnWithResult(txn);
    EXPECT_EQ(KvWriteStatus::kRejected, result.status);
    EXPECT_EQ(ErrorCode::INVALID_PARAMS, result.error);
}

TEST(RedisHaKvBackendTest, ResetRejectsInvalidNamespaceBeforeConnecting) {
    RedisHaKvBackend backend;
    for (const auto* cluster : {"", "a/b", "a{b}", "a*"}) {
        EXPECT_EQ(KvWriteStatus::kRejected,
                  backend.ResetNamespace(cluster, {}, {}, "new").status);
    }
    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              backend.ResetNamespace("valid", {}, {}, "").error);
    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              backend.ResetNamespace("valid", {}, {}, "resetting:x").error);
    EXPECT_EQ(ErrorCode::INVALID_PARAMS,
              backend
                  .ResetNamespace("valid",
                                  {.kind = NamespaceMarkerCompare::Kind::kValue,
                                   .value = "same"},
                                  {}, "same")
                  .error);
}

TEST(RedisHaKvBackendTest, ResetHonorsCancellationBeforeClaim) {
    RedisHaKvBackend backend;
    const auto result = backend.ResetNamespace(
        "valid", {}, {}, "new", [] { return true; });
    EXPECT_EQ(ErrorCode::ETCD_CTX_CANCELLED, result.error);
}

#ifndef STORE_USE_REDIS
TEST(RedisHaKvBackendTest, WritesRemainUnavailableWithoutRedisSupport) {
    RedisHaKvBackend backend;
    const std::string key = "/oplog/clusterA/key";
    KvTxn txn;
    txn.puts.push_back({.key = key, .value = "value"});
    for (const auto& result :
         {backend.PutWithResult(key, "value"),
          backend.DeleteRangeWithResult(key, key + "0"),
          backend.TxnWithResult(txn),
          backend.ResetNamespace("clusterA", {}, {}, "initialized-marker")}) {
        EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE, result.error);
        EXPECT_EQ(KvWriteStatus::kRejected, result.status);
    }
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE,
              backend.Put(key, "value"));
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE,
              backend.DeleteRange(key, key + "0"));
    EXPECT_EQ(ErrorCode::UNAVAILABLE_IN_CURRENT_MODE, backend.Txn(txn));
}
#endif

#ifdef STORE_USE_REDIS

namespace {

std::string MakeClusterId() {
    static std::atomic<int> sequence{0};
    return "redisop" + std::to_string(::getpid()) + "n" +
           std::to_string(sequence.fetch_add(1));
}

testing::RedisReplyPtr RunRedisCommand(
    redisContext* context, const std::vector<std::string>& command) {
    std::vector<const char*> argv;
    std::vector<size_t> lengths;
    for (const auto& arg : command) {
        argv.push_back(arg.data());
        lengths.push_back(arg.size());
    }
    return testing::RedisReplyPtr(static_cast<redisReply*>(redisCommandArgv(
        context, static_cast<int>(argv.size()), argv.data(), lengths.data())));
}

// Capture the real backend protocol, then replay its mutation commands against
// Redis to stop deterministically between pages. This exercises Lua ownership
// and TTL checks, not a second implementation of the reset state machine.
std::vector<std::vector<std::string>> CaptureResetMutations(
    const std::string& cluster, const std::string& physical_key,
    const std::string& initialized_marker = "old-ready") {
    const auto bulk = [](const std::string& value) {
        return "$" + std::to_string(value.size()) + "\r\n" + value + "\r\n";
    };
    testing::ScriptedRedisPeer peer(
        {"*1\r\n:1\r\n", ":1\r\n",
         "*2\r\n" + bulk("0") + "*1\r\n" + bulk(physical_key), "*1\r\n:1\r\n",
         ":1\r\n", "*1\r\n:1\r\n", ":1\r\n", "*1\r\n:1\r\n", ":1\r\n"});
    RedisHaKvBackend backend;
    EXPECT_EQ(ErrorCode::OK, backend.Connect(peer.endpoint()));
    EXPECT_EQ(KvWriteStatus::kCommitted,
              backend
                  .ResetNamespace(cluster, {}, {}, initialized_marker)
                  .status);
    peer.Join();
    std::vector<std::vector<std::string>> commands;
    for (size_t i : {0u, 3u, 5u, 7u}) {
        if (i < peer.commands().size()) commands.push_back(peer.commands()[i]);
    }
    return commands;
}

class RedisOpLogBackendTest : public ::testing::Test {
   protected:
    void SetUp() override {
        if (FLAGS_redis_endpoint.empty()) {
            GTEST_SKIP() << "Redis endpoint is not configured";
        }
        if (const auto* profile = std::getenv("MC_REDIS_DURABILITY_PROFILE")) {
            previous_profile_ = profile;
            had_previous_profile_ = true;
        }
        ASSERT_EQ(0, ::setenv("MC_REDIS_DURABILITY_PROFILE", "memory", 1));
        cluster_id_ = MakeClusterId();
        auto backend = CreateHaKvBackend(ha::HABackendSpec{
            .type = ha::HABackendType::REDIS,
            .connstring = FLAGS_redis_endpoint,
            .cluster_namespace = cluster_id_,
            .ha_redis_expected_replicas_per_shard = 1,
        });
        ASSERT_TRUE(backend.has_value()) << toString(backend.error());
        backend_ = std::move(backend.value());
    }

    void TearDown() override {
        if (backend_) {
            const std::string begin = "/oplog/" + cluster_id_ + "/\x01";
            const std::string end = "/oplog/" + cluster_id_ + "/~";
            EXPECT_EQ(ErrorCode::OK, backend_->DeleteRange(begin, end));
        }
        // Restore after the backend is done so its lazy connect still sees the
        // profile this fixture pinned.
        if (had_previous_profile_) {
            ::setenv("MC_REDIS_DURABILITY_PROFILE", previous_profile_.c_str(),
                     1);
        } else {
            ::unsetenv("MC_REDIS_DURABILITY_PROFILE");
        }
    }

    std::string cluster_id_;
    std::string previous_profile_;
    bool had_previous_profile_ = false;
    std::shared_ptr<HaKvBackend> backend_;
};

}  // namespace

TEST_F(RedisOpLogBackendTest, CompareAndSwapAndBinaryValue) {
    const std::string key = "/oplog/" + cluster_id_ + "/durable_prefix";
    const std::string binary_value("a\0b", 3);

    KvTxn create;
    create.compares.push_back({.key = key,
                               .kind = KvCompareKind::kKeyNotExists,
                               .expected_value = ""});
    create.puts.push_back({.key = key, .value = binary_value});
    ASSERT_EQ(ErrorCode::OK, backend_->Txn(create));

    KvTxn conflict;
    conflict.compares.push_back({.key = key,
                                 .kind = KvCompareKind::kKeyNotExists,
                                 .expected_value = ""});
    conflict.puts.push_back({.key = key, .value = "other"});
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, backend_->Txn(conflict));

    KvTxn mismatch;
    mismatch.compares.push_back({.key = key,
                                 .kind = KvCompareKind::kValueEquals,
                                 .expected_value = "nope"});
    mismatch.puts.push_back({.key = key, .value = "next"});
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, backend_->Txn(mismatch));

    std::string value;
    ASSERT_EQ(ErrorCode::OK, backend_->Get(key, value));
    EXPECT_EQ(binary_value, value);

    const std::string redis_key =
        "mooncake-store/{" + cluster_id_ + "}/oplog/durable_prefix";
    auto context = testing::ConnectRedisForTest(FLAGS_redis_endpoint);
    ASSERT_TRUE(context.has_value());
    auto* raw = static_cast<redisReply*>(redisCommand(
        context.value().get(), "GET %b", redis_key.data(), redis_key.size()));
    testing::RedisReplyPtr reply(raw);
    ASSERT_NE(reply, nullptr);
    ASSERT_EQ(REDIS_REPLY_STRING, reply->type);
    EXPECT_EQ(binary_value, std::string(reply->str, reply->len));
}

TEST_F(RedisOpLogBackendTest, AllWritesReportReplicationAcknowledgement) {
    const std::string key = "/oplog/" + cluster_id_ + "/ack";
    const auto put = backend_->PutWithResult(key, "value");
    ASSERT_EQ(KvWriteStatus::kCommitted, put.status);
    EXPECT_EQ(1u, put.replicas_required);
    EXPECT_EQ(1u, put.replicas_acked);
    const auto policy = backend_->GetWriteDurabilityPolicy();
    EXPECT_EQ(policy.require_local_aof, put.local_aof_acked);
    EXPECT_EQ(policy.replica_aof_required, put.replica_aof_acked);

    KvTxn txn;
    txn.compares.push_back({.key = key,
                            .kind = KvCompareKind::kValueEquals,
                            .expected_value = "value"});
    txn.puts.push_back({.key = key, .value = "next"});
    const auto changed = backend_->TxnWithResult(txn);
    ASSERT_EQ(KvWriteStatus::kCommitted, changed.status);
    EXPECT_EQ(1u, changed.replicas_acked);
    EXPECT_EQ(policy.require_local_aof, changed.local_aof_acked);
    EXPECT_EQ(policy.replica_aof_required, changed.replica_aof_acked);
    const auto failed = backend_->TxnWithResult(txn);
    EXPECT_EQ(KvWriteStatus::kCompareFailed, failed.status);
    EXPECT_EQ(0u, failed.replicas_acked);

    const auto deleted = backend_->DeleteRangeWithResult(key, key + "0");
    ASSERT_EQ(KvWriteStatus::kCommitted, deleted.status);
    EXPECT_EQ(1u, deleted.replicas_acked);
    EXPECT_EQ(policy.require_local_aof, deleted.local_aof_acked);
    EXPECT_EQ(policy.replica_aof_required, deleted.replica_aof_acked);
}

TEST_F(RedisOpLogBackendTest,
       InsufficientReplicasLeaveWrittenDataForReconciliation) {
    RedisHaKvBackend backend(
        {.replicas_required = 2,
         .replica_ack_timeout = std::chrono::milliseconds(20)});
    ASSERT_EQ(ErrorCode::OK, backend.Connect(FLAGS_redis_endpoint));
    const std::string key = "/oplog/" + cluster_id_ + "/unconfirmed";
    const auto result = backend.PutWithResult(key, "written");
    EXPECT_EQ(KvWriteStatus::kOutcomeUnknown, result.status);
    EXPECT_EQ(ErrorCode::ETCD_OPERATION_ERROR, result.error);
    EXPECT_EQ(2u, result.replicas_required);
    EXPECT_LT(result.replicas_acked, result.replicas_required);
    std::string value;
    ASSERT_EQ(ErrorCode::OK, backend.Get(key, value));
    EXPECT_EQ("written", value);
}

TEST_F(RedisOpLogBackendTest, InvalidIndexIsDetectedBeforeAnyWrite) {
    auto context = testing::ConnectRedisForTest(FLAGS_redis_endpoint);
    ASSERT_TRUE(context.has_value());
    const std::string index =
        "mooncake-store/{" + cluster_id_ + "}/oplog-index";
    testing::RedisReplyPtr set_index(static_cast<redisReply*>(redisCommand(
        context.value().get(), "SET %b invalid", index.data(), index.size())));
    ASSERT_NE(nullptr, set_index);
    ASSERT_EQ(REDIS_REPLY_STATUS, set_index->type);

    const std::string key = "/oplog/" + cluster_id_ + "/unwritten";
    KvTxn txn;
    txn.puts.push_back({.key = key, .value = "value"});
    for (const auto& result :
         {backend_->PutWithResult(key, "value"), backend_->TxnWithResult(txn),
          backend_->DeleteRangeWithResult(key, key + "0")}) {
        EXPECT_EQ(KvWriteStatus::kFailedBeforeCommit, result.status);
        EXPECT_EQ(0u, result.replicas_acked);
        EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP, result.error);
    }
    std::string value;
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST, backend_->Get(key, value));

    testing::RedisReplyPtr cleanup(static_cast<redisReply*>(redisCommand(
        context.value().get(), "DEL %b", index.data(), index.size())));
    ASSERT_NE(nullptr, cleanup);
    EXPECT_EQ(REDIS_REPLY_INTEGER, cleanup->type);
}

TEST_F(RedisOpLogBackendTest, WrongTypedIndexMakesRangeIncompleteCatchUp) {
    auto context = testing::ConnectRedisForTest(FLAGS_redis_endpoint);
    ASSERT_TRUE(context.has_value());
    const std::string index =
        "mooncake-store/{" + cluster_id_ + "}/oplog-index";
    testing::RedisReplyPtr set_index(static_cast<redisReply*>(redisCommand(
        context.value().get(), "SET %b invalid", index.data(), index.size())));
    ASSERT_NE(nullptr, set_index);
    ASSERT_EQ(REDIS_REPLY_STATUS, set_index->type);

    std::vector<KvPair> page;
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP,
              backend_->Range("/oplog/" + cluster_id_ + "/a",
                              "/oplog/" + cluster_id_ + "/z", 1, page));
    EXPECT_TRUE(page.empty());

    testing::RedisReplyPtr cleanup(static_cast<redisReply*>(redisCommand(
        context.value().get(), "DEL %b", index.data(), index.size())));
    ASSERT_NE(nullptr, cleanup);
    EXPECT_EQ(REDIS_REPLY_INTEGER, cleanup->type);
}

TEST_F(RedisOpLogBackendTest, DanglingIndexEntryMakesRangeIncompleteCatchUp) {
    auto context = testing::ConnectRedisForTest(FLAGS_redis_endpoint);
    ASSERT_TRUE(context.has_value());
    const std::string prefix = "/oplog/" + cluster_id_ + "/batches/";
    const std::string key1 = prefix + "00000000000000000001";
    const std::string key2 = prefix + "00000000000000000002";
    const std::string physical =
        "mooncake-store/{" + cluster_id_ + "}/oplog/batches/"
        "00000000000000000001";
    ASSERT_EQ(ErrorCode::OK, backend_->Put(key1, "a"));
    ASSERT_EQ(ErrorCode::OK, backend_->Put(key2, "b"));
    testing::RedisReplyPtr del(static_cast<redisReply*>(redisCommand(
        context.value().get(), "DEL %b", physical.data(), physical.size())));
    ASSERT_NE(nullptr, del);
    ASSERT_EQ(REDIS_REPLY_INTEGER, del->type);

    const std::string end = prefix + "00000000000000000003";
    for (size_t limit : {0u, 1u}) {
        std::vector<KvPair> page;
        EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP,
                  backend_->Range(key1, end, limit, page));
        EXPECT_TRUE(page.empty());
    }
    EXPECT_EQ(ErrorCode::OK, backend_->DeleteRange(key1, end));
}

TEST_F(RedisOpLogBackendTest, DanglingIndexEntryResetsNamespaceThroughStorage) {
    auto context = testing::ConnectRedisForTest(FLAGS_redis_endpoint);
    ASSERT_TRUE(context.has_value());
    OpLogBatchStorage storage(cluster_id_, *backend_);
    ASSERT_EQ(ErrorCode::OK, storage.EnsureNamespaceReady().error);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));
    ASSERT_EQ(ErrorCode::OK, storage.ClaimProducerView(7));
    const auto first = MakeBatch(1, 1, 1);
    ASSERT_EQ(ErrorCode::OK,
              storage.WriteBatchAndAdvancePrefix(first, prefix, 7));
    prefix = {.batch_id = first.batch_id, .last_seq = first.last_seq};
    ASSERT_EQ(ErrorCode::OK, storage.ClaimProducerView(8));
    const auto second = MakeBatch(2, 2, 2);
    ASSERT_EQ(ErrorCode::OK,
              storage.WriteBatchAndAdvancePrefix(second, prefix, 8));

    const std::string logical_prefix = "/oplog/" + cluster_id_ + "/";
    const std::string physical =
        "mooncake-store/{" + cluster_id_ + "}/oplog/" +
        BuildBatchRecordKey(cluster_id_, 1).substr(logical_prefix.size());
    testing::RedisReplyPtr del(static_cast<redisReply*>(redisCommand(
        context.value().get(), "DEL %b", physical.data(), physical.size())));
    ASSERT_NE(nullptr, del);
    ASSERT_EQ(REDIS_REPLY_INTEGER, del->type);

    OpLogBatchStorage recovered(cluster_id_, *backend_);
    const auto result = recovered.EnsureNamespaceReady();
    EXPECT_EQ(ErrorCode::OK, result.error);
    EXPECT_TRUE(recovered.cold_start_required());
    DurablePrefix reset_prefix;
    ASSERT_EQ(ErrorCode::OK, recovered.ReadDurablePrefix(reset_prefix));
    EXPECT_EQ((DurablePrefix{0, 0}), reset_prefix);
}

TEST_F(RedisOpLogBackendTest, WrongTypedValueMakesRangeIncompleteCatchUp) {
    auto context = testing::ConnectRedisForTest(FLAGS_redis_endpoint);
    ASSERT_TRUE(context.has_value());
    const std::string logical = "/oplog/" + cluster_id_ + "/bad-value";
    const std::string physical =
        "mooncake-store/{" + cluster_id_ + "}/oplog/bad-value";
    ASSERT_EQ(ErrorCode::OK, backend_->Put(logical, "value"));
    testing::RedisReplyPtr del(static_cast<redisReply*>(redisCommand(
        context.value().get(), "DEL %b", physical.data(), physical.size())));
    ASSERT_NE(nullptr, del);
    testing::RedisReplyPtr hset(static_cast<redisReply*>(redisCommand(
        context.value().get(), "HSET %b field value", physical.data(),
        physical.size())));
    ASSERT_NE(nullptr, hset);

    std::vector<KvPair> page;
    EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP,
              backend_->Range(logical, logical + "0", 1, page));
    EXPECT_TRUE(page.empty());
    EXPECT_EQ(ErrorCode::OK, backend_->DeleteRange(logical, logical + "0"));
}

TEST_F(RedisOpLogBackendTest, RangeIsOrderedAndPaginated) {
    const std::string prefix = "/oplog/" + cluster_id_ + "/batches/";
    const std::string key1 = prefix + "00000000000000000001";
    const std::string key2 = prefix + "00000000000000000002";
    const std::string key3 = prefix + "00000000000000000003";
    ASSERT_EQ(ErrorCode::OK, backend_->Put(key1, "a"));
    ASSERT_EQ(ErrorCode::OK, backend_->Put(key2, "b"));
    ASSERT_EQ(ErrorCode::OK, backend_->Put(key3, "c"));

    const std::string end = "/oplog/" + cluster_id_ + "/batches0";
    std::vector<KvPair> page;
    ASSERT_EQ(ErrorCode::OK, backend_->Range(key1, end, 1, page));
    ASSERT_EQ(1u, page.size());
    EXPECT_EQ(key1, page[0].key);
    EXPECT_EQ("a", page[0].value);

    const std::string next = page[0].key + '\0';
    ASSERT_EQ(ErrorCode::OK, backend_->Range(next, end, 10, page));
    ASSERT_EQ(2u, page.size());
    EXPECT_EQ(key2, page[0].key);
    EXPECT_EQ(key3, page[1].key);
}

TEST_F(RedisOpLogBackendTest, DeleteRangeRemovesCoveredBatches) {
    const std::string prefix = "/oplog/" + cluster_id_ + "/batches/";
    const std::string key1 = prefix + "00000000000000000001";
    const std::string key2 = prefix + "00000000000000000002";
    ASSERT_EQ(ErrorCode::OK, backend_->Put(key1, "a"));
    ASSERT_EQ(ErrorCode::OK, backend_->Put(key2, "b"));
    ASSERT_EQ(ErrorCode::OK, backend_->DeleteRange(key1, key2));

    std::string value;
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST, backend_->Get(key1, value));
    ASSERT_EQ(ErrorCode::OK, backend_->Get(key2, value));
    EXPECT_EQ("b", value);
}

TEST_F(RedisOpLogBackendTest, StorageWritesAndReadsContiguousBatches) {
    OpLogBatchStorage storage(cluster_id_, *backend_);
    ASSERT_EQ(ErrorCode::OK, storage.EnsureNamespaceReady().error);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.InitDurablePrefix(prefix));
    ASSERT_EQ(ErrorCode::OK, storage.ClaimProducerView(7));

    const auto first = MakeBatch(1, 1, 1);
    ASSERT_EQ(ErrorCode::OK,
              storage.WriteBatchAndAdvancePrefix(first, prefix, 7));
    prefix = {.batch_id = first.batch_id, .last_seq = first.last_seq};
    const auto second = MakeBatch(2, 2, 2);
    EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL,
              storage.WriteBatchAndAdvancePrefix(second, prefix, 8));

    std::vector<OpLogBatchRecord> batches;
    ASSERT_EQ(ErrorCode::OK, storage.ReadBatchesAfter(0, 10, batches));
    ASSERT_EQ(1u, batches.size());
    EXPECT_EQ(1u, batches[0].batch_id);

    ASSERT_EQ(ErrorCode::OK, storage.ClaimProducerView(8));
    ASSERT_EQ(ErrorCode::OK,
              storage.WriteBatchAndAdvancePrefix(second, prefix, 8));
    ASSERT_EQ(ErrorCode::OK, storage.ReadBatchesAfter(0, 10, batches));
    ASSERT_EQ(2u, batches.size());
    EXPECT_EQ(2u, batches[1].batch_id);
    EXPECT_EQ(3u, batches[1].last_seq);
}

TEST_F(RedisOpLogBackendTest,
       ResetScansUnindexedKeysAndPreservesOtherNamespaces) {
    auto context = testing::ConnectRedisForTest(FLAGS_redis_endpoint);
    ASSERT_TRUE(context.has_value());
    const auto physical = "mooncake-store/{" + cluster_id_ + "}/oplog/";
    const auto other_cluster = cluster_id_ + "other";
    const auto other_key = "/oplog/" + other_cluster + "/live";
    const auto leadership =
        "mooncake-store/{" + cluster_id_ + "}/master_view_version";
    ASSERT_EQ(ErrorCode::OK, backend_->Put(other_key, "other-live"));
    ASSERT_NE(nullptr,
              RunRedisCommand(context->get(), {"SET", leadership, "91"}));
    // More than one delete page, with no sorted-set entries for any orphan.
    std::vector<std::string> orphans;
    for (size_t i = 0; i < 300; ++i) {
        orphans.push_back(physical + "orphan/" + std::to_string(i));
        auto reply =
            RunRedisCommand(context->get(), {"SET", orphans.back(), "old"});
        ASSERT_NE(nullptr, reply);
        ASSERT_EQ(REDIS_REPLY_STATUS, reply->type);
    }
    ASSERT_EQ(ErrorCode::OK,
              backend_->Put(ha::BuildBatchOpLogSnapshotLatestKey(cluster_id_),
                            "old"));
    ASSERT_EQ(ErrorCode::OK,
              backend_->Put(ha::BuildBatchOpLogSnapshotFallbackKey(cluster_id_),
                            "old"));
    const auto index = "mooncake-store/{" + cluster_id_ + "}/oplog-index";
    // Recovery must not depend on the index even when it has the wrong type.
    ASSERT_NE(nullptr,
              RunRedisCommand(context->get(), {"SET", index, "corrupt"}));
    const auto result =
        backend_->ResetNamespace(cluster_id_, {}, {}, "new-ready");
    ASSERT_EQ(KvWriteStatus::kCommitted, result.status);
    EXPECT_EQ(1u, result.replicas_acked);
    for (const auto& orphan : orphans) {
        auto reply = RunRedisCommand(context->get(), {"EXISTS", orphan});
        ASSERT_NE(nullptr, reply);
        ASSERT_EQ(REDIS_REPLY_INTEGER, reply->type);
        EXPECT_EQ(0, reply->integer);
    }
    std::string value;
    ASSERT_EQ(ErrorCode::OK, backend_->Get(other_key, value));
    EXPECT_EQ("other-live", value);
    std::vector<KvPair> other;
    ASSERT_EQ(ErrorCode::OK,
              backend_->Range(other_key, other_key + "0", 0, other));
    ASSERT_EQ(1u, other.size());
    EXPECT_EQ("other-live", other[0].value);
    auto leader = RunRedisCommand(context->get(), {"GET", leadership});
    ASSERT_NE(nullptr, leader);
    ASSERT_EQ(REDIS_REPLY_STRING, leader->type);
    EXPECT_EQ("91", std::string(leader->str, leader->len));
    for (const auto& key :
         {ha::BuildBatchOpLogSnapshotLatestKey(cluster_id_),
          ha::BuildBatchOpLogSnapshotFallbackKey(cluster_id_)}) {
        EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST, backend_->Get(key, value));
    }
    ASSERT_EQ(ErrorCode::OK,
              backend_->Get(BuildDurablePrefixKey(cluster_id_), value));
    EXPECT_EQ(EncodeDurablePrefix({0, 0}), value);
    ASSERT_EQ(ErrorCode::OK,
              backend_->Get(BuildProducerViewKey(cluster_id_), value));
    EXPECT_EQ("0", value);
    ASSERT_EQ(
        ErrorCode::OK,
        backend_->Get(
            ha::BuildBatchOpLogSnapshotCompactionFloorKey(cluster_id_), value));
    EXPECT_EQ("0", value);
    ASSERT_EQ(
        ErrorCode::OK,
        backend_->Get("/oplog/" + cluster_id_ + "/namespace-reset", value));
    EXPECT_EQ("initialized", value);
    EXPECT_EQ(ErrorCode::OK, backend_->DeleteRange(other_key, other_key + "0"));
    EXPECT_NE(nullptr, RunRedisCommand(context->get(),
                                       {"DEL", leadership,
                                        "mooncake-store/{" + other_cluster +
                                            "}/oplog-index"}));
}

TEST_F(RedisOpLogBackendTest,
       ConcurrentResetAndStaleObservationCannotDeleteWinner) {
    RedisHaKvBackend contender;
    ASSERT_EQ(ErrorCode::OK, contender.Connect(FLAGS_redis_endpoint));
    std::barrier start(2);
    KvWriteResult other;
    std::thread reset([&] {
        start.arrive_and_wait();
        other = contender.ResetNamespace(cluster_id_, {}, {}, "second-ready");
    });
    start.arrive_and_wait();
    const auto first =
        backend_->ResetNamespace(cluster_id_, {}, {}, "first-ready");
    reset.join();
    EXPECT_TRUE((first.status == KvWriteStatus::kCommitted &&
                 other.status == KvWriteStatus::kCompareFailed) ||
                (other.status == KvWriteStatus::kCommitted &&
                 first.status == KvWriteStatus::kCompareFailed));
    const auto key = "/oplog/" + cluster_id_ + "/live";
    ASSERT_EQ(ErrorCode::OK, backend_->Put(key, "live"));
    EXPECT_EQ(KvWriteStatus::kCompareFailed,
              contender
                  .ResetNamespace(cluster_id_, {}, {}, "stale-ready")
                  .status);
    EXPECT_EQ(KvWriteStatus::kCompareFailed,
              contender
                  .ResetNamespace(cluster_id_,
                                  {.kind = NamespaceMarkerCompare::Kind::kValue,
                                   .value = "unsafe-old"},
                                  {.kind = NamespaceResetCompare::Kind::kValue,
                                   .value = "initialized"},
                                  "stale-ready")
                  .status);
    std::string value;
    ASSERT_EQ(ErrorCode::OK, backend_->Get(key, value));
    EXPECT_EQ("live", value);
}

TEST_F(RedisOpLogBackendTest, InterruptedResetTakeoverFencesExpiredOwner) {
    auto context = testing::ConnectRedisForTest(FLAGS_redis_endpoint);
    ASSERT_TRUE(context.has_value());
    const auto physical = "mooncake-store/{" + cluster_id_ + "}/oplog/";
    const auto logical = "/oplog/" + cluster_id_ + "/";
    ASSERT_EQ(ErrorCode::OK, backend_->Put(logical + "first", "old-first"));
    ASSERT_EQ(ErrorCode::OK,
              backend_->Put(logical + "remaining", "old-remaining"));
    const auto commands =
        CaptureResetMutations(cluster_id_, physical + "first");
    ASSERT_EQ(4u, commands.size());
    auto claim = RunRedisCommand(context->get(), commands[0]);
    ASSERT_NE(nullptr, claim);
    ASSERT_EQ(REDIS_REPLY_ARRAY, claim->type);
    ASSERT_EQ(1u, claim->elements);
    ASSERT_EQ(1, claim->element[0]->integer);
    auto ttl =
        RunRedisCommand(context->get(), {"PTTL", physical + "namespace-reset"});
    ASSERT_NE(nullptr, ttl);
    ASSERT_EQ(REDIS_REPLY_INTEGER, ttl->type);
    EXPECT_GT(ttl->integer, 0);
    std::string sentinel;
    ASSERT_EQ(ErrorCode::OK,
              backend_->Get(logical + "namespace-marker", sentinel));
    std::string observed_reset;
    ASSERT_EQ(ErrorCode::OK,
              backend_->Get(logical + "namespace-reset", observed_reset));
    EXPECT_EQ(
        KvWriteStatus::kCompareFailed,
        backend_
            ->ResetNamespace(cluster_id_,
                             {.kind = NamespaceMarkerCompare::Kind::kValue,
                              .value = sentinel},
                             {.kind = NamespaceResetCompare::Kind::kValue,
                              .value = observed_reset},
                             "contender-ready")
            .status);
    EXPECT_EQ(
        KvWriteStatus::kCompareFailed,
        backend_->PutWithResult(logical + "writer", "must-not-write").status);
    KvTxn txn;
    txn.puts.push_back({logical + "writer", "must-not-write"});
    EXPECT_EQ(KvWriteStatus::kCompareFailed,
              backend_->TxnWithResult(txn).status);
    EXPECT_EQ(KvWriteStatus::kCompareFailed,
              backend_
                  ->DeleteRangeWithResult(logical + "remaining",
                                          logical + "remaining0")
                  .status);
    auto page = RunRedisCommand(context->get(), commands[1]);
    ASSERT_NE(nullptr, page);
    ASSERT_EQ(REDIS_REPLY_ARRAY, page->type);
    ASSERT_EQ(1, page->element[0]->integer);
    std::string value;
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST,
              backend_->Get(logical + "first", value));
    ASSERT_EQ(ErrorCode::OK, backend_->Get(logical + "remaining", value));
    // Expire using the server, without a sleep or a client clock assumption.
    auto expired = RunRedisCommand(
        context->get(), {"PEXPIRE", physical + "namespace-reset", "-1"});
    ASSERT_NE(nullptr, expired);
    ASSERT_EQ(REDIS_REPLY_INTEGER, expired->type);
    ASSERT_EQ(1, expired->integer);
    EXPECT_EQ(
        KvWriteStatus::kCompareFailed,
        backend_->PutWithResult(logical + "writer", "still-fenced").status);
    ASSERT_EQ(
        KvWriteStatus::kCommitted,
        backend_
            ->ResetNamespace(cluster_id_,
                             {.kind = NamespaceMarkerCompare::Kind::kValue,
                              .value = sentinel}, {},
                             "new-ready")
            .status);
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST,
              backend_->Get(logical + "remaining", value));
    ASSERT_EQ(ErrorCode::OK, backend_->Put(logical + "first", "new-live"));
    // The resumed old owner may neither delete a new key nor replace baseline.
    for (size_t i : {1u, 2u, 3u}) {
        auto stale = RunRedisCommand(context->get(), commands[i]);
        ASSERT_NE(nullptr, stale);
        ASSERT_EQ(REDIS_REPLY_ARRAY, stale->type);
        ASSERT_EQ(1u, stale->elements);
        EXPECT_EQ(0, stale->element[0]->integer);
    }
    ASSERT_EQ(ErrorCode::OK, backend_->Get(logical + "first", value));
    EXPECT_EQ("new-live", value);
    ASSERT_EQ(ErrorCode::OK,
              backend_->Get(logical + "namespace-marker", value));
    EXPECT_EQ("new-ready", value);
}

TEST_F(RedisOpLogBackendTest,
       StaleResetClaimCannotDeletePublishedNamespace) {
    auto context = testing::ConnectRedisForTest(FLAGS_redis_endpoint);
    ASSERT_TRUE(context.has_value());
    const auto physical = "mooncake-store/{" + cluster_id_ + "}/oplog/";
    const auto logical = "/oplog/" + cluster_id_ + "/";
    const auto prepared = EncodeNamespaceMarker(
        {.cluster_id = cluster_id_,
         .incarnation = "published-before-stale-claim"});
    ASSERT_EQ(ErrorCode::OK, backend_->Put(logical + "old", "old"));
    const auto commands =
        CaptureResetMutations(cluster_id_, physical + "old", prepared);
    ASSERT_EQ(4u, commands.size());
    // Replay claim, delete and prepare but not publish. A standby that
    // validates in this window observes the prepared marker with the reset
    // gate still owned by the winner.
    for (size_t phase : {0u, 1u, 2u}) {
        auto reply = RunRedisCommand(context->get(), commands[phase]);
        ASSERT_NE(nullptr, reply);
        ASSERT_EQ(REDIS_REPLY_ARRAY, reply->type);
        ASSERT_EQ(1, reply->element[0]->integer);
    }
    std::string observed_reset;
    ASSERT_EQ(ErrorCode::OK,
              backend_->Get(logical + "namespace-reset", observed_reset));
    ASSERT_NE("initialized", observed_reset);
    // The winner publishes and the new namespace starts accepting writes.
    auto publish = RunRedisCommand(context->get(), commands[3]);
    ASSERT_NE(nullptr, publish);
    ASSERT_EQ(REDIS_REPLY_ARRAY, publish->type);
    ASSERT_EQ(1, publish->element[0]->integer);
    ASSERT_EQ(ErrorCode::OK, backend_->Put(logical + "new", "new"));
    // The delayed contender's claim matches the marker but not the reset gate
    // it observed. It must fail before deleting the published namespace.
    EXPECT_EQ(
        KvWriteStatus::kCompareFailed,
        backend_
            ->ResetNamespace(cluster_id_,
                             {.kind = NamespaceMarkerCompare::Kind::kValue,
                              .value = prepared},
                             {.kind = NamespaceResetCompare::Kind::kValue,
                              .value = observed_reset},
                             "stale-ready")
            .status);
    std::string value;
    ASSERT_EQ(ErrorCode::OK, backend_->Get(logical + "new", value));
    EXPECT_EQ("new", value);
    ASSERT_EQ(ErrorCode::OK,
              backend_->Get(logical + "namespace-marker", value));
    EXPECT_EQ(prepared, value);
    // Observing the published gate is a fresh observation and may reset
    // actual corruption without being mistaken for the stale claim.
    EXPECT_EQ(
        KvWriteStatus::kCommitted,
        backend_
            ->ResetNamespace(cluster_id_,
                             {.kind = NamespaceMarkerCompare::Kind::kValue,
                              .value = prepared},
                             {.kind = NamespaceResetCompare::Kind::kValue,
                              .value = "initialized"},
                             "fresh-ready")
            .status);
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST,
              backend_->Get(logical + "new", value));
}
TEST_F(RedisOpLogBackendTest,
       ServingConstructionReportsNamespaceFenceError) {
    const auto old_marker = EncodeNamespaceMarker(
        {.cluster_id = cluster_id_, .incarnation = "serving-old"});
    const auto new_marker = EncodeNamespaceMarker(
        {.cluster_id = cluster_id_, .incarnation = "serving-new"});
    ASSERT_EQ(KvWriteStatus::kCommitted,
              backend_->ResetNamespace(cluster_id_, {}, {}, new_marker).status);

    WrappedMasterServiceConfig wrapped;
    wrapped.default_kv_lease_ttl = DEFAULT_DEFAULT_KV_LEASE_TTL;
    wrapped.cluster_id = cluster_id_;
    wrapped.enable_ha = true;
    wrapped.enable_oplog = true;
    wrapped.ha_backend_type = "redis";
    wrapped.ha_backend_connstring = FLAGS_redis_endpoint;
    wrapped.ha_redis_expected_replicas_per_shard = 1;
    wrapped.view_version = 7;
    wrapped.oplog_namespace_marker = old_marker;
    try {
        WrappedMasterService service(wrapped);
        FAIL() << "expected serving construction to fail";
    } catch (const MasterServiceInitError& error) {
        EXPECT_EQ(ErrorCode::ETCD_TRANSACTION_FAIL, error.error());
    }
}

TEST_F(RedisOpLogBackendTest,
       ResetCannotFinishWithOwnerFromAnotherServerLifetime) {
    auto context = testing::ConnectRedisForTest(FLAGS_redis_endpoint);
    ASSERT_TRUE(context.has_value());
    const auto physical = "mooncake-store/{" + cluster_id_ + "}/oplog/";
    const auto logical = "/oplog/" + cluster_id_ + "/";
    ASSERT_EQ(ErrorCode::OK, backend_->Put(logical + "first", "old"));
    const auto commands =
        CaptureResetMutations(cluster_id_, physical + "first");
    ASSERT_EQ(4u, commands.size());
    for (size_t i : {0u, 1u}) {
        auto reply = RunRedisCommand(context->get(), commands[i]);
        ASSERT_NE(nullptr, reply);
        ASSERT_EQ(REDIS_REPLY_ARRAY, reply->type);
        ASSERT_EQ(1u, reply->elements);
        ASSERT_EQ(1, reply->element[0]->integer);
    }
    // Simulate a failover, migration or same-address restart after the final
    // scan: owner token and live TTL survive, but the server run_id differs.
    auto owner =
        RunRedisCommand(context->get(), {"GET", physical + "namespace-reset"});
    ASSERT_NE(nullptr, owner);
    ASSERT_EQ(REDIS_REPLY_STRING, owner->type);
    std::string copied_owner(owner->str, owner->len);
    const auto separator = copied_owner.rfind(':');
    ASSERT_NE(std::string::npos, separator);
    copied_owner.replace(separator + 1, std::string::npos,
                         "other-server-run-id");
    auto moved = RunRedisCommand(
        context->get(),
        {"SET", physical + "namespace-reset", copied_owner, "KEEPTTL"});
    ASSERT_NE(nullptr, moved);
    ASSERT_EQ(REDIS_REPLY_STATUS, moved->type);
    ASSERT_NE(nullptr,
              RunRedisCommand(context->get(),
                              {"SET", physical + "first", "unscanned"}));
    for (size_t i : {1u, 2u, 3u}) {
        auto reply = RunRedisCommand(context->get(), commands[i]);
        ASSERT_NE(nullptr, reply);
        ASSERT_EQ(REDIS_REPLY_ARRAY, reply->type);
        ASSERT_EQ(1u, reply->elements);
        EXPECT_EQ(0, reply->element[0]->integer);
    }
    std::string sentinel;
    ASSERT_EQ(ErrorCode::OK,
              backend_->Get(logical + "namespace-marker", sentinel));
    EXPECT_TRUE(sentinel.starts_with("resetting:"));
    std::string value;
    ASSERT_EQ(ErrorCode::OK, backend_->Get(logical + "first", value));
    EXPECT_EQ("unscanned", value);
    auto expired = RunRedisCommand(
        context->get(), {"PEXPIRE", physical + "namespace-reset", "-1"});
    ASSERT_NE(nullptr, expired);
    ASSERT_EQ(REDIS_REPLY_INTEGER, expired->type);
    ASSERT_EQ(1, expired->integer);
    ASSERT_EQ(
        KvWriteStatus::kCommitted,
        backend_
            ->ResetNamespace(cluster_id_,
                             {.kind = NamespaceMarkerCompare::Kind::kValue,
                              .value = sentinel}, {},
                             "new-ready")
            .status);
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST,
              backend_->Get(logical + "first", value));
}

TEST_F(RedisOpLogBackendTest, ResetDoesNotReadmitCachedProducerView) {
    OpLogBatchStorage old_storage(cluster_id_, *backend_);
    ASSERT_EQ(ErrorCode::OK, old_storage.EnsureNamespaceReady().error);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, old_storage.InitDurablePrefix(prefix));
    ASSERT_EQ(ErrorCode::OK, old_storage.ClaimProducerView(7));
    ASSERT_EQ(ErrorCode::OK, old_storage.WriteBatchAndAdvancePrefix(
                                 MakeBatch(1, 1, 1), prefix, 7));
    const auto marker_key = "/oplog/" + cluster_id_ + "/namespace-marker";
    std::string old_marker;
    ASSERT_EQ(ErrorCode::OK, backend_->Get(marker_key, old_marker));
    // Marker loss must trigger whole-history reset, never reuse numeric view 7
    // as proof that a writer from the previous incarnation is still admitted.
    ASSERT_EQ(ErrorCode::OK,
              backend_->DeleteRange(marker_key, marker_key + "0"));
    OpLogBatchStorage fresh_storage(cluster_id_, *backend_);
    ASSERT_EQ(ErrorCode::OK, fresh_storage.EnsureNamespaceReady().error);
    ASSERT_EQ(ErrorCode::OK, fresh_storage.ClaimProducerView(7));
    EXPECT_EQ(
        KvWriteStatus::kCompareFailed,
        backend_
            ->ResetNamespace(cluster_id_,
                             {.kind = NamespaceMarkerCompare::Kind::kValue,
                              .value = old_marker},
                             {.kind = NamespaceResetCompare::Kind::kValue,
                              .value = "initialized"},
                             "stale-ready")
            .status);
    EXPECT_NE(ErrorCode::OK, old_storage.WriteBatchAndAdvancePrefix(
                                 MakeBatch(1, 1, 1), {}, 7));
    EXPECT_NE(ErrorCode::OK, old_storage.ClaimProducerView(8));
    ASSERT_EQ(ErrorCode::OK, fresh_storage.ReadDurablePrefix(prefix));
    EXPECT_EQ((DurablePrefix{0, 0}), prefix);
    EXPECT_EQ(ErrorCode::OK, fresh_storage.WriteBatchAndAdvancePrefix(
                                 MakeBatch(1, 1, 1), prefix, 7));
}

TEST_F(RedisOpLogBackendTest,
       PreparedBaselineCannotPublishFromAnotherServerLifetime) {
    auto context = testing::ConnectRedisForTest(FLAGS_redis_endpoint);
    ASSERT_TRUE(context.has_value());
    const auto physical = "mooncake-store/{" + cluster_id_ + "}/oplog/";
    const auto prepared = EncodeNamespaceMarker(
        {.cluster_id = cluster_id_, .incarnation = "previous-server"});
    const auto commands =
        CaptureResetMutations(cluster_id_, physical + "first", prepared);
    ASSERT_EQ(4u, commands.size());
    for (size_t phase : {0u, 1u, 2u}) {
        auto reply = RunRedisCommand(context->get(), commands[phase]);
        ASSERT_NE(nullptr, reply);
        ASSERT_EQ(REDIS_REPLY_ARRAY, reply->type);
        ASSERT_EQ(1, reply->element[0]->integer);
    }
    auto ack = RunRedisCommand(context->get(), {"WAIT", "1", "1000"});
    ASSERT_NE(nullptr, ack);
    ASSERT_EQ(1, ack->integer);
    auto owner =
        RunRedisCommand(context->get(), {"GET", physical + "namespace-reset"});
    ASSERT_NE(nullptr, owner);
    ASSERT_EQ(REDIS_REPLY_STRING, owner->type);
    std::string copied_owner(owner->str, owner->len);
    const auto separator = copied_owner.rfind(':');
    ASSERT_NE(std::string::npos, separator);
    copied_owner.replace(separator + 1, std::string::npos,
                         "other-server-run-id");
    auto moved = RunRedisCommand(
        context->get(),
        {"SET", physical + "namespace-reset", copied_owner, "KEEPTTL"});
    ASSERT_NE(nullptr, moved);
    ASSERT_EQ(REDIS_REPLY_STATUS, moved->type);
    auto publish = RunRedisCommand(context->get(), commands[3]);
    ASSERT_NE(nullptr, publish);
    ASSERT_EQ(REDIS_REPLY_ARRAY, publish->type);
    EXPECT_EQ(0, publish->element[0]->integer);
    OpLogBatchStorage storage(cluster_id_, *backend_);
    EXPECT_NE(ErrorCode::OK, storage.EnsureNamespaceReady().error);
    auto expired = RunRedisCommand(
        context->get(), {"PEXPIRE", physical + "namespace-reset", "-1"});
    ASSERT_NE(nullptr, expired);
    ASSERT_EQ(1, expired->integer);
    ASSERT_EQ(ErrorCode::OK, storage.EnsureNamespaceReady().error);
    std::string marker;
    ASSERT_EQ(ErrorCode::OK,
              backend_->Get(BuildNamespaceMarkerKey(cluster_id_), marker));
    EXPECT_NE(prepared, marker);
}

TEST_F(RedisOpLogBackendTest,
       UnconfirmedBaselineFencesContendersEvenAfterOwnerExpires) {
    auto context = testing::ConnectRedisForTest(FLAGS_redis_endpoint);
    ASSERT_TRUE(context.has_value());
    const auto physical = "mooncake-store/{" + cluster_id_ + "}/oplog/";
    const auto logical = "/oplog/" + cluster_id_ + "/";
    const auto prepared = EncodeNamespaceMarker(
        {.cluster_id = cluster_id_, .incarnation = "unconfirmed-baseline"});
    const auto commands =
        CaptureResetMutations(cluster_id_, physical + "first", prepared);
    ASSERT_EQ(4u, commands.size());
    for (size_t phase : {0u, 1u, 2u}) {
        auto reply = RunRedisCommand(context->get(), commands[phase]);
        ASSERT_NE(nullptr, reply);
        ASSERT_EQ(REDIS_REPLY_ARRAY, reply->type);
        ASSERT_EQ(1, reply->element[0]->integer);
    }
    // Exactly one replica is available. A short baseline WAIT must not expose
    // the prepared marker as a ready namespace, even though its bytes exist.
    auto ack = RunRedisCommand(context->get(), {"WAIT", "2", "10"});
    ASSERT_NE(nullptr, ack);
    ASSERT_EQ(REDIS_REPLY_INTEGER, ack->type);
    ASSERT_LT(ack->integer, 2);
    RedisHaKvBackend contender;
    ASSERT_EQ(ErrorCode::OK, contender.Connect(FLAGS_redis_endpoint));
    OpLogBatchStorage storage(cluster_id_, contender);
    EXPECT_NE(ErrorCode::OK, storage.EnsureNamespaceReady().error);
    std::string marker;
    ASSERT_EQ(ErrorCode::OK,
              contender.Get(BuildNamespaceMarkerKey(cluster_id_), marker));
    EXPECT_EQ(prepared, marker);
    KvTxn txn;
    txn.puts.push_back({logical + "writer", "must-not-write"});
    for (bool expired : {false, true}) {
        if (expired) {
            auto reply = RunRedisCommand(
                context->get(),
                {"PEXPIRE", physical + "namespace-reset", "-1"});
            ASSERT_NE(nullptr, reply);
            ASSERT_EQ(1, reply->integer);
        }
        EXPECT_EQ(
            KvWriteStatus::kCompareFailed,
            contender.PutWithResult(logical + "writer", "blocked").status);
        EXPECT_EQ(KvWriteStatus::kCompareFailed,
                  contender.TxnWithResult(txn).status);
        EXPECT_EQ(
            KvWriteStatus::kCompareFailed,
            contender
                .DeleteRangeWithResult(logical + "writer", logical + "writer0")
                .status);
    }
    ASSERT_EQ(ErrorCode::OK, storage.EnsureNamespaceReady().error);
    ASSERT_EQ(ErrorCode::OK,
              contender.Get(BuildNamespaceMarkerKey(cluster_id_), marker));
    EXPECT_NE(prepared, marker);
    EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST,
              contender.Get(logical + "writer", marker));
}

TEST_F(RedisOpLogBackendTest,
       LostPublicationAckStillExposesOnlyAnAckedBaseline) {
    auto context = testing::ConnectRedisForTest(FLAGS_redis_endpoint);
    ASSERT_TRUE(context.has_value());
    const auto physical = "mooncake-store/{" + cluster_id_ + "}/oplog/";
    const auto prepared = EncodeNamespaceMarker(
        {.cluster_id = cluster_id_, .incarnation = "acked-baseline"});
    const auto commands =
        CaptureResetMutations(cluster_id_, physical + "first", prepared);
    ASSERT_EQ(4u, commands.size());
    for (size_t phase : {0u, 1u, 2u}) {
        auto reply = RunRedisCommand(context->get(), commands[phase]);
        ASSERT_NE(nullptr, reply);
        ASSERT_EQ(REDIS_REPLY_ARRAY, reply->type);
        ASSERT_EQ(1, reply->element[0]->integer);
    }
    auto baseline_ack = RunRedisCommand(context->get(), {"WAIT", "1", "1000"});
    ASSERT_NE(nullptr, baseline_ack);
    ASSERT_EQ(REDIS_REPLY_INTEGER, baseline_ack->type);
    ASSERT_EQ(1, baseline_ack->integer);
    auto publish = RunRedisCommand(context->get(), commands[3]);
    ASSERT_NE(nullptr, publish);
    ASSERT_EQ(REDIS_REPLY_ARRAY, publish->type);
    ASSERT_EQ(1, publish->element[0]->integer);
    auto publication_ack = RunRedisCommand(context->get(), {"WAIT", "2", "10"});
    ASSERT_NE(nullptr, publication_ack);
    ASSERT_EQ(REDIS_REPLY_INTEGER, publication_ack->type);
    ASSERT_LT(publication_ack->integer, 2);
    RedisHaKvBackend restarted;
    ASSERT_EQ(ErrorCode::OK, restarted.Connect(FLAGS_redis_endpoint));
    OpLogBatchStorage storage(cluster_id_, restarted);
    ASSERT_EQ(ErrorCode::OK, storage.EnsureNamespaceReady().error);
    std::string marker;
    ASSERT_EQ(ErrorCode::OK,
              restarted.Get(BuildNamespaceMarkerKey(cluster_id_), marker));
    EXPECT_EQ(prepared, marker);
    DurablePrefix prefix;
    ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
    EXPECT_EQ((DurablePrefix{0, 0}), prefix);
    ASSERT_EQ(ErrorCode::OK, storage.ClaimProducerView(7));
    EXPECT_EQ(ErrorCode::OK, storage.WriteBatchAndAdvancePrefix(
                                 MakeBatch(1, 1, 1), prefix, 7));
}

TEST_F(RedisOpLogBackendTest, RestartAfterEachResetPhaseRecoversOrValidates) {
    auto context = testing::ConnectRedisForTest(FLAGS_redis_endpoint);
    ASSERT_TRUE(context.has_value());
    const auto physical = "mooncake-store/{" + cluster_id_ + "}/oplog/";
    const auto logical = "/oplog/" + cluster_id_ + "/";
    for (size_t stopped_phase : {0u, 1u, 2u, 3u}) {
        SCOPED_TRACE(stopped_phase);
        const auto prepared = EncodeNamespaceMarker(
            {.cluster_id = cluster_id_,
             .incarnation = "interrupted-" + std::to_string(stopped_phase)});
        const auto commands =
            CaptureResetMutations(cluster_id_, physical + "first", prepared);
        ASSERT_EQ(4u, commands.size());
        ASSERT_EQ(ErrorCode::OK, backend_->Put(logical + "first", "old"));
        for (size_t phase = 0; phase <= stopped_phase; ++phase) {
            auto reply = RunRedisCommand(context->get(), commands[phase]);
            ASSERT_NE(nullptr, reply);
            ASSERT_EQ(REDIS_REPLY_ARRAY, reply->type);
            ASSERT_EQ(1, reply->element[0]->integer);
            auto ack = RunRedisCommand(context->get(), {"WAIT", "1", "1000"});
            ASSERT_NE(nullptr, ack);
            ASSERT_EQ(1, ack->integer);
        }
        RedisHaKvBackend restarted;
        ASSERT_EQ(ErrorCode::OK, restarted.Connect(FLAGS_redis_endpoint));
        OpLogBatchStorage storage(cluster_id_, restarted);
        if (stopped_phase < 3) {
            EXPECT_NE(ErrorCode::OK, storage.EnsureNamespaceReady().error);
            auto expired = RunRedisCommand(
                context->get(),
                {"PEXPIRE", physical + "namespace-reset", "-1"});
            ASSERT_NE(nullptr, expired);
            ASSERT_EQ(1, expired->integer);
        }
        ASSERT_EQ(ErrorCode::OK, storage.EnsureNamespaceReady().error);
        std::string marker;
        ASSERT_EQ(ErrorCode::OK,
                  restarted.Get(BuildNamespaceMarkerKey(cluster_id_), marker));
        if (stopped_phase == 3) {
            EXPECT_EQ(prepared, marker);
        } else {
            EXPECT_NE(prepared, marker);
        }
        EXPECT_EQ(ErrorCode::ETCD_KEY_NOT_EXIST,
                  restarted.Get(logical + "first", marker));
        DurablePrefix prefix;
        ASSERT_EQ(ErrorCode::OK, storage.ReadDurablePrefix(prefix));
        EXPECT_EQ((DurablePrefix{0, 0}), prefix);
        ASSERT_EQ(ErrorCode::OK, backend_->Put(logical + "first", "new"));
        for (size_t phase : {1u, 2u, 3u}) {
            auto stale = RunRedisCommand(context->get(), commands[phase]);
            ASSERT_NE(nullptr, stale);
            ASSERT_EQ(REDIS_REPLY_ARRAY, stale->type);
            EXPECT_EQ(0, stale->element[0]->integer);
        }
        ASSERT_EQ(ErrorCode::OK, restarted.Get(logical + "first", marker));
        EXPECT_EQ("new", marker);
        ASSERT_EQ(ErrorCode::OK,
                  backend_->DeleteRange(logical + "\x01", logical + "~"));
    }
}

TEST_F(RedisOpLogBackendTest, WrongTypedNamespaceControlsResetThroughStorage) {
    auto context = testing::ConnectRedisForTest(FLAGS_redis_endpoint);
    ASSERT_TRUE(context.has_value());
    const auto logical = "/oplog/" + cluster_id_ + "/";
    const auto physical = "mooncake-store/{" + cluster_id_ + "}/oplog/";
    const auto marker_key = BuildNamespaceMarkerKey(cluster_id_);
    for (bool marker_absent : {false, true}) {
        SCOPED_TRACE(marker_absent);
        for (const auto& key :
             {marker_key, BuildNamespaceResetKey(cluster_id_),
              BuildDurablePrefixKey(cluster_id_),
              BuildProducerViewKey(cluster_id_),
              ha::BuildBatchOpLogSnapshotCompactionFloorKey(cluster_id_),
              ha::BuildBatchOpLogSnapshotLatestKey(cluster_id_),
              ha::BuildBatchOpLogSnapshotFallbackKey(cluster_id_),
              std::string()}) {
            SCOPED_TRACE(key.empty() ? "index" : key);
            if (marker_absent && key == marker_key) continue;
            OpLogBatchStorage old_storage(cluster_id_, *backend_);
            ASSERT_EQ(ErrorCode::OK, old_storage.EnsureNamespaceReady().error);
            ASSERT_EQ(ErrorCode::OK, old_storage.ClaimProducerView(7));
            ASSERT_EQ(ErrorCode::OK, old_storage.WriteBatchAndAdvancePrefix(
                                         MakeBatch(1, 1, 1), {}, 7));
            std::string old_marker;
            ASSERT_EQ(ErrorCode::OK, backend_->Get(marker_key, old_marker));
            if (marker_absent) {
                ASSERT_EQ(ErrorCode::OK,
                          backend_->DeleteRange(marker_key, marker_key + "0"));
            }
            const auto corrupt =
                key.empty() ? "mooncake-store/{" + cluster_id_ + "}/oplog-index"
                            : physical + key.substr(logical.size());
            auto removed = RunRedisCommand(context->get(), {"DEL", corrupt});
            ASSERT_NE(nullptr, removed);
            ASSERT_EQ(REDIS_REPLY_INTEGER, removed->type);
            auto wrong_type =
                RunRedisCommand(context->get(), {"RPUSH", corrupt, "bad"});
            ASSERT_NE(nullptr, wrong_type);
            ASSERT_EQ(1, wrong_type->integer);
            std::string value;
            std::vector<KvPair> records;
            EXPECT_EQ(ErrorCode::INCOMPLETE_OPLOG_CATCH_UP,
                      key.empty() ? backend_->Range(logical + "a",
                                                    logical + "z", 1, records)
                                  : backend_->Get(key, value));
            OpLogBatchStorage recovered(cluster_id_, *backend_);
            ASSERT_EQ(ErrorCode::OK, recovered.EnsureNamespaceReady().error);
            EXPECT_TRUE(recovered.cold_start_required());
            ASSERT_EQ(
                ErrorCode::OK,
                backend_->Get(BuildNamespaceMarkerKey(cluster_id_), value));
            EXPECT_NE(old_marker, value);
            DurablePrefix prefix;
            ASSERT_EQ(ErrorCode::OK, recovered.ReadDurablePrefix(prefix));
            EXPECT_EQ((DurablePrefix{0, 0}), prefix);
            EXPECT_NE(ErrorCode::OK, old_storage.ClaimProducerView(8));
            EXPECT_EQ(
                KvWriteStatus::kCompareFailed,
                backend_
                    ->ResetNamespace(
                        cluster_id_,
                        {.kind = NamespaceMarkerCompare::Kind::kWrongType},
                        {.kind = NamespaceResetCompare::Kind::kValue,
                         .value = "initialized"},
                        "stale-wrong-type")
                    .status);
        }
    }
}

#endif

}  // namespace mooncake::test

#ifdef STORE_USE_REDIS
int main(int argc, char** argv) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}
#endif
