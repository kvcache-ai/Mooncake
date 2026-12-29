// OpLogRouteHook: the OpLog as one more hook on a namespace's write chain.
// These cases run a real OrderedOpLogWriter over a fake backend, and judge the
// hook by what the writer came to hold, not by what the hook reported:
//
//   * the record is taken under the key's lock, in the order the writes began;
//   * a write that changes nothing leaves no record, even one begun for a
//     removal the caller then refused;
//   * a key the OpLog cannot name is refused before the write changes
//     anything, so no slot and no object state is spent on it;
//   * a writer that stops between the reserve and the commit drops that one
//     record and reports it, as does an oversized serialized payload.
//
// A recorder hangs on the serializer, so the tests can also ask the hook to
// refuse a record it no longer trusts: the object state must go back.

#include "ha/oplog/oplog_route_hook.h"
#include "metadata/namespace.h"
#include "object_test_helpers.h"

#include <algorithm>
#include <condition_variable>
#include <future>
#include <mutex>
#include <thread>
#include <vector>

#include <gtest/gtest.h>
#include <xxhash.h>

namespace mooncake::test {
using metadata::Namespace;
using metadata::WriteChange;
namespace {

// A writer backend that records what it was asked to make durable, and can be
// held or failed at will.
class RecordingBackend {
   public:
    ErrorCode Write(const OpLogBatchRecord& batch,
                    const DurablePrefix& expected_prefix) {
        std::unique_lock<std::mutex> lock(mutex_);
        if (!cv_.wait_for(lock, std::chrono::seconds(5),
                          [&] { return !held_; })) {
            return ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
        }
        if (error_ != ErrorCode::OK) {
            return error_;
        }
        for (const auto& entry : batch.entries) {
            records_.push_back({entry.op_type, entry.tenant_id,
                                entry.object_key, entry.payload});
        }
        cv_.notify_all();
        return ErrorCode::OK;
    }

    struct Record {
        OpType op_type;
        std::string tenant_id;
        std::string key;
        std::string payload;
    };

    std::vector<Record> Records() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return records_;
    }

    // Waits until the backend holds `count` records; the writer flushes on
    // its own thread, so a committed record arrives there, not at Commit.
    bool WaitForRecords(size_t count) {
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_for(lock, std::chrono::seconds(5),
                            [&] { return records_.size() >= count; });
    }

    void HoldWrites(bool held) {
        std::lock_guard<std::mutex> lock(mutex_);
        held_ = held;
        cv_.notify_all();
    }

    void FailWith(ErrorCode error) {
        std::lock_guard<std::mutex> lock(mutex_);
        error_ = error;
    }

   private:
    bool held_ = false;
    mutable std::mutex mutex_;
    std::condition_variable cv_;
    std::vector<Record> records_;
    ErrorCode error_{ErrorCode::OK};
};

std::unique_ptr<OrderedOpLogWriter> MakeWriter(RecordingBackend& backend) {
    return std::make_unique<OrderedOpLogWriter>(
        OrderedOpLogWriterConfig{},
        [&backend](const OpLogBatchRecord& batch, const DurablePrefix& prefix) {
            return backend.Write(batch, prefix);
        });
}

OpLogRouteHook::Record SerializeKey(const metadata::WriteGuard& guard) {
    if (!guard.has_object()) {
        return OpLogRouteHook::Remove{};
    }
    const auto& meta = guard.metadata();
    if (meta.CountReplicas() && meta.AllReplicas(Replica::fn_is_processing)) {
        return OpLogRouteHook::Skip{};
    }
    return guard.key();
}

// Publishes through the hook's own path, so the creation is recorded.
route::Generation PublishRecorded(metadata::Namespace& ns,
                                  const std::string& key) {
    auto created = ns.objects.WriteKey(key, WriteChange::kNewWrite);
    if (!created.has_value() || created->has_object()) {
        return 0;
    }
    return test::PublishEnvelope(*created);
}

size_t Count(const std::vector<RecordingBackend::Record>& records, OpType type,
             const std::string& key) {
    return static_cast<size_t>(
        std::count_if(records.begin(), records.end(), [&](const auto& record) {
            return record.op_type == type && record.key == key;
        }));
}

class OpLogRouteHookTest : public ::testing::Test {
   protected:
    void SetUp() override {
        backend_ = std::make_unique<RecordingBackend>();
        writer_ = MakeWriter(*backend_);
        writer_->Start();
        hook_ = std::make_unique<OpLogRouteHook>(TenantId("t"), writer_.get(),
                                                 SerializeKey, on_failure_);
        ns_ = std::make_unique<Namespace>(TenantId("t"));
        ns_->RegisterWriteHook(hook_.get());
    }

    void TearDown() override {
        writer_->Stop();
        ns_.reset();
        hook_.reset();
    }

    RecordingBackend* backend() { return backend_.get(); }
    Namespace& ns() { return *ns_; }

    std::vector<std::pair<std::string, ErrorCode>> failures_;
    OpLogRouteHook::CommitFailure on_failure_ = [this](const std::string& key,
                                                       ErrorCode error) {
        failures_.emplace_back(key, error);
    };
    std::unique_ptr<RecordingBackend> backend_;
    std::unique_ptr<OrderedOpLogWriter> writer_;
    std::unique_ptr<OpLogRouteHook> hook_;
    std::unique_ptr<Namespace> ns_;
};

void PublishProcessing(const metadata::WriteGuard& guard,
                       bool with_complete = false) {
    std::vector<Replica> replicas;
    replicas.emplace_back("file", 128, ReplicaStatus::PROCESSING);
    if (with_complete)
        replicas.emplace_back("old", 128, ReplicaStatus::COMPLETE);
    (void)guard.Publish(UUID{1, 2}, std::chrono::system_clock::now(), 128,
                        std::move(replicas), std::nullopt, false,
                        ObjectDataType::UNKNOWN, "");
}

TEST_F(OpLogRouteHookTest, ProcessingReplacementRemovesPreviousGeneration) {
    const auto original = PublishRecorded(ns(), "k");
    ASSERT_NE(original, 0u);
    {
        auto write = ns().objects.Write("k", WriteChange::kNewWrite);
        ASSERT_TRUE(write.has_value() && write->has_value());
        auto& guard = write->value();
        guard.TearDown();
        PublishProcessing(guard);
        EXPECT_NE(guard.generation(), original);
    }
    ASSERT_TRUE(ns().objects.Contains("k"));
    ASSERT_TRUE(backend()->WaitForRecords(2));
    const auto records = backend()->Records();
    EXPECT_EQ(records[0].op_type, OpType::PUT_END);
    EXPECT_EQ(records[1].op_type, OpType::REMOVE);
    EXPECT_EQ(records[1].key, "k");
}

TEST_F(OpLogRouteHookTest, InPlaceUpsertRemovesLastReadableReplica) {
    route::Generation generation;
    {
        auto created = ns().objects.WriteKey("k", WriteChange::kNewWrite);
        ASSERT_TRUE(created.has_value());
        PublishProcessing(*created, true);
        generation = created->generation();
    }
    {
        auto write = ns().objects.Write("k", WriteChange::kNewWrite);
        ASSERT_TRUE(write.has_value() && write->has_value());
        auto& guard = write->value();
        ASSERT_EQ(guard.metadata().VisitReplicas(
                      Replica::fn_is_completed,
                      [](Replica& replica) { replica.mark_processing(); }),
                  1u);
        EXPECT_EQ(guard.generation(), generation);
        guard.Commit();
    }
    ASSERT_TRUE(ns().objects.Contains("k"));
    ASSERT_TRUE(backend()->WaitForRecords(2));
    const auto records = backend()->Records();
    EXPECT_EQ(records[0].op_type, OpType::PUT_END);
    EXPECT_EQ(records[1].op_type, OpType::REMOVE);
    EXPECT_EQ(records[1].key, "k");
    EXPECT_TRUE(failures_.empty());
}

TEST_F(OpLogRouteHookTest, LastCompleteReplicaRemovalRunsDurableCallback) {
    {
        auto created = ns().objects.WriteKey("k", WriteChange::kNewWrite);
        ASSERT_TRUE(created.has_value());
        PublishProcessing(*created, true);
    }
    auto done = std::make_shared<std::promise<OpType>>();
    auto durable = done->get_future();
    {
        auto write = ns().objects.Write("k", WriteChange::kReplicasRemoved);
        ASSERT_TRUE(write.has_value() && write->has_value());
        auto& guard = write->value();
        ASSERT_TRUE(hook_->AttachDurableCallback(
            guard,
            [done](const OpLogEntry& e) { done->set_value(e.op_type); }));
        ASSERT_EQ(guard.metadata().PopReplicas(Replica::fn_is_completed).size(),
                  1u);
        guard.Commit();
    }
    ASSERT_EQ(durable.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    EXPECT_EQ(durable.get(), OpType::REMOVE);
    EXPECT_EQ(Count(backend()->Records(), OpType::REMOVE, "k"), 1u);
    EXPECT_TRUE(failures_.empty());
}

TEST_F(OpLogRouteHookTest, SkippedPublishReportsUnsatisfiableCallback) {
    {
        auto created = ns().objects.WriteKey("k", WriteChange::kNewWrite);
        ASSERT_TRUE(created.has_value());
        ASSERT_TRUE(
            hook_->AttachDurableCallback(*created, [](const OpLogEntry&) {
                ADD_FAILURE() << "No record became durable";
            }));
        PublishProcessing(*created);
    }
    ASSERT_EQ(failures_.size(), 1u);
    EXPECT_EQ(failures_[0].first, "k");
    EXPECT_EQ(failures_[0].second, ErrorCode::INVALID_PARAMS);
    writer_->Stop();
    EXPECT_TRUE(backend()->Records().empty());
}

TEST_F(OpLogRouteHookTest, ProcessingOnlyPublishWaitsForPutEnd) {
    {
        auto created = ns().objects.WriteKey("k", WriteChange::kNewWrite);
        ASSERT_TRUE(created.has_value());
        PublishProcessing(*created);
    }
    ASSERT_TRUE(ns().objects.Contains("k"));
    auto done = std::make_shared<std::promise<void>>();
    auto durable = done->get_future();
    {
        auto result = ns().objects.Write("k", WriteChange::kNewWrite);
        ASSERT_TRUE(result.has_value() && result->has_value());
        auto& guard = result->value();
        ASSERT_TRUE(hook_->AttachDurableCallback(
            guard, [done](const OpLogEntry&) { done->set_value(); }));
        ASSERT_EQ(guard.metadata().VisitReplicas(
                      Replica::fn_is_processing,
                      [](Replica& replica) { replica.mark_complete(); }),
                  1u);
        guard.Commit();
    }
    ASSERT_EQ(durable.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    const auto records = backend()->Records();
    EXPECT_EQ(Count(records, OpType::REMOVE, "k"), 0u);
    EXPECT_EQ(Count(records, OpType::PUT_END, "k"), 1u);
    EXPECT_EQ(records.size(), 1u);
    EXPECT_TRUE(failures_.empty());
}

TEST_F(OpLogRouteHookTest, ACommittedWriteRecordsWhatTheWriteLeft) {
    {
        auto created = ns().objects.WriteKey("k", WriteChange::kNewWrite);
        ASSERT_TRUE(created.has_value());
        (void)test::PublishEnvelope(*created);
    }
    EXPECT_TRUE(backend()->WaitForRecords(1));
    EXPECT_EQ(Count(backend()->Records(), OpType::PUT_END, "k"), 1u);

    {
        auto grown = ns().objects.Write("k", WriteChange::kNewWrite);
        ASSERT_TRUE(grown.has_value() && grown->has_value());
        grown->value().Commit();
    }
    EXPECT_TRUE(backend()->WaitForRecords(2));
    EXPECT_EQ(Count(backend()->Records(), OpType::PUT_END, "k"), 2u);
}

// The case the commit flag exists for: a write begun for a removal the caller
// then refuses records nothing.
TEST_F(OpLogRouteHookTest, ARefusedRemovalRecordsNothing) {
    ASSERT_NE(PublishRecorded(ns(), "k"), 0u);
    ASSERT_TRUE(backend()->WaitForRecords(1));
    const auto before = backend()->Records().size();

    {
        auto refused = ns().objects.Write("k", WriteChange::kKeyRemoved);
        ASSERT_TRUE(refused.has_value() && refused->has_value());
        // The caller decides against the removal; nothing was touched.
    }

    // A later write makes a stray asynchronous REMOVE observable.
    ASSERT_NE(PublishRecorded(ns(), "next"), 0u);
    ASSERT_TRUE(backend()->WaitForRecords(before + 1));
    const auto records = backend()->Records();
    EXPECT_EQ(Count(records, OpType::PUT_END, "next"), 1u);
    EXPECT_EQ(Count(records, OpType::REMOVE, "k"), 0u);
    EXPECT_EQ(records.size(), before + 1);
    EXPECT_TRUE(ns().objects.Contains("k"));
}

TEST_F(OpLogRouteHookTest, RemovingTheLastReplicaRecordsARemove) {
    ASSERT_NE(PublishRecorded(ns(), "k"), 0u);
    {
        auto removed = ns().objects.Write("k", WriteChange::kReplicasRemoved);
        ASSERT_TRUE(removed.has_value() && removed->has_value());
        removed->value().TearDown();
    }
    ASSERT_TRUE(backend()->WaitForRecords(2));
    const auto records = backend()->Records();
    EXPECT_EQ(Count(records, OpType::PUT_END, "k"), 1u);
    EXPECT_EQ(Count(records, OpType::REMOVE, "k"), 1u);
    EXPECT_FALSE(ns().objects.Contains("k"));
}

TEST_F(OpLogRouteHookTest, ACommittedRemovalRecordsARemove) {
    ASSERT_NE(PublishRecorded(ns(), "k"), 0u);
    ASSERT_TRUE(backend()->WaitForRecords(1));
    ASSERT_EQ(Count(backend()->Records(), OpType::PUT_END, "k"), 1u);

    {
        auto removed = ns().objects.Write("k", WriteChange::kKeyRemoved);
        ASSERT_TRUE(removed.has_value() && removed->has_value());
        removed->value().TearDown();
    }
    EXPECT_TRUE(backend()->WaitForRecords(2));
    EXPECT_EQ(Count(backend()->Records(), OpType::PUT_END, "k"), 1u);
    EXPECT_EQ(Count(backend()->Records(), OpType::REMOVE, "k"), 1u);
}

// A key the OpLog cannot name must fail the write before anything changed,
// which the master itself does not check today.
TEST_F(OpLogRouteHookTest, AnUnnameableKeyIsRefusedBeforeAnythingChanged) {
    const std::string oversized(kMaxOpLogObjectKeySize + 1, 'k');

    // WriteKey reaches the hook whether or not the key holds an object, so
    // the refusal is observable on the key alone: the begin refuses it before
    // the guard is handed out, and the slot the attempt made is dropped with
    // the guard, since nothing holds it and no object was published.
    auto refused = ns().objects.WriteKey(oversized, WriteChange::kNewWrite);
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_FALSE(ns().objects.Contains(oversized));

    // No slot was consumed for it: the writer is still empty.
    auto reservation = writer_->Reserve();
    ASSERT_TRUE(reservation.has_value());
    writer_->Abort(std::move(*reservation));
}

TEST_F(OpLogRouteHookTest, TwoWritesOfOneKeyAreRecordedInTheOrderTheyBegan) {
    // Both the update and the serializer run under the same key lock.
    int version = 0;
    OpLogRouteHook hook(
        TenantId("t"), writer_.get(),
        [&](const metadata::WriteGuard&) { return std::to_string(version); },
        on_failure_);
    Namespace local(TenantId("t"));
    local.RegisterWriteHook(&hook);
    ASSERT_NE(PublishRecorded(local, "k"), 0u);

    auto write = [&] {
        auto result = local.objects.Write("k", WriteChange::kNewWrite);
        ASSERT_TRUE(result.has_value() && result->has_value());
        ++version;
        result->value().Commit();
    };
    std::thread first(write);
    std::thread second(write);
    first.join();
    second.join();

    ASSERT_TRUE(backend()->WaitForRecords(3));
    const auto records = backend()->Records();
    ASSERT_EQ(records.size(), 3u);
    EXPECT_EQ(Count(records, OpType::PUT_END, "k"), 3u);
    for (size_t i = 0; i < records.size(); ++i) {
        EXPECT_EQ(records[i].payload, std::to_string(i));
    }
}

// The kind of change decides the record, not the post-state: a tombstone
// removal commits as REMOVE while the object is still there, which is what
// lets a deferred removal keep its replicas until the record is durable.
TEST_F(OpLogRouteHookTest,
       ATombstoneRemovalRecordsARemoveWithTheObjectStillThere) {
    ASSERT_NE(PublishRecorded(ns(), "k"), 0u);
    ASSERT_TRUE(backend()->WaitForRecords(1));

    auto done = std::make_shared<std::promise<uint64_t>>();
    auto sequence = done->get_future();
    {
        auto removed = ns().objects.Write("k", WriteChange::kKeyRemoved);
        ASSERT_TRUE(removed.has_value() && removed->has_value());
        auto& guard = removed->value();
        auto finalize = [this, ref = guard.ref(),
                         done](const OpLogEntry& entry) {
            EXPECT_EQ(entry.op_type, OpType::REMOVE);
            EXPECT_EQ(entry.object_key, ref.key);
            {
                auto current = ns().objects.Write(ref);
                if (current) current->TearDown();
            }
            done->set_value(entry.sequence_id);
        };
        ASSERT_TRUE(hook_->AttachDurableCallback(guard, finalize));
        EXPECT_FALSE(hook_->AttachDurableCallback(guard, finalize));
        backend()->HoldWrites(true);
        guard.Commit();
    }
    EXPECT_TRUE(ns().objects.Contains("k"));
    EXPECT_EQ(sequence.wait_for(std::chrono::seconds(0)),
              std::future_status::timeout);
    backend()->HoldWrites(false);
    ASSERT_EQ(sequence.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    EXPECT_GT(sequence.get(), 0u);
    EXPECT_FALSE(ns().objects.Contains("k"));
    EXPECT_EQ(Count(backend()->Records(), OpType::REMOVE, "k"), 1u);
    EXPECT_EQ(Count(backend()->Records(), OpType::PUT_END, "k"), 1u);
}

TEST_F(OpLogRouteHookTest, OversizedPayloadNotifiesOwnerAfterMutation) {
    OpLogRouteHook hook(
        TenantId("t"), writer_.get(),
        [](const metadata::WriteGuard&) {
            return std::string(kMaxOpLogPayloadSize + 1, 'x');
        },
        on_failure_);
    Namespace local(TenantId("t"));
    local.RegisterWriteHook(&hook);
    ASSERT_NE(PublishRecorded(local, "large"), 0u);
    EXPECT_TRUE(local.objects.Contains("large"));
    ASSERT_EQ(failures_.size(), 1u);
    EXPECT_EQ(failures_[0].first, "large");
    EXPECT_EQ(failures_[0].second, ErrorCode::INVALID_PARAMS);
    writer_->Stop();
    EXPECT_TRUE(backend()->Records().empty());
}

TEST_F(OpLogRouteHookTest,
       AWriterThatStopsBetweenReserveAndCommitDropsTheRecord) {
    ASSERT_NE(PublishRecorded(ns(), "k"), 0u);

    {
        auto result = ns().objects.Write("k", WriteChange::kNewWrite);
        ASSERT_TRUE(result.has_value() && result->has_value());
        // The begin has reserved its slot; stop the writer before the release
        // commits.
        writer_->Stop();
        result->value().Commit();
    }
    ASSERT_EQ(failures_.size(), 1u);
    EXPECT_EQ(failures_[0].second, ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    EXPECT_EQ(backend()->Records().size(), 1u);
    EXPECT_TRUE(ns().objects.Contains("k"));
}

// A hook that refuses to record a write it no longer trusts must fail the
// write before anything changed, not corrupt the object.
TEST_F(OpLogRouteHookTest, ARecorderThatRefusesInBeginLeavesTheKeyAlone) {
    class RefusingRecorder final : public OpLogRouteHook {
       public:
        using OpLogRouteHook::OpLogRouteHook;
        tl::expected<void, ErrorCode> OnWriteBegin(
            const metadata::WriteGuard& guard, metadata::WriteChange change,
            std::unique_ptr<metadata::WriteReservation>& reservation) override {
            if (guard.key() == "k") {
                return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
            }
            return OpLogRouteHook::OnWriteBegin(guard, change, reservation);
        }
    };
    RefusingRecorder refusing(TenantId("t"), writer_.get(), SerializeKey,
                              on_failure_);
    Namespace with_refuser(TenantId("t"));
    with_refuser.RegisterWriteHook(&refusing);
    ASSERT_NE(test::PublishObject(with_refuser.objects, "k"), 0u);

    auto refused = with_refuser.objects.Write("k", WriteChange::kNewWrite);
    ASSERT_FALSE(refused.has_value());
    EXPECT_EQ(refused.error(), ErrorCode::INVALID_PARAMS);
    EXPECT_TRUE(with_refuser.objects.Contains("k"));
}

}  // namespace
}  // namespace mooncake::test
