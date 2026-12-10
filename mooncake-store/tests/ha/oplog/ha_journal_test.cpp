#include "ha/oplog/ha_journal.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

namespace mooncake::test {
namespace {

class InMemoryHaKvBackend : public HaKvBackend {
   public:
    explicit InMemoryHaKvBackend(bool supports_txn = true)
        : supports_txn_(supports_txn) {}

    void FailNextTxns(ErrorCode error) {
        std::lock_guard lock(mu_);
        forced_txn_error_ = error;
    }

    void BlockWrites() {
        std::lock_guard lock(block_mu_);
        block_writes_ = true;
    }

    void ReleaseWrites() {
        std::lock_guard lock(block_mu_);
        block_writes_ = false;
        block_cv_.notify_all();
    }

    void WaitUntilWriteEntered() {
        std::unique_lock lock(block_mu_);
        entered_cv_.wait(lock, [this] { return write_entered_; });
    }

    ErrorCode Get(std::string_view key, std::string& value) override {
        std::lock_guard lock(mu_);
        auto it = kvs_.find(std::string(key));
        if (it == kvs_.end()) {
            return ErrorCode::ETCD_KEY_NOT_EXIST;
        }
        value = it->second;
        return ErrorCode::OK;
    }

    ErrorCode Put(std::string_view key, std::string_view value) override {
        std::lock_guard lock(mu_);
        kvs_[std::string(key)] = std::string(value);
        return ErrorCode::OK;
    }

    ErrorCode Range(std::string_view begin_key, std::string_view end_key,
                    size_t limit, std::vector<KvPair>& kvs) override {
        std::lock_guard lock(mu_);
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

    ErrorCode DeleteRange(std::string_view begin_key,
                          std::string_view end_key) override {
        std::lock_guard lock(mu_);
        auto first = kvs_.lower_bound(std::string(begin_key));
        auto last = kvs_.lower_bound(std::string(end_key));
        kvs_.erase(first, last);
        return ErrorCode::OK;
    }

    bool SupportsTxn() const override { return supports_txn_; }

    ErrorCode Txn(const KvTxn& txn) override {
        {
            std::unique_lock lock(block_mu_);
            if (block_writes_) {
                write_entered_ = true;
                entered_cv_.notify_all();
                block_cv_.wait(lock, [this] { return !block_writes_; });
            }
        }
        std::lock_guard lock(mu_);
        if (forced_txn_error_ != ErrorCode::OK) {
            return forced_txn_error_;
        }
        for (const auto& cmp : txn.compares) {
            auto it = kvs_.find(cmp.key);
            if (cmp.kind == KvCompareKind::kKeyNotExists) {
                if (it != kvs_.end()) {
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
                }
            } else if (cmp.kind == KvCompareKind::kValueEquals) {
                if (it == kvs_.end() || it->second != cmp.expected_value) {
                    return ErrorCode::ETCD_TRANSACTION_FAIL;
                }
            }
        }
        for (const auto& put : txn.puts) {
            kvs_[put.key] = put.value;
        }
        return ErrorCode::OK;
    }

   private:
    bool supports_txn_{true};
    std::mutex mu_;
    std::map<std::string, std::string> kvs_;
    ErrorCode forced_txn_error_{ErrorCode::OK};

    std::mutex block_mu_;
    std::condition_variable block_cv_;
    std::condition_variable entered_cv_;
    bool block_writes_{false};
    bool write_entered_{false};
};

OpLogEntry MakeEntry(OpType type, std::string tenant, std::string key,
                     std::string payload = "val") {
    OpLogEntry entry;
    entry.op_type = type;
    entry.tenant_id = std::move(tenant);
    entry.object_key = std::move(key);
    entry.payload = std::move(payload);
    return entry;
}

TEST(HaJournalTest, StandaloneDisabledIsNoOp) {
    HaJournalConfig cfg;
    cfg.enabled = false;
    cfg.cluster_id = "test_cluster";

    HaJournal journal(cfg);
    EXPECT_FALSE(journal.IsEnabled());
    EXPECT_FALSE(journal.IsActive());
    EXPECT_EQ(journal.InitializeFromConfig(), ErrorCode::OK);
    EXPECT_FALSE(journal.IsActive());

    auto wait_res =
        journal.AppendAndWait({MakeEntry(OpType::PUT_END, "default", "k1")});
    ASSERT_TRUE(wait_res.has_value());
    EXPECT_EQ(wait_res.value(), 0u);

    auto fut = journal.AwaitDurable(42);
    ASSERT_TRUE(fut.hasResult());
    EXPECT_EQ(fut.value(), ErrorCode::OK);

    EXPECT_EQ(journal.Reserve().error(), ErrorCode::INVALID_PARAMS);
    journal.Stop();
    journal.Stop();
}

TEST(HaJournalTest, EnabledWithoutBackendFailsClosed) {
    HaJournalConfig cfg;
    cfg.enabled = true;
    cfg.cluster_id = "test_cluster";

    HaJournal journal(cfg);
    EXPECT_TRUE(journal.IsEnabled());
    EXPECT_FALSE(journal.IsActive());
    EXPECT_EQ(journal.InitializeFromConfig(), ErrorCode::OK);
    EXPECT_FALSE(journal.IsActive());

    EXPECT_EQ(journal.Reserve().error(), ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(
        journal.Append(MakeEntry(OpType::PUT_END, "default", "k1")).error(),
        ErrorCode::INTERNAL_ERROR);
    EXPECT_EQ(
        journal.AppendAndWait({MakeEntry(OpType::PUT_END, "default", "k1")})
            .error(),
        ErrorCode::INTERNAL_ERROR);
}

TEST(HaJournalTest, InitializeValidatesBackendAndFencingView) {
    HaJournalConfig cfg;
    cfg.enabled = true;
    cfg.cluster_id = "test_cluster";
    cfg.view_version = 0;

    HaJournal journal(cfg);
    EXPECT_EQ(journal.Initialize(nullptr, false), ErrorCode::INVALID_PARAMS);

    auto no_txn = std::make_shared<InMemoryHaKvBackend>(false);
    EXPECT_EQ(journal.Initialize(no_txn, false), ErrorCode::INVALID_PARAMS);

    auto backend = std::make_shared<InMemoryHaKvBackend>(true);
    EXPECT_EQ(journal.Initialize(backend, /*require_fenced_writer=*/true),
              ErrorCode::INVALID_PARAMS);

    HaJournalConfig fenced_cfg = cfg;
    fenced_cfg.view_version = 7;
    HaJournal fenced_journal(fenced_cfg);
    EXPECT_EQ(
        fenced_journal.Initialize(backend, /*require_fenced_writer=*/true),
        ErrorCode::OK);
    EXPECT_TRUE(fenced_journal.IsActive());
    fenced_journal.Stop();
}

TEST(HaJournalTest, AppendReserveAndBatchPreserveOrderAndCallbacks) {
    auto backend = std::make_shared<InMemoryHaKvBackend>();
    HaJournalConfig cfg;
    cfg.enabled = true;
    cfg.cluster_id = "test_cluster";
    cfg.max_entries_per_batch = 16;

    HaJournal journal(cfg);
    ASSERT_EQ(journal.Initialize(backend, false), ErrorCode::OK);
    ASSERT_TRUE(journal.IsActive());

    std::promise<OpLogEntry> single_durable;
    auto single_seq =
        journal.Append(MakeEntry(OpType::PUT_END, "ignored_tenant", "k1"),
                       [&single_durable](const OpLogEntry& entry) {
                           single_durable.set_value(entry);
                       });
    ASSERT_TRUE(single_seq.has_value());
    const OpLogEntry cb_entry = single_durable.get_future().get();
    EXPECT_EQ(cb_entry.sequence_id, single_seq.value());
    EXPECT_EQ(cb_entry.tenant_id, TenantId::kDefaultValue);
    EXPECT_EQ(cb_entry.object_key, "k1");

    auto resv = journal.Reserve();
    ASSERT_TRUE(resv.has_value());
    auto reserved_seq = journal.AppendReserved(
        std::move(resv.value()), MakeEntry(OpType::REMOVE, "default", "k1"));
    ASSERT_TRUE(reserved_seq.has_value());
    EXPECT_GT(reserved_seq.value(), single_seq.value());

    auto batch_resv = journal.ReserveBatch(2);
    ASSERT_TRUE(batch_resv.has_value());
    auto batch_last_seq = journal.AppendReservedBatch(
        std::move(batch_resv.value()),
        {MakeEntry(OpType::PUT_END, "default", "k2"),
         MakeEntry(OpType::PUT_END, "default", "k3")});
    ASSERT_TRUE(batch_last_seq.has_value());
    EXPECT_EQ(batch_last_seq.value(), reserved_seq.value() + 2);

    auto wait_res =
        journal.AppendAndWait({MakeEntry(OpType::PUT_END, "default", "k4"),
                               MakeEntry(OpType::REMOVE, "default", "k4")});
    ASSERT_TRUE(wait_res.has_value());
    EXPECT_EQ(wait_res.value(), batch_last_seq.value() + 2);

    journal.Stop();
}

TEST(HaJournalTest, MultiTenantValidationRejectsInvalidTenant) {
    auto backend = std::make_shared<InMemoryHaKvBackend>();
    HaJournalConfig cfg;
    cfg.enabled = true;
    cfg.multi_tenant = true;
    cfg.cluster_id = "test_cluster";

    HaJournal journal(cfg);
    ASSERT_EQ(journal.Initialize(backend, false), ErrorCode::OK);

    auto bad = journal.Append(MakeEntry(OpType::PUT_END, "\x01invalid", "k1"));
    ASSERT_FALSE(bad.has_value());
    EXPECT_EQ(bad.error(), ErrorCode::TENANT_NOT_REGISTERED);

    auto bad_batch =
        journal.AppendBatch({MakeEntry(OpType::PUT_END, "tenant_a", "k1"),
                             MakeEntry(OpType::PUT_END, "\x01invalid", "k2")});
    ASSERT_FALSE(bad_batch.has_value());
    EXPECT_EQ(bad_batch.error(), ErrorCode::TENANT_NOT_REGISTERED);

    auto ok =
        journal.AppendAndWait({MakeEntry(OpType::PUT_END, "tenant_a", "k1")});
    ASSERT_TRUE(ok.has_value());
    EXPECT_GT(ok.value(), 0u);

    journal.Stop();
}

TEST(HaJournalTest, AppendAndWaitTimesOutFailClosed) {
    auto backend = std::make_shared<InMemoryHaKvBackend>();
    HaJournalConfig cfg;
    cfg.enabled = true;
    cfg.cluster_id = "test_cluster";

    HaJournal journal(cfg);
    ASSERT_EQ(journal.Initialize(backend, false), ErrorCode::OK);

    backend->BlockWrites();
    auto timed_out = journal.AppendAndWait(
        {MakeEntry(OpType::PUT_END, "default", "blocked_k1")},
        std::chrono::milliseconds(30));
    ASSERT_FALSE(timed_out.has_value());
    EXPECT_EQ(timed_out.error(), ErrorCode::INTERNAL_ERROR);

    backend->ReleaseWrites();
    journal.Stop();
}

TEST(HaJournalTest, AppendAndWaitUnblocksOnStop) {
    auto backend = std::make_shared<InMemoryHaKvBackend>();
    HaJournalConfig cfg;
    cfg.enabled = true;
    cfg.cluster_id = "test_cluster";

    HaJournal journal(cfg);
    ASSERT_EQ(journal.Initialize(backend, false), ErrorCode::OK);

    backend->BlockWrites();

    std::promise<tl::expected<uint64_t, ErrorCode>> wait_promise;
    auto wait_future = wait_promise.get_future();
    std::thread waiter([&] {
        wait_promise.set_value(journal.AppendAndWait(
            {MakeEntry(OpType::PUT_END, "default", "blocked_k2")}));
    });

    // Synchronize unambiguously on the in-flight backend write before stopping.
    backend->WaitUntilWriteEntered();

    // OrderedOpLogWriter::Stop() fails pending durability waiters with
    // UNAVAILABLE_IN_CURRENT_STATUS before joining the writer thread, so
    // AppendAndWait() must wake up while the backend write is still blocked.
    std::thread stopper([&] { journal.Stop(); });

    ASSERT_EQ(wait_future.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    auto stop_result = wait_future.get();
    ASSERT_FALSE(stop_result.has_value());
    EXPECT_EQ(stop_result.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    // Release the blocked backend write so Stop() can join the writer thread.
    backend->ReleaseWrites();
    waiter.join();
    stopper.join();
}

TEST(HaJournalTest, AppendAndWaitUnblocksOnTerminalFailure) {
    auto backend = std::make_shared<InMemoryHaKvBackend>();
    HaJournalConfig cfg;
    cfg.enabled = true;
    cfg.cluster_id = "test_cluster";

    HaJournal journal(cfg);
    ASSERT_EQ(journal.Initialize(backend, false), ErrorCode::OK);

    std::promise<OrderedOpLogWriterTerminalState> terminal_promise;
    auto terminal_future = terminal_promise.get_future();
    journal.SetTerminalCallback(
        [&terminal_promise](const OrderedOpLogWriterTerminalState& state) {
            terminal_promise.set_value(state);
        });

    backend->FailNextTxns(ErrorCode::ETCD_TRANSACTION_FAIL);

    auto result = journal.AppendAndWait(
        {MakeEntry(OpType::PUT_END, "default", "fenced_k1")});
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::ETCD_TRANSACTION_FAIL);

    ASSERT_EQ(terminal_future.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    const auto terminal_state = terminal_future.get();
    EXPECT_EQ(terminal_state.error, ErrorCode::ETCD_TRANSACTION_FAIL);
    EXPECT_EQ(terminal_state.reason, OrderedOpLogWriterTerminalReason::kFenced);

    journal.Stop();
}

TEST(HaJournalTest, PruningWorkerMonotonicStopLatch) {
    auto backend = std::make_shared<InMemoryHaKvBackend>();
    HaJournalConfig cfg;
    cfg.enabled = true;
    cfg.cluster_id = "test_cluster";

    {
        HaJournal journal(cfg);
        ASSERT_EQ(journal.Initialize(backend, false), ErrorCode::OK);
        journal.RequestStopPruningWorker();
        EXPECT_EQ(journal.StartPruningWorker(16, 100),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        journal.Stop();
    }

    {
        HaJournal journal(cfg);
        ASSERT_EQ(journal.Initialize(backend, false), ErrorCode::OK);
        EXPECT_EQ(journal.StartPruningWorker(0, 100),
                  ErrorCode::INVALID_PARAMS);
        EXPECT_EQ(journal.StartPruningWorker(16, 100), ErrorCode::OK);
        journal.StopPruningWorker();
        EXPECT_EQ(journal.StartPruningWorker(16, 100),
                  ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        journal.Stop();
    }
}

}  // namespace
}  // namespace mooncake::test
