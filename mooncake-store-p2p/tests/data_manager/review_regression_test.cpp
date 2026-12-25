#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <future>
#include <latch>
#include <memory>
#include <mutex>
#include <regex>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "client/p2p_client_metric.h"
#include "client/task_handle.h"
#include "drain_test_helper.h"

namespace mooncake {
namespace {
using namespace std::chrono_literals;

class ManualClock final : public Clock {
   public:
    time_point now() const override {
        return time_point(std::chrono::milliseconds(ms_.load()));
    }
    void advance(std::chrono::milliseconds delta) { ms_ += delta.count(); }

   private:
    std::atomic<int64_t> ms_{3600000};
};

class ReviewRegressionTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        static std::once_flag once;
        std::call_once(
            once, [] { google::InitGoogleLogging("ReviewRegressionTest"); });
    }
    void SetUp() override {
        directory_ = std::filesystem::temp_directory_path() /
                     ("kvbm-review-" +
                      std::to_string(reinterpret_cast<uintptr_t>(this)));
        std::filesystem::create_directories(directory_);
    }
    void TearDown() override {
        manager_.reset();
        std::filesystem::remove_all(directory_);
    }
    Json::Value tiers_() const {
        Json::Value tiers;
        auto& fast = tiers["tiers"][0];
        fast["type"] = "DRAM";
        fast["capacity"] = 8u << 20;
        fast["priority"] = 100;
        auto& slow = tiers["tiers"][1];
        slow["type"] = "SSD";
        slow["capacity"] = 32u << 20;
        slow["priority"] = 10;
        slow["file_path"] = (directory_ / "slow.data").string();
        return tiers;
    }
    void build_(size_t workers = 0, MetadataCallbacks callbacks = {},
                LocalTransferMode mode = LocalTransferMode::MEMCPY) {
        auto config = ParseDataManagerOptions(tiers_());
        ASSERT_TRUE(config);
        config->local_transfer.mode = mode;
        config->local_transfer.local_io_worker_num = workers;
        config->local_transfer.te_async_poll_worker_num =
            mode == LocalTransferMode::TE ? workers : 0;
        config->register_tiers_with_transfer_engine = false;
        config->tilers[0].placement_policy.offload_high_watermark = 0.5;
        config->stop_drain_timeout = 20ms;
        config->migration.max_batch_items = 1;
        clock_ = std::make_shared<ManualClock>();
        metric_ = std::make_shared<TierMetric>();
        retention_ = std::make_shared<KeyRetentionMetric>("review_retention");
        manager_ = std::make_unique<DataManager>(
            *config, std::make_shared<TransferEngine>(false),
            std::move(callbacks), metric_, retention_, clock_);
        ASSERT_TRUE(manager_->init());
    }
    tl::expected<void, ErrorCode> put_(const std::string& key,
                                       const std::string& value) {
        std::vector<Slice> slices{
            {const_cast<char*>(value.data()), value.size()}};
        auto task = manager_->put(key, slices);
        if (!task) return tl::make_unexpected(task.error());
        return (*task)->wait();
    }
    void check_counts_() {
        for (const auto& tier : manager_->get_tier_views()) {
            size_t actual = 0;
            manager_->for_each_key_batch(
                [&](std::vector<ReplicaLocation>&& batch) {
                    for (const auto& replica : batch)
                        if (replica.tier_id == tier.id) ++actual;
                    return true;
                });
            EXPECT_EQ(metric_->key_count.value({tier.get_name()}), actual);
        }
    }
    std::filesystem::path directory_;
    std::shared_ptr<ManualClock> clock_;
    std::shared_ptr<TierMetric> metric_;
    std::shared_ptr<KeyRetentionMetric> retention_;
    std::unique_ptr<DataManager> manager_;
};

TEST_F(ReviewRegressionTest, ResidencyAndBurstOffloadUseProductionHooks) {
    build_();
    for (int i = 0; i < 7; ++i)
        ASSERT_TRUE(put_(std::to_string(i), std::string(1u << 20, 'x')));
    DrainDataManagerForTest(*manager_);
    auto tiers = manager_->get_tier_views();
    EXPECT_EQ(metric_->key_count.value({tiers.front().get_name()}), 7);
    check_counts_();
    clock_->advance(1001ms);
    // No new write: the background retry must carry the burst below watermark.
    for (int i = 0;
         i < 200 && manager_->get_tier_views().front().usage >= 4u << 20; ++i) {
        std::this_thread::sleep_for(10ms);
    }
    DrainDataManagerForTest(*manager_);
    EXPECT_LT(manager_->get_tier_views().front().usage, 4u << 20);
    check_counts_();
    EXPECT_GT(metric_->offloaded_keys.value({tiers.front().get_name()}), 0);
    clock_->advance(1001ms);
    std::string out(1u << 20, '\0');
    for (int i = 0; i < 12; ++i) {
        auto read =
            manager_->get("0", std::vector<Slice>{{out.data(), out.size()}});
        ASSERT_TRUE(read);
        ASSERT_TRUE(read->task_handle->wait());
    }
    DrainDataManagerForTest(*manager_);
    check_counts_();
    EXPECT_GT(metric_->onboarded_keys.value({tiers.back().get_name()}), 0);
    EXPECT_TRUE(manager_->delete_key("0"));
    check_counts_();
    EXPECT_TRUE(manager_->remove_all());
    check_counts_();
    EXPECT_EQ(retention_->snapshot().live_count, 0);
    for (int i = 0; i < 7; ++i)
        ASSERT_TRUE(put_(std::to_string(i), std::string(1u << 20, 'y')));
    clock_->advance(1001ms);
    DrainDataManagerForTest(*manager_);
    EXPECT_LT(manager_->get_tier_views().front().usage, 4u << 20);
    check_counts_();
    EXPECT_TRUE(manager_->remove_all());
    EXPECT_EQ(retention_->snapshot().live_count, 0);
}

TEST_F(ReviewRegressionTest, RegexDeleteCountsOneKeyAndWithdrawsBothTiers) {
    auto withdrawn = std::make_shared<std::multiset<UUID>>();
    MetadataCallbacks callbacks;
    callbacks.remove_replica =
        [withdrawn](std::string_view key,
                    const UUID& tier) -> tl::expected<void, ErrorCode> {
        EXPECT_EQ(key, "two_tiers");
        withdrawn->insert(tier);
        return {};
    };
    ASSERT_NO_FATAL_FAILURE(build_(0, std::move(callbacks)));

    // Reach the DRAM watermark, then promote the SSD copy by reading it.
    const auto tiers = manager_->get_tier_views();
    ASSERT_EQ(tiers.size(), 2u);
    std::string data(tiers.front().capacity / 2, 'x');
    ASSERT_TRUE(put_("two_tiers", data));
    clock_->advance(1001ms);
    DrainDataManagerForTest(*manager_);
    ASSERT_TRUE(manager_->exist("two_tiers", tiers.back().id));
    ASSERT_FALSE(manager_->exist("two_tiers", tiers.front().id));

    clock_->advance(1001ms);
    const std::vector<Slice> slices{{data.data(), data.size()}};
    for (int i = 0; i < 12; ++i) {
        auto read = manager_->get("two_tiers", slices);
        ASSERT_TRUE(read);
        ASSERT_TRUE(read->task_handle->wait());
    }
    DrainDataManagerForTest(*manager_);
    ASSERT_EQ(manager_->get_replica_tier_ids("two_tiers").size(), 2u);
    withdrawn->clear();  // Exclude the earlier offload.

    auto removed = manager_->remove_by_regex(std::regex("^two_"));
    ASSERT_TRUE(removed);
    EXPECT_EQ(*removed, 1);
    EXPECT_FALSE(manager_->exist("two_tiers"));
    for (const auto& tier : tiers) {
        EXPECT_EQ(withdrawn->count(tier.id), 1u);
        EXPECT_EQ(metric_->key_count.value({tier.get_name()}), 0);
    }
    check_counts_();
}

TEST_F(ReviewRegressionTest, RegexDeleteSkipsUncommittedPut) {
    ASSERT_NO_FATAL_FAILURE(build_(0));  // Put commits on wait().
    std::string data(4096, 'x');
    std::vector<Slice> slices{{data.data(), data.size()}};
    auto pending = manager_->put("pending", slices);
    ASSERT_TRUE(pending);

    auto removed = manager_->remove_by_regex(std::regex("^pending$"));
    ASSERT_TRUE(removed);
    EXPECT_EQ(*removed, 0);
    ASSERT_TRUE((*pending)->wait());
    EXPECT_TRUE(manager_->exist("pending"));
}

TEST_F(ReviewRegressionTest,
       ConcurrentCommitAndClearKeepReplicaCountsBalanced) {
    build_();
    std::latch start{2};
    auto writer = std::async(std::launch::async, [&] {
        start.arrive_and_wait();
        for (int i = 0; i < 128; ++i) {
            EXPECT_TRUE(
                put_("churn-" + std::to_string(i), std::string(4096, 'c')));
            std::this_thread::yield();
        }
    });
    auto clearer = std::async(std::launch::async, [&] {
        start.arrive_and_wait();
        for (int i = 0; i < 128; ++i) {
            EXPECT_TRUE(manager_->remove_all());
            std::this_thread::yield();
        }
    });
    writer.get();
    clearer.get();
    EXPECT_TRUE(manager_->remove_all());
    check_counts_();
    EXPECT_EQ(retention_->snapshot().live_count, 0);
}

TEST_F(ReviewRegressionTest, AsyncCopyRunsAwayFromTheCaller) {
    std::promise<std::thread::id> committed;
    MetadataCallbacks callbacks;
    callbacks.add_replica = [&](std::string_view, const UUID&,
                                size_t) -> tl::expected<void, ErrorCode> {
        committed.set_value(std::this_thread::get_id());
        return {};
    };
    build_(1, std::move(callbacks));
    auto caller = std::this_thread::get_id();
    ASSERT_TRUE(put_("async", std::string(4096, 'a')));
    EXPECT_NE(committed.get_future().get(), caller);
    std::string out(4096, '\0');
    auto get =
        manager_->get("async", std::vector<Slice>{{out.data(), out.size()}});
    ASSERT_TRUE(get);
    ASSERT_TRUE(async_simple::coro::syncAwait(get->task_handle->wait_async()));
    EXPECT_EQ(out, std::string(4096, 'a'));
}

TEST_F(ReviewRegressionTest, LocalIoWorkersDispatchInTeMode) {
    std::promise<std::thread::id> committed;
    MetadataCallbacks callbacks;
    callbacks.add_replica = [&](std::string_view, const UUID&,
                                size_t) -> tl::expected<void, ErrorCode> {
        committed.set_value(std::this_thread::get_id());
        return {};
    };
    // This local-only fixture has no TE endpoint, so the copier falls back to
    // CPU memory; dispatch must honour the configured local I/O worker count.
    build_(1, std::move(callbacks), LocalTransferMode::TE);
    const auto caller = std::this_thread::get_id();
    ASSERT_TRUE(put_("te-workers", std::string(4096, 't')));
    EXPECT_NE(committed.get_future().get(), caller);
}

TEST(CallableTaskHandleTest, WaitConvertsCallbackException) {
    auto task =
        CallableTaskHandle<void>::create([]() -> tl::expected<void, ErrorCode> {
            throw std::runtime_error("injected task failure");
        });
    auto result = task->wait();
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
}

TEST(CallableTaskHandleTest, WaitAsyncConvertsUnknownCallbackException) {
    struct TaskFailure {};
    auto task = CallableTaskHandle<void>::create(
        []() -> tl::expected<void, ErrorCode> { throw TaskFailure{}; });
    auto result = async_simple::coro::syncAwait(task->wait_async());
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
}

TEST_F(ReviewRegressionTest, DeferredHandleRejectsExecutionAfterDestruction) {
    build_();
    std::string value(4096, 'd');
    std::vector<Slice> slices{{value.data(), value.size()}};
    auto pending = manager_->put("deferred", slices);
    ASSERT_TRUE(pending);
    manager_.reset();
    auto result = (*pending)->wait();
    ASSERT_FALSE(result);
    EXPECT_EQ(result.error(), ErrorCode::SHUTTING_DOWN);
}

TEST_F(ReviewRegressionTest, UsageUnregistrationWaitsForCurrentSampling) {
    auto metric = std::make_shared<TierMetric>();
    std::promise<void> entered, release;
    auto released = release.get_future().share();
    std::atomic<bool> block{false};
    const UUID tier{1, 1};
    metric->register_tier(tier, "blocking", MemoryType::DRAM, 1, 4096, [&] {
        if (block.exchange(false)) {
            entered.set_value();
            released.wait();
        }
        return size_t{4096};
    });
    block = true;
    auto sampler = std::async(std::launch::async, [&] {
        std::string out;
        metric->serialize(out);
    });
    entered.get_future().wait();
    auto unregister = std::async(std::launch::async,
                                 [&] { metric->unregister_tier_usage(tier); });
    EXPECT_EQ(unregister.wait_for(50ms), std::future_status::timeout);
    release.set_value();
    sampler.get();
    unregister.get();
    std::string out;
    metric->serialize(out);
    EXPECT_EQ(metric->used_bytes.value({"blocking"}), 0);
}

TEST_F(ReviewRegressionTest, LeaseDrainWaitsForLostPeerTokensToExpire) {
    build_();
    auto write = manager_->pre_write("pending", 64);
    ASSERT_TRUE(write);
    ASSERT_TRUE(put_("pinned", "data"));
    auto pin = manager_->pin_key("pinned");
    ASSERT_TRUE(pin);

    auto drain = std::async(std::launch::async,
                            [this] { manager_->wait_for_lease_drain(); });
    EXPECT_EQ(drain.wait_for(100ms), std::future_status::timeout);
    // Only the scanner can release these leases after the peer disappears.
    clock_->advance(6s);
    if (drain.wait_for(3s) != std::future_status::ready) {
        ADD_FAILURE() << "Lease scanner did not unblock shutdown";
        manager_->write_revoke("pending", write->write_operation_id);
        manager_->un_pin_key("pinned", pin->read_operation_id);
    }
    drain.get();
    EXPECT_FALSE(manager_->exist("pending"));
    EXPECT_TRUE(manager_->exist("pinned"));
}

TEST_F(ReviewRegressionTest, StopWaitsForWorkThatPassedAdmission) {
    std::promise<void> entered, release;
    auto released = release.get_future().share();
    MetadataCallbacks callbacks;
    callbacks.add_replica = [&](std::string_view, const UUID&,
                                size_t) -> tl::expected<void, ErrorCode> {
        entered.set_value();
        released.wait();
        return {};
    };
    build_(0, std::move(callbacks));
    const std::string value(4096, 's');
    auto work =
        std::async(std::launch::async, [&] { return put_("stopping", value); });
    entered.get_future().wait();
    auto stop = std::async(std::launch::async, [&] { manager_->stop(); });
    EXPECT_EQ(stop.wait_for(100ms), std::future_status::timeout);
    release.set_value();
    EXPECT_TRUE(work.get());
    EXPECT_EQ(stop.wait_for(2s), std::future_status::ready);
    stop.get();
}

TEST_F(ReviewRegressionTest,
       RetainedMetricsCanSampleDuringAndAfterDestruction) {
    auto tiers = tiers_();
    tiers["tiers"].resize(1);
    auto options = ParseDataManagerOptions(tiers);
    ASSERT_TRUE(options) << options.error();
    options->local_transfer.mode = LocalTransferMode::MEMCPY;
    options->local_transfer.local_io_worker_num = 0;
    options->local_transfer.te_async_poll_worker_num = 0;
    options->register_tiers_with_transfer_engine = false;
    auto metric = std::make_shared<TierMetric>();
    DataManagerMetrics metrics;
    metrics.tier_metric = metric;
    auto dm = DataManager::create(
        *options, std::make_shared<TransferEngine>(false), {}, metrics);
    ASSERT_TRUE(dm);
    const auto name = (*dm)->get_tier_views().front().get_name();
    std::atomic<bool> done{false};
    std::thread sampler([&] {
        while (!done.load()) {
            std::string out;
            metric->serialize(out);
        }
    });
    (*dm)->stop();
    (*dm)->destroy();
    dm->reset();
    done = true;
    sampler.join();
    std::string out;
    metric->serialize(out);
    EXPECT_EQ(metric->used_bytes.value({name}), 0);
}

}  // namespace
}  // namespace mooncake
