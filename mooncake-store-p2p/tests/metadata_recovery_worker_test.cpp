/**
 * @file metadata_recovery_worker_test.cpp
 * @brief Metadata replay, cancellation and result reporting. Service policy
 *        and notifier lifecycle are covered by ha_integration_test.
 */
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#define private public
#define protected public
#include "ha/metadata_recovery_worker.h"
#undef protected
#undef private

#include "client/async_metadata_notifier.h"
#include "master/p2p_master_client.h"
#include "data_manager/data_manager_test_helper.h"
#include "test_p2p_server_helpers.h"
#include "common/types.h"

namespace mooncake {
namespace test {

// ============================================================================
// Test fixture
// ============================================================================

class MetadataRecoveryWorkerTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        google::InitGoogleLogging("MetadataRecoveryWorkerTest");
        FLAGS_logtostderr = 1;

        ASSERT_TRUE(master_.start()) << "Failed to start in-proc P2P master";
        master_addr_ = master_.master_address();
    }

    static void TearDownTestSuite() {
        master_.stop();
        google::ShutdownGoogleLogging();
    }

    void SetUp() override {
        client_id_ = GenerateUuid();
        segment_ = make_segment_();

        // Register client + segment with master
        P2PRegisterClientRequest reg;
        reg.client_id = client_id_;
        reg.ip_address = "127.0.0.1";
        reg.rpc_port = 50099;
        reg.segments.push_back(segment_);
        auto& svc = master_.get_wrapped().get_master_service();
        auto res = svc.register_client(reg);
        ASSERT_TRUE(res.has_value())
            << "RegisterClient failed: " << res.error();
        ASSERT_TRUE(
            svc.heartbeat({.client_id = client_id_,
                           .service_state = P2PClientServiceState::ONLINE})
                .has_value());

        // Connect P2PMasterClient to in-proc master
        master_client_ = std::make_unique<P2PMasterClient>(client_id_);
        auto ec = master_client_->connect(master_addr_);
        ASSERT_EQ(ec, ErrorCode::OK) << "Connect failed";

        auto manager = CreateDramDataManager(
            std::make_shared<TransferEngine>(false), 1U << 20);
        ASSERT_TRUE(manager) << manager.error();
        data_manager_ = std::move(*manager);
        notifier_.reset();
    }

    void TearDown() override {
        notifier_.reset();
        master_client_.reset();
    }

    static P2PSegment make_segment_(size_t size = 16 * 1024 * 1024) {
        P2PSegment seg;
        seg.id = GenerateUuid();
        seg.name = "test_segment";
        seg.size = size;
        seg.priority = 0;
        seg.memory_type = MemoryType::DRAM;
        return seg;
    }

    std::unique_ptr<MetadataRecoveryWorker> create_worker_(
        MetadataRecoveryWorker::RecoveryMode mode =
            MetadataRecoveryWorker::RecoveryMode::FULL_METADATA_SYNC) {
        return std::make_unique<MetadataRecoveryWorker>(
            *data_manager_, notifier_.get(),
            [this](std::string_view key, const UUID& tier_id, size_t size) {
                return master_client_->publish_route(
                    {key, size, client_id_, tier_id});
            },
            mode);
    }

    std::unique_ptr<MetadataRecoveryWorker> create_worker_with_notifier_(
        MetadataRecoveryWorker::RecoveryMode mode =
            MetadataRecoveryWorker::RecoveryMode::FULL_METADATA_SYNC) {
        notifier_ = std::make_unique<AsyncMetadataNotifier>(
            *master_client_, client_id_, 1, 2000, 4000);
        EXPECT_EQ(notifier_->start(), ErrorCode::OK);
        return create_worker_(mode);
    }

    std::optional<UUID> init_local_data_manager_and_put_(
        const std::string& key, const std::string& value) {
        auto manager = CreateDramDataManager(
            std::make_shared<TransferEngine>(false), 64U << 20);
        if (!manager) {
            ADD_FAILURE() << "Failed to initialize DataManager: "
                          << manager.error();
            return std::nullopt;
        }
        data_manager_ = std::move(*manager);

        std::vector<char> buffer(value.begin(), value.end());
        std::vector<Slice> slices = {
            Slice{buffer.data(), static_cast<uint64_t>(buffer.size())}};
        auto put_result = data_manager_->put(key, slices);
        if (!put_result.has_value()) {
            ADD_FAILURE() << "DataManager Put failed: " << put_result.error();
            return std::nullopt;
        }
        auto wait_result = put_result.value()->wait();
        if (!wait_result.has_value()) {
            ADD_FAILURE() << "DataManager Put wait failed: "
                          << wait_result.error();
            return std::nullopt;
        }

        auto tier_ids = data_manager_->get_replica_tier_ids(key);
        if (tier_ids.size() != 1) {
            ADD_FAILURE() << "Expected 1 local replica tier, got "
                          << tier_ids.size();
            return std::nullopt;
        }
        return tier_ids[0];
    }

    void mount_local_tier_on_master_(const UUID& tier_id) {
        P2PSegment local_segment = make_segment_();
        local_segment.id = tier_id;
        local_segment.name =
            "local_recovery_tier_" + std::to_string(tier_id.first);
        auto& svc = master_.get_wrapped().get_master_service();
        auto result = svc.mount_segment(local_segment, client_id_);
        ASSERT_TRUE(result.has_value())
            << "MountSegment failed: " << result.error();
    }

    void wait_until_completed_(MetadataRecoveryWorker& worker) {
        const auto deadline =
            std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (worker.get_status() == MetadataRecoveryWorker::Status::RUNNING &&
               std::chrono::steady_clock::now() < deadline) {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        EXPECT_EQ(worker.get_status(),
                  MetadataRecoveryWorker::Status::COMPLETED);
    }

    bool wait_until_replica_visible_(
        const std::string& key,
        std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
        auto& svc = master_.get_wrapped().get_master_service();
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        do {
            if (svc.get_read_route(key).has_value()) {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        } while (std::chrono::steady_clock::now() < deadline);
        return false;
    }

    static testing::InProcP2PMaster master_;
    static std::string master_addr_;

    UUID client_id_{};
    P2PSegment segment_;
    std::unique_ptr<P2PMasterClient> master_client_;
    std::unique_ptr<DataManager> data_manager_;
    std::unique_ptr<AsyncMetadataNotifier> notifier_;
};

testing::InProcP2PMaster MetadataRecoveryWorkerTest::master_;
std::string MetadataRecoveryWorkerTest::master_addr_;

TEST_F(MetadataRecoveryWorkerTest, EmptyRecoveryAndRepeatedStop) {
    auto worker = create_worker_with_notifier_();
    EXPECT_EQ(worker->get_status(), MetadataRecoveryWorker::Status::IDLE);
    EXPECT_EQ(worker->start(), ErrorCode::OK);
    wait_until_completed_(*worker);
    worker->stop();
    worker->stop();
    // Stopping a recovery task must not stop the Service-owned sender.
    EXPECT_TRUE(notifier_->running_.load());
    EXPECT_EQ(worker->start(), ErrorCode::OK);
    wait_until_completed_(*worker);
}

TEST_F(MetadataRecoveryWorkerTest, ConcurrentStartAndStopOwnOneTask) {
    auto worker = create_worker_with_notifier_();
    std::thread starts([&] {
        for (int i = 0; i < 10; ++i) {
            EXPECT_EQ(worker->start(), ErrorCode::OK);
        }
    });
    std::thread stops([&] {
        for (int i = 0; i < 10; ++i) {
            worker->stop();
        }
    });
    starts.join();
    stops.join();
    worker->stop();
    EXPECT_NE(worker->get_status(), MetadataRecoveryWorker::Status::RUNNING);
    EXPECT_TRUE(notifier_->running_.load());
}

TEST_F(MetadataRecoveryWorkerTest, ReplaysLocalReplicaWithOrWithoutNotifier) {
    for (bool use_notifier : {false, true}) {
        SCOPED_TRACE(use_notifier);
        const std::string key = "recovery-" + std::to_string(use_notifier);
        auto tier_id = init_local_data_manager_and_put_(key, "recovery-value");
        ASSERT_TRUE(tier_id.has_value());
        mount_local_tier_on_master_(*tier_id);
        auto worker =
            use_notifier ? create_worker_with_notifier_() : create_worker_();
        EXPECT_EQ(worker->start(), ErrorCode::OK);
        wait_until_completed_(*worker);
        ASSERT_TRUE(wait_until_replica_visible_(key));
        auto route =
            master_.get_wrapped().get_master_service().get_read_route(key);
        ASSERT_TRUE(route.has_value());
        ASSERT_EQ(route->size(), 1);
        EXPECT_EQ(route->front().client_id, client_id_);
        EXPECT_EQ(route->front().segment_id, *tier_id);
        worker->stop();
    }
}

TEST_F(MetadataRecoveryWorkerTest, RegisterOnlySkipsReplicaScan) {
    auto tier_id =
        init_local_data_manager_and_put_("register-only", "local-value");
    ASSERT_TRUE(tier_id.has_value());
    mount_local_tier_on_master_(*tier_id);
    auto worker = create_worker_with_notifier_(
        MetadataRecoveryWorker::RecoveryMode::REGISTER_ONLY);
    EXPECT_EQ(worker->start(), ErrorCode::OK);
    wait_until_completed_(*worker);
    EXPECT_FALSE(master_.get_wrapped()
                     .get_master_service()
                     .get_read_route("register-only")
                     .has_value());
    EXPECT_FALSE(worker->recovery_thread_.joinable());
    EXPECT_EQ(worker->start(), ErrorCode::OK);
    wait_until_completed_(*worker);
    EXPECT_FALSE(master_.get_wrapped()
                     .get_master_service()
                     .get_read_route("register-only")
                     .has_value());
}

TEST_F(MetadataRecoveryWorkerTest, SynchronousBusinessFailureIsReported) {
    auto tier_id =
        init_local_data_manager_and_put_("failed-recovery", "local-value");
    ASSERT_TRUE(tier_id.has_value());
    MetadataRecoveryWorker worker(
        *data_manager_, nullptr,
        [](std::string_view, const UUID&,
           size_t) -> tl::expected<void, ErrorCode> {
            return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
        });
    EXPECT_EQ(worker.start(), ErrorCode::OK);
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (worker.get_status() == MetadataRecoveryWorker::Status::RUNNING &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    EXPECT_EQ(worker.get_status(), MetadataRecoveryWorker::Status::FAILED);
}

TEST_F(MetadataRecoveryWorkerTest,
       ExistingReplicaDoesNotAbortRemainingRecovery) {
    auto tier_id =
        init_local_data_manager_and_put_("existing-recovery", "value");
    ASSERT_TRUE(tier_id.has_value());
    mount_local_tier_on_master_(*tier_id);
    std::string value = "value";
    std::vector<Slice> slices{{value.data(), value.size()}};
    auto put = data_manager_->put("missing-recovery", slices);
    ASSERT_TRUE(put.has_value());
    ASSERT_TRUE((*put)->wait().has_value());
    auto worker = create_worker_();
    std::atomic<int> publications{0};
    worker->publish_replica_ = [&](std::string_view key, const UUID& tier,
                                   size_t size) {
        // Make the first scanned replica already exist regardless of scan
        // order.
        if (publications.fetch_add(1) == 0) {
            EXPECT_TRUE(
                master_client_->publish_route({key, size, client_id_, tier})
                    .has_value());
        }
        return master_client_->publish_route({key, size, client_id_, tier});
    };
    EXPECT_EQ(worker->start(), ErrorCode::OK);
    wait_until_completed_(*worker);
    worker->stop();
    EXPECT_EQ(publications.load(), 2);
    EXPECT_TRUE(wait_until_replica_visible_("existing-recovery"));
    EXPECT_TRUE(wait_until_replica_visible_("missing-recovery"));
}

TEST_F(MetadataRecoveryWorkerTest, SynchronousRpcFailureRetriesUntilPublished) {
    auto tier_id = init_local_data_manager_and_put_("retry-recovery", "value");
    ASSERT_TRUE(tier_id.has_value());
    mount_local_tier_on_master_(*tier_id);
    std::atomic<int> attempts{0};
    auto worker = create_worker_();
    worker->publish_replica_ =
        [&](std::string_view key, const UUID& tier,
            size_t size) -> tl::expected<void, ErrorCode> {
        if (attempts.fetch_add(1) < 2) {
            return tl::make_unexpected(ErrorCode::RPC_FAIL);
        }
        return master_client_->publish_route({key, size, client_id_, tier});
    };
    EXPECT_EQ(worker->start(), ErrorCode::OK);
    wait_until_completed_(*worker);
    worker->stop();
    EXPECT_EQ(attempts.load(), 3);
    EXPECT_TRUE(wait_until_replica_visible_("retry-recovery"));
}

TEST_F(MetadataRecoveryWorkerTest, StopCancelsSynchronousRetryBackoff) {
    auto tier_id = init_local_data_manager_and_put_("cancel-retry", "value");
    ASSERT_TRUE(tier_id.has_value());
    std::promise<void> retrying;
    std::atomic<int> attempts{0};
    auto worker = create_worker_();
    worker->publish_replica_ = [&](std::string_view, const UUID&,
                                   size_t) -> tl::expected<void, ErrorCode> {
        if (attempts.fetch_add(1) == 4) {
            retrying.set_value();
        }
        return tl::make_unexpected(ErrorCode::RPC_FAIL);
    };
    EXPECT_EQ(worker->start(), ErrorCode::OK);
    auto backoff = retrying.get_future();
    ASSERT_EQ(backoff.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    auto stopped = std::async(std::launch::async, [&] { worker->stop(); });
    EXPECT_EQ(stopped.wait_for(std::chrono::milliseconds(500)),
              std::future_status::ready);
    stopped.get();
    EXPECT_EQ(worker->get_status(), MetadataRecoveryWorker::Status::CANCELLED);
}

TEST_F(MetadataRecoveryWorkerTest, CancellationWaitsForInflightPublication) {
    auto tier_id =
        init_local_data_manager_and_put_("cancel-recovery", "local-value");
    ASSERT_TRUE(tier_id.has_value());
    std::promise<void> entered;
    std::promise<void> release;
    auto released = release.get_future().share();
    MetadataRecoveryWorker worker(*data_manager_, nullptr,
                                  [&](std::string_view, const UUID&,
                                      size_t) -> tl::expected<void, ErrorCode> {
                                      entered.set_value();
                                      released.wait();
                                      return {};
                                  });
    EXPECT_EQ(worker.start(), ErrorCode::OK);
    auto publication = entered.get_future();
    const auto started = publication.wait_for(std::chrono::seconds(5));
    if (started != std::future_status::ready) {
        release.set_value();
        FAIL() << "Recovery did not reach publication";
    }
    auto stopped = std::async(std::launch::async, [&] { worker.stop(); });
    EXPECT_EQ(stopped.wait_for(std::chrono::milliseconds(50)),
              std::future_status::timeout);
    release.set_value();
    stopped.get();
    EXPECT_EQ(worker.get_status(), MetadataRecoveryWorker::Status::CANCELLED);
}

}  // namespace test
}  // namespace mooncake
