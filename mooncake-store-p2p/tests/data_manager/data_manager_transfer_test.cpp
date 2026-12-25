#include <glog/logging.h>
#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <asio.hpp>
#include <async_simple/coro/SyncAwait.h>

#include "common/network.h"
#include "drain_test_helper.h"
#include "common/utils.h"

namespace mooncake {
namespace {
using namespace std::chrono_literals;

class ManualClock final : public Clock {
   public:
    time_point now() const override {
        return time_point(std::chrono::milliseconds(now_ms_.load()));
    }
    void advance(std::chrono::milliseconds delta) {
        now_ms_.fetch_add(delta.count());
    }

   private:
    std::atomic<int64_t> now_ms_{3600000};
};

// A legacy TCP READ peer that withholds the response until release(). The
// transfer really submits through TE, but its lifetime is controlled by the
// test rather than by the speed of a local memcpy.
class DelayedReadPeer {
   public:
    explicit DelayedReadPeer(std::string payload)
        : work_(asio::make_work_guard(io_)),
          acceptor_(io_, {asio::ip::address_v4::loopback(), 0}),
          socket_(io_),
          payload_(std::move(payload)),
          request_seen_(request_.get_future()) {
        acceptor_.async_accept(socket_, [this](const asio::error_code& ec) {
            if (ec) return;
            asio::async_read(socket_, asio::buffer(header_),
                             [this](const asio::error_code& error, size_t) {
                                 if (error) return;
                                 received_ = true;
                                 request_.set_value();
                                 send_if_released_();
                             });
        });
        worker_ = std::thread([this] { io_.run(); });
    }

    ~DelayedReadPeer() {
        io_.stop();
        worker_.join();
    }

    asio::ip::tcp::endpoint endpoint() const {
        return acceptor_.local_endpoint();
    }
    bool wait_for_request() {
        return request_seen_.wait_for(3s) == std::future_status::ready;
    }
    void release(bool fail = false) {
        asio::post(io_, [this, fail] {
            released_ = true;
            fail_ = fail;
            send_if_released_();
        });
    }

   private:
    void send_if_released_() {
        if (!received_ || !released_ || sent_) return;
        sent_ = true;
        if (fail_) {
            asio::error_code ignored;
            socket_.close(ignored);
            return;
        }
        asio::async_write(socket_, asio::buffer(payload_),
                          [](const asio::error_code&, size_t) {});
    }

    asio::io_context io_;
    asio::executor_work_guard<asio::io_context::executor_type> work_;
    asio::ip::tcp::acceptor acceptor_;
    asio::ip::tcp::socket socket_;
    // SessionHeader: uint64_t size, uint64_t address, uint8_t opcode + padding.
    std::array<char, 24> header_{};
    std::string payload_;
    std::promise<void> request_;
    std::future<void> request_seen_;
    bool received_ = false;
    bool released_ = false;
    bool sent_ = false;
    bool fail_ = false;
    std::thread worker_;
};

enum class LeaseState {
    LIVE,
    EXPIRED,
    SCANNED,
    REPLACED,
    TRANSFER_FAILED,
    STOPPING
};

}  // namespace

class DataManagerTransferTest : public ::testing::TestWithParam<LeaseState> {
   protected:
    static void SetUpTestSuite() {
        static std::once_flag once;
        std::call_once(once, [] {
            google::InitGoogleLogging("DataManagerTransferTest");
            FLAGS_logtostderr = 1;
        });
    }

    void SetUp() override {
        if (std::getenv("MC_USE_TENT") || std::getenv("MC_USE_TEV1")) {
            GTEST_SKIP() << "This test uses the Classic TE TCP transport";
        }
        const int port = GetFreeTcpPort();
        ASSERT_GT(port, 0);
        engine_ = std::make_shared<TransferEngine>(false);
        ASSERT_EQ(
            engine_->init("P2PHANDSHAKE", "127.0.0.1:" + std::to_string(port)),
            0);
        ASSERT_NE(engine_->installTransport("tcp", nullptr), nullptr);

        Json::Value tiers;
        Json::Value tier;
        tier["type"] = "DRAM";
        tier["capacity"] = 8u << 20;
        tier["priority"] = 10;
        tiers["tiers"].append(tier);
        auto config = ParseDataManagerOptions(tiers);
        ASSERT_TRUE(config.has_value());
        config->local_transfer.local_io_worker_num = 1;
        config->local_transfer.te_async_poll_worker_num = 1;
        config->stop_drain_timeout = 20ms;
        config->key_lease.duration_ms = 1000;
        config->key_lease.scan_interval_ms = 3600000;
        clock_ = std::make_shared<ManualClock>();
        manager_ =
            std::make_unique<DataManager>(*config, engine_, MetadataCallbacks{},
                                          nullptr, nullptr, clock_, &commits_);
        ASSERT_TRUE(manager_->init().has_value());
    }

    size_t usage_() const { return manager_->get_tier_views().front().usage; }

    std::shared_ptr<TransferEngine> engine_;
    std::shared_ptr<ManualClock> clock_;
    CommitEventRecorder commits_;
    std::unique_ptr<DataManager> manager_;
};

TEST_P(DataManagerTransferTest, ReverseWriteOwnsTargetUntilTransferDrains) {
    const std::string key = "reverse-write";
    const std::string payload(4096, 'x');
    DelayedReadPeer peer(payload);
    const auto endpoint = peer.endpoint();
    const auto host = endpoint.address().to_string();
    const auto port = endpoint.port();
    const auto segment_name = host + ":" + std::to_string(port);
    auto desc = std::make_shared<TransferMetadata::SegmentDesc>();
    desc->name = segment_name;
    desc->protocol = "tcp";
    desc->tcp_data_host = host;
    desc->tcp_data_port = port;
    desc->tcp_proto_version = 1;
    ASSERT_EQ(engine_->getMetadata()->addLocalSegment(42, segment_name,
                                                      std::move(desc)),
              0);
    const std::vector<RemoteBufferDesc> sources = {
        {segment_name, 0x1000, payload.size()}};
    auto completed = std::async(std::launch::async, [&] {
        return async_simple::coro::syncAwait(
            manager_->write_remote_data_async(key, sources, std::nullopt));
    });
    // Release before the future's destructor waits, including ASSERT failures.
    struct ReleasePeer {
        DelayedReadPeer& peer;
        ~ReleasePeer() { peer.release(); }
    } release{peer};
    ASSERT_TRUE(peer.wait_for_request());
    const size_t retained = usage_();
    EXPECT_GE(retained, payload.size());
    EXPECT_FALSE(manager_->exist(key));

    if (GetParam() == LeaseState::EXPIRED ||
        GetParam() == LeaseState::SCANNED ||
        GetParam() == LeaseState::REPLACED) {
        clock_->advance(1001ms);
        if (GetParam() == LeaseState::SCANNED ||
            GetParam() == LeaseState::REPLACED) {
            DrainDataManagerForTest(*manager_);
        }
        // The expiry scanner may drop the claim, but must not own the block
        // being written by TE. Its usage cannot disappear before completion.
        EXPECT_EQ(usage_(), retained);
    }
    std::optional<PreWriteResponse> replacement;
    if (GetParam() == LeaseState::REPLACED) {
        auto reserved = manager_->pre_write(key, payload.size(), std::nullopt);
        ASSERT_TRUE(reserved.has_value());
        replacement = reserved.value();
        EXPECT_EQ(usage_(), retained * 2);
    }

    std::optional<std::future<void>> stopping;
    if (GetParam() == LeaseState::STOPPING) {
        stopping.emplace(
            std::async(std::launch::async, [&] { manager_->stop(); }));
        EXPECT_EQ(stopping->wait_for(100ms), std::future_status::timeout);
        EXPECT_EQ(usage_(), retained);
    }
    EXPECT_EQ(completed.wait_for(0ms), std::future_status::timeout);
    peer.release(GetParam() == LeaseState::TRANSFER_FAILED);
    EXPECT_EQ(completed.wait_for(3s), std::future_status::ready);
    auto result = completed.get();
    if (GetParam() == LeaseState::LIVE) {
        ASSERT_TRUE(result.has_value()) << ToString(result.error());
        EXPECT_EQ(*result, manager_->get_tier_views().front().id);
        std::string out(payload.size(), '\0');
        const std::vector<mooncake::Slice> slices = {{out.data(), out.size()}};
        auto read = manager_->get(key, slices);
        ASSERT_TRUE(read.has_value());
        ASSERT_TRUE(read->task_handle->wait().has_value());
        EXPECT_EQ(out, payload);
        EXPECT_TRUE(manager_->delete_key(key).has_value());
    } else {
        ASSERT_FALSE(result.has_value());
        if (GetParam() == LeaseState::STOPPING) {
            EXPECT_EQ(result.error(), ErrorCode::SHUTTING_DOWN);
        } else if (GetParam() == LeaseState::TRANSFER_FAILED) {
            EXPECT_EQ(result.error(), ErrorCode::TRANSFER_FAIL);
        } else if (GetParam() == LeaseState::EXPIRED) {
            EXPECT_EQ(result.error(), ErrorCode::LEASE_EXPIRED);
        } else {
            EXPECT_EQ(result.error(), ErrorCode::INVALID_WRITE);
        }
        EXPECT_FALSE(manager_->exist(key));
    }
    if (replacement.has_value()) {
        // Failure of the old transfer must not consume the replacement claim.
        EXPECT_EQ(usage_(), retained);
        EXPECT_TRUE(manager_->write_revoke(key, replacement->write_operation_id)
                        .has_value());
    }
    if (stopping) {
        EXPECT_EQ(stopping->wait_for(2s), std::future_status::ready);
        stopping->get();
    }
    EXPECT_EQ(usage_(), 0u);

    manager_->stop();  // Drain commit delivery before checking for absence.
    const auto events = commits_.snapshot();
    if (GetParam() == LeaseState::LIVE) {
        ASSERT_EQ(events.size(), 1U);
        EXPECT_EQ(events.front().key, key);
        EXPECT_EQ(events.front().commit_source, CommitSource::USER_WRITE);
        EXPECT_EQ(events.front().tiler_id, *result);
        EXPECT_EQ(events.front().size_bytes, payload.size());
    } else {
        EXPECT_TRUE(events.empty());
    }
}

INSTANTIATE_TEST_SUITE_P(
    LeaseLifetime, DataManagerTransferTest,
    ::testing::Values(LeaseState::LIVE, LeaseState::EXPIRED,
                      LeaseState::SCANNED, LeaseState::REPLACED,
                      LeaseState::TRANSFER_FAILED, LeaseState::STOPPING),
    [](const ::testing::TestParamInfo<LeaseState>& info) {
        switch (info.param) {
            case LeaseState::LIVE:
                return "Live";
            case LeaseState::EXPIRED:
                return "Expired";
            case LeaseState::SCANNED:
                return "Scanned";
            case LeaseState::REPLACED:
                return "Replaced";
            case LeaseState::STOPPING:
                return "Stopping";
            case LeaseState::TRANSFER_FAILED:
                return "TransferFailed";
        }
        return "Unknown";
    });

}  // namespace mooncake
