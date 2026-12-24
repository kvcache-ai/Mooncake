#include <glog/logging.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <async_simple/coro/SyncAwait.h>

#include "peer_client_process_test_helper.h"
#include "client/peer_client.h"

namespace mooncake {

class PeerClientTest : public ::testing::Test {
   protected:
    static void SetUpTestSuite() {
        google::InitGoogleLogging("PeerClientTest");
        FLAGS_logtostderr = 1;

        ASSERT_TRUE(server_process_.start())
            << "Failed to start suite rpc-server child process";
    }

    static void TearDownTestSuite() {
        EXPECT_TRUE(server_process_.stop());
        google::ShutdownGoogleLogging();
    }

    void SetUp() override { start_connected_server_(); }

    void TearDown() override {
        for (const auto& key : cleanup_keys_) {
            auto delete_result =
                async_simple::coro::syncAwait(server_process_.delete_key(key));
            ASSERT_TRUE(delete_result.has_value())
                << "Failed to delete cleanup key " << key << ": "
                << static_cast<int>(delete_result.error());
        }
        cleanup_keys_.clear();
        peer_client_.reset();
    }

    void start_connected_server_() {
        peer_client_.reset();
        peer_client_ = std::make_unique<PeerClient>();
        auto connect_result = peer_client_->connect(server_process_.endpoint());
        ASSERT_TRUE(connect_result.has_value()) << "PeerClient::Connect failed";
    }

    // Keeps the old helper name to minimize test churn. It now seeds the
    // long-lived child process instead of restarting it.
    void restart_server_with_pre_put_(const std::string& key,
                                      const std::string& data) {
        auto put_result =
            async_simple::coro::syncAwait(server_process_.put_key(key, data));
        ASSERT_TRUE(put_result.has_value())
            << "Failed to seed remote key " << key << ": "
            << static_cast<int>(put_result.error());
        track_remote_key_for_cleanup_(key);
    }

    void track_remote_key_for_cleanup_(const std::string& key) {
        if (std::find(cleanup_keys_.begin(), cleanup_keys_.end(), key) ==
            cleanup_keys_.end()) {
            cleanup_keys_.push_back(key);
        }
    }

    std::optional<UUID> get_tier_id_() const {
        return server_process_.tier_id();
    }

    RemoteBufferDesc create_buffer_desc_(const std::string& endpoint,
                                         uintptr_t addr, uint64_t size) const {
        RemoteBufferDesc desc;
        desc.segment_endpoint = endpoint;
        desc.addr = addr;
        desc.size = size;
        return desc;
    }

    // Requests borrow the key bytes until the RPC completes.
    RemoteReadRequest make_read_request_(std::string_view key, uintptr_t addr,
                                         uint64_t size) const {
        RemoteReadRequest request;
        request.key = key;
        request.dest_buffers.push_back(
            create_buffer_desc_("test_segment", addr, size));
        return request;
    }

    RemoteWriteRequest make_write_request_(std::string_view key, uintptr_t addr,
                                           uint64_t size) const {
        RemoteWriteRequest request;
        request.key = key;
        request.src_buffers.push_back(
            create_buffer_desc_("test_segment", addr, size));
        return request;
    }

    PinKeyRequest make_pin_request_(std::string_view key) const {
        PinKeyRequest req;
        req.key = key;
        req.target_tier_id = std::nullopt;
        return req;
    }

    UnPinKeyRequest make_unpin_request_(std::string_view key,
                                        UUID token) const {
        UnPinKeyRequest req;
        req.key = key;
        req.read_operation_id = token;
        return req;
    }

    PreWriteRequest make_pre_write_request_(
        std::string_view key, size_t size,
        std::optional<UUID> tier = std::nullopt) const {
        PreWriteRequest req;
        req.key = key;
        req.size_bytes = size;
        req.target_tier_id = tier;
        return req;
    }

    void expect_key_exists_(const std::string& key) {
        auto pin_res = peer_client_->pin_key(make_pin_request_(key));
        ASSERT_TRUE(pin_res.has_value()) << "Expected key to exist: " << key;

        auto unpin_res = peer_client_->un_pin_key(
            make_unpin_request_(key, pin_res->read_operation_id));
        ASSERT_TRUE(unpin_res.has_value())
            << "Failed to unpin verification key: " << key;
    }

    std::unique_ptr<PeerClient> peer_client_;
    std::vector<std::string> cleanup_keys_;
    static testing::ScopedPeerClientRpcServerProcess server_process_;
};

testing::ScopedPeerClientRpcServerProcess PeerClientTest::server_process_;

// ============================================================================
// Connect Tests
// ============================================================================

TEST_F(PeerClientTest, ConnectSuccess) {
    auto result = peer_client_->read_remote_data(
        make_read_request_("connect_test_key", 0x1000, 100));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
}

// ============================================================================
// AsyncReadRemoteData Tests
// ============================================================================

TEST_F(PeerClientTest, AsyncReadRemoteDataKeyNotFound) {
    auto result =
        async_simple::coro::syncAwait(peer_client_->async_read_remote_data(
            make_read_request_("non_existent_key", 0x1000, 100)));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST_F(PeerClientTest, AsyncReadRemoteDataEmptyKey) {
    auto result =
        async_simple::coro::syncAwait(peer_client_->async_read_remote_data(
            make_read_request_("", 0x1000, 100)));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, AsyncReadRemoteDataEmptyBuffers) {
    RemoteReadRequest request;
    request.key = "test_key";
    auto result = async_simple::coro::syncAwait(
        peer_client_->async_read_remote_data(request));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, AsyncReadRemoteDataInvalidBufferZeroSize) {
    auto result =
        async_simple::coro::syncAwait(peer_client_->async_read_remote_data(
            make_read_request_("test_key", 0x1000, 0)));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, AsyncReadRemoteDataInvalidBufferNullAddr) {
    auto result =
        async_simple::coro::syncAwait(peer_client_->async_read_remote_data(
            make_read_request_("test_key", 0, 100)));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, AsyncReadRemoteDataWithExistingKey) {
    const std::string key = "async_read_key";
    const std::string data = "Hello, Async!";
    restart_server_with_pre_put_(key, data);

    auto result =
        async_simple::coro::syncAwait(peer_client_->async_read_remote_data(
            make_read_request_(key, 0x1000, data.size())));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
}

// ============================================================================
// PinKey / un_pin_key (async)
// ============================================================================

TEST_F(PeerClientTest, AsyncPinKeyEmptyKey) {
    auto result = async_simple::coro::syncAwait(
        peer_client_->async_pin_key(make_pin_request_("")));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, AsyncPinKeyKeyNotFound) {
    auto result = async_simple::coro::syncAwait(peer_client_->async_pin_key(
        make_pin_request_("peer_async_pin_missing_key")));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST_F(PeerClientTest, AsyncPinKeyAfterPut) {
    const std::string key = "peer_async_pin_after_put";
    restart_server_with_pre_put_(key, "payload");

    auto pin_res = async_simple::coro::syncAwait(
        peer_client_->async_pin_key(make_pin_request_(key)));
    ASSERT_TRUE(pin_res.has_value())
        << "AsyncPinKey failed: " << static_cast<int>(pin_res.error());
    EXPECT_GT(pin_res->remote_buffer.size, 0u);
    EXPECT_NE(pin_res->read_operation_id.first, 0u);
    EXPECT_NE(pin_res->read_operation_id.second, 0u);

    auto unpin_res =
        async_simple::coro::syncAwait(peer_client_->async_un_pin_key(
            make_unpin_request_(key, pin_res->read_operation_id)));
    ASSERT_TRUE(unpin_res.has_value())
        << "AsyncUnPinKey failed: " << static_cast<int>(unpin_res.error());
}

TEST_F(PeerClientTest, AsyncPinKeyTwiceSameTokenThenUnpinTwice) {
    const std::string key = "peer_async_pin_twice_ref";
    restart_server_with_pre_put_(key, "ref");

    auto first = async_simple::coro::syncAwait(
        peer_client_->async_pin_key(make_pin_request_(key)));
    ASSERT_TRUE(first.has_value())
        << "first AsyncPinKey failed: " << static_cast<int>(first.error());
    auto second = async_simple::coro::syncAwait(
        peer_client_->async_pin_key(make_pin_request_(key)));
    ASSERT_TRUE(second.has_value())
        << "second AsyncPinKey failed: " << static_cast<int>(second.error());
    EXPECT_EQ(first->read_operation_id, second->read_operation_id);

    auto u1 = async_simple::coro::syncAwait(peer_client_->async_un_pin_key(
        make_unpin_request_(key, first->read_operation_id)));
    ASSERT_TRUE(u1.has_value())
        << "first AsyncUnPinKey failed: " << static_cast<int>(u1.error());
    auto u2 = async_simple::coro::syncAwait(peer_client_->async_un_pin_key(
        make_unpin_request_(key, first->read_operation_id)));
    ASSERT_TRUE(u2.has_value())
        << "second AsyncUnPinKey failed: " << static_cast<int>(u2.error());
}

TEST_F(PeerClientTest, ConcurrentAsyncPinKeySameKey) {
    const std::string key = "peer_concurrent_async_pin";
    restart_server_with_pre_put_(key, "concurrent_pin_data");

    std::promise<void> start_promise;
    auto start_future = start_promise.get_future().share();
    std::mutex results_mutex;
    std::vector<tl::expected<PinKeyResponse, ErrorCode>> results(2);

    auto run_pin = [&](size_t index) {
        start_future.wait();
        auto result = async_simple::coro::syncAwait(
            peer_client_->async_pin_key(make_pin_request_(key)));
        std::lock_guard<std::mutex> lock(results_mutex);
        results[index] = std::move(result);
    };

    std::thread first(run_pin, 0);
    std::thread second(run_pin, 1);
    start_promise.set_value();
    first.join();
    second.join();

    for (size_t i = 0; i < results.size(); ++i) {
        ASSERT_TRUE(results[i].has_value())
            << "AsyncPinKey thread " << i
            << " failed: " << static_cast<int>(results[i].error());
    }
    EXPECT_EQ(results[0]->read_operation_id, results[1]->read_operation_id);

    auto u1 = async_simple::coro::syncAwait(peer_client_->async_un_pin_key(
        make_unpin_request_(key, results[0]->read_operation_id)));
    ASSERT_TRUE(u1.has_value())
        << "first AsyncUnPinKey failed: " << static_cast<int>(u1.error());
    auto u2 = async_simple::coro::syncAwait(peer_client_->async_un_pin_key(
        make_unpin_request_(key, results[0]->read_operation_id)));
    ASSERT_TRUE(u2.has_value())
        << "second AsyncUnPinKey failed: " << static_cast<int>(u2.error());
}

TEST_F(PeerClientTest, AsyncPinKeyAfterUnpinNewToken) {
    const std::string key = "peer_async_pin_new_token_after_unpin";
    restart_server_with_pre_put_(key, "tok");

    auto pin1 = async_simple::coro::syncAwait(
        peer_client_->async_pin_key(make_pin_request_(key)));
    ASSERT_TRUE(pin1.has_value())
        << "first AsyncPinKey failed: " << static_cast<int>(pin1.error());

    auto un1 = async_simple::coro::syncAwait(peer_client_->async_un_pin_key(
        make_unpin_request_(key, pin1->read_operation_id)));
    ASSERT_TRUE(un1.has_value())
        << "first AsyncUnPinKey failed: " << static_cast<int>(un1.error());

    auto pin2 = async_simple::coro::syncAwait(
        peer_client_->async_pin_key(make_pin_request_(key)));
    ASSERT_TRUE(pin2.has_value()) << "second AsyncPinKey after unpin failed: "
                                  << static_cast<int>(pin2.error());
    EXPECT_NE(pin1->read_operation_id, pin2->read_operation_id);

    auto un2 = async_simple::coro::syncAwait(peer_client_->async_un_pin_key(
        make_unpin_request_(key, pin2->read_operation_id)));
    ASSERT_TRUE(un2.has_value())
        << "second AsyncUnPinKey failed: " << static_cast<int>(un2.error());
}

TEST_F(PeerClientTest, AsyncUnPinKeyEmptyKey) {
    auto result = async_simple::coro::syncAwait(
        peer_client_->async_un_pin_key(make_unpin_request_("", {1, 2})));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, AsyncUnPinKeyZeroToken) {
    auto result = async_simple::coro::syncAwait(peer_client_->async_un_pin_key(
        make_unpin_request_("peer_async_unpin_zero_token", {0, 0})));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, AsyncUnPinKeyWrongTokenAfterPin) {
    const std::string key = "peer_async_unpin_wrong_token";
    restart_server_with_pre_put_(key, "x");

    auto pin_res = async_simple::coro::syncAwait(
        peer_client_->async_pin_key(make_pin_request_(key)));
    ASSERT_TRUE(pin_res.has_value());

    auto bad_token = pin_res->read_operation_id;
    bad_token.first += 1;
    auto bad_res = async_simple::coro::syncAwait(
        peer_client_->async_un_pin_key(make_unpin_request_(key, bad_token)));
    ASSERT_FALSE(bad_res.has_value());
    EXPECT_EQ(bad_res.error(), ErrorCode::INVALID_READ);

    auto ok_res = async_simple::coro::syncAwait(peer_client_->async_un_pin_key(
        make_unpin_request_(key, pin_res->read_operation_id)));
    ASSERT_TRUE(ok_res.has_value())
        << "AsyncUnPinKey with correct token failed: "
        << static_cast<int>(ok_res.error());
}

// ============================================================================
// AsyncWriteRemoteData Tests
// ============================================================================

TEST_F(PeerClientTest, AsyncWriteRemoteDataEmptyKey) {
    auto result =
        async_simple::coro::syncAwait(peer_client_->async_write_remote_data(
            make_write_request_("", 0x1000, 100)));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, AsyncWriteRemoteDataEmptyBuffers) {
    RemoteWriteRequest request;
    request.key = "test_key";
    auto result = async_simple::coro::syncAwait(
        peer_client_->async_write_remote_data(request));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, AsyncWriteRemoteDataInvalidBufferZeroSize) {
    auto result =
        async_simple::coro::syncAwait(peer_client_->async_write_remote_data(
            make_write_request_("test_key", 0x1000, 0)));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, AsyncWriteRemoteDataInvalidBufferNullAddr) {
    auto result =
        async_simple::coro::syncAwait(peer_client_->async_write_remote_data(
            make_write_request_("test_key", 0, 100)));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, AsyncWriteRemoteDataValidRequest) {
    auto request = make_write_request_("async_write_key", 0x1000, 100);
    request.target_tier_id = std::nullopt;
    auto result = async_simple::coro::syncAwait(
        peer_client_->async_write_remote_data(request));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
}

TEST_F(PeerClientTest, AsyncWriteRemoteDataWithTierId) {
    auto tier_id = get_tier_id_();
    ASSERT_TRUE(tier_id.has_value()) << "No tier available";

    auto request =
        make_write_request_("async_write_key_with_tier", 0x1000, 100);
    request.target_tier_id = tier_id;
    auto result = async_simple::coro::syncAwait(
        peer_client_->async_write_remote_data(request));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
}

// ============================================================================
// PreWrite / WriteCommit / write_revoke (async)
// ============================================================================

TEST_F(PeerClientTest, AsyncPreWriteEmptyKey) {
    auto result = async_simple::coro::syncAwait(
        peer_client_->async_pre_write(make_pre_write_request_("", 64)));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, AsyncPreWriteZeroSize) {
    auto result = async_simple::coro::syncAwait(peer_client_->async_pre_write(
        make_pre_write_request_("peer_async_pre_zero_size", 0)));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, AsyncPreWriteValidRequest) {
    auto tier_id = get_tier_id_();
    ASSERT_TRUE(tier_id.has_value()) << "No tier available";

    const std::string key = "peer_async_pre_valid";
    auto result = async_simple::coro::syncAwait(peer_client_->async_pre_write(
        make_pre_write_request_(key, 256, tier_id)));
    ASSERT_TRUE(result.has_value())
        << "AsyncPreWrite failed: " << static_cast<int>(result.error());
    EXPECT_GT(result->remote_buffer.size, 0u);
    EXPECT_NE(result->write_operation_id.first, 0u);
    EXPECT_NE(result->write_operation_id.second, 0u);

    WriteRevokeRequest revoke;
    revoke.key = key;
    revoke.write_operation_id = result->write_operation_id;
    auto rev =
        async_simple::coro::syncAwait(peer_client_->async_write_revoke(revoke));
    ASSERT_TRUE(rev.has_value())
        << "Cleanup AsyncWriteRevoke failed: " << static_cast<int>(rev.error());
}

TEST_F(PeerClientTest, AsyncPreWriteWhenObjectAlreadyExists) {
    const std::string key = "peer_async_pre_key_exists";
    restart_server_with_pre_put_(key, "existing");

    auto result = async_simple::coro::syncAwait(
        peer_client_->async_pre_write(make_pre_write_request_(key, 128)));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::OBJECT_ALREADY_EXISTS);
}

TEST_F(PeerClientTest, ConcurrentAsyncPreWriteSameKey) {
    auto tier_id = get_tier_id_();
    ASSERT_TRUE(tier_id.has_value()) << "No tier available";

    const std::string key = "peer_concurrent_async_prewrite";
    auto pre = make_pre_write_request_(key, 256, tier_id);

    std::promise<void> start_promise;
    auto start_future = start_promise.get_future().share();
    std::mutex results_mutex;
    std::vector<tl::expected<PreWriteResponse, ErrorCode>> results(2);

    auto run_prewrite = [&](size_t index) {
        start_future.wait();
        auto result =
            async_simple::coro::syncAwait(peer_client_->async_pre_write(pre));
        std::lock_guard<std::mutex> lock(results_mutex);
        results[index] = std::move(result);
    };

    std::thread first(run_prewrite, 0);
    std::thread second(run_prewrite, 1);
    start_promise.set_value();
    first.join();
    second.join();

    int ok_count = 0;
    int replica_processing_count = 0;
    std::optional<PreWriteResponse> winner;
    for (const auto& result : results) {
        if (result.has_value()) {
            ++ok_count;
            winner = result.value();
        } else if (result.error() == ErrorCode::REPLICA_IS_PROCESSING) {
            ++replica_processing_count;
        }
    }
    ASSERT_EQ(ok_count, 1) << "Exactly one AsyncPreWrite should succeed";
    ASSERT_EQ(replica_processing_count, 1)
        << "The other AsyncPreWrite should be REPLICA_IS_PROCESSING";
    ASSERT_TRUE(winner.has_value());

    WriteCommitRequest commit;
    commit.key = key;
    commit.write_operation_id = winner->write_operation_id;
    auto commit_res =
        async_simple::coro::syncAwait(peer_client_->async_write_commit(commit));
    ASSERT_TRUE(commit_res.has_value()) << "Winner WriteCommit failed: "
                                        << static_cast<int>(commit_res.error());
    track_remote_key_for_cleanup_(key);
}

TEST_F(PeerClientTest, AsyncWriteCommitAfterPreWrite) {
    auto tier_id = get_tier_id_();
    ASSERT_TRUE(tier_id.has_value()) << "No tier available";

    const std::string key = "peer_async_commit_after_pre";
    auto pre_res = async_simple::coro::syncAwait(peer_client_->async_pre_write(
        make_pre_write_request_(key, 256, tier_id)));
    ASSERT_TRUE(pre_res.has_value())
        << "AsyncPreWrite failed: " << static_cast<int>(pre_res.error());

    WriteCommitRequest commit;
    commit.key = key;
    commit.write_operation_id = pre_res->write_operation_id;
    auto commit_res =
        async_simple::coro::syncAwait(peer_client_->async_write_commit(commit));
    ASSERT_TRUE(commit_res.has_value())
        << "AsyncWriteCommit failed: " << static_cast<int>(commit_res.error());

    track_remote_key_for_cleanup_(key);
    expect_key_exists_(key);
}

TEST_F(PeerClientTest, AsyncWriteCommitEmptyKey) {
    WriteCommitRequest commit;
    commit.key = "";
    commit.write_operation_id = {1, 2};
    auto result =
        async_simple::coro::syncAwait(peer_client_->async_write_commit(commit));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, AsyncWriteCommitZeroToken) {
    WriteCommitRequest commit;
    commit.key = "peer_async_commit_zero_token";
    commit.write_operation_id = {0, 0};
    auto result =
        async_simple::coro::syncAwait(peer_client_->async_write_commit(commit));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, AsyncWriteCommitTokenMismatchAfterPreWrite) {
    auto tier_id = get_tier_id_();
    ASSERT_TRUE(tier_id.has_value()) << "No tier available";

    const std::string key = "peer_async_commit_token_bad";
    auto pre_res = async_simple::coro::syncAwait(peer_client_->async_pre_write(
        make_pre_write_request_(key, 128, tier_id)));
    ASSERT_TRUE(pre_res.has_value());

    auto wrong_token = pre_res->write_operation_id;
    wrong_token.first += 1;
    WriteCommitRequest commit;
    commit.key = key;
    commit.write_operation_id = wrong_token;
    auto bad =
        async_simple::coro::syncAwait(peer_client_->async_write_commit(commit));
    ASSERT_FALSE(bad.has_value());
    EXPECT_EQ(bad.error(), ErrorCode::INVALID_WRITE);

    WriteRevokeRequest revoke;
    revoke.key = key;
    revoke.write_operation_id = pre_res->write_operation_id;
    auto rev =
        async_simple::coro::syncAwait(peer_client_->async_write_revoke(revoke));
    ASSERT_TRUE(rev.has_value());
}

TEST_F(PeerClientTest, AsyncWriteRevokeEmptyKey) {
    WriteRevokeRequest request;
    request.key = "";
    request.write_operation_id = {1, 2};
    auto result = async_simple::coro::syncAwait(
        peer_client_->async_write_revoke(request));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, AsyncWriteRevokeZeroToken) {
    WriteRevokeRequest request;
    request.key = "peer_async_revoke_zero_token";
    request.write_operation_id = {0, 0};
    auto result = async_simple::coro::syncAwait(
        peer_client_->async_write_revoke(request));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, AsyncWriteRevokeClearsPending) {
    auto tier_id = get_tier_id_();
    ASSERT_TRUE(tier_id.has_value()) << "No tier available";

    const std::string key = "peer_async_revoke_clears_pending";
    auto pre = make_pre_write_request_(key, 256, tier_id);
    auto pre_res =
        async_simple::coro::syncAwait(peer_client_->async_pre_write(pre));
    ASSERT_TRUE(pre_res.has_value())
        << "First AsyncPreWrite failed: " << static_cast<int>(pre_res.error());

    auto blocked_pre =
        async_simple::coro::syncAwait(peer_client_->async_pre_write(pre));
    ASSERT_FALSE(blocked_pre.has_value());
    EXPECT_EQ(blocked_pre.error(), ErrorCode::REPLICA_IS_PROCESSING);

    WriteRevokeRequest revoke;
    revoke.key = key;
    revoke.write_operation_id = pre_res->write_operation_id;
    auto rev_res =
        async_simple::coro::syncAwait(peer_client_->async_write_revoke(revoke));
    ASSERT_TRUE(rev_res.has_value())
        << "AsyncWriteRevoke failed: " << static_cast<int>(rev_res.error());

    auto retry_pre =
        async_simple::coro::syncAwait(peer_client_->async_pre_write(pre));
    ASSERT_TRUE(retry_pre.has_value()) << "AsyncPreWrite after revoke failed: "
                                       << static_cast<int>(retry_pre.error());

    WriteRevokeRequest cleanup;
    cleanup.key = key;
    cleanup.write_operation_id = retry_pre->write_operation_id;
    auto cleanup_res = async_simple::coro::syncAwait(
        peer_client_->async_write_revoke(cleanup));
    ASSERT_TRUE(cleanup_res.has_value())
        << "Cleanup AsyncWriteRevoke failed: "
        << static_cast<int>(cleanup_res.error());
}

// ============================================================================
// Sync ReadRemoteData Tests
// ============================================================================

TEST_F(PeerClientTest, SyncReadRemoteDataKeyNotFound) {
    auto result = peer_client_->read_remote_data(
        make_read_request_("non_existent_key", 0x1000, 100));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST_F(PeerClientTest, SyncReadRemoteDataEmptyKey) {
    auto result =
        peer_client_->read_remote_data(make_read_request_("", 0x1000, 100));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, SyncReadRemoteDataEmptyBuffers) {
    RemoteReadRequest request;
    request.key = "test_key";
    auto result = peer_client_->read_remote_data(request);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, SyncReadRemoteDataWithExistingKey) {
    const std::string key = "sync_read_key";
    const std::string data = "Hello, Sync Read!";
    restart_server_with_pre_put_(key, data);

    auto result = peer_client_->read_remote_data(
        make_read_request_(key, 0x1000, data.size()));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
}

// ============================================================================
// Sync PinKey / UnPinKey
// ============================================================================

TEST_F(PeerClientTest, SyncPinKeyEmptyKey) {
    auto result = peer_client_->pin_key(make_pin_request_(""));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, SyncPinKeyAfterPut) {
    const std::string key = "peer_sync_pin_after_put";
    restart_server_with_pre_put_(key, "sync-payload");

    auto pin_res = peer_client_->pin_key(make_pin_request_(key));
    ASSERT_TRUE(pin_res.has_value())
        << "PinKey failed: " << static_cast<int>(pin_res.error());
    EXPECT_GT(pin_res->remote_buffer.size, 0u);

    auto unpin_res = peer_client_->un_pin_key(
        make_unpin_request_(key, pin_res->read_operation_id));
    ASSERT_TRUE(unpin_res.has_value())
        << "UnPinKey failed: " << static_cast<int>(unpin_res.error());
}

TEST_F(PeerClientTest, SyncPinKeyTwiceSameTokenThenUnpinTwice) {
    const std::string key = "peer_sync_pin_twice_ref";
    restart_server_with_pre_put_(key, "ref");

    auto first = peer_client_->pin_key(make_pin_request_(key));
    ASSERT_TRUE(first.has_value())
        << "first PinKey failed: " << static_cast<int>(first.error());
    auto second = peer_client_->pin_key(make_pin_request_(key));
    ASSERT_TRUE(second.has_value())
        << "second PinKey failed: " << static_cast<int>(second.error());
    EXPECT_EQ(first->read_operation_id, second->read_operation_id);

    auto u1 = peer_client_->un_pin_key(
        make_unpin_request_(key, first->read_operation_id));
    ASSERT_TRUE(u1.has_value())
        << "first UnPinKey failed: " << static_cast<int>(u1.error());
    auto u2 = peer_client_->un_pin_key(
        make_unpin_request_(key, first->read_operation_id));
    ASSERT_TRUE(u2.has_value())
        << "second UnPinKey failed: " << static_cast<int>(u2.error());
}

TEST_F(PeerClientTest, SyncPinKeyAfterUnpinNewToken) {
    const std::string key = "peer_sync_pin_new_token_after_unpin";
    restart_server_with_pre_put_(key, "tok");

    auto pin1 = peer_client_->pin_key(make_pin_request_(key));
    ASSERT_TRUE(pin1.has_value())
        << "first PinKey failed: " << static_cast<int>(pin1.error());

    auto un1 = peer_client_->un_pin_key(
        make_unpin_request_(key, pin1->read_operation_id));
    ASSERT_TRUE(un1.has_value())
        << "first UnPinKey failed: " << static_cast<int>(un1.error());

    auto pin2 = peer_client_->pin_key(make_pin_request_(key));
    ASSERT_TRUE(pin2.has_value()) << "second PinKey after unpin failed: "
                                  << static_cast<int>(pin2.error());
    EXPECT_NE(pin1->read_operation_id, pin2->read_operation_id);

    auto un2 = peer_client_->un_pin_key(
        make_unpin_request_(key, pin2->read_operation_id));
    ASSERT_TRUE(un2.has_value())
        << "second UnPinKey failed: " << static_cast<int>(un2.error());
}

TEST_F(PeerClientTest, SyncUnPinKeyZeroToken) {
    auto result = peer_client_->un_pin_key(
        make_unpin_request_("peer_sync_unpin_zero", {0, 0}));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

// ============================================================================
// Sync WriteRemoteData Tests
// ============================================================================

TEST_F(PeerClientTest, SyncWriteRemoteDataEmptyKey) {
    auto result =
        peer_client_->write_remote_data(make_write_request_("", 0x1000, 100));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, SyncWriteRemoteDataEmptyBuffers) {
    RemoteWriteRequest request;
    request.key = "test_key";
    auto result = peer_client_->write_remote_data(request);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, SyncWriteRemoteDataValidRequest) {
    auto request = make_write_request_("sync_write_key", 0x1000, 100);
    request.target_tier_id = std::nullopt;
    auto result = peer_client_->write_remote_data(request);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
}

// ============================================================================
// Sync PreWrite / WriteCommit / WriteRevoke
// ============================================================================

TEST_F(PeerClientTest, SyncPreWriteEmptyKey) {
    auto result = peer_client_->pre_write(make_pre_write_request_("", 32));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, SyncWriteCommitEmptyKey) {
    WriteCommitRequest commit;
    commit.key = "";
    commit.write_operation_id = {5, 6};
    auto result = peer_client_->write_commit(commit);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, SyncWriteCommitAfterPreWrite) {
    auto tier_id = get_tier_id_();
    ASSERT_TRUE(tier_id.has_value()) << "No tier available";

    const std::string key = "peer_sync_commit_after_pre";
    auto pre_res =
        peer_client_->pre_write(make_pre_write_request_(key, 128, tier_id));
    ASSERT_TRUE(pre_res.has_value())
        << "PreWrite failed: " << static_cast<int>(pre_res.error());

    WriteCommitRequest commit;
    commit.key = key;
    commit.write_operation_id = pre_res->write_operation_id;
    auto commit_res = peer_client_->write_commit(commit);
    ASSERT_TRUE(commit_res.has_value())
        << "WriteCommit failed: " << static_cast<int>(commit_res.error());

    track_remote_key_for_cleanup_(key);
    expect_key_exists_(key);
}

TEST_F(PeerClientTest, SyncWriteRevokeEmptyKey) {
    WriteRevokeRequest request;
    request.key = "";
    request.write_operation_id = {3, 4};
    auto result = peer_client_->write_revoke(request);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(PeerClientTest, SyncWriteRevokeClearsPending) {
    auto tier_id = get_tier_id_();
    ASSERT_TRUE(tier_id.has_value()) << "No tier available";

    const std::string key = "peer_sync_revoke_clears_pending";
    auto pre = make_pre_write_request_(key, 128, tier_id);
    auto pre_res = peer_client_->pre_write(pre);
    ASSERT_TRUE(pre_res.has_value())
        << "First PreWrite failed: " << static_cast<int>(pre_res.error());

    auto blocked_pre = peer_client_->pre_write(pre);
    ASSERT_FALSE(blocked_pre.has_value());
    EXPECT_EQ(blocked_pre.error(), ErrorCode::REPLICA_IS_PROCESSING);

    WriteRevokeRequest revoke;
    revoke.key = key;
    revoke.write_operation_id = pre_res->write_operation_id;
    auto rev_res = peer_client_->write_revoke(revoke);
    ASSERT_TRUE(rev_res.has_value())
        << "WriteRevoke failed: " << static_cast<int>(rev_res.error());

    auto retry_pre = peer_client_->pre_write(pre);
    ASSERT_TRUE(retry_pre.has_value()) << "PreWrite after revoke failed: "
                                       << static_cast<int>(retry_pre.error());

    WriteRevokeRequest cleanup;
    cleanup.key = key;
    cleanup.write_operation_id = retry_pre->write_operation_id;
    auto cleanup_res = peer_client_->write_revoke(cleanup);
    ASSERT_TRUE(cleanup_res.has_value())
        << "Cleanup WriteRevoke failed: "
        << static_cast<int>(cleanup_res.error());
}

// ============================================================================
// Not Connected Error Tests
// ============================================================================

TEST_F(PeerClientTest, AsyncRegexDeleteWithoutConnect) {
    PeerClient unconnected_client;
    auto result = async_simple::coro::syncAwait(
        unconnected_client.async_remove_by_regex_remote_data({"key", {1, 2}}));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
}

TEST_F(PeerClientTest, AsyncReadWithoutConnect) {
    PeerClient unconnected_client;
    auto result =
        async_simple::coro::syncAwait(unconnected_client.async_read_remote_data(
            make_read_request_("test_key", 0x1000, 100)));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
}

TEST_F(PeerClientTest, AsyncWriteWithoutConnect) {
    PeerClient unconnected_client;
    auto result = async_simple::coro::syncAwait(
        unconnected_client.async_write_remote_data(
            make_write_request_("test_key", 0x1000, 100)));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
}

TEST_F(PeerClientTest, SyncReadWithoutConnect) {
    PeerClient unconnected_client;
    auto result = unconnected_client.read_remote_data(
        make_read_request_("test_key", 0x1000, 100));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
}

TEST_F(PeerClientTest, SyncWriteWithoutConnect) {
    PeerClient unconnected_client;
    auto result = unconnected_client.write_remote_data(
        make_write_request_("test_key", 0x1000, 100));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
}

TEST_F(PeerClientTest, AsyncPinKeyWithoutConnect) {
    PeerClient unconnected_client;
    auto result = async_simple::coro::syncAwait(
        unconnected_client.async_pin_key(make_pin_request_("k")));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
}

TEST_F(PeerClientTest, AsyncUnPinKeyWithoutConnect) {
    PeerClient unconnected_client;
    auto result = async_simple::coro::syncAwait(
        unconnected_client.async_un_pin_key(make_unpin_request_("k", {1, 1})));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
}

TEST_F(PeerClientTest, SyncPinKeyWithoutConnect) {
    PeerClient unconnected_client;
    auto result = unconnected_client.pin_key(make_pin_request_("k"));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
}

TEST_F(PeerClientTest, SyncUnPinKeyWithoutConnect) {
    PeerClient unconnected_client;
    auto result =
        unconnected_client.un_pin_key(make_unpin_request_("k", {1, 1}));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
}

TEST_F(PeerClientTest, AsyncPreWriteWithoutConnect) {
    PeerClient unconnected_client;
    auto result =
        async_simple::coro::syncAwait(unconnected_client.async_pre_write(
            make_pre_write_request_("test_key", 256)));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
}

TEST_F(PeerClientTest, AsyncWriteCommitWithoutConnect) {
    PeerClient unconnected_client;
    WriteCommitRequest commit;
    commit.key = "test_key";
    commit.write_operation_id = {1, 1};
    auto result = async_simple::coro::syncAwait(
        unconnected_client.async_write_commit(commit));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
}

TEST_F(PeerClientTest, AsyncWriteRevokeWithoutConnect) {
    PeerClient unconnected_client;
    WriteRevokeRequest request;
    request.key = "test_key";
    request.write_operation_id = {1, 1};
    auto result = async_simple::coro::syncAwait(
        unconnected_client.async_write_revoke(request));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
}

TEST_F(PeerClientTest, SyncPreWriteWithoutConnect) {
    PeerClient unconnected_client;
    auto result =
        unconnected_client.pre_write(make_pre_write_request_("test_key", 256));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
}

TEST_F(PeerClientTest, SyncWriteCommitWithoutConnect) {
    PeerClient unconnected_client;
    WriteCommitRequest commit;
    commit.key = "test_key";
    commit.write_operation_id = {2, 2};
    auto result = unconnected_client.write_commit(commit);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
}

TEST_F(PeerClientTest, SyncWriteRevokeWithoutConnect) {
    PeerClient unconnected_client;
    WriteRevokeRequest request;
    request.key = "test_key";
    request.write_operation_id = {2, 2};
    auto result = unconnected_client.write_revoke(request);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::RPC_FAIL);
}

}  // namespace mooncake

namespace {

int RunPeerRpcServerChildProcess() {
    google::InitGoogleLogging("PeerClientRpcServerChild");
    FLAGS_logtostderr = 1;
    const int result = mooncake::testing::RunPeerRpcServerTestChild();
    google::ShutdownGoogleLogging();
    return result;
}

int RunParentTests(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 2 && std::string_view(argv[1]) ==
                         mooncake::testing::PEER_RPC_SERVER_CHILD_MODE) {
        return RunPeerRpcServerChildProcess();
    }
    return RunParentTests(argc, argv);
}
