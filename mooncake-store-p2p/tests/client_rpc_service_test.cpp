#include <glog/logging.h>
#include <gtest/gtest.h>
#include <async_simple/coro/SyncAwait.h>
#include <chrono>
#include <cstring>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "client/client_rpc_service.h"
#include "client/client_rpc_types.h"
#include "client/data_manager.h"
#include "data_manager/data_manager_test_helper.h"
#include "transfer_engine.h"
#include "common/types.h"

namespace mooncake {

class ClientRpcServiceTest : public ::testing::Test {
   protected:
    void SetUp() override {
        google::InitGoogleLogging("ClientRpcServiceTest");
        FLAGS_logtostderr = 1;

        // Create a minimal TransferEngine
        transfer_engine_ = std::make_shared<TransferEngine>(false);

        auto manager = CreateDramDataManager(transfer_engine_, 1ULL << 30);
        ASSERT_TRUE(manager) << manager.error();
        data_manager_ = std::move(*manager);

        auto tier_views = data_manager_->get_tier_views();
        ASSERT_EQ(tier_views.size(), 1u);
        saved_tier_id_ = tier_views[0].id;

        // Create ClientRpcService
        rpc_service_ =
            std::make_unique<ClientRpcService>(*data_manager_, client_id_);
        rpc_service_->set_ready();
    }

    void TearDown() override {
        rpc_service_.reset();
        data_manager_.reset();
        transfer_engine_.reset();
        google::ShutdownGoogleLogging();
    }

    // Helper: Get tier ID from backend
    std::optional<UUID> get_tier_id_() {
        if (saved_tier_id_.has_value()) {
            return saved_tier_id_;
        }
        return std::nullopt;
    }

    // Helper: Create test data buffer
    std::unique_ptr<char[]> string_to_buffer_(const std::string& str) {
        auto buffer = std::make_unique<char[]>(str.size());
        std::memcpy(buffer.get(), str.data(), str.size());
        return buffer;
    }

    // Helper: Create a valid RemoteBufferDesc
    RemoteBufferDesc create_buffer_desc_(const std::string& segment_endpoint,
                                         uintptr_t addr, uint64_t size) {
        RemoteBufferDesc desc;
        desc.segment_endpoint = segment_endpoint;
        desc.addr = addr;
        desc.size = size;
        return desc;
    }

    const UUID client_id_ = GenerateUuid();
    std::unique_ptr<DataManager> data_manager_;
    std::shared_ptr<TransferEngine> transfer_engine_;
    std::unique_ptr<ClientRpcService> rpc_service_;
    std::optional<UUID> saved_tier_id_;
};

// ============================================================================
// ReadRemoteData Tests
// ============================================================================

TEST_F(ClientRpcServiceTest, RejectsPeerRequestsUntilReadyAndAfterStop) {
    ClientRpcService pending(*data_manager_, client_id_);
    const auto unavailable = [](const auto& result) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    };
    unavailable(async_simple::coro::syncAwait(
        pending.read_remote_data(RemoteReadRequest{})));
    unavailable(async_simple::coro::syncAwait(
        pending.write_remote_data(RemoteWriteRequest{})));
    unavailable(async_simple::coro::syncAwait(
        pending.remove_remote_data(RemoteRemoveRequest{"key", client_id_})));
    unavailable(async_simple::coro::syncAwait(
        pending.remove_all_remote_data(RemoteRemoveAllRequest{client_id_})));
    unavailable(async_simple::coro::syncAwait(
        pending.remove_by_regex_remote_data({".*", client_id_})));
    unavailable(pending.pre_write(PreWriteRequest{}));
    unavailable(pending.write_commit(WriteCommitRequest{}));
    unavailable(pending.write_revoke(WriteRevokeRequest{}));
    unavailable(pending.pin_key(PinKeyRequest{}));
    unavailable(pending.un_pin_key(UnPinKeyRequest{}));

    pending.set_ready();
    auto invalid = pending.pre_write(PreWriteRequest{});
    ASSERT_FALSE(invalid.has_value());
    EXPECT_EQ(invalid.error(), ErrorCode::INVALID_PARAMS);
    pending.stop();
    pending.set_ready();
    unavailable(pending.pre_write(PreWriteRequest{}));
    unavailable(pending.write_commit(WriteCommitRequest{}));
    unavailable(pending.write_revoke(WriteRevokeRequest{}));
    unavailable(pending.un_pin_key(UnPinKeyRequest{}));
    EXPECT_FALSE(pending.is_ready());
    unavailable(async_simple::coro::syncAwait(
        pending.remove_remote_data(RemoteRemoveRequest{"key", client_id_})));
    unavailable(async_simple::coro::syncAwait(
        pending.remove_all_remote_data(RemoteRemoveAllRequest{client_id_})));
    unavailable(async_simple::coro::syncAwait(
        pending.remove_by_regex_remote_data({".*", client_id_})));
}

TEST_F(ClientRpcServiceTest, RegexDeleteChecksIdentityAndPatternBeforeDelete) {
    std::string data = "local payload";
    std::vector<Slice> slices{{data.data(), data.size()}};
    auto put = data_manager_->put("peer_regex_key", slices);
    ASSERT_TRUE(put.has_value());
    ASSERT_TRUE((*put)->wait().has_value());

    auto wrong = async_simple::coro::syncAwait(
        rpc_service_->remove_by_regex_remote_data({".*", GenerateUuid()}));
    ASSERT_FALSE(wrong.has_value());
    EXPECT_EQ(wrong.error(), ErrorCode::CLIENT_NOT_FOUND);
    auto invalid = async_simple::coro::syncAwait(
        rpc_service_->remove_by_regex_remote_data({"[", client_id_}));
    ASSERT_FALSE(invalid.has_value());
    EXPECT_EQ(invalid.error(), ErrorCode::INVALID_PARAMS);
    ASSERT_TRUE(data_manager_->exist("peer_regex_key"));

    auto removed = async_simple::coro::syncAwait(
        rpc_service_->remove_by_regex_remote_data({"", client_id_}));
    ASSERT_TRUE(removed.has_value());
    EXPECT_EQ(*removed, 1);
    EXPECT_FALSE(data_manager_->exist("peer_regex_key"));
}

// Test ReadRemoteData - success case (without initialized TransferEngine)
TEST_F(ClientRpcServiceTest, ReadRemoteDataSuccess) {
    // First, put some data
    const std::string key = "test_read_key";
    const std::string test_data = "Hello, World!";
    auto buffer = string_to_buffer_(test_data);
    std::vector<Slice> put_slices{{buffer.get(), test_data.size()}};
    auto put_result = data_manager_->put(key, put_slices);
    ASSERT_TRUE(put_result.has_value()) << "Put failed";
    put_result.value()->wait();

    // Create read request with valid buffers
    RemoteReadRequest request;
    request.key = key;
    request.dest_buffers.push_back(
        create_buffer_desc_("test_segment", 0x1000, test_data.size()));

    // ReadRemoteData will fail because TransferEngine is not fully initialized
    // (no metadata connection). This is expected in unit test environment.
    auto result =
        async_simple::coro::syncAwait(rpc_service_->read_remote_data(request));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
}

// Test ReadRemoteData - empty key
TEST_F(ClientRpcServiceTest, ReadRemoteDataEmptyKey) {
    RemoteReadRequest request;
    request.key = "";  // Empty key
    request.dest_buffers.push_back(
        create_buffer_desc_("test_segment", 0x1000, 100));

    auto result =
        async_simple::coro::syncAwait(rpc_service_->read_remote_data(request));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

// Test ReadRemoteData - empty destination buffers
TEST_F(ClientRpcServiceTest, ReadRemoteDataEmptyBuffers) {
    RemoteReadRequest request;
    request.key = "test_key";
    // Empty dest_buffers

    auto result =
        async_simple::coro::syncAwait(rpc_service_->read_remote_data(request));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

// Test ReadRemoteData - invalid buffer (zero size)
TEST_F(ClientRpcServiceTest, ReadRemoteDataInvalidBufferZeroSize) {
    RemoteReadRequest request;
    request.key = "test_key";
    request.dest_buffers.push_back(
        create_buffer_desc_("test_segment", 0x1000, 0));  // Zero size

    auto result =
        async_simple::coro::syncAwait(rpc_service_->read_remote_data(request));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

// Test ReadRemoteData - invalid buffer (null address)
TEST_F(ClientRpcServiceTest, ReadRemoteDataInvalidBufferNullAddr) {
    RemoteReadRequest request;
    request.key = "test_key";
    request.dest_buffers.push_back(
        create_buffer_desc_("test_segment", 0, 100));  // Null address

    auto result =
        async_simple::coro::syncAwait(rpc_service_->read_remote_data(request));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

// Test ReadRemoteData - key not found
TEST_F(ClientRpcServiceTest, ReadRemoteDataKeyNotFound) {
    RemoteReadRequest request;
    request.key = "non_existent_key";
    request.dest_buffers.push_back(
        create_buffer_desc_("test_segment", 0x1000, 100));

    auto result =
        async_simple::coro::syncAwait(rpc_service_->read_remote_data(request));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
}

// ============================================================================
// PinKey / un_pin_key (forward read control plane)
// ============================================================================

TEST_F(ClientRpcServiceTest, PinKeyEmptyKey) {
    PinKeyRequest req;
    req.key = "";
    req.target_tier_id = std::nullopt;

    auto result = rpc_service_->pin_key(req);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(ClientRpcServiceTest, PinKeyObjectNotFound) {
    PinKeyRequest req;
    req.key = "rpc_svc_pin_missing_key";
    req.target_tier_id = std::nullopt;

    auto result = rpc_service_->pin_key(req);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::OBJECT_NOT_FOUND);
}

TEST_F(ClientRpcServiceTest, PinKeyAfterPutThenUnPin) {
    const std::string key = "rpc_svc_pin_after_put";
    const std::string blob = "payload";
    auto buf = string_to_buffer_(blob);
    std::vector<Slice> slices{{buf.get(), blob.size()}};
    auto put = data_manager_->put(key, slices);
    ASSERT_TRUE(put.has_value()) << "Put failed";
    put.value()->wait();

    PinKeyRequest pin_req;
    pin_req.key = key;
    pin_req.target_tier_id = std::nullopt;

    auto pin_res = rpc_service_->pin_key(pin_req);
    ASSERT_TRUE(pin_res.has_value())
        << "PinKey failed: " << static_cast<int>(pin_res.error());
    EXPECT_GT(pin_res->remote_buffer.size, 0u);
    EXPECT_NE(pin_res->read_operation_id.first, 0u);
    EXPECT_NE(pin_res->read_operation_id.second, 0u);

    // TransferEngine is not initialized in this unit test, so no TE read
    // occurs; UnPinKey only drives DataManager pin refcount.
    UnPinKeyRequest unpin;
    unpin.key = key;
    unpin.read_operation_id = pin_res->read_operation_id;
    auto unpin_res = rpc_service_->un_pin_key(unpin);
    ASSERT_TRUE(unpin_res.has_value())
        << "UnPinKey failed: " << static_cast<int>(unpin_res.error());
}

TEST_F(ClientRpcServiceTest, PinKeyTwiceSameTokenThenUnpinTwice) {
    const std::string key = "rpc_svc_pin_twice_ref";
    const std::string blob = "ref";
    auto buf = string_to_buffer_(blob);
    std::vector<Slice> slices{{buf.get(), blob.size()}};
    auto put = data_manager_->put(key, slices);
    ASSERT_TRUE(put.has_value());
    put.value()->wait();

    PinKeyRequest pin_req;
    pin_req.key = key;
    pin_req.target_tier_id = std::nullopt;

    auto first = rpc_service_->pin_key(pin_req);
    ASSERT_TRUE(first.has_value())
        << "first PinKey failed: " << static_cast<int>(first.error());
    auto second = rpc_service_->pin_key(pin_req);
    ASSERT_TRUE(second.has_value())
        << "second PinKey failed: " << static_cast<int>(second.error());

    EXPECT_EQ(first->read_operation_id, second->read_operation_id);

    // TransferEngine is not initialized in this unit test, so no TE read
    // occurs; UnPinKey only drives DataManager pin refcount.
    UnPinKeyRequest unpin;
    unpin.key = key;
    unpin.read_operation_id = first->read_operation_id;
    auto u1 = rpc_service_->un_pin_key(unpin);
    ASSERT_TRUE(u1.has_value())
        << "first UnPinKey failed: " << static_cast<int>(u1.error());

    auto u2 = rpc_service_->un_pin_key(unpin);
    ASSERT_TRUE(u2.has_value())
        << "second UnPinKey failed: " << static_cast<int>(u2.error());
}

TEST_F(ClientRpcServiceTest, PinKeyAfterUnpinNewToken) {
    const std::string key = "rpc_svc_pin_new_token_after_unpin";
    const std::string blob = "tok";
    auto buf = string_to_buffer_(blob);
    std::vector<Slice> slices{{buf.get(), blob.size()}};
    auto put = data_manager_->put(key, slices);
    ASSERT_TRUE(put.has_value());
    put.value()->wait();

    PinKeyRequest pin_req;
    pin_req.key = key;
    pin_req.target_tier_id = std::nullopt;

    auto pin1 = rpc_service_->pin_key(pin_req);
    ASSERT_TRUE(pin1.has_value())
        << "first PinKey failed: " << static_cast<int>(pin1.error());

    // TransferEngine is not initialized in this unit test, so no TE read
    // occurs; UnPinKey only drives DataManager pin refcount.
    UnPinKeyRequest unpin1;
    unpin1.key = key;
    unpin1.read_operation_id = pin1->read_operation_id;
    auto un1 = rpc_service_->un_pin_key(unpin1);
    ASSERT_TRUE(un1.has_value())
        << "first UnPinKey failed: " << static_cast<int>(un1.error());

    auto pin2 = rpc_service_->pin_key(pin_req);
    ASSERT_TRUE(pin2.has_value()) << "second PinKey after unpin failed: "
                                  << static_cast<int>(pin2.error());
    EXPECT_NE(pin1->read_operation_id, pin2->read_operation_id);

    UnPinKeyRequest unpin2;
    unpin2.key = key;
    unpin2.read_operation_id = pin2->read_operation_id;
    auto un2 = rpc_service_->un_pin_key(unpin2);
    ASSERT_TRUE(un2.has_value())
        << "second UnPinKey failed: " << static_cast<int>(un2.error());
}

TEST_F(ClientRpcServiceTest, UnPinKeyEmptyKey) {
    UnPinKeyRequest req;
    req.key = "";
    req.read_operation_id = {1, 2};

    auto result = rpc_service_->un_pin_key(req);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(ClientRpcServiceTest, UnPinKeyZeroToken) {
    UnPinKeyRequest req;
    req.key = "rpc_svc_unpin_zero";
    req.read_operation_id = {0, 0};

    auto result = rpc_service_->un_pin_key(req);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(ClientRpcServiceTest, UnPinKeyWrongTokenAfterPin) {
    const std::string key = "rpc_svc_unpin_wrong_token";
    const std::string blob = "x";
    auto buf = string_to_buffer_(blob);
    std::vector<Slice> slices{{buf.get(), blob.size()}};
    auto put = data_manager_->put(key, slices);
    ASSERT_TRUE(put.has_value());
    put.value()->wait();

    PinKeyRequest pin_req;
    pin_req.key = key;
    pin_req.target_tier_id = std::nullopt;
    auto pin_res = rpc_service_->pin_key(pin_req);
    ASSERT_TRUE(pin_res.has_value());

    UnPinKeyRequest bad;
    bad.key = key;
    bad.read_operation_id = pin_res->read_operation_id;
    bad.read_operation_id.first += 1;
    auto bad_res = rpc_service_->un_pin_key(bad);
    ASSERT_FALSE(bad_res.has_value());
    EXPECT_EQ(bad_res.error(), ErrorCode::INVALID_READ);

    UnPinKeyRequest ok;
    ok.key = key;
    ok.read_operation_id = pin_res->read_operation_id;
    auto ok_res = rpc_service_->un_pin_key(ok);
    ASSERT_TRUE(ok_res.has_value()) << "UnPinKey with correct token failed: "
                                    << static_cast<int>(ok_res.error());
}

// ============================================================================
// WriteRemoteData Tests
// ============================================================================

// Test WriteRemoteData - success case
TEST_F(ClientRpcServiceTest, WriteRemoteDataSuccess) {
    RemoteWriteRequest request;
    request.key = "test_write_key";
    request.src_buffers.push_back(
        create_buffer_desc_("test_segment", 0x1000, 100));
    request.target_tier_id = std::nullopt;

    // WriteRemoteData will fail because TransferEngine is not fully initialized
    // (no metadata connection). This is expected in unit test environment.
    auto result =
        async_simple::coro::syncAwait(rpc_service_->write_remote_data(request));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
}

// Test WriteRemoteData - empty key
TEST_F(ClientRpcServiceTest, WriteRemoteDataEmptyKey) {
    RemoteWriteRequest request;
    request.key = "";  // Empty key
    request.src_buffers.push_back(
        create_buffer_desc_("test_segment", 0x1000, 100));

    auto result =
        async_simple::coro::syncAwait(rpc_service_->write_remote_data(request));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

// Test WriteRemoteData - empty source buffers
TEST_F(ClientRpcServiceTest, WriteRemoteDataEmptyBuffers) {
    RemoteWriteRequest request;
    request.key = "test_key";
    // Empty src_buffers

    auto result =
        async_simple::coro::syncAwait(rpc_service_->write_remote_data(request));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

// Test WriteRemoteData - invalid buffer (zero size)
TEST_F(ClientRpcServiceTest, WriteRemoteDataInvalidBufferZeroSize) {
    RemoteWriteRequest request;
    request.key = "test_key";
    request.src_buffers.push_back(
        create_buffer_desc_("test_segment", 0x1000, 0));  // Zero size

    auto result =
        async_simple::coro::syncAwait(rpc_service_->write_remote_data(request));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

// Test WriteRemoteData - invalid buffer (null address)
TEST_F(ClientRpcServiceTest, WriteRemoteDataInvalidBufferNullAddr) {
    RemoteWriteRequest request;
    request.key = "test_key";
    request.src_buffers.push_back(
        create_buffer_desc_("test_segment", 0, 100));  // Null address

    auto result =
        async_simple::coro::syncAwait(rpc_service_->write_remote_data(request));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

// Test WriteRemoteData - with tier_id
TEST_F(ClientRpcServiceTest, WriteRemoteDataWithTierId) {
    auto tier_id = get_tier_id_();

    ASSERT_TRUE(tier_id.has_value()) << "No tier available";

    RemoteWriteRequest request;
    request.key = "test_write_key_with_tier";
    request.src_buffers.push_back(
        create_buffer_desc_("test_segment", 0x1000, 100));
    request.target_tier_id = tier_id;

    // Will fail because TransferEngine is not fully initialized
    auto result =
        async_simple::coro::syncAwait(rpc_service_->write_remote_data(request));
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INTERNAL_ERROR);
}

// ============================================================================
// WriteRevoke
// ============================================================================

TEST_F(ClientRpcServiceTest, WriteRevokeInvalidKey) {
    WriteRevokeRequest request;
    request.key = "";
    request.write_operation_id = {1, 0};

    auto result = rpc_service_->write_revoke(request);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(ClientRpcServiceTest, WriteRevokeInvalidZeroToken) {
    const std::string key = "rpc_svc_revoke_zero_token";
    WriteRevokeRequest request;
    request.key = key;
    request.write_operation_id = {0, 0};

    auto result = rpc_service_->write_revoke(request);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error(), ErrorCode::INVALID_PARAMS);
}

TEST_F(ClientRpcServiceTest, WriteRevokeIdempotentNoPendingRecord) {
    const std::string key = "rpc_svc_revoke_no_pending";
    WriteRevokeRequest request;
    request.key = key;
    request.write_operation_id = {100, 200};

    auto result = rpc_service_->write_revoke(request);
    ASSERT_TRUE(result.has_value())
        << "WriteRevoke on missing pending should be OK (idempotent)";
}

TEST_F(ClientRpcServiceTest, WriteRevokeAfterPreWrite) {
    auto tier_id = get_tier_id_();
    ASSERT_TRUE(tier_id.has_value()) << "No tier available";

    const std::string key = "rpc_svc_revoke_after_prewrite";
    PreWriteRequest pre;
    pre.key = key;
    pre.size_bytes = 256;
    pre.target_tier_id = tier_id;

    auto pre_res = rpc_service_->pre_write(pre);
    ASSERT_TRUE(pre_res.has_value())
        << "PreWrite failed: " << static_cast<int>(pre_res.error());

    WriteRevokeRequest revoke;
    revoke.key = key;
    revoke.write_operation_id = pre_res->write_operation_id;
    auto rev_res = rpc_service_->write_revoke(revoke);
    ASSERT_TRUE(rev_res.has_value())
        << "WriteRevoke failed: " << static_cast<int>(rev_res.error());

    auto again = rpc_service_->write_revoke(revoke);
    ASSERT_TRUE(again.has_value())
        << "Second WriteRevoke on same key/token should be idempotent OK";
}

TEST_F(ClientRpcServiceTest, WriteRevokeTokenMismatch) {
    auto tier_id = get_tier_id_();
    ASSERT_TRUE(tier_id.has_value()) << "No tier available";

    const std::string key = "rpc_svc_revoke_token_mismatch";
    PreWriteRequest pre;
    pre.key = key;
    pre.size_bytes = 64;
    pre.target_tier_id = tier_id;

    auto pre_res = rpc_service_->pre_write(pre);
    ASSERT_TRUE(pre_res.has_value());

    UUID wrong_token = pre_res->write_operation_id;
    wrong_token.first += 1;

    WriteRevokeRequest bad;
    bad.key = key;
    bad.write_operation_id = wrong_token;
    auto bad_res = rpc_service_->write_revoke(bad);
    ASSERT_FALSE(bad_res.has_value());
    EXPECT_EQ(bad_res.error(), ErrorCode::INVALID_WRITE);

    WriteRevokeRequest good;
    good.key = key;
    good.write_operation_id = pre_res->write_operation_id;
    auto good_res = rpc_service_->write_revoke(good);
    ASSERT_TRUE(good_res.has_value());
}

// ============================================================================
// Graceful stop (drain / reject new peer RPCs)
// ============================================================================

TEST_F(ClientRpcServiceTest, DrainKeepsCompletionRpcsUntilAllTokensReturn) {
    const std::string commit_key = "drain_commit";
    const std::string revoke_key = "drain_revoke";
    const std::string pin_key = "drain_pin";
    auto commit = rpc_service_->pre_write({commit_key, 64, get_tier_id_()});
    auto revoke = rpc_service_->pre_write({revoke_key, 64, get_tier_id_()});
    ASSERT_TRUE(commit.has_value());
    ASSERT_TRUE(revoke.has_value());
    // No TE operation is submitted by this test: initialize the exported
    // memory directly before completing the write protocol.
    std::memset(reinterpret_cast<void*>(commit->remote_buffer.addr), 1, 64);
    const std::string data = "pinned data";
    auto buffer = string_to_buffer_(data);
    std::vector<Slice> slices{{buffer.get(), data.size()}};
    auto put = data_manager_->put(pin_key, slices);
    ASSERT_TRUE(put.has_value());
    ASSERT_TRUE(put.value()->wait().has_value());
    auto pin = rpc_service_->pin_key({pin_key, get_tier_id_()});
    auto second_pin = rpc_service_->pin_key({pin_key, get_tier_id_()});
    ASSERT_TRUE(pin.has_value());
    ASSERT_TRUE(second_pin.has_value());

    auto stopped =
        std::async(std::launch::async, [this] { rpc_service_->stop(); });
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (rpc_service_->is_ready() &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_FALSE(rpc_service_->is_ready());
    const auto unavailable = [](const auto& result) {
        ASSERT_FALSE(result.has_value());
        EXPECT_EQ(result.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    };
    unavailable(rpc_service_->pre_write({"new_write", 64, get_tier_id_()}));
    unavailable(rpc_service_->pin_key({pin_key, get_tier_id_()}));
    unavailable(async_simple::coro::syncAwait(
        rpc_service_->read_remote_data(RemoteReadRequest{})));
    unavailable(async_simple::coro::syncAwait(
        rpc_service_->write_remote_data(RemoteWriteRequest{})));

    EXPECT_EQ(stopped.wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    auto wrong_revoke =
        rpc_service_->write_revoke({revoke_key, GenerateUuid()});
    EXPECT_FALSE(wrong_revoke.has_value());
    if (!wrong_revoke)
        EXPECT_EQ(wrong_revoke.error(), ErrorCode::INVALID_WRITE);
    auto wrong_unpin = rpc_service_->un_pin_key({pin_key, GenerateUuid()});
    EXPECT_FALSE(wrong_unpin.has_value());
    if (!wrong_unpin) EXPECT_EQ(wrong_unpin.error(), ErrorCode::INVALID_READ);
    EXPECT_TRUE(
        rpc_service_->write_commit({commit_key, commit->write_operation_id})
            .has_value());
    EXPECT_TRUE(
        rpc_service_->write_revoke({revoke_key, revoke->write_operation_id})
            .has_value());
    EXPECT_TRUE(rpc_service_->un_pin_key({pin_key, pin->read_operation_id})
                    .has_value());
    EXPECT_EQ(stopped.wait_for(std::chrono::milliseconds(100)),
              std::future_status::timeout);
    EXPECT_TRUE(
        rpc_service_->un_pin_key({pin_key, second_pin->read_operation_id})
            .has_value());
    EXPECT_EQ(stopped.wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    stopped.get();
    EXPECT_TRUE(data_manager_->exist(commit_key));
    rpc_service_->set_ready();
    unavailable(
        rpc_service_->write_commit({commit_key, commit->write_operation_id}));
    unavailable(rpc_service_->un_pin_key({pin_key, pin->read_operation_id}));
    rpc_service_->stop();
}

TEST_F(ClientRpcServiceTest, StopRejectsNewPeerRpcs) {
    auto tier_id = get_tier_id_();
    ASSERT_TRUE(tier_id.has_value()) << "No tier available";

    // Before stopping: a PreWrite is admitted and reaches the backend.
    PreWriteRequest pre;
    pre.key = "drain_prewrite_admitted";
    pre.size_bytes = 64;
    pre.target_tier_id = tier_id;
    auto admitted = rpc_service_->pre_write(pre);
    ASSERT_TRUE(admitted.has_value());
    ASSERT_TRUE(
        rpc_service_->write_revoke({pre.key, admitted->write_operation_id})
            .has_value());

    // No handlers or forward leases remain, so Stop can finish immediately.
    rpc_service_->stop();

    // After draining: every handler rejects new requests with a retryable code
    // (the reject happens in the peer-RPC tracker guard, before any work).
    PreWriteRequest pre2;
    pre2.key = "drain_prewrite_rejected";
    pre2.size_bytes = 64;
    pre2.target_tier_id = tier_id;
    auto pre_res = rpc_service_->pre_write(pre2);
    ASSERT_FALSE(pre_res.has_value());
    EXPECT_EQ(pre_res.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    RemoteReadRequest read;
    read.key = "k";
    read.dest_buffers.push_back(create_buffer_desc_("seg", 0x1000, 100));
    auto read_res =
        async_simple::coro::syncAwait(rpc_service_->read_remote_data(read));
    ASSERT_FALSE(read_res.has_value());
    EXPECT_EQ(read_res.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    RemoteWriteRequest write;
    write.key = "k";
    write.src_buffers.push_back(create_buffer_desc_("seg", 0x1000, 100));
    auto write_res =
        async_simple::coro::syncAwait(rpc_service_->write_remote_data(write));
    ASSERT_FALSE(write_res.has_value());
    EXPECT_EQ(write_res.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);

    PinKeyRequest pin;
    pin.key = "k";
    pin.target_tier_id = std::nullopt;
    auto pin_res = rpc_service_->pin_key(pin);
    ASSERT_FALSE(pin_res.has_value());
    EXPECT_EQ(pin_res.error(), ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
}

}  // namespace mooncake
